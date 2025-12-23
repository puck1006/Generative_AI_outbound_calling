#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
流式技能 + TTS 完整演示
调用灵犀技能获取流式文本，然后实时转换为语音
"""

from protocols import (
    EventType,
    MsgType,
    finish_connection,
    finish_session,
    receive_message,
    start_connection,
    start_session,
    task_request,
    wait_for_event,
)
from typing import AsyncIterator
import requests
import websockets
import ssl
import uuid
import logging
import copy
import json
import asyncio
import time
import sys
import os
import urllib3
import subprocess
import tempfile
import threading
import sounddevice as sd
import numpy as np
from pydub import AudioSegment
from io import BytesIO

# 设置 ffmpeg 路径
AudioSegment.converter = "/usr/local/anaconda3/bin/ffmpeg"
AudioSegment.ffmpeg = "/usr/local/anaconda3/bin/ffmpeg"
AudioSegment.ffprobe = "/usr/local/anaconda3/bin/ffprobe"

# 禁用SSL警告（仅用于测试环境）
urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)

# 添加 protocols 模块路径
sys.path.insert(0, os.path.join(os.path.dirname(
    __file__), 'volcengine_bidirection_demo (1)'))


logging.basicConfig(level=logging.WARNING)

# ==================== 配置信息 ====================

# 火山引擎 TTS 配置
TTS_APPID = "5016422345"
TTS_ACCESS_TOKEN = "5bn0pKbGbFACgimTnDCKUgNwNd51bZPJ"
TTS_SPEAKER_ID = "S_kZXOHRXI1"
TTS_ENDPOINT = "wss://openspeech.bytedance.com/api/v3/tts/bidirection"

# 灵犀技能配置
SKILL_BASE_URL = "https://aigc-test.zhonganonline.com"  # 测试环境
SKILL_BOT_ID = "b2024031417506609"
SKILL_NO = "s2025111414376014"  # 从网络请求中获取的 skillNo
# 完整路径 - 使用 /api/proxy/bots/{botNo}/chat 接口
SKILL_PATH = f"/api/proxy/bots/{SKILL_BOT_ID}/chat"
# 认证信息
# access-channel / access-key 先保留备用；当前 /api/proxy 接口主要用 x-usercenter-session 做鉴权
SKILL_ACCESS_CHANNEL = "collection-common"
SKILL_ACCESS_KEY = "20250313212854CLRNAPLUXTMGGBOOPC"
SKILL_USERCENTER_SESSION = "ns5gb3l1GFNW1Rg7P2U1Gt8Tf77nmsobOb9e1fTzhwGmH%2F1I5CUOAgl%2FisDmfp4F2mPObaOAHXTGSUv5K1SCzQ%3D%3D"


# ==================== 实时音频播放器 ====================

class StreamingAudioPlayer:
    """实时音频播放器 - 使用 mpg123 真正的流式播放"""

    def __init__(self):
        self.first_chunk_played = False
        self.first_play_time = None
        self.chunks_played = 0
        self.play_process = None

    def start(self):
        """启动播放器"""
        # 使用 mpg123 从 stdin 读取 MP3 流并实时播放
        # -q: 静默模式
        # -: 从 stdin 读取
        try:
            self.play_process = subprocess.Popen(
                ['mpg123', '-q', '-'],
                stdin=subprocess.PIPE,
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL
            )
        except FileNotFoundError:
            print("    ⚠️  mpg123 未找到，请安装: brew install mpg123")
            raise

    def feed(self, audio_chunk: bytes):
        """喂入音频数据"""
        if self.play_process and self.play_process.stdin:
            try:
                self.play_process.stdin.write(audio_chunk)
                self.play_process.stdin.flush()

                if not self.first_chunk_played:
                    self.first_chunk_played = True
                    self.first_play_time = time.time()

                self.chunks_played += 1
            except BrokenPipeError:
                pass  # 播放器可能已经退出

    def close(self):
        """关闭播放器"""
        if self.play_process and self.play_process.stdin:
            try:
                self.play_process.stdin.close()
            except:
                pass
        if self.play_process:
            self.play_process.wait()

    def __enter__(self):
        self.start()
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        self.close()


# ==================== 性能计时器 ====================

class PerformanceTimer:
    """性能计时器"""

    def __init__(self, name: str):
        self.name = name
        self.start_time = None
        self.end_time = None
        self.checkpoints = {}

    def start(self):
        """开始计时"""
        self.start_time = time.time()
        return self

    def checkpoint(self, name: str):
        """记录检查点"""
        if self.start_time is None:
            raise RuntimeError("Timer not started")
        elapsed = (time.time() - self.start_time) * 1000
        self.checkpoints[name] = elapsed
        return elapsed

    def end(self):
        """结束计时"""
        if self.start_time is None:
            raise RuntimeError("Timer not started")
        self.end_time = time.time()
        total = (self.end_time - self.start_time) * 1000
        return total

    def report(self):
        """生成报告"""
        if self.start_time is None:
            return f"{self.name}: Not started"

        total = self.end() if self.end_time else (time.time() - self.start_time) * 1000

        lines = [f"\n📊 {self.name} 性能报告:"]
        lines.append(f"  总耗时: {total:.1f}ms")

        if self.checkpoints:
            lines.append(f"  检查点:")
            for cp_name, cp_time in self.checkpoints.items():
                lines.append(f"    - {cp_name}: {cp_time:.1f}ms")

        return "\n".join(lines)


# ==================== 灵犀技能调用 ====================

async def call_skill_streaming(skill_params: dict, timer: PerformanceTimer) -> AsyncIterator[str]:
    """
    调用灵犀技能，流式返回文本

    Args:
        skill_params: 技能参数
        timer: 性能计时器

    Yields:
        str: 流式返回的文本片段
    """
    url = f"{SKILL_BASE_URL}{SKILL_PATH}"

    headers = {
        "Accept": "text/event-stream",
        "Content-Type": "application/json",
        "stream": "true",
        "x-usercenter-session": SKILL_USERCENTER_SESSION,
    }

    # 构造请求体 - 使用 chat 接口的格式
    msg = skill_params.get("msg", "")
    payload = {
        # 和浏览器里的 fetch 保持一致
        "botNo": SKILL_BOT_ID,
        "skillNo": SKILL_NO,
        "variables": {
            "msg": msg
        },
        "hasSensitiveInfo": False,
        "messages": [
            {
                "messageTime": time.strftime("%Y-%m-%dT%H:%M:%S.000Z", time.gmtime()),
                "role": "user",
                "content": f"接话 Agent 2： \n用户输入: {msg}\n",
                "botNo": SKILL_BOT_ID,
                "skillNo": SKILL_NO,
                "agentNo": "",
                "files": []
            }
        ]
    }

    print(f"  📡 调用技能: {SKILL_NO}")
    print(f"  📍 URL: {url}")
    print(f"  📝 参数: {json.dumps(skill_params, ensure_ascii=False)}")
    print()

    first_chunk_received = False

    try:
        # 使用流式请求
        request_start = time.time()

        # 创建session以保持连接，并禁用SSL验证（如果需要）
        session = requests.Session()

        response = session.post(
            url,
            headers=headers,
            json=payload,
            timeout=60,
            stream=True,  # 启用流式响应
            verify=False  # 禁用SSL验证（测试环境）
        )
        request_time = (time.time() - request_start) * 1000

        if response.status_code != 200:
            print(f"  ⚠️  HTTP状态码: {response.status_code}")
            print(f"  ⚠️  响应内容: {response.text}")
            raise RuntimeError(
                f"技能调用失败: HTTP {response.status_code}, {response.text}")

        print(f"  ✅ 技能连接成功 (HTTP请求耗时: {request_time:.1f}ms)")
        content_type = response.headers.get('Content-Type', '')
        print(f"  📋 Content-Type: {content_type}")
        print(f"  📡 开始接收SSE流式数据...")
        print()

        # 在这里开始计时 - 从开始接收SSE数据算起
        timer.checkpoint("开始接收SSE数据")
        sse_start_time = time.time()

        # 解析 SSE 流式响应 - 使用字节流避免编码问题
        buffer = b""
        for chunk in response.iter_content(chunk_size=1024):
            if not chunk:
                continue

            buffer += chunk

            # 按行分割（SSE格式）
            while b'\n' in buffer:
                line_bytes, buffer = buffer.split(b'\n', 1)

                try:
                    line = line_bytes.decode('utf-8').strip()
                except UnicodeDecodeError:
                    # 如果解码失败，可能是字符被截断，放回buffer
                    buffer = line_bytes + b'\n' + buffer
                    break

                if not line:
                    continue

                # 解析SSE格式: data: {...}
                if line.startswith('data:'):
                    data_str = line[5:].strip()

                    # 跳过 [DONE] 标记
                    if data_str == '[DONE]':
                        print(f"  🏁 收到结束标记")
                        break

                    try:
                        data = json.loads(data_str)

                        # 提取文本内容 - 根据实际返回格式调整
                        text_chunk = ""

                        if isinstance(data, dict):
                            # 可能的字段: content, text, data, delta, message
                            text_chunk = data.get('content', '') or data.get(
                                'text', '') or data.get('data', '')

                            # 检查嵌套结构
                            if not text_chunk:
                                delta = data.get('delta', {})
                                if isinstance(delta, dict):
                                    text_chunk = delta.get('content', '')

                            if not text_chunk:
                                message = data.get('message', {})
                                if isinstance(message, dict):
                                    text_chunk = message.get('content', '')
                        elif isinstance(data, str):
                            # 如果直接是字符串
                            text_chunk = data

                        if text_chunk:
                            if not first_chunk_received:
                                first_chunk_received = True
                                first_chunk_time = (
                                    time.time() - sse_start_time) * 1000
                                timer.checkpoint("技能首包响应")
                                print(
                                    f"  🎯 收到首包数据! 延迟: {first_chunk_time:.1f}ms ⭐")
                                print()

                            print(
                                f"    📤 收到: {text_chunk[:30]}{'...' if len(text_chunk) > 30 else ''}")

                            # 逐字符yield
                            for char in text_chunk:
                                yield char

                    except json.JSONDecodeError as e:
                        print(f"    ⚠️  JSON解析失败: {e}, 原始数据: {data_str[:100]}")
                        # 如果不是JSON，直接作为文本
                        if data_str and not first_chunk_received:
                            first_chunk_received = True
                            first_chunk_time = (
                                time.time() - sse_start_time) * 1000
                            timer.checkpoint("技能首包响应")
                            print(
                                f"  🎯 收到首包数据! 延迟: {first_chunk_time:.1f}ms ⭐")
                            print()

                        for char in data_str:
                            yield char

        timer.checkpoint("技能完整响应")
        print()
        print(f"  ✅ 技能流式响应完成")
        print()

    except Exception as e:
        print(f"  ❌ 技能调用失败: {e}")
        import traceback
        traceback.print_exc()
        raise


# ==================== TTS 流式合成 ====================

async def tts_streaming(text_stream: AsyncIterator[str], output_file: str, timer: PerformanceTimer, enable_playback: bool = True):
    """
    流式TTS合成

    Args:
        text_stream: 文本流
        output_file: 输出文件路径
        timer: 性能计时器
        enable_playback: 是否启用实时播放

    Returns:
        dict: 合成结果统计
    """

    endpoint = TTS_ENDPOINT

    headers = {
        "X-Api-App-Key": TTS_APPID,
        "X-Api-Access-Key": TTS_ACCESS_TOKEN,
        "X-Api-Resource-Id": "volc.megatts.default",
        "X-Api-Connect-Id": str(uuid.uuid4()),
    }

    ssl_context = ssl.create_default_context()
    ssl_context.check_hostname = False
    ssl_context.verify_mode = ssl.CERT_NONE

    print(f"  🔌 连接TTS服务...")
    timer.checkpoint("TTS连接开始")

    websocket = await websockets.connect(
        endpoint,
        additional_headers=headers,
        max_size=10 * 1024 * 1024,
        ssl=ssl_context
    )

    timer.checkpoint("TTS连接建立")

    try:
        await start_connection(websocket)
        await wait_for_event(
            websocket, MsgType.FullServerResponse, EventType.ConnectionStarted
        )

        timer.checkpoint("TTS连接就绪")

        base_request = {
            "user": {"uid": str(uuid.uuid4())},
            "namespace": "BidirectionalTTS",
            "req_params": {
                "speaker": TTS_SPEAKER_ID,
                "model": "seed-tts-1.1",
                "audio_params": {
                    "format": "mp3",
                    "sample_rate": 24000,
                    "enable_timestamp": True,
                },
                "additions": json.dumps({"disable_markdown_filter": False}),
            },
        }

        start_session_request = copy.deepcopy(base_request)
        start_session_request["event"] = EventType.StartSession
        session_id = str(uuid.uuid4())
        await start_session(
            websocket, json.dumps(start_session_request).encode(), session_id
        )
        await wait_for_event(
            websocket, MsgType.FullServerResponse, EventType.SessionStarted
        )

        timer.checkpoint("TTS会话开始")

        # 时间戳
        first_char_send_time = None
        first_audio_recv_time = None
        audio_chunks_received = 0
        chars_sent = 0

        # 发送任务
        async def send_chars():
            nonlocal first_char_send_time, chars_sent

            async for char in text_stream:
                if chars_sent == 0:
                    first_char_send_time = time.time()
                    timer.checkpoint("TTS首字符发送")

                synthesis_request = copy.deepcopy(base_request)
                synthesis_request["event"] = EventType.TaskRequest
                synthesis_request["req_params"]["text"] = char
                await task_request(
                    websocket, json.dumps(
                        synthesis_request).encode(), session_id
                )

                chars_sent += 1

                if chars_sent % 10 == 0:
                    elapsed = (time.time() - first_char_send_time) * 1000
                    print(f"    📤 已发送 {chars_sent} 字符 [{elapsed:.0f}ms]")

            await finish_session(websocket, session_id)
            elapsed = (time.time() - first_char_send_time) * 1000
            print(f"    ✋ 发送完成，共 {chars_sent} 字符 [{elapsed:.0f}ms]")
            timer.checkpoint("TTS文本发送完成")

        send_task = asyncio.create_task(send_chars())

        # 启动实时播放器（如果启用）
        player = None
        if enable_playback:
            player = StreamingAudioPlayer()
            player.start()

        # 接收任务
        audio_data = bytearray()
        while True:
            msg = await receive_message(websocket)
            if msg.type == MsgType.FullServerResponse:
                if msg.event == EventType.SessionFinished:
                    break
            elif msg.type == MsgType.AudioOnlyServer:
                if first_audio_recv_time is None:
                    first_audio_recv_time = time.time()
                    latency = (first_audio_recv_time -
                               first_char_send_time) * 1000
                    print(f"\n    🎵 收到第一包音频! 延迟: {latency:.1f}ms ⭐")
                    if enable_playback:
                        print(f"    🔊 开始实时播放...")
                    timer.checkpoint("TTS首包音频")
                    print()

                audio_chunks_received += 1

                # 实时播放
                if player:
                    player.feed(msg.payload)
                    if audio_chunks_received == 1:
                        play_latency = (player.first_play_time -
                                        first_char_send_time) * 1000
                        print(f"    🔊 [{play_latency:6.1f}ms] 首包开始播放! ⭐⭐")
                        timer.checkpoint("TTS首包播放")
                        print()

                audio_data.extend(msg.payload)

        await send_task

        # 关闭播放器
        if player:
            player.close()

        timer.checkpoint("TTS音频接收完成")

        # 保存文件
        os.makedirs(os.path.dirname(output_file) if os.path.dirname(
            output_file) else ".", exist_ok=True)
        with open(output_file, "wb") as f:
            f.write(audio_data)

        timer.checkpoint("TTS文件保存完成")

        latency = (first_audio_recv_time - first_char_send_time) * \
            1000 if first_audio_recv_time else 0
        total_time = (time.time() - first_char_send_time) * \
            1000 if first_char_send_time else 0

        return {
            "file": output_file,
            "first_latency": latency,
            "total_time": total_time,
            "audio_size": len(audio_data),
            "chunks": audio_chunks_received,
            "chars": chars_sent,
        }

    finally:
        await finish_connection(websocket)
        await wait_for_event(
            websocket, MsgType.FullServerResponse, EventType.ConnectionFinished
        )
        await websocket.close()
        timer.checkpoint("TTS连接关闭")


# ==================== 主流程 ====================

async def main():
    """主流程：技能调用 + TTS合成"""

    print("\n" + "=" * 80)
    print("🎯 流式技能 + TTS 完整演示 - 实时播放体验")
    print("=" * 80)
    print()
    print("💡 提示: 这次会边收到音频边播放，你可以实时听到语音！")
    print()

    # 测试用例
    test_cases = [
        {
            "name": "接话Agent测试",
            "params": {
                "msg": "我感觉我现在就像一个傻逼一样， 你知道吗？"
            }
        }
    ]

    for i, test_case in enumerate(test_cases, 1):
        print(f"【案例 {i}/{len(test_cases)}】{test_case['name']}")
        print("-" * 80)
        print()

        # 创建总计时器
        total_timer = PerformanceTimer("总流程").start()

        # 创建技能计时器
        skill_timer = PerformanceTimer("技能调用").start()

        try:
            # 步骤1: 调用技能获取流式文本
            print("📡 步骤1: 调用灵犀技能")
            print()

            text_stream = call_skill_streaming(
                test_case['params'], skill_timer)

            # 步骤2: TTS流式合成
            print("🎤 步骤2: TTS流式合成")
            print()

            tts_timer = PerformanceTimer("TTS合成").start()

            timestamp = int(time.time() * 1000)
            output_file = f"tts_output/skill_{timestamp}.mp3"

            result = await tts_streaming(text_stream, output_file, tts_timer, enable_playback=True)

            # 结束计时
            total_timer.end()
            skill_timer.end()
            tts_timer.end()

            # 打印结果
            print()
            print("=" * 80)
            print("✅ 合成完成!")
            print("=" * 80)
            print()
            print(f"📄 输出文件: {result['file']}")
            print(f"📊 音频大小: {result['audio_size'] / 1024:.1f} KB")
            print(f"📦 音频包数: {result['chunks']}")
            print(f"📝 字符数: {result['chars']}")
            print()

            # 性能报告
            print(skill_timer.report())
            print(tts_timer.report())
            print(total_timer.report())
            print()

            # 关键指标
            print("🎯 关键性能指标:")
            print(
                f"  ⏱️  技能首包延迟: {skill_timer.checkpoints.get('技能首包响应', 0):.1f}ms")
            print(f"  ⏱️  TTS首包音频延迟: {result['first_latency']:.1f}ms")
            tts_play_latency = tts_timer.checkpoints.get('TTS首包播放', 0)
            if tts_play_latency > 0:
                print(f"  🔊 TTS首包播放延迟: {tts_play_latency:.1f}ms ⭐⭐")
            print(f"  ⏱️  端到端总延迟: {total_timer.end():.1f}ms")
            print()

        except Exception as e:
            print(f"❌ 执行失败: {e}")
            import traceback
            traceback.print_exc()

        print()
        print("=" * 80)
        print()


if __name__ == "__main__":
    asyncio.run(main())
