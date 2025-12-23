#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
流式TTS演示脚本 - 可视化展示流式文字调用和首包延迟 + 实时播放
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
import subprocess
import tempfile
import threading
import sounddevice as sd
import numpy as np
from pydub import AudioSegment
from pydub.utils import which
from io import BytesIO

# 设置 ffmpeg 路径
AudioSegment.converter = "/usr/local/anaconda3/bin/ffmpeg"
AudioSegment.ffmpeg = "/usr/local/anaconda3/bin/ffmpeg"
AudioSegment.ffprobe = "/usr/local/anaconda3/bin/ffprobe"

# 添加 protocols 模块路径 - 必须在导入 protocols 之前
sys.path.insert(0, os.path.join(os.path.dirname(
    __file__), 'volcengine_bidirection_demo (1)'))


logging.basicConfig(level=logging.WARNING)

APPID = "5016422345"
ACCESS_TOKEN = "5bn0pKbGbFACgimTnDCKUgNwNd51bZPJ"

# 全局变量：demo开始时间（用于计算端到端延迟）
demo_start_time = None
SPEAKER_ID = "S_kZXOHRXI1"


class StreamingAudioPlayer:
    """实时音频播放器 - 使用 ffplay 真正的流式播放"""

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


async def streaming_demo_single_session(websocket, text: str, char_interval: float = 0.15,
                                        enable_playback: bool = True, is_first_call: bool = False):
    """
    单次会话的流式TTS - 复用已建立的WebSocket连接

    Args:
        websocket: 已建立的WebSocket连接
        text: 要合成的文本
        char_interval: 字符发送间隔（秒）
        enable_playback: 是否启用实时播放
        is_first_call: 是否是第一次调用（用于计算连接建立时间）
    """

    # 🔥 会话开始时间（不包括连接建立）
    session_start_time = time.time()

    base_request = {
        "user": {"uid": str(uuid.uuid4())},
        "namespace": "BidirectionalTTS",
        "req_params": {
            "model": "seed-tts-1.1",
            "speaker": SPEAKER_ID,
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

    try:
        # 时间戳
        first_char_send_time = None
        first_audio_recv_time = None
        audio_chunks_received = 0

        # 发送任务
        async def send_chars():
            nonlocal first_char_send_time
            for i, char in enumerate(text):
                if i == 0:
                    first_char_send_time = time.time()

                synthesis_request = copy.deepcopy(base_request)
                synthesis_request["event"] = EventType.TaskRequest
                synthesis_request["req_params"]["text"] = char
                await task_request(
                    websocket, json.dumps(
                        synthesis_request).encode(), session_id
                )

                # 可视化发送过程
                elapsed = (time.time() - first_char_send_time) * 1000
                print(
                    f"  📤 [{elapsed:6.0f}ms] 发送: '{char}' ({i+1}/{len(text)})")

                if i < len(text) - 1:
                    await asyncio.sleep(char_interval)

            await finish_session(websocket, session_id)
            print(
                f"  ✋ [{(time.time() - first_char_send_time) * 1000:6.0f}ms] 发送完成")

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
                    print(f"\n  🎵 [{latency:6.1f}ms] 收到第一包音频! ⭐")
                    if enable_playback:
                        print(f"  🔊 开始实时播放...")
                    print()

                audio_chunks_received += 1
                elapsed = (time.time() - first_char_send_time) * 1000

                # 实时播放
                if player:
                    player.feed(msg.payload)
                    if audio_chunks_received == 1:
                        play_latency = (player.first_play_time -
                                        first_char_send_time) * 1000
                        # 🔥 真正的端到端延迟（从demo开始到首包播放）
                        end_to_end_latency = (
                            player.first_play_time - demo_start_time) * 1000
                        print(
                            f"  🔊 [{play_latency:6.1f}ms] 首包开始播放! (从发送首字符计时)")
                        print(
                            f"  🔥 [{end_to_end_latency:6.1f}ms] 端到端延迟! (从demo开始计时) ⭐⭐")
                        print()

                print(
                    f"  📦 [{elapsed:6.0f}ms] 收到音频包 #{audio_chunks_received} ({len(msg.payload)} bytes)")

            audio_data.extend(msg.payload)

        await send_task

        # 关闭播放器
        if player:
            player.close()

        # 保存文件
        os.makedirs("tts_output", exist_ok=True)
        timestamp = int(time.time() * 1000)
        output_file = f"tts_output/demo_{timestamp}.mp3"
        with open(output_file, "wb") as f:
            f.write(audio_data)

        latency = (first_audio_recv_time - first_char_send_time) * 1000
        total_time = (time.time() - first_char_send_time) * 1000

        return {
            "file": output_file,
            "first_latency": latency,
            "total_time": total_time,
            "audio_size": len(audio_data),
            "chunks": audio_chunks_received,
        }
    finally:
        await finish_connection(websocket)
        await wait_for_event(
            websocket, MsgType.FullServerResponse, EventType.ConnectionFinished
        )
        await websocket.close()


async def streaming_demo(text: str, char_interval: float = 0.005, enable_playback: bool = True):
    """
    流式TTS演示 - 建立连接并执行单次合成

    Args:
        text: 要合成的文本
        char_interval: 字符发送间隔（秒）
        enable_playback: 是否启用实时播放
    """
    # 🔥 Demo开始时间（包括连接建立）
    global demo_start_time
    demo_start_time = time.time()

    # 建立WebSocket连接
    endpoint = "wss://openspeech.bytedance.com/api/v3/tts/bidirection"
    headers = {
        "X-Api-App-Key": APPID,
        "X-Api-Access-Key": ACCESS_TOKEN,
        "X-Api-Resource-Id": "volc.megatts.default",
        "X-Api-Connect-Id": str(uuid.uuid4()),
    }
    ssl_context = ssl.create_default_context()
    ssl_context.check_hostname = False
    ssl_context.verify_mode = ssl.CERT_NONE

    websocket = await websockets.connect(
        endpoint,
        additional_headers=headers,
        max_size=10 * 1024 * 1024,
        ssl=ssl_context,
    )

    try:
        # 建立连接
        await start_connection(websocket)
        await wait_for_event(
            websocket, MsgType.FullServerResponse, EventType.ConnectionStarted
        )

        # 执行单次会话
        result = await streaming_demo_single_session(
            websocket, text, char_interval, enable_playback, is_first_call=True
        )
        return result

    finally:
        try:
            await finish_connection(websocket)
            await wait_for_event(
                websocket, MsgType.FullServerResponse, EventType.ConnectionFinished
            )
        except Exception:
            pass  # 连接可能已经被服务器关闭

        try:
            await websocket.close()
        except Exception:
            pass


async def main():
    print("\n" + "=" * 70)
    print("🎤 流式TTS演示 - 实时播放体验")
    print("=" * 70)
    print()
    print("💡 提示: 这次会边收到音频边播放，你可以实时听到语音！")
    print()

    demos = [
        ("你要清楚呀，现在已经逾期有利息和违约金产生了呢。要是继续拖着不处理，那压力可就不是现在能比的啦。你现在已经违约拖欠了每天的利息违约金不谈，要是风险升级，我们可能要求你一次性全额结清，到了那个地步你压力会更大，你还是想想办法吧", 0.005),  # 测试长文本
    ]

    results = []

    for i, (text, interval) in enumerate(demos, 1):
        print(f"【演示 {i}/{len(demos)}】文本: '{text}'")
        print(f"  字符数: {len(text)}")
        print(f"  发送间隔: {interval}秒/字符")
        print()
        print("  时间轴:")
        print()

        try:
            result = await streaming_demo(text, char_interval=interval, enable_playback=True)
            results.append(result)

            print()
            print(f"  ✅ 完成!")
            print(f"     首包延迟: {result['first_latency']:.1f}ms ⭐")
            print(f"     总耗时: {result['total_time']:.1f}ms")
            print(f"     音频大小: {result['audio_size'] / 1024:.1f} KB")
            print(f"     音频包数: {result['chunks']}")
            print(f"     文件: {result['file']}")

        except Exception as e:
            print(f"  ❌ 失败: {e}")
            import traceback
            traceback.print_exc()

        print()
        print("-" * 70)
        print()

    # 总结
    print("📊 演示总结")
    print("=" * 70)
    print()

    if results:
        latencies = [r['first_latency'] for r in results]
        print(f"首包延迟统计:")
        print(f"  平均: {sum(latencies) / len(latencies):.1f}ms")
        print(f"  最小: {min(latencies):.1f}ms")
        print(f"  最大: {max(latencies):.1f}ms")
        print()

    print("💡 关键观察:")
    print("  1. 📤 发送阶段: 可以看到字符逐个发送的时间戳")
    print("  2. 🎵 接收阶段: 可以看到音频包实时返回的时间戳")
    print("  3. ⭐ 首包延迟: 从第一个字符发送到第一包音频的时间")
    print("  4. 📦 流式特性: 发送和接收同时进行，充分利用双向通道")
    print()
    print("=" * 70)


if __name__ == "__main__":
    asyncio.run(main())
