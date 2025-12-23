#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
流式TTS演示 - 连接复用版本
演示保持WebSocket连接，连续合成多段文本，观察延迟差异
"""

import subprocess
import websockets
import uuid
import time
import ssl
import json
import copy
import asyncio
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
import sys
import os

# 添加 protocols 模块路径
sys.path.insert(0, os.path.join(os.path.dirname(
    __file__), 'volcengine_bidirection_demo (1)'))


# 火山引擎配置
APPID = "5016422345"
ACCESS_TOKEN = "5bn0pKbGbFACgimTnDCKUgNwNd51bZPJ"
SPEAKER_ID = "S_kZXOHRXI1"


class StreamingAudioPlayer:
    """实时音频播放器 - 使用 mpg123 真正的流式播放"""

    def __init__(self):
        self.first_chunk_played = False
        self.first_play_time = None
        self.chunks_played = 0
        self.play_process = None

    def start(self):
        """启动播放器"""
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
                pass

    def close(self):
        """关闭播放器"""
        if self.play_process and self.play_process.stdin:
            try:
                self.play_process.stdin.close()
            except:
                pass
        if self.play_process:
            self.play_process.wait()


async def synthesize_text(websocket, text: str, char_interval: float = 0.005,
                          enable_playback: bool = True, call_index: int = 1):
    """
    在已建立的WebSocket连接上合成一段文本

    Args:
        websocket: 已建立的WebSocket连接
        text: 要合成的文本
        char_interval: 字符发送间隔（秒）
        enable_playback: 是否启用实时播放
        call_index: 第几次调用（用于显示）
    """

    # 🔥 会话开始时间
    session_start_time = time.time()

    print(f"\n  {'='*60}")
    print(f"  第 {call_index} 次合成 - 文本: '{text}'")
    print(f"  {'='*60}\n")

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

    # 开始会话
    start_session_request = copy.deepcopy(base_request)
    start_session_request["event"] = EventType.StartSession
    session_id = str(uuid.uuid4())
    await start_session(
        websocket, json.dumps(start_session_request).encode(), session_id
    )
    await wait_for_event(
        websocket, MsgType.FullServerResponse, EventType.SessionStarted
    )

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
                websocket, json.dumps(synthesis_request).encode(), session_id
            )

            # 可视化发送过程（每10个字符打印一次，避免刷屏）
            if i == 0 or (i + 1) % 10 == 0 or i == len(text) - 1:
                elapsed = (time.time() - first_char_send_time) * 1000
                print(f"  📤 已发送 {i+1}/{len(text)} 字符 [{elapsed:6.0f}ms]")

            if i < len(text) - 1:
                await asyncio.sleep(char_interval)

        await finish_session(websocket, session_id)
        elapsed = (time.time() - first_char_send_time) * 1000
        print(f"  ✋ 发送完成，共 {len(text)} 字符 [{elapsed:6.0f}ms]\n")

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
                tts_latency = (first_audio_recv_time -
                               first_char_send_time) * 1000
                session_latency = (first_audio_recv_time -
                                   session_start_time) * 1000
                print(f"  🎵 TTS首包延迟: {tts_latency:6.1f}ms (从发送首字符计时)")
                print(f"  🔥 会话首包延迟: {session_latency:6.1f}ms (从会话开始计时) ⭐")

            audio_chunks_received += 1

            # 实时播放
            if player:
                player.feed(msg.payload)
                if audio_chunks_received == 1:
                    play_latency = (player.first_play_time -
                                    first_char_send_time) * 1000
                    session_play_latency = (
                        player.first_play_time - session_start_time) * 1000
                    print(
                        f"  🔊 首包播放延迟: {session_play_latency:6.1f}ms (从会话开始计时) ⭐⭐\n")

            audio_data.extend(msg.payload)

    await send_task

    # 关闭播放器
    if player:
        player.close()

    # 保存文件
    os.makedirs("tts_output", exist_ok=True)
    timestamp = int(time.time() * 1000)
    output_file = f"tts_output/reuse_{call_index}_{timestamp}.mp3"
    with open(output_file, "wb") as f:
        f.write(audio_data)

    total_time = (time.time() - session_start_time) * 1000
    session_latency = (first_audio_recv_time - session_start_time) * 1000

    print(f"  ✅ 完成!")
    print(f"     会话总耗时: {total_time:.1f}ms")
    print(f"     会话首包延迟: {session_latency:.1f}ms ⭐")
    print(f"     音频大小: {len(audio_data) / 1024:.1f} KB")
    print(f"     文件: {output_file}")

    return {
        "session_latency": session_latency,
        "total_time": total_time,
        "audio_size": len(audio_data),
        "chunks": audio_chunks_received,
    }


async def main():
    print("\n" + "=" * 70)
    print("🎤 流式TTS演示 - 连接复用测试")
    print("=" * 70)
    print()
    print("💡 目标: 观察连接复用对延迟的影响")
    print("   - 第1次: 需要建立WebSocket连接 (预计 ~1100ms)")
    print("   - 第2次: 复用连接 (预计 ~550ms)")
    print("   - 第3次: 复用连接 (预计 ~550ms)")
    print()

    # 测试文本
    texts = [
        "喂您好,请问是雷雨嘛?",
        "您在众安贷已逾期300元，持续拖欠不仅产生利息，还会影响您的信用。为避免情况恶化，请您务必在两小时内处理下，好吧	",
        "你要清楚呀，现在已经逾期有利息和违约金产生了呢。要是继续拖着不处理，那压力可就不是现在能比的啦。你现在已经违约拖欠了每天的利息违约金不谈，要是风险升级，我们可能要求你一次性全额结清，到了那个地步你压力会更大，你还是想想办法吧",
    ]

    # 建立WebSocket连接
    print("🔌 正在建立WebSocket连接...")
    connection_start = time.time()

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
        ssl=ssl_context
    )

    await start_connection(websocket)
    await wait_for_event(
        websocket, MsgType.FullServerResponse, EventType.ConnectionStarted
    )

    connection_time = (time.time() - connection_start) * 1000
    print(f"✅ WebSocket连接已建立! 耗时: {connection_time:.1f}ms\n")

    results = []

    try:
        # 连续合成3段文本
        for i, text in enumerate(texts, 1):
            result = await synthesize_text(
                websocket, text, char_interval=0.005,
                enable_playback=True, call_index=i
            )
            results.append(result)

            # 短暂等待，避免太快
            if i < len(texts):
                await asyncio.sleep(0.5)

    finally:
        # 关闭连接
        print("\n🔌 正在关闭WebSocket连接...")
        await finish_connection(websocket)
        await wait_for_event(
            websocket, MsgType.FullServerResponse, EventType.ConnectionFinished
        )
        await websocket.close()
        print("✅ 连接已关闭\n")

    # 总结
    print("=" * 70)
    print("📊 性能对比总结")
    print("=" * 70)
    print()
    print(f"WebSocket连接建立耗时: {connection_time:.1f}ms")
    print()

    for i, result in enumerate(results, 1):
        print(f"第 {i} 次合成:")
        print(f"  会话首包延迟: {result['session_latency']:6.1f}ms")
        print(f"  会话总耗时:   {result['total_time']:6.1f}ms")
        print()

    if len(results) >= 2:
        improvement = results[0]['session_latency'] - \
            results[1]['session_latency']
        improvement_pct = (improvement / results[0]['session_latency']) * 100
        print(f"💡 连接复用效果:")
        print(
            f"   第1次 vs 第2次: 延迟降低 {improvement:.1f}ms ({improvement_pct:.1f}%)")
        print()

    print("=" * 70)


if __name__ == "__main__":
    asyncio.run(main())
