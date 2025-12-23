#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
简化版TTS合成脚本
直接运行即可合成语音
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
import json
import copy
import asyncio
import sys
import os
import time

# 添加protocols模块路径
sys.path.insert(0, os.path.join(os.path.dirname(
    __file__), 'volcengine_bidirection_demo (1)'))

logging.basicConfig(level=logging.INFO, format='%(message)s')
logger = logging.getLogger(__name__)

# 配置信息
APPID = "5016422345"
ACCESS_TOKEN = "5bn0pKbGbFACgimTnDCKUgNwNd51bZPJ"
SPEAKER_ID = "S_kZXOHRXI1"  # 你的复刻音色ID


async def synthesize_streaming(text: str, output_file: str = None, encoding: str = "mp3",
                               char_interval: float = 0.1, show_latency: bool = True):
    """
    流式文字调用 - 逐字发送文本，实时接收音频

    Args:
        text: 要合成的文本
        output_file: 输出文件路径
        encoding: 音频格式
        char_interval: 字符发送间隔（秒）
        show_latency: 是否显示首包延迟

    Returns:
        (生成的音频文件路径, 首包延迟时间)
    """

    if output_file is None:
        os.makedirs("tts_output", exist_ok=True)
        timestamp = asyncio.get_event_loop().time()
        output_file = f"tts_output/streaming_{int(timestamp)}.{encoding}"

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

    try:
        # 开始连接
        await start_connection(websocket)
        await wait_for_event(
            websocket, MsgType.FullServerResponse, EventType.ConnectionStarted
        )

        base_request = {
            "user": {"uid": str(uuid.uuid4())},
            "namespace": "BidirectionalTTS",
            "req_params": {
                "speaker": SPEAKER_ID,
                "audio_params": {
                    "format": encoding,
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

        # 记录发送第一个字符的时间
        first_char_send_time = None
        first_audio_recv_time = None

        # 流式发送文本 - 逐字发送
        async def send_chars_streaming():
            nonlocal first_char_send_time
            for i, char in enumerate(text):
                if i == 0:
                    first_char_send_time = time.time()
                    print(
                        f"   📤 发送第一个字符: '{char}' (时间: {first_char_send_time:.3f})")

                synthesis_request = copy.deepcopy(base_request)
                synthesis_request["event"] = EventType.TaskRequest
                synthesis_request["req_params"]["text"] = char
                await task_request(
                    websocket, json.dumps(
                        synthesis_request).encode(), session_id
                )

                if i < len(text) - 1:
                    await asyncio.sleep(char_interval)
                    print(f"   📤 发送字符 {i+1}/{len(text)}: '{char}'")

            await finish_session(websocket, session_id)
            print(f"   ✋ 已发送全部 {len(text)} 个字符")

        # 开始发送
        send_task = asyncio.create_task(send_chars_streaming())

        # 接收音频数据
        audio_data = bytearray()
        audio_chunks = []

        while True:
            msg = await receive_message(websocket)
            if msg.type == MsgType.FullServerResponse:
                if msg.event == EventType.SessionFinished:
                    break
            elif msg.type == MsgType.AudioOnlyServer:
                if first_audio_recv_time is None:
                    first_audio_recv_time = time.time()
                    if show_latency and first_char_send_time:
                        latency = (first_audio_recv_time -
                                   first_char_send_time) * 1000
                        print(f"   🎵 收到第一包音频! 延迟: {latency:.1f}ms")

                audio_data.extend(msg.payload)
                audio_chunks.append(len(msg.payload))

        await send_task

        # 保存音频文件
        if audio_data:
            with open(output_file, "wb") as f:
                f.write(audio_data)

            latency = (first_audio_recv_time - first_char_send_time) * \
                1000 if (first_audio_recv_time and first_char_send_time) else 0
            return output_file, latency
        else:
            raise RuntimeError("未接收到音频数据")

    finally:
        await finish_connection(websocket)
        await wait_for_event(
            websocket, MsgType.FullServerResponse, EventType.ConnectionFinished
        )
        await websocket.close()


async def synthesize(text: str, output_file: str = None, encoding: str = "mp3"):
    """
    合成语音

    Args:
        text: 要合成的文本
        output_file: 输出文件路径（可选，默认自动生成）
        encoding: 音频格式 (mp3/wav/ogg_opus)

    Returns:
        生成的音频文件路径
    """

    # 自动生成输出文件名
    if output_file is None:
        os.makedirs("tts_output", exist_ok=True)
        timestamp = asyncio.get_event_loop().time()
        output_file = f"tts_output/output_{int(timestamp)}.{encoding}"

    endpoint = "wss://openspeech.bytedance.com/api/v3/tts/bidirection"

    headers = {
        "X-Api-App-Key": APPID,
        "X-Api-Access-Key": ACCESS_TOKEN,
        "X-Api-Resource-Id": "volc.megatts.default",
        "X-Api-Connect-Id": str(uuid.uuid4()),
    }

    # 创建SSL上下文
    ssl_context = ssl.create_default_context()
    ssl_context.check_hostname = False
    ssl_context.verify_mode = ssl.CERT_NONE

    # 连接WebSocket
    websocket = await websockets.connect(
        endpoint,
        additional_headers=headers,
        max_size=10 * 1024 * 1024,
        ssl=ssl_context
    )

    try:
        # 开始连接
        await start_connection(websocket)
        await wait_for_event(
            websocket, MsgType.FullServerResponse, EventType.ConnectionStarted
        )

        # 构建请求
        base_request = {
            "user": {"uid": str(uuid.uuid4())},
            "namespace": "BidirectionalTTS",
            "req_params": {
                "speaker": SPEAKER_ID,
                "audio_params": {
                    "format": encoding,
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

        # 发送文本
        async def send_text():
            synthesis_request = copy.deepcopy(base_request)
            synthesis_request["event"] = EventType.TaskRequest
            synthesis_request["req_params"]["text"] = text
            await task_request(
                websocket, json.dumps(synthesis_request).encode(), session_id
            )
            await finish_session(websocket, session_id)

        # 开始发送
        send_task = asyncio.create_task(send_text())

        # 接收音频数据
        audio_data = bytearray()
        while True:
            msg = await receive_message(websocket)
            if msg.type == MsgType.FullServerResponse:
                if msg.event == EventType.SessionFinished:
                    break
            elif msg.type == MsgType.AudioOnlyServer:
                audio_data.extend(msg.payload)

        await send_task

        # 保存音频文件
        if audio_data:
            with open(output_file, "wb") as f:
                f.write(audio_data)
            return output_file
        else:
            raise RuntimeError("未接收到音频数据")

    finally:
        # 结束连接
        await finish_connection(websocket)
        await wait_for_event(
            websocket, MsgType.FullServerResponse, EventType.ConnectionFinished
        )
        await websocket.close()


async def main():
    """主函数"""

    print("=" * 70)
    print("🎤 TTS双向流式测试 - 流式文字调用 & 首包延迟测试")
    print("=" * 70)
    print(f"音色ID: {SPEAKER_ID}")
    print("=" * 70)
    print()

    # 测试1: 流式文字调用 - 演示边发边收的效果
    print("【测试1】流式文字调用 - 逐字发送，实时接收音频")
    print("-" * 70)

    test_texts = [
        "你好世界",
        "这是一个流式测试",
    ]

    latencies = []

    for i, text in enumerate(test_texts, 1):
        try:
            print(f"\n[{i}/{len(test_texts)}] 文本: '{text}'")
            print(f"   字符数: {len(text)}")
            print(f"   发送间隔: 0.1秒/字符")
            print()

            output_file, latency = await synthesize_streaming(
                text=text,
                encoding="mp3",
                char_interval=0.1,  # 每个字符间隔0.1秒
                show_latency=True
            )

            file_size = os.path.getsize(output_file) / 1024
            print(f"   ✅ 成功!")
            print(f"   📁 文件: {output_file}")
            print(f"   📏 大小: {file_size:.1f} KB")
            print(f"   ⏱️  首包延迟: {latency:.1f}ms")

            latencies.append(latency)

        except Exception as e:
            logger.error(f"   ❌ 失败: {e}")

        print()

    # 测试2: 对比 - 一次性发送全文本 vs 流式发送
    print("\n【测试2】对比测试 - 一次性发送 vs 流式发送")
    print("-" * 70)

    compare_text = "今天天气真不错"

    # 一次性发送
    print(f"\n方式A: 一次性发送全文本 '{compare_text}'")
    print("   (发送整个文本后再接收音频)")
    try:
        start_time = time.time()
        output_file_a = await synthesize(compare_text)
        total_time_a = (time.time() - start_time) * 1000

        file_size_a = os.path.getsize(output_file_a) / 1024
        print(f"   ✅ 成功!")
        print(f"   📁 文件: {output_file_a}")
        print(f"   📏 大小: {file_size_a:.1f} KB")
        print(f"   ⏱️  总耗时: {total_time_a:.1f}ms")
    except Exception as e:
        logger.error(f"   ❌ 失败: {e}")

    # 流式发送
    print(f"\n方式B: 流式发送文本 '{compare_text}'")
    print("   (边发送边接收音频)")
    try:
        start_time = time.time()
        output_file_b, latency_b = await synthesize_streaming(
            compare_text,
            char_interval=0.05,  # 更快的发送速度
            show_latency=True
        )
        total_time_b = (time.time() - start_time) * 1000

        file_size_b = os.path.getsize(output_file_b) / 1024
        print(f"   ✅ 成功!")
        print(f"   📁 文件: {output_file_b}")
        print(f"   📏 大小: {file_size_b:.1f} KB")
        print(f"   ⏱️  首包延迟: {latency_b:.1f}ms")
        print(f"   ⏱️  总耗时: {total_time_b:.1f}ms")
    except Exception as e:
        logger.error(f"   ❌ 失败: {e}")

    # 总结
    print("\n" + "=" * 70)
    print("📊 测试总结")
    print("=" * 70)
    if latencies:
        avg_latency = sum(latencies) / len(latencies)
        min_latency = min(latencies)
        max_latency = max(latencies)
        print(f"首包延迟统计:")
        print(f"  - 平均: {avg_latency:.1f}ms")
        print(f"  - 最小: {min_latency:.1f}ms")
        print(f"  - 最大: {max_latency:.1f}ms")
    print()
    print("💡 关键观察:")
    print("  1. 流式文字调用: 可以看到字符逐个发送，音频实时返回")
    print("  2. 首包延迟: 从发送第一个字符到收到第一包音频的时间")
    print("  3. 双向流式优势: 边发边收，降低总体延迟")
    print("=" * 70)


if __name__ == "__main__":
    asyncio.run(main())
