#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
使用双向流式WebSocket进行TTS合成
整合了train_new_voice.py中的配置信息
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
import argparse
import sys
import os

# 添加protocols模块路径
sys.path.insert(0, os.path.join(os.path.dirname(
    __file__), 'volcengine_bidirection_demo (1)'))


logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


# 从train_new_voice.py中获取的配置
APPID = "5016422345"
ACCESS_TOKEN = "5bn0pKbGbFACgimTnDCKUgNwNd51bZPJ"
SPEAKER_ID = "S_kZXOHRXI1"  # 真人广式配音音色Speaker ID


def get_resource_id(voice: str) -> str:
    """根据音色ID获取资源ID"""
    if voice.startswith("S_"):
        # 复刻音色使用这个资源ID
        # 尝试使用volc.megatts.default
        return "volc.megatts.default"
    # 精品音色使用这个资源ID
    return "seed-tts-1.0"


async def synthesize_tts(text: str, voice_type: str, encoding: str = "mp3", output_dir: str = "tts_output"):
    """
    使用双向流式WebSocket进行TTS合成

    Args:
        text: 要合成的文本
        voice_type: 音色ID
        encoding: 音频格式 (mp3/wav/ogg_opus)
        output_dir: 输出目录
    """

    # 创建输出目录
    if not os.path.exists(output_dir):
        os.makedirs(output_dir)
        logger.info(f"📁 创建输出目录: {output_dir}")

    # WebSocket端点
    endpoint = "wss://openspeech.bytedance.com/api/v3/tts/bidirection"

    # 设置请求头
    headers = {
        "X-Api-App-Key": APPID,
        "X-Api-Access-Key": ACCESS_TOKEN,
        "X-Api-Resource-Id": get_resource_id(voice_type),
        "X-Api-Connect-Id": str(uuid.uuid4()),
    }

    logger.info(f"🔗 连接到 {endpoint}")
    logger.info(f"🎤 音色: {voice_type}")
    logger.info(f"📝 文本: {text}")
    logger.info(f"🔊 格式: {encoding}")
    logger.info(f"🔑 Resource ID: {headers['X-Api-Resource-Id']}")

    # 创建SSL上下文，禁用证书验证（仅用于测试）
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
    logger.info(
        f"✅ 已连接到WebSocket服务器, Logid: {websocket.response.headers.get('x-tt-logid', 'N/A')}",
    )

    try:
        # 开始连接
        await start_connection(websocket)
        await wait_for_event(
            websocket, MsgType.FullServerResponse, EventType.ConnectionStarted
        )
        logger.info("🔗 连接已建立")

        # 按句子分割文本
        sentences = text.split("。")
        audio_received = False
        all_audio_files = []

        for i, sentence in enumerate(sentences):
            if not sentence.strip():
                continue

            logger.info(
                f"🎯 处理句子 {i+1}/{len([s for s in sentences if s.strip()])}: {sentence}")

            # 每个session可以有不同的参数
            base_request = {
                "user": {
                    "uid": str(uuid.uuid4()),
                },
                "namespace": "BidirectionalTTS",
                "req_params": {
                    "speaker": voice_type,
                    "audio_params": {
                        "format": encoding,
                        "sample_rate": 24000,
                        "enable_timestamp": True,
                    },
                    "additions": json.dumps(
                        {
                            "disable_markdown_filter": False,
                        }
                    ),
                },
            }

            # 开始会话
            start_session_request = copy.deepcopy(base_request)
            start_session_request["event"] = EventType.StartSession
            session_id = str(uuid.uuid4())
            await start_session(
                websocket, json.dumps(
                    start_session_request).encode(), session_id
            )
            await wait_for_event(
                websocket, MsgType.FullServerResponse, EventType.SessionStarted
            )
            logger.info(f"📡 会话已开始: {session_id}")

            # 逐字发送
            async def send_chars():
                for char in sentence:
                    synthesis_request = copy.deepcopy(base_request)
                    synthesis_request["event"] = EventType.TaskRequest
                    synthesis_request["req_params"]["text"] = char
                    await task_request(
                        websocket, json.dumps(
                            synthesis_request).encode(), session_id
                    )
                    await asyncio.sleep(0.005)  # 5ms延迟

                await finish_session(websocket, session_id)

            # 在后台开始发送字符
            send_task = asyncio.create_task(send_chars())

            # 接收音频数据
            audio_data = bytearray()
            while True:
                msg = await receive_message(websocket)

                if msg.type == MsgType.FullServerResponse:
                    if msg.event == EventType.SessionFinished:
                        logger.info(f"✅ 会话已完成")
                        break
                elif msg.type == MsgType.AudioOnlyServer:
                    if not audio_received and len(audio_data) > 0:
                        audio_received = True
                    audio_data.extend(msg.payload)
                else:
                    raise RuntimeError(f"TTS转换失败: {msg}")

            # 等待发送完成
            await send_task

            # 保存音频文件
            if audio_data:
                filename = os.path.join(
                    output_dir, f"{voice_type}_session_{i}.{encoding}")
                with open(filename, "wb") as f:
                    f.write(audio_data)
                logger.info(f"💾 音频已保存: {filename} ({len(audio_data)} bytes)")
                all_audio_files.append(filename)

        if not audio_received:
            raise RuntimeError("❌ 未接收到音频数据")

        logger.info(f"🎉 所有音频合成完成! 共生成 {len(all_audio_files)} 个文件")
        return all_audio_files

    finally:
        # 结束连接
        await finish_connection(websocket)
        msg = await wait_for_event(
            websocket, MsgType.FullServerResponse, EventType.ConnectionFinished
        )
        await websocket.close()
        logger.info("🔌 连接已关闭")


async def main():
    parser = argparse.ArgumentParser(description="双向流式TTS合成")
    parser.add_argument(
        "--text", default="难道...外面也一样？...不可能...", help="要合成的文本")
    parser.add_argument("--voice_type", default=SPEAKER_ID,
                        help=f"音色ID (默认: {SPEAKER_ID})")
    parser.add_argument("--encoding", default="mp3",
                        choices=["mp3", "wav", "ogg_opus"], help="音频格式")
    parser.add_argument("--output_dir", default="tts_output", help="输出目录")

    args = parser.parse_args()

    print("=" * 60)
    print("🎤 双向流式TTS合成")
    print("=" * 60)
    print(f"AppID: {APPID}")
    print(f"音色ID: {args.voice_type}")
    print(f"文本: {args.text}")
    print(f"格式: {args.encoding}")
    print(f"输出目录: {args.output_dir}")
    print("=" * 60)

    try:
        audio_files = await synthesize_tts(
            text=args.text,
            voice_type=args.voice_type,
            encoding=args.encoding,
            output_dir=args.output_dir
        )

        print("\n✅ 合成成功!")
        print(f"📁 生成的文件:")
        for f in audio_files:
            print(f"  - {f}")

    except Exception as e:
        logger.error(f"❌ 发生错误: {e}", exc_info=True)
        sys.exit(1)


if __name__ == "__main__":
    asyncio.run(main())
