#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
火山引擎 ASR 实时测试脚本
"""

import asyncio
import websockets
import json
import uuid
import time
import ssl
import sys
import os
import gzip
import sounddevice as sd

# 添加 protocols 模块路径
sys.path.insert(0, os.path.join(os.path.dirname(__file__), 'volcengine_bidirection_demo (1)'))

from protocols.protocols import (
    MsgType, EventType, Message, MsgTypeFlagBits,
    receive_message
)

# ASR 配置
ASR_CONFIG = {
    "app_key": "8553949156",
    "access_key": "JtW8i-jT1AeU66f6h2CXPnWhMTqgqf3m",
    "endpoint": "wss://openspeech.bytedance.com/api/v3/sauc/bigmodel",
    "sample_rate": 16000,
    "channels": 1
}

async def test_asr():
    print("🚀 开始测试火山引擎 ASR 服务")
    print("=" * 60)
    
    # 鉴权头
    headers = {
        "X-Api-Resource-Id": "volc.bigasr.sauc.duration",
        "X-Api-Request-Id": str(uuid.uuid4()),
        "X-Api-Access-Key": ASR_CONFIG['access_key'],
        "X-Api-App-Key": ASR_CONFIG['app_key']
    }
    
    ssl_context = ssl.create_default_context()
    ssl_context.check_hostname = False
    ssl_context.verify_mode = ssl.CERT_NONE
    
    seq = 1
    
    try:
        print(f"🔌 连接到 {ASR_CONFIG['endpoint']}...")
        async with websockets.connect(
            ASR_CONFIG['endpoint'], 
            additional_headers=headers, 
            max_size=10*1024*1024, 
            ssl=ssl_context
        ) as ws:
            print("✅ WebSocket 连接成功！")
            
            # 1. 发送初始化请求
            print("\n📤 发送初始化请求...")
            req_params = {
                "user": {
                    "uid": "test_user"
                },
                "audio": {
                    "format": "pcm",
                    "codec": "raw",
                    "rate": ASR_CONFIG['sample_rate'],
                    "bits": 16,
                    "channel": ASR_CONFIG['channels']
                },
                "request": {
                    "model_name": "bigmodel",
                    "enable_itn": True,
                    "enable_punc": True,
                    "show_utterances": True,
                    "enable_nonstream": False
                }
            }
            
            payload_bytes = json.dumps(req_params).encode('utf-8')
            compressed_payload = gzip.compress(payload_bytes)
            
            msg = Message(type=MsgType.FullClientRequest, flag=MsgTypeFlagBits.PositiveSeq)
            msg.compression = 0b0001  # Gzip
            msg.sequence = seq
            msg.payload = compressed_payload
            
            await ws.send(msg.marshal())
            print(f"  ✅ 已发送初始化请求 (seq={seq})")
            seq += 1
            
            # 2. 接收初始化响应
            print("\n📥 等待服务器响应...")
            resp_msg = await receive_message(ws)
            if resp_msg.type == MsgType.FullServerResponse:
                if resp_msg.compression == 0b0001:
                    payload = gzip.decompress(resp_msg.payload)
                else:
                    payload = resp_msg.payload
                resp_data = json.loads(payload)
                print(f"  ✅ 初始化成功！响应: {json.dumps(resp_data, ensure_ascii=False, indent=2)}")
            else:
                print(f"  ❌ 意外的消息类型: {resp_msg.type}")
                return
            
            # 3. 启动录音
            print("\n🎤 开始录音... (请说话，按 Ctrl+C 停止)")
            
            loop = asyncio.get_running_loop()
            audio_queue = asyncio.Queue()
            running = True
            
            def callback(indata, frames, time, status):
                if status:
                    print(f"  ⚠️ 音频状态: {status}", file=sys.stderr)
                loop.call_soon_threadsafe(audio_queue.put_nowait, bytes(indata))
            
            stream = sd.RawInputStream(
                samplerate=ASR_CONFIG['sample_rate'], 
                blocksize=3200, 
                device=None, 
                dtype='int16', 
                channels=ASR_CONFIG['channels'], 
                callback=callback
            )
            
            with stream:
                async def sender():
                    nonlocal seq
                    while running:
                        try:
                            data = await asyncio.wait_for(audio_queue.get(), timeout=0.1)
                            
                            # 封装音频数据
                            compressed_audio = gzip.compress(data)
                            msg = Message(type=MsgType.AudioOnlyClient, flag=MsgTypeFlagBits.PositiveSeq)
                            msg.compression = 0b0001
                            msg.sequence = seq
                            msg.payload = compressed_audio
                            
                            await ws.send(msg.marshal())
                            # print(f"  📤 发送音频 (seq={seq}, size={len(data)} bytes)")
                            seq += 1
                        except asyncio.TimeoutError:
                            continue
                
                async def receiver():
                    while running:
                        try:
                            msg = await receive_message(ws)
                            if msg.type == MsgType.FullServerResponse:
                                # 解压缩
                                if msg.compression == 0b0001:
                                    payload = gzip.decompress(msg.payload)
                                else:
                                    payload = msg.payload
                                
                                resp = json.loads(payload)
                                
                                # 显示识别结果
                                if 'result' in resp:
                                    for res in resp['result']:
                                        text = res.get('text', '')
                                        is_final = res.get('is_final', False)
                                        if text:
                                            status_icon = "✅" if is_final else "💬"
                                            status_text = "最终" if is_final else "临时"
                                            print(f"{status_icon} [{status_text}] {text}")
                                
                                # 显示完整响应（调试用）
                                # print(f"📥 ASR 响应: {json.dumps(resp, ensure_ascii=False, indent=2)}")
                                
                        except Exception as e:
                            print(f"❌ 接收错误: {e}")
                            break
                
                try:
                    await asyncio.gather(sender(), receiver())
                except KeyboardInterrupt:
                    print("\n\n👋 用户中断，正在退出...")
                    running = False
                    
    except Exception as e:
        print(f"\n❌ 测试失败: {e}")
        import traceback
        traceback.print_exc()

if __name__ == "__main__":
    try:
        asyncio.run(test_asr())
    except KeyboardInterrupt:
        print("\n👋 退出")
