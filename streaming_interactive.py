#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
交互式流式TTS - 保持WebSocket连接，支持连续输入
"""

import asyncio
import websockets
import json
import uuid
import time
import ssl
import sys
import os
import copy
import subprocess
import tempfile

# 添加 protocols 模块路径
sys.path.insert(0, os.path.join(os.path.dirname(__file__), 'volcengine_bidirection_demo (1)'))

from protocols.protocols import (
    MsgType, EventType,
    start_connection, finish_connection,
    start_session, finish_session,
    task_request,
    receive_message, wait_for_event
)

# 配置
APPID = "5016422345"
ACCESS_TOKEN = "5bn0pKbGbFACgimTnDCKUgNwNd51bZPJ"
SPEAKER_ID = "S_kZXOHRXI1"

# 全局变量：用于计算端到端延迟
session_start_time = None


class StreamingAudioPlayer:
    """使用 mpg123 实现流式音频播放"""
    
    def __init__(self):
        self.play_process = None
        self.first_chunk_played = False
        self.first_play_time = None
        
    def start(self):
        """启动播放器"""
        try:
            self.play_process = subprocess.Popen(
                ['mpg123', '-q', '-'],
                stdin=subprocess.PIPE,
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL
            )
        except Exception as e:
            print(f"❌ 启动播放器失败: {e}")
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
            except:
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
        self.first_chunk_played = False
        self.first_play_time = None


async def synthesize_text(websocket, text: str, char_interval: float = 0.005):
    """
    合成单段文本（复用已建立的WebSocket连接）
    
    Args:
        websocket: 已建立的WebSocket连接
        text: 要合成的文本
        char_interval: 字符发送间隔（秒）
    """
    global session_start_time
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
    
    # 开始会话
    start_session_request = copy.deepcopy(base_request)
    start_session_request["event"] = EventType.StartSession
    session_id = str(uuid.uuid4())
    await start_session(websocket, json.dumps(start_session_request).encode(), session_id)
    await wait_for_event(websocket, MsgType.FullServerResponse, EventType.SessionStarted)
    
    try:
        # 时间戳
        first_char_send_time = None
        first_audio_recv_time = None
        audio_chunks_received = 0
        
        # 启动播放器
        player = StreamingAudioPlayer()
        player.start()
        
        # 发送任务
        async def send_chars():
            nonlocal first_char_send_time
            for i, char in enumerate(text):
                if i == 0:
                    first_char_send_time = time.time()
                
                synthesis_request = copy.deepcopy(base_request)
                synthesis_request["event"] = EventType.TaskRequest
                synthesis_request["req_params"]["text"] = char
                await task_request(websocket, json.dumps(synthesis_request).encode(), session_id)
                
                if i < len(text) - 1:
                    await asyncio.sleep(char_interval)
            
            await finish_session(websocket, session_id)
        
        send_task = asyncio.create_task(send_chars())
        
        # 接收音频
        audio_data = bytearray()
        while True:
            msg = await receive_message(websocket)
            if msg.type == MsgType.FullServerResponse:
                if msg.event == EventType.SessionFinished:
                    break
            elif msg.type == MsgType.AudioOnlyServer:
                if first_audio_recv_time is None:
                    first_audio_recv_time = time.time()
                    latency = (first_audio_recv_time - first_char_send_time) * 1000
                    print(f"  🎵 [{latency:6.1f}ms] 收到第一包音频! ⭐")
                
                audio_chunks_received += 1
                
                # 实时播放
                player.feed(msg.payload)
                if audio_chunks_received == 1:
                    play_latency = (player.first_play_time - first_char_send_time) * 1000
                    end_to_end_latency = (player.first_play_time - session_start_time) * 1000
                    print(f"  🔊 [{play_latency:6.1f}ms] 首包开始播放!")
                    print(f"  🔥 [{end_to_end_latency:6.1f}ms] 端到端延迟! ⭐⭐")
                
                audio_data.extend(msg.payload)
        
        await send_task
        
        # 关闭播放器
        player.close()
        
        # 保存文件
        os.makedirs("tts_output", exist_ok=True)
        timestamp = int(time.time() * 1000)
        output_file = f"tts_output/interactive_{timestamp}.mp3"
        with open(output_file, "wb") as f:
            f.write(audio_data)
        
        latency = (first_audio_recv_time - first_char_send_time) * 1000
        total_time = (time.time() - first_char_send_time) * 1000
        
        print(f"  ✅ 完成! 首包延迟: {latency:.1f}ms, 总耗时: {total_time:.1f}ms")
        print(f"  💾 已保存: {output_file}")
        
    except Exception as e:
        print(f"  ❌ 合成失败: {e}")
        import traceback
        traceback.print_exc()


async def interactive_mode():
    """交互式模式 - 保持WebSocket连接"""
    
    print("\n" + "=" * 70)
    print("🎤 交互式流式TTS - 连接复用模式")
    print("=" * 70)
    print()
    print("💡 提示:")
    print("  - WebSocket 连接会保持打开状态")
    print("  - 每次输入都会流式发送给 TTS 并实时播放")
    print("  - 输入 'quit' 或 'exit' 退出")
    print("  - 输入 'clear' 清屏")
    print()
    
    # 建立 WebSocket 连接
    print("🔌 正在建立 WebSocket 连接...")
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
    await wait_for_event(websocket, MsgType.FullServerResponse, EventType.ConnectionStarted)
    
    connection_time = (time.time() - connection_start) * 1000
    print(f"✅ WebSocket 连接已建立! 耗时: {connection_time:.1f}ms")
    print()
    print("-" * 70)
    print()
    
    try:
        # 交互循环
        session_count = 0
        while True:
            try:
                # 读取用户输入
                text = input("💬 请输入文本 (quit/exit 退出): ").strip()
                
                if not text:
                    continue
                
                if text.lower() in ['quit', 'exit', 'q']:
                    print("\n👋 再见!")
                    break
                
                if text.lower() == 'clear':
                    os.system('clear' if os.name != 'nt' else 'cls')
                    continue
                
                # 合成文本
                session_count += 1
                print(f"\n【会话 #{session_count}】文本: '{text}' ({len(text)} 字符)")
                print()
                
                await synthesize_text(websocket, text)
                
                print()
                print("-" * 70)
                print()
                
            except KeyboardInterrupt:
                print("\n\n👋 收到中断信号，正在退出...")
                break
            except EOFError:
                print("\n\n👋 输入结束，正在退出...")
                break
    
    finally:
        # 关闭连接
        print("\n🔌 正在关闭 WebSocket 连接...")
        try:
            await finish_connection(websocket)
            await wait_for_event(websocket, MsgType.FullServerResponse, EventType.ConnectionFinished)
        except Exception:
            pass
        
        try:
            await websocket.close()
        except Exception:
            pass
        
        print("✅ 连接已关闭")
        print(f"📊 总共完成 {session_count} 次合成")


if __name__ == "__main__":
    asyncio.run(interactive_mode())

