#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
生成式外呼架构 Step 1: 接入灵犀技能 API
用户输入 -> 灵犀API (流式) -> TTS (流式) -> 音频播放 (流式)
"""

import asyncio
import json
import uuid
import time
import ssl
import copy
import sys
import os
import subprocess
import requests
import urllib3
from typing import AsyncIterator

# 禁用SSL警告
urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)

# 添加 protocols 模块路径
sys.path.insert(0, os.path.join(os.path.dirname(__file__), 'volcengine_bidirection_demo (1)'))

import websockets
from protocols.protocols import (
    MsgType, EventType,
    start_connection, finish_connection,
    start_session, finish_session,
    task_request,
    receive_message, wait_for_event
)

# ==================== 配置信息 ====================

CONFIG = {
    "volcengine": {
        "appid": "5016422345",
        "access_token": "5bn0pKbGbFACgimTnDCKUgNwNd51bZPJ",
        "speaker_id": "S_kZXOHRXI1",
        "endpoint": "wss://openspeech.bytedance.com/api/v3/tts/bidirection",
        "model": "seed-tts-1.1",
        "audio": {
            "format": "mp3",
            "sample_rate": 24000,
            "enable_timestamp": True
        }
    },
    "lingxi": {
        "base_url": "https://aigc-test.zhonganonline.com",
        "bot_id": "b2024031417506609",
        "skill_no": "s2025111414376014",
        "path": "/api/proxy/bots/b2024031417506609/chat",
        "session": "ns5gb3l1GFNW1Rg7P2U1Gt8Tf77nmsobOb9e1fTzhwGmH%2F1I5CUOAgl%2FisDmfp4F2mPObaOAHXTGSUv5K1SCzQ%3D%3D"
    }
}

# ==================== 音频播放器 ====================

class StreamingAudioPlayer:
    """实时音频播放器 - 使用 mpg123"""
    
    def __init__(self):
        self.process = None
        self.first_packet_time = None
        
    def start(self):
        try:
            self.process = subprocess.Popen(
                ['mpg123', '-q', '-'],
                stdin=subprocess.PIPE,
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL
            )
        except FileNotFoundError:
            print("❌ 未找到 mpg123，请安装: brew install mpg123")
            raise

    def feed(self, data):
        if self.process and self.process.stdin:
            try:
                self.process.stdin.write(data)
                self.process.stdin.flush()
                if self.first_packet_time is None:
                    self.first_packet_time = time.time()
            except BrokenPipeError:
                pass

    def stop(self):
        if self.process:
            if self.process.stdin:
                self.process.stdin.close()
            self.process.terminate()
            self.process.wait()
            self.process = None

# ==================== 模拟 LLM 客户端 ====================

class MockLLMClient:
    """模拟 LLM 客户端 - 用于测试架构"""
    
    def __init__(self, first_token_latency=0.3, token_interval=0.05):
        self.first_token_latency = first_token_latency  # 首包延迟 (秒)
        self.token_interval = token_interval            # 生成间隔 (秒)
        
    async def chat_stream(self, user_input: str) -> AsyncIterator[str]:
        """模拟流式对话"""
        print(f"  🤖 [模拟] 正在思考 (延迟 {self.first_token_latency*1000:.0f}ms)...", end="", flush=True)
        
        # 模拟网络/思考延迟
        await asyncio.sleep(self.first_token_latency)
        
        # 模拟生成的回复文本
        if "逾期" in user_input:
            response_text = "我理解您的困难。但是根据规定，这笔款项确实已经逾期了。为了避免影响您的征信记录，建议您今天下午前处理一下。"
        elif "你好" in user_input:
            response_text = "您好，我是众安贷的客服代表。请问有什么可以帮您的吗？"
        else:
            response_text = f"针对您说的'{user_input}'，我们需要进一步核实情况。请问您方便提供更多细节吗？这样我才能更好地为您解决问题。"
            
        # 流式输出
        for char in response_text:
            yield char
            await asyncio.sleep(self.token_interval)

# ==================== TTS 客户端 ====================

class TTSClient:
    """火山引擎 TTS 客户端"""
    
    def __init__(self):
        self.websocket = None
        self.session_id = None
        
    async def connect(self):
        endpoint = CONFIG['volcengine']['endpoint']
        headers = {
            "X-Api-App-Key": CONFIG['volcengine']['appid'],
            "X-Api-Access-Key": CONFIG['volcengine']['access_token'],
            "X-Api-Resource-Id": "volc.megatts.default",
            "X-Api-Connect-Id": str(uuid.uuid4()),
        }
        
        ssl_context = ssl.create_default_context()
        ssl_context.check_hostname = False
        ssl_context.verify_mode = ssl.CERT_NONE
        
        self.websocket = await websockets.connect(
            endpoint,
            additional_headers=headers,
            max_size=10 * 1024 * 1024,
            ssl=ssl_context
        )
        
        await start_connection(self.websocket)
        await wait_for_event(self.websocket, MsgType.FullServerResponse, EventType.ConnectionStarted)
        print("✅ TTS 连接已建立")
        
    async def close(self):
        if self.websocket:
            await finish_connection(self.websocket)
            await self.websocket.close()
            
    async def synthesize_stream(self, text_iterator: AsyncIterator[str], player: StreamingAudioPlayer):
        """接收文本流，发送给TTS，接收音频流并播放"""
        
        base_request = {
            "user": {"uid": str(uuid.uuid4())},
            "namespace": "BidirectionalTTS",
            "req_params": {
                "model": CONFIG['volcengine']['model'],
                "speaker": CONFIG['volcengine']['speaker_id'],
                "audio_params": CONFIG['volcengine']['audio'],
                "additions": json.dumps({"disable_markdown_filter": False}),
            },
        }
        
        # 开启新会话
        self.session_id = str(uuid.uuid4())
        start_req = copy.deepcopy(base_request)
        start_req["event"] = EventType.StartSession
        
        await start_session(self.websocket, json.dumps(start_req).encode(), self.session_id)
        await wait_for_event(self.websocket, MsgType.FullServerResponse, EventType.SessionStarted)
        
        # 状态标记
        first_char_time = None
        first_audio_time = None
        
        # 异步任务：发送文本
        async def send_text():
            nonlocal first_char_time
            print("\n  📤 开始发送文本: ", end="", flush=True)
            
            async for text_chunk in text_iterator:
                if not text_chunk: continue
                
                if first_char_time is None:
                    first_char_time = time.time()
                
                print(text_chunk, end="", flush=True)
                
                # 逐字发送
                for char in text_chunk:
                    req = copy.deepcopy(base_request)
                    req["event"] = EventType.TaskRequest
                    req["req_params"]["text"] = char
                    await task_request(self.websocket, json.dumps(req).encode(), self.session_id)
                    # 稍微控制发送速率，避免瞬间发完
                    await asyncio.sleep(0.005)
            
            print("\n  ✋ 文本发送完毕")
            await finish_session(self.websocket, self.session_id)

        # 启动发送任务
        send_task = asyncio.create_task(send_text())
        
        # 主循环：接收音频
        try:
            while True:
                msg = await receive_message(self.websocket)
                
                if msg.type == MsgType.FullServerResponse:
                    if msg.event == EventType.SessionFinished:
                        break
                    if msg.event == EventType.Error:
                        print(f"❌ TTS错误: {msg}")
                        break
                        
                elif msg.type == MsgType.AudioOnlyServer:
                    if first_audio_time is None:
                        first_audio_time = time.time()
                        latency = (first_audio_time - first_char_time) * 1000 if first_char_time else 0
                        print(f"\n  🎵 首包音频延迟: {latency:.1f}ms")
                    
                    # 播放音频
                    player.feed(msg.payload)
                    
        except Exception as e:
            print(f"❌ 接收音频异常: {e}")
            
        await send_task

# ==================== 主程序 ====================

async def main():
    print("\n" + "="*60)
    print("🚀 生成式外呼架构 v1 - 灵犀大脑接入")
    print("="*60)
    print("功能: 用户输入 -> 灵犀API -> TTS -> 实时播放")
    print("输入 'q' 退出")
    print("-" * 60)
    
    player = StreamingAudioPlayer()
    player.start()
    
    lingxi = LingxiClient()
    tts = TTSClient()
    
    try:
        await tts.connect()
        
        while True:
            user_input = input("\n💬 请输入: ").strip()
            if not user_input: continue
            if user_input.lower() == 'q': break
            
            start_time = time.time()
            
            # 创建文本流
            text_stream = lingxi.chat_stream(user_input)
            
            # 开始合成播放
            await tts.synthesize_stream(text_stream, player)
            
            total_time = (time.time() - start_time) * 1000
            print(f"\n⏱️ 本轮对话结束 (总耗时: {total_time:.1f}ms)")
            
    except KeyboardInterrupt:
        print("\n👋 用户中断")
    except Exception as e:
        print(f"\n❌ 发生错误: {e}")
        import traceback
        traceback.print_exc()
    finally:
        await tts.close()
        player.stop()
        print("👋 程序已退出")

if __name__ == "__main__":
    asyncio.run(main())
