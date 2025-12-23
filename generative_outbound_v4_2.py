#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
生成式外呼架构 v4.2 - Actor模式投机架构
关键改进：
1. 使用 TTS Worker (Actor) 单线程处理所有 WebSocket 交互
2. 避免并发读写 WebSocket
3. 实现投机覆盖：Worker 优先处理最新任务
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
from typing import AsyncIterator, Optional, List
from dataclasses import dataclass

sys.path.insert(0, os.path.join(os.path.dirname(__file__), 'volcengine_bidirection_demo (1)'))

import websockets
from protocols.protocols import (
    MsgType, EventType,
    start_connection, finish_connection,
    start_session, finish_session,
    task_request,
    receive_message, wait_for_event
)

# ==================== 配置 ====================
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
        },
        "char_interval": 0.005,
    },
    "architecture": {
        "asr_chunk_interval": 0.4,
        "vad_silence_threshold": 0.35,
        "agent_generation_time": 0.3,
    }
}

# ==================== Mock 组件 ====================
@dataclass
class ASRChunk:
    text: str
    timestamp: float
    chunk_index: int

class MockASR:
    async def simulate_speech(self, user_input: str) -> AsyncIterator[ASRChunk]:
        words = user_input.split()
        chunks_text = []
        if len(words) <= 2:
            chunks_text = [user_input]
        else:
            for i in range(0, len(words), 2):
                chunks_text.append(" ".join(words[i:i+2]))
        
        for i, text in enumerate(chunks_text):
            if i > 0:
                await asyncio.sleep(CONFIG['architecture']['asr_chunk_interval'])
            yield ASRChunk(text, time.time(), i)

class SpeculativeAgent:
    async def generate_reply_text(self, partial_input: str, version: int) -> str:
        await asyncio.sleep(CONFIG['architecture']['agent_generation_time'])
        if "逾期" in partial_input: return "好的，关于还款的事情..."
        if "困难" in partial_input: return "我理解您的情况..."
        return "嗯，我在听..."

# ==================== TTS Worker (Actor) ====================

class TTSWorker:
    def __init__(self, websocket):
        self.websocket = websocket
        self.queue = asyncio.Queue()
        self.current_session_id = None
        self.audio_buffers = {} # session_id -> bytearray
        self.session_start_times = {}
        self.running = True
        
    async def start(self):
        """Worker 主循环"""
        print("    👷 TTS Worker 启动")
        while self.running:
            # 1. 等待新任务
            try:
                # 使用 wait_for 以便能定期检查状态或处理其他逻辑
                task = await asyncio.wait_for(self.queue.get(), timeout=0.1)
            except asyncio.TimeoutError:
                continue
                
            text, version = task
            
            # 检查是否有更新的任务在队列中（覆盖机制）
            while not self.queue.empty():
                try:
                    text, version = self.queue.get_nowait()
                    print(f"    ⏭️ 跳过旧任务，直接处理 v{version}")
                except asyncio.QueueEmpty:
                    break
            
            # 2. 执行合成任务
            await self._synthesize(text, version)
            
    def submit_task(self, text: str, version: int):
        """提交新任务"""
        self.queue.put_nowait((text, version))
        
    async def _synthesize(self, text: str, version: int):
        """执行一次完整的合成会话"""
        session_id = str(uuid.uuid4())
        self.current_session_id = session_id
        self.audio_buffers[session_id] = bytearray()
        self.session_start_times[session_id] = time.time()
        
        print(f"    🎤 TTS v{version} (ID: {session_id[-4:]}) 开始合成: '{text[:10]}...'")
        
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
        
        try:
            # Start Session
            start_req = copy.deepcopy(base_request)
            start_req["event"] = EventType.StartSession
            await start_session(self.websocket, json.dumps(start_req).encode(), session_id)
            await wait_for_event(self.websocket, MsgType.FullServerResponse, EventType.SessionStarted)
            
            # Send Text & Receive Audio Interleaved
            # 简单的做法：先发所有文本，然后循环接收直到结束
            # 为了支持流式，我们应该分块发，并在间隙接收
            
            # 发送文本
            for char in text:
                # 检查是否有新任务插队（打断机制）
                if not self.queue.empty():
                    print(f"    🛑 TTS v{version} 被新任务打断！")
                    await finish_session(self.websocket, session_id)
                    return

                req = copy.deepcopy(base_request)
                req["event"] = EventType.TaskRequest
                req["req_params"]["text"] = char
                await task_request(self.websocket, json.dumps(req).encode(), session_id)
                
                # 尝试接收一点数据（非阻塞）
                try:
                    msg = await asyncio.wait_for(receive_message(self.websocket), timeout=0.005)
                    self._handle_msg(msg)
                except asyncio.TimeoutError:
                    pass
                    
            # 发送结束
            await finish_session(self.websocket, session_id)
            
            # 继续接收剩余音频，直到 SessionFinished 或 有新任务
            while True:
                if not self.queue.empty():
                    print(f"    🛑 TTS v{version} 接收阶段被打断")
                    return
                    
                try:
                    msg = await asyncio.wait_for(receive_message(self.websocket), timeout=0.1)
                    if self._handle_msg(msg): # 返回 True 表示会话结束
                        break
                except asyncio.TimeoutError:
                    # 超时没收到消息，继续检查队列
                    continue
                    
        except Exception as e:
            print(f"    ❌ TTS v{version} 错误: {e}")

    def _handle_msg(self, msg) -> bool:
        """处理消息，返回是否结束"""
        if msg.type == MsgType.FullServerResponse:
            if msg.event == EventType.SessionFinished:
                return True
            if msg.event == EventType.Error:
                print(f"    ❌ TTS 服务端错误: {msg}")
                return True
        elif msg.type == MsgType.AudioOnlyServer:
            if self.current_session_id:
                self.audio_buffers[self.current_session_id].extend(msg.payload)
                # 打印首包
                if len(self.audio_buffers[self.current_session_id]) <= len(msg.payload) * 2:
                    start = self.session_start_times.get(self.current_session_id)
                    if start:
                        latency = (time.time() - start) * 1000
                        print(f"    🎵 TTS v{self.current_session_id[-4:]} 首包: {latency:.0f}ms")
        return False

# ==================== 音频播放器 ====================
class AudioPlayer:
    def __init__(self):
        self.process = None
    def start(self):
        self.process = subprocess.Popen(['mpg123', '-q', '-'], stdin=subprocess.PIPE, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    def feed(self, data):
        if self.process and self.process.stdin:
            try:
                self.process.stdin.write(data)
                self.process.stdin.flush()
            except: pass
    def stop(self):
        if self.process: self.process.terminate()

# ==================== 主引擎 ====================
class Engine:
    def __init__(self, websocket):
        self.worker = TTSWorker(websocket)
        self.asr = MockASR()
        self.agent = SpeculativeAgent()
        self.player = AudioPlayer()
        
    async def process(self, user_input: str):
        print(f"\n{'='*60}")
        print(f"💬 用户说: {user_input}")
        print(f"{'='*60}\n")
        
        self.player.start()
        worker_task = asyncio.create_task(self.worker.start())
        
        conversation_start = time.time()
        accumulated_text = ""
        version = 0
        
        print("🎙️  用户开始说话...")
        
        # 1. ASR & 投机
        async for chunk in self.asr.simulate_speech(user_input):
            version += 1
            accumulated_text += " " + chunk.text
            print(f"  📝 [+{int((time.time()-conversation_start)*1000)}ms] ASR: {chunk.text}")
            
            # 生成文本
            text = await self.agent.generate_reply_text(accumulated_text, version)
            print(f"  🧠 投机 v{version}: {text}")
            
            # 提交给 Worker
            self.worker.submit_task(text, version)
            
        # 2. VAD
        print(f"  ⏳ 等待VAD (350ms)...")
        await asyncio.sleep(CONFIG['architecture']['vad_silence_threshold'])
        print(f"  ✅ VAD触发！")
        
        # 3. 播放
        # 获取当前最新的 session_id
        latest_id = self.worker.current_session_id
        if latest_id:
            buffer = self.worker.audio_buffers.get(latest_id, b"")
            print(f"  🎯 选中会话 {latest_id[-4:]}, Buffer: {len(buffer)} bytes")
            if buffer:
                print(f"  🔊 立即播放 (延迟 ~0ms)")
                self.player.feed(buffer)
            else:
                print(f"  🔊 等待音频...")
                
            # 模拟持续播放
            await asyncio.sleep(2.0)
            # 再次检查
            new_buffer = self.worker.audio_buffers.get(latest_id, b"")
            if len(new_buffer) > len(buffer):
                self.player.feed(new_buffer[len(buffer):])
                
        # 停止
        self.worker.running = False
        worker_task.cancel()
        self.player.stop()
        print("\n  ✅ 本轮结束")

async def main():
    print("\n🚀 生成式外呼 v4.2 - Actor模式")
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
    
    async with websockets.connect(endpoint, additional_headers=headers, max_size=10*1024*1024, ssl=ssl_context) as websocket:
        await start_connection(websocket)
        await wait_for_event(websocket, MsgType.FullServerResponse, EventType.ConnectionStarted)
        print("✅ 连接成功\n")
        
        engine = Engine(websocket)
        await engine.process("我想咨询关于逾期的问题")
        
        await finish_connection(websocket)

if __name__ == "__main__":
    asyncio.run(main())
