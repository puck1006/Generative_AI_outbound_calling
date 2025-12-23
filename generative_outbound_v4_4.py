#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
生成式外呼架构 v4.4 - 完美串行投机版
关键逻辑：
1. 严格串行化 Session：确保上一个 Session 彻底结束（收到 SessionFinished）才开始下一个。
2. 覆盖机制：当新任务到来，立即终止当前 Session 的发送，并快速排空接收队列。
3. 解决并发读写冲突：任何时刻只有一个 recv 循环在运行。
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
from typing import AsyncIterator, Optional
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

# ==================== TTS Worker ====================

class TTSWorker:
    def __init__(self, websocket):
        self.websocket = websocket
        self.queue = asyncio.Queue()
        self.current_session_id = None
        self.audio_buffers = {} 
        self.session_start_times = {}
        self.running = True
        self.interrupt_flag = False # 标记当前会话是否应中断
        
    async def start(self):
        print("    👷 TTS Worker 启动")
        while self.running:
            try:
                task = await asyncio.wait_for(self.queue.get(), timeout=0.1)
            except asyncio.TimeoutError:
                continue
                
            text, version = task
            
            # 覆盖机制：跳过旧任务
            while not self.queue.empty():
                try:
                    text, version = self.queue.get_nowait()
                    print(f"    ⏭️ 跳过旧任务，直接处理 v{version}")
                except asyncio.QueueEmpty:
                    break
            
            # 执行合成（如果上一个还没结束，_synthesize内部会处理吗？
            # 不，Worker是串行的，所以这里一定是上一个_synthesize返回了才执行下一个。
            # 关键是_synthesize必须能被"打断"并快速返回。
            await self._synthesize(text, version)
            
    def submit_task(self, text: str, version: int):
        # 提交新任务时，设置中断标记，让正在运行的 _synthesize 尽快结束
        self.interrupt_flag = True
        self.queue.put_nowait((text, version))
        
    async def _synthesize(self, text: str, version: int):
        self.interrupt_flag = False # 重置中断标记
        session_id = str(uuid.uuid4())
        self.current_session_id = session_id
        self.audio_buffers[session_id] = bytearray()
        self.session_start_times[session_id] = time.time()
        
        print(f"    🎤 TTS v{version} (ID: {session_id[-4:]}) 开始合成: '{text}'")
        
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
            # 1. Start Session
            start_req = copy.deepcopy(base_request)
            start_req["event"] = EventType.StartSession
            await start_session(self.websocket, json.dumps(start_req).encode(), session_id)
            await wait_for_event(self.websocket, MsgType.FullServerResponse, EventType.SessionStarted)
            
            # 2. 并发：发送文本 & 接收音频
            # 我们使用 asyncio.gather，但要允许发送被中断
            
            async def send_loop():
                for char in text:
                    if self.interrupt_flag:
                        print(f"    🛑 TTS v{version} 发送中断")
                        break
                    
                    req = copy.deepcopy(base_request)
                    req["event"] = EventType.TaskRequest
                    req["req_params"]["text"] = char
                    await task_request(self.websocket, json.dumps(req).encode(), session_id)
                    await asyncio.sleep(CONFIG['volcengine']['char_interval'])
                
                # 发送结束
                await finish_session(self.websocket, session_id)

            async def recv_loop():
                while True:
                    # 如果中断了，我们仍然需要读完当前 Session 的所有消息
                    # 直到 SessionFinished
                    try:
                        msg = await receive_message(self.websocket)
                        
                        if msg.type == MsgType.FullServerResponse:
                            if msg.event == EventType.SessionFinished:
                                return # 正常结束
                            if msg.event == EventType.Error:
                                print(f"    ❌ TTS 服务端错误: {msg}")
                                return
                        elif msg.type == MsgType.AudioOnlyServer:
                            self.audio_buffers[session_id].extend(msg.payload)
                            if len(self.audio_buffers[session_id]) <= len(msg.payload) * 2:
                                start = self.session_start_times.get(session_id)
                                if start:
                                    latency = (time.time() - start) * 1000
                                    print(f"    🎵 TTS v{version} 首包: {latency:.0f}ms")
                    except Exception as e:
                        print(f"    ⚠️ 接收异常: {e}")
                        return

            # 启动发送和接收
            # 关键：如果 send_loop 结束（无论是发完了还是被中断了），它会发 finish_session
            # 然后 recv_loop 会读到 SessionFinished 并退出
            # 所以我们只需要 gather 它们
            
            await asyncio.gather(send_loop(), recv_loop())
            
            print(f"    ✅ TTS v{version} 会话结束")
            
        except Exception as e:
            print(f"    ❌ TTS v{version} 异常: {e}")
            import traceback
            traceback.print_exc()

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
        
        async for chunk in self.asr.simulate_speech(user_input):
            version += 1
            accumulated_text += " " + chunk.text
            print(f"  📝 [+{int((time.time()-conversation_start)*1000)}ms] ASR: {chunk.text}")
            
            text = await self.agent.generate_reply_text(accumulated_text, version)
            print(f"  🧠 投机 v{version}: {text}")
            
            self.worker.submit_task(text, version)
            
        print(f"  ⏳ 等待VAD (350ms)...")
        await asyncio.sleep(CONFIG['architecture']['vad_silence_threshold'])
        print(f"  ✅ VAD触发！")
        
        # 停止 Worker 接收新任务，但让它跑完当前的
        # 实际上我们不需要停止它，只需要取结果
        
        latest_id = self.worker.current_session_id
        if latest_id:
            # 等待音频
            for _ in range(10):
                buffer = self.worker.audio_buffers.get(latest_id, b"")
                if len(buffer) > 0: break
                await asyncio.sleep(0.1)
                
            buffer = self.worker.audio_buffers.get(latest_id, b"")
            print(f"  🎯 选中会话 {latest_id[-4:]}, Buffer: {len(buffer)} bytes")
            
            if buffer:
                print(f"  🔊 立即播放")
                self.player.feed(buffer)
            else:
                print(f"  ⚠️ 无音频数据")
                
            await asyncio.sleep(2.0)
                
        self.worker.running = False
        self.worker.submit_task("EXIT", 0) # 唤醒 Worker 退出
        await worker_task
        self.player.stop()
        print("\n  ✅ 本轮结束")

async def main():
    print("\n🚀 生成式外呼 v4.4 - 完美串行投机版")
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
