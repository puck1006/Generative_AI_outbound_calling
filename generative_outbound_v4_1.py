#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
生成式外呼架构 v4.1 - 真实投机架构 (修复版)
关键修复：
1. 使用 asyncio.Lock 确保 WebSocket 操作的原子性
2. 实现优雅的会话中断机制 (Covering)
3. 解决并发导致的连接断开问题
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
from typing import AsyncIterator, Optional, Dict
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
        "asr_chunk_interval": 0.4,          # ASR切片间隔 400ms
        "vad_silence_threshold": 0.35,      # VAD沉默阈值 350ms
        "agent_generation_time": 0.3,       # Agent生成耗时 300ms
        "agent_stream_interval": 0.005,     # Agent流式输出间隔 5ms
        "strategy_generation_time": 0.3,    # 策略LLM生成耗时 300ms
    }
}

# ==================== 数据结构 ====================

@dataclass
class ASRChunk:
    text: str
    timestamp: float
    chunk_index: int

# ==================== Mock 组件 ====================

class MockASR:
    async def simulate_speech(self, user_input: str) -> AsyncIterator[ASRChunk]:
        words = user_input.split()
        # 简单分词模拟切片
        chunks_text = []
        if len(words) <= 2:
            chunks_text = [user_input]
        else:
            # 每2个词一片
            for i in range(0, len(words), 2):
                chunks_text.append(" ".join(words[i:i+2]))
        
        start_time = time.time()
        for i, text in enumerate(chunks_text):
            if i > 0:
                await asyncio.sleep(CONFIG['architecture']['asr_chunk_interval'])
            yield ASRChunk(text, time.time(), i)

class SpeculativeAgent:
    def __init__(self):
        self.templates = [
            "嗯，我在听...",
            "好的，您继续说...",
            "明白了...",
            "我理解您的意思..."
        ]
        
    async def generate_reply(self, partial_input: str, version: int) -> AsyncIterator[str]:
        # 模拟思考耗时
        await asyncio.sleep(CONFIG['architecture']['agent_generation_time'])
        
        if "逾期" in partial_input or "还款" in partial_input:
            reply = "好的，关于还款的事情..."
        elif "困难" in partial_input or "宽限" in partial_input:
            reply = "我理解您的情况..."
        else:
            reply = self.templates[version % len(self.templates)]
            
        for char in reply:
            yield char
            await asyncio.sleep(CONFIG['architecture']['agent_stream_interval'])

class StrategyLLM:
    async def generate_reply(self, full_input: str) -> AsyncIterator[str]:
        await asyncio.sleep(CONFIG['architecture']['strategy_generation_time'])
        if "逾期" in full_input:
            response = "我理解您的困难。根据系统记录，您的账户目前有300元逾期未还。为了避免影响您的个人征信，建议您今天下午两点前处理一下。"
        elif "宽限" in full_input:
            response = "我理解您的情况。这样吧，我帮您申请延期三天，您看可以吗？但需要您承诺在周五前处理完毕。"
        else:
            response = "好的，感谢您的配合。我已经为您做好记录了。"
            
        for char in response:
            yield char
            await asyncio.sleep(0.005)

# ==================== 核心：覆盖式TTS管理器 ====================

class CoveringTTSManager:
    def __init__(self, websocket):
        self.websocket = websocket
        self.ws_lock = asyncio.Lock()  # 互斥锁
        self.current_session_id = None
        self.interrupt_event = asyncio.Event()
        self.active_task = None
        self.audio_buffers = {}  # session_id -> bytearray
        self.session_start_times = {} # session_id -> timestamp
        
    async def stop_current_session(self):
        """中断当前会话"""
        if self.active_task and not self.active_task.done():
            print(f"    🛑 正在中断旧会话 {self.current_session_id}...")
            self.interrupt_event.set() # 通知任务停止
            try:
                await self.active_task # 等待任务优雅结束
            except asyncio.CancelledError:
                pass
            self.active_task = None
            print(f"    ✅ 旧会话已结束")

    async def start_synthesis(self, text_stream: AsyncIterator[str], version: int) -> str:
        """启动新的合成任务"""
        # 1. 先停止旧的
        await self.stop_current_session()
        
        # 2. 准备新会话
        self.interrupt_event.clear()
        session_id = str(uuid.uuid4())
        self.current_session_id = session_id
        self.audio_buffers[session_id] = bytearray()
        self.session_start_times[session_id] = time.time()
        
        # 3. 启动新任务
        self.active_task = asyncio.create_task(
            self._synthesis_loop(text_stream, session_id, version)
        )
        
        return session_id

    async def _synthesis_loop(self, text_stream: AsyncIterator[str], session_id: str, version: int):
        """合成主循环"""
        print(f"    🎤 TTS v{version} (ID: {session_id[-4:]}) 启动合成...")
        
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
            async with self.ws_lock:
                start_req = copy.deepcopy(base_request)
                start_req["event"] = EventType.StartSession
                await start_session(self.websocket, json.dumps(start_req).encode(), session_id)
                # 注意：这里不await wait_for_event，因为我们想尽快发送文本
                # 实际接收会在 receive_loop 中处理
            
            # 2. Send Text
            async for char in text_stream:
                if self.interrupt_event.is_set():
                    print(f"    ⚠️ TTS v{version} 被中断 (停止发送文本)")
                    break
                    
                async with self.ws_lock:
                    req = copy.deepcopy(base_request)
                    req["event"] = EventType.TaskRequest
                    req["req_params"]["text"] = char
                    await task_request(self.websocket, json.dumps(req).encode(), session_id)
                
                await asyncio.sleep(CONFIG['volcengine']['char_interval'])
            
            # 3. Finish Session
            async with self.ws_lock:
                await finish_session(self.websocket, session_id)
                
        except Exception as e:
            print(f"    ❌ TTS v{version} 异常: {e}")

    async def handle_incoming_message(self, msg):
        """处理收到的 WebSocket 消息"""
        if msg.type == MsgType.AudioOnlyServer:
            # 这是一个音频包，我们需要知道它属于哪个 session
            # Volcengine 协议中，AudioOnlyServer 消息不带 session_id
            # 但由于我们是串行执行的（虽然有重叠），我们假设它属于当前或最近的 session
            # 实际上，Volcengine 在 finish_session 后可能还会发一点音频
            # 这里简单处理：存入当前 session 的 buffer
            if self.current_session_id:
                self.audio_buffers[self.current_session_id].extend(msg.payload)
                
                # 计算首包延迟
                start_time = self.session_start_times.get(self.current_session_id)
                if start_time and len(self.audio_buffers[self.current_session_id]) <= len(msg.payload) * 2:
                    latency = (time.time() - start_time) * 1000
                    # 只打印一次
                    if not hasattr(self, f"_log_{self.current_session_id}"):
                        print(f"    🎵 TTS (ID: {self.current_session_id[-4:]}) 首包到达: {latency:.0f}ms")
                        setattr(self, f"_log_{self.current_session_id}", True)

# ==================== 音频播放器 ====================

class AudioPlayer:
    def __init__(self):
        self.process = None
        
    def start(self):
        self.process = subprocess.Popen(
            ['mpg123', '-q', '-'],
            stdin=subprocess.PIPE,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL
        )
            
    def feed(self, data):
        if self.process and self.process.stdin:
            try:
                self.process.stdin.write(data)
                self.process.stdin.flush()
            except: pass
                
    def stop(self):
        if self.process:
            self.process.terminate()

# ==================== 主引擎 ====================

class Engine:
    def __init__(self, websocket):
        self.websocket = websocket
        self.tts_manager = CoveringTTSManager(websocket)
        self.asr = MockASR()
        self.agent = SpeculativeAgent()
        self.strategy = StrategyLLM()
        self.player = AudioPlayer()
        
    async def receive_loop(self):
        """后台接收循环"""
        try:
            while True:
                msg = await receive_message(self.websocket)
                await self.tts_manager.handle_incoming_message(msg)
        except Exception as e:
            # print(f"接收循环结束: {e}")
            pass

    async def process(self, user_input: str):
        print(f"\n{'='*60}")
        print(f"💬 用户说: {user_input}")
        print(f"{'='*60}\n")
        
        self.player.start()
        
        # 启动接收循环
        recv_task = asyncio.create_task(self.receive_loop())
        
        conversation_start = time.time()
        accumulated_text = ""
        version = 0
        latest_session_id = None
        
        print("🎙️  用户开始说话...")
        
        # 1. ASR & 投机循环
        async for chunk in self.asr.simulate_speech(user_input):
            version += 1
            accumulated_text += " " + chunk.text
            print(f"  📝 [+{int((time.time()-conversation_start)*1000)}ms] ASR切片: {chunk.text}")
            
            # 投机生成
            print(f"  🧠 投机 v{version} 生成中...")
            reply_stream = self.agent.generate_reply(accumulated_text, version)
            
            # 启动TTS (会自动中断旧的)
            latest_session_id = await self.tts_manager.start_synthesis(reply_stream, version)
            
        # 2. VAD 沉默检测
        print(f"  ⏳ 用户说完，等待VAD (350ms)...")
        await asyncio.sleep(CONFIG['architecture']['vad_silence_threshold'])
        
        vad_time = time.time()
        print(f"  ✅ [+{int((vad_time-conversation_start)*1000)}ms] VAD触发！")
        
        # 3. 播放决策
        # 此时 latest_session_id 对应的 TTS 应该已经运行了一段时间
        # 我们直接播放其缓冲区中的内容
        if latest_session_id:
            buffer = self.tts_manager.audio_buffers.get(latest_session_id, b"")
            buffer_len = len(buffer)
            print(f"  🎯 选中 TTS会话 {latest_session_id[-4:]}")
            print(f"     已缓冲音频: {buffer_len} bytes")
            
            if buffer_len > 0:
                print(f"  🔊 立即播放缓冲音频 (延迟 ~0ms)")
                self.player.feed(buffer)
            else:
                print(f"  🔊 缓冲为空，等待流式音频...")
                
            # 继续让它播放一会儿（模拟播放过程）
            # 在真实场景中，我们会持续把流式收到的数据喂给播放器
            # 这里简单模拟：等待接收循环继续工作一段时间
            await asyncio.sleep(2.0) 
            
            # 再次检查buffer，看是否增加了
            new_buffer = self.tts_manager.audio_buffers.get(latest_session_id, b"")
            if len(new_buffer) > buffer_len:
                self.player.feed(new_buffer[buffer_len:])
                
        # 4. 策略回复 (可选，演示完整性)
        print(f"\n  🧠 策略LLM介入 (模拟)...")
        await asyncio.sleep(1.0)
        
        # 清理
        recv_task.cancel()
        await self.tts_manager.stop_current_session()
        self.player.stop()
        print(f"\n  ✅ 本轮结束")

# ==================== Main ====================

async def main():
    print("\n🚀 生成式外呼 v4.1 - 真实投机架构")
    print("-" * 50)
    
    # 连接 WebSocket
    print("🔌 连接 TTS...")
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
    
    async with websockets.connect(
        endpoint, 
        additional_headers=headers, 
        max_size=10*1024*1024, 
        ssl=ssl_context
    ) as websocket:
        
        await start_connection(websocket)
        await wait_for_event(websocket, MsgType.FullServerResponse, EventType.ConnectionStarted)
        print("✅ 连接成功\n")
        
        engine = Engine(websocket)
        
        test_cases = [
            "我想咨询关于逾期的问题",
            "我现在确实有困难能不能宽限几天"
        ]
        
        for case in test_cases:
            input(f"按回车测试: {case}")
            await engine.process(case)
            
        await finish_connection(websocket)
        print("👋 断开连接")

if __name__ == "__main__":
    asyncio.run(main())
