#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
生成式外呼架构 - 完整 Mock 实现
目标：端到端延迟 750~850ms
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
from enum import Enum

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

# ==================== 配置 ====================

CONFIG = {
    "asr": {
        "chunk_interval": 0.4,  # ASR切片间隔 400ms
    },
    "vad": {
        "silence_threshold": 0.35,  # VAD沉默阈值 350ms
    },
    "speculative_agent": {
        "generation_interval": 0.4,  # 投机生成间隔 400ms
    },
    "strategy_llm": {
        "first_token_latency": 0.3,  # 大模型首包延迟 300ms
        "token_interval": 0.05,      # Token生成间隔 50ms
        "total_generation_time": 2.0, # 总生成时间 2000ms
    },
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
        "char_interval": 0.005,  # 发送字符间隔 5ms
    }
}

# ==================== 数据结构 ====================

class ResponseType(Enum):
    """回复类型"""
    SPECULATIVE = "speculative"  # 投机接话
    STRATEGIC = "strategic"      # 策略回复
    FILLER = "filler"            # 填充语

@dataclass
class ASRChunk:
    """ASR 切片"""
    text: str
    timestamp: float
    is_final: bool

@dataclass
class SpeculativeReply:
    """投机接话候选"""
    text: str
    confidence: float
    timestamp: float
    version: int

# ==================== Mock ASR ====================

class MockASR:
    """模拟实时ASR - 每400ms切片"""
    
    def __init__(self):
        self.chunk_interval = CONFIG['asr']['chunk_interval']
        
    async def stream_recognize(self, user_input: str) -> AsyncIterator[ASRChunk]:
        """模拟流式ASR识别"""
        words = user_input.split()
        start_time = time.time()
        
        # 每400ms返回一部分文字
        for i in range(0, len(words), 2):  # 每次大约2个词
            chunk_text = ' '.join(words[i:i+2])
            await asyncio.sleep(self.chunk_interval)
            
            is_final = (i + 2 >= len(words))
            yield ASRChunk(
                text=chunk_text,
                timestamp=time.time() - start_time,
                is_final=is_final
            )

# ==================== Mock VAD ====================

class MockVAD:
    """模拟VAD沉默检测"""
    
    def __init__(self):
        self.silence_threshold = CONFIG['vad']['silence_threshold']
        self.last_speech_time = None
        
    def update_speech(self):
        """更新最后说话时间"""
        self.last_speech_time = time.time()
        
    def is_silence_detected(self) -> bool:
        """检测是否沉默"""
        if self.last_speech_time is None:
            return False
        silence_duration = time.time() - self.last_speech_time
        return silence_duration >= self.silence_threshold

# ==================== Mock 投机接话Agent ====================

class MockSpeculativeAgent:
    """模拟投机接话Agent - 每400ms生成候选"""
    
    def __init__(self):
        self.version = 0
        self.candidates = [
            "嗯，我在听...",
            "好的，我了解了...",
            "明白了，您请继续说...",
            "我理解您的意思...",
        ]
        
    async def generate_candidate(self, partial_text: str) -> SpeculativeReply:
        """生成候选接话"""
        self.version += 1
        
        # 根据已听到的内容选择合适的接话
        if "逾期" in partial_text or "还款" in partial_text:
            candidate = "好的，我了解您的情况..."
        elif "问" in partial_text or "咨询" in partial_text:
            candidate = "嗯，请您说..."
        else:
            # 轮流使用预设候选
            candidate = self.candidates[self.version % len(self.candidates)]
            
        return SpeculativeReply(
            text=candidate,
            confidence=0.8,
            timestamp=time.time(),
            version=self.version
        )

# ==================== Mock 策略大模型 ====================

class MockStrategyLLM:
    """模拟策略大模型 - 2000ms生成完整回复"""
    
    def __init__(self):
        self.first_token_latency = CONFIG['strategy_llm']['first_token_latency']
        self.token_interval = CONFIG['strategy_llm']['token_interval']
        
    async def generate_stream(self, user_input: str) -> AsyncIterator[str]:
        """流式生成策略回复"""
        # 首包延迟
        await asyncio.sleep(self.first_token_latency)
        
        # 根据输入生成回复
        if "逾期" in user_input:
            response = "我理解您的困难。根据系统记录，您的账户目前有300元逾期未还。为了避免影响您的个人征信，建议您今天下午两点前处理一下。我们也可以协商还款方案，您看方便的话什么时候能处理呢？"
        elif "还款" in user_input:
            response = "好的，感谢您的配合。请问您打算什么时候还款呢？如果遇到困难，我们也可以申请分期还款。"
        else:
            response = f"针对您提到的问题，我需要进一步核实。请您稍等，我帮您查询一下相关信息，很快就能给您答复。"
            
        # 流式输出
        for char in response:
            yield char
            await asyncio.sleep(self.token_interval)

# ==================== Response Dispatcher ====================

class ResponseDispatcher:
    """响应调度器 - 决定播放什么"""
    
    def __init__(self):
        self.current_speculative: Optional[SpeculativeReply] = None
        
    async def decide_response(
        self, 
        full_text: str,
        latest_speculative: Optional[SpeculativeReply],
        vad_silent: bool
    ) -> tuple[ResponseType, any]:
        """
        决定使用哪种回复
        
        Returns:
            (response_type, content)
        """
        
        if not vad_silent:
            # 用户还在说话，继续投机
            return (ResponseType.SPECULATIVE, latest_speculative)
        
        # VAD检测到沉默 >= 350ms
        print(f"\n  🎯 VAD检测到沉默，开始决策...")
        
        # 决策：优先使用策略回复，如果生成太慢则用接话兜底
        # 这里简化为直接返回策略回复
        return (ResponseType.STRATEGIC, full_text)

# ==================== 双向TTS (覆盖式) ====================

class CoveringTTSManager:
    """覆盖式TTS管理器 - 支持stop机制"""
    
    def __init__(self):
        self.websocket = None
        self.current_session_id = None
        self.current_request_id = None
        
    async def connect(self):
        """连接TTS服务"""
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
        print("✅ TTS WebSocket 连接已建立")
        
    async def close(self):
        if self.websocket:
            await finish_connection(self.websocket)
            await self.websocket.close()
            
    async def start_new_session(self):
        """开始新会话"""
        self.current_session_id = str(uuid.uuid4())
        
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
        
        start_req = copy.deepcopy(base_request)
        start_req["event"] = EventType.StartSession
        
        await start_session(self.websocket, json.dumps(start_req).encode(), self.current_session_id)
        await wait_for_event(self.websocket, MsgType.FullServerResponse, EventType.SessionStarted)
        
        return base_request
        
    async def send_text_stream(self, text_iterator: AsyncIterator[str], base_request: dict, player):
        """发送文本流并接收音频"""
        first_char_time = None
        first_audio_time = None
        
        async def send_chars():
            nonlocal first_char_time
            async for text_chunk in text_iterator:
                if not text_chunk:
                    continue
                    
                if first_char_time is None:
                    first_char_time = time.time()
                    
                for char in text_chunk:
                    req = copy.deepcopy(base_request)
                    req["event"] = EventType.TaskRequest
                    req["req_params"]["text"] = char
                    await task_request(self.websocket, json.dumps(req).encode(), self.current_session_id)
                    await asyncio.sleep(CONFIG['volcengine']['char_interval'])
                    
            await finish_session(self.websocket, self.current_session_id)
            
        send_task = asyncio.create_task(send_chars())
        
        try:
            while True:
                msg = await receive_message(self.websocket)
                
                if msg.type == MsgType.FullServerResponse:
                    if msg.event == EventType.SessionFinished:
                        break
                elif msg.type == MsgType.AudioOnlyServer:
                    if first_audio_time is None:
                        first_audio_time = time.time()
                        latency = (first_audio_time - first_char_time) * 1000 if first_char_time else 0
                        print(f"  🎵 TTS首包音频延迟: {latency:.1f}ms")
                        
                    player.feed(msg.payload)
                    
        except Exception as e:
            print(f"  ❌ TTS错误: {e}")
            
        await send_task
        
        return first_audio_time, first_char_time

# ==================== 音频播放器 ====================

class StreamingAudioPlayer:
    """流式音频播放器"""
    
    def __init__(self):
        self.process = None
        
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
            except BrokenPipeError:
                pass
                
    def stop(self):
        if self.process:
            if self.process.stdin:
                self.process.stdin.close()
            self.process.terminate()
            self.process.wait()

# ==================== 主流程 ====================

class GenerativeOutboundEngine:
    """生成式外呼引擎"""
    
    def __init__(self):
        self.asr = MockASR()
        self.vad = MockVAD()
        self.speculative_agent = MockSpeculativeAgent()
        self.strategy_llm = MockStrategyLLM()
        self.dispatcher = ResponseDispatcher()
        self.tts = CoveringTTSManager()
        self.player = StreamingAudioPlayer()
        
    async def initialize(self):
        """初始化"""
        await self.tts.connect()
        self.player.start()
        
    async def cleanup(self):
        """清理"""
        await self.tts.close()
        self.player.stop()
        
    async def process_conversation_turn(self, user_input: str):
        """处理一轮对话"""
        print(f"\n{'='*60}")
        print(f"💬 用户输入: {user_input}")
        print(f"{'='*60}")
        
        turn_start_time = time.time()
        
        # 累积的ASR文本
        accumulated_text = ""
        latest_speculative = None
        
        # 启动投机生成任务
        async def speculative_loop():
            nonlocal latest_speculative
            while True:
                await asyncio.sleep(CONFIG['speculative_agent']['generation_interval'])
                if accumulated_text:
                    latest_speculative = await self.speculative_agent.generate_candidate(accumulated_text)
                    print(f"  🔄 投机生成 v{latest_speculative.version}: {latest_speculative.text}")
                    
        speculative_task = asyncio.create_task(speculative_loop())
        
        # 模拟ASR流式识别
        async for chunk in self.asr.stream_recognize(user_input):
            accumulated_text += " " + chunk.text
            self.vad.update_speech()
            print(f"  📝 ASR切片: {chunk.text} (累积: {accumulated_text.strip()})")
            
            if chunk.is_final:
                # 用户说完了，等待VAD沉默检测
                print(f"  ⏳ 等待VAD沉默检测...")
                await asyncio.sleep(CONFIG['vad']['silence_threshold'])
                break
                
        # 停止投机生成
        speculative_task.cancel()
        
        # VAD检测到沉默
        vad_detect_time = time.time()
        vad_latency = (vad_detect_time - turn_start_time) * 1000
        print(f"\n  ⏱️  VAD沉默检测完成: +{vad_latency:.1f}ms")
        
        # Response Dispatcher决策
        response_type, content = await self.dispatcher.decide_response(
            accumulated_text.strip(),
            latest_speculative,
            True
        )
        
        decision_time = time.time()
        decision_latency = (decision_time - vad_detect_time) * 1000
        print(f"  ⏱️  Response决策完成: +{decision_latency:.1f}ms")
        
        if response_type == ResponseType.STRATEGIC:
            # 策略大模型生成
            print(f"\n  🧠 启动策略大模型生成...")
            
            # 生成流式文本
            text_stream = self.strategy_llm.generate_stream(content)
            
            # TTS合成并播放
            base_request = await self.tts.start_new_session()
            print(f"  📤 开始TTS合成: ", end="", flush=True)
            
            tts_start_time = time.time()
            first_audio_time, first_char_time = await self.tts.send_text_stream(
                text_stream, 
                base_request, 
                self.player
            )
            
            # 计算总延迟
            total_latency = (first_audio_time - turn_start_time) * 1000 if first_audio_time else 0
            
            print(f"\n\n  🎯 本轮对话完成:")
            print(f"     ├─ VAD检测: {vad_latency:.1f}ms")
            print(f"     ├─ 决策延迟: {decision_latency:.1f}ms")
            print(f"     ├─ TTS首包: {(first_audio_time - first_char_time)*1000:.1f}ms" if first_audio_time else "")
            print(f"     └─ 🔊 端到端总延迟: {total_latency:.1f}ms")
            print()

# ==================== 主程序 ====================

async def main():
    print("\n" + "="*60)
    print("🚀 生成式外呼架构 - 完整 Mock 实现")
    print("="*60)
    print("目标: 端到端延迟 750~850ms")
    print("输入 'q' 退出")
    print("-" * 60)
    
    engine = GenerativeOutboundEngine()
    
    try:
        await engine.initialize()
        
        # 测试用例
        test_cases = [
            "你好 我想咨询 关于逾期的问题",
            "我现在确实有困难 能不能宽限几天",
            "好的 我今天下午就处理",
        ]
        
        print("\n📋 预设测试用例:")
        for i, case in enumerate(test_cases, 1):
            print(f"   {i}. {case}")
        print()
        
        while True:
            user_input = input("💬 请输入 (或输入数字选择预设): ").strip()
            
            if not user_input:
                continue
            if user_input.lower() == 'q':
                break
                
            # 检查是否是数字（选择预设）
            if user_input.isdigit():
                idx = int(user_input) - 1
                if 0 <= idx < len(test_cases):
                    user_input = test_cases[idx]
                else:
                    print("无效的选项")
                    continue
                    
            await engine.process_conversation_turn(user_input)
            
    except KeyboardInterrupt:
        print("\n👋 用户中断")
    except Exception as e:
        print(f"\n❌ 发生错误: {e}")
        import traceback
        traceback.print_exc()
    finally:
        await engine.cleanup()
        print("👋 程序已退出")

if __name__ == "__main__":
    asyncio.run(main())
