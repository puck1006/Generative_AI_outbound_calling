#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
生成式外呼架构 v4 - 真实投机架构Mock
关键特性：
1. ASR每400ms切片
2. 每次切片触发投机接话Agent（300ms生成 + 5ms流式输出）
3. 覆盖式TTS（使用stop机制）
4. VAD静音350ms触发
5. 触发时立即使用最新TTS（可能正在生成）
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
        "char_interval": 0.005,  # TTS发送字符间隔 5ms
    },
    "architecture": {
        "asr_chunk_interval": 0.4,          # ASR切片间隔 400ms
        "vad_silence_threshold": 0.35,      # VAD沉默阈值 350ms
        "agent_generation_time": 0.3,       # Agent生成耗时 300ms
        "agent_stream_interval": 0.005,     # Agent流式输出间隔 5ms
        "strategy_generation_time": 0.3,    # 策略LLM生成耗时 300ms
        "strategy_stream_interval": 0.005,  # 策略流式输出间隔 5ms
    }
}

# ==================== 数据结构 ====================

@dataclass
class ASRChunk:
    """ASR切片"""
    text: str
    timestamp: float
    chunk_index: int

@dataclass
class SpeculativeCandidate:
    """投机候选"""
    version: int
    text: str
    timestamp: float
    tts_session_id: Optional[str] = None
    is_generating: bool = False

# ==================== Mock ASR ====================

class MockASR:
    """模拟实时ASR"""
    
    def __init__(self):
        self.chunk_interval = CONFIG['architecture']['asr_chunk_interval']
        
    async def simulate_speech(self, user_input: str) -> AsyncIterator[ASRChunk]:
        """模拟用户说话，每400ms返回一个切片"""
        words = user_input.split()
        words_per_chunk = max(1, len(words) // 3)  # 分成约3个切片
        
        chunk_index = 0
        for i in range(0, len(words), words_per_chunk):
            chunk_words = words[i:i+words_per_chunk]
            chunk_text = ' '.join(chunk_words)
            
            if chunk_index > 0:  # 第一个切片立即返回
                await asyncio.sleep(self.chunk_interval)
                
            yield ASRChunk(
                text=chunk_text,
                timestamp=time.time(),
                chunk_index=chunk_index
            )
            chunk_index += 1

# ==================== Mock VAD ====================

class MockVAD:
    """模拟VAD沉默检测"""
    
    def __init__(self):
        self.silence_threshold = CONFIG['architecture']['vad_silence_threshold']
        self.last_speech_time = None
        
    def on_speech(self):
        """收到语音"""
        self.last_speech_time = time.time()
        
    async def wait_for_silence(self) -> float:
        """等待沉默，返回沉默持续时间"""
        await asyncio.sleep(self.silence_threshold)
        if self.last_speech_time:
            return time.time() - self.last_speech_time
        return 0

# ==================== Mock 投机接话Agent ====================

class SpeculativeAgent:
    """投机接话Agent"""
    
    def __init__(self):
        self.templates = [
            "嗯，我在听...",
            "好的，您继续说...",
            "明白了...",
            "我了解了..."
        ]
        
    async def generate_reply(self, partial_input: str, version: int) -> AsyncIterator[str]:
        """
        生成接话
        300ms生成时间 + 5ms间隔流式输出
        """
        # 模拟生成耗时
        await asyncio.sleep(CONFIG['architecture']['agent_generation_time'])
        
        # 根据输入选择回复
        if "逾期" in partial_input or "还款" in partial_input:
            reply = "好的，关于还款的事情..."
        elif "困难" in partial_input or "宽限" in partial_input:
            reply = "我理解您的情况..."
        else:
            reply = self.templates[version % len(self.templates)]
            
        # 流式输出
        for char in reply:
            yield char
            await asyncio.sleep(CONFIG['architecture']['agent_stream_interval'])

# ==================== Mock 策略LLM ====================

class StrategyLLM:
    """策略大模型"""
    
    async def generate_reply(self, full_input: str) -> AsyncIterator[str]:
        """
        生成策略回复
        300ms生成时间 + 5ms间隔流式输出
        """
        # 模拟生成耗时
        await asyncio.sleep(CONFIG['architecture']['strategy_generation_time'])
        
        # 生成回复
        if "逾期" in full_input or "咨询" in full_input:
            response = "我理解您的困难。根据系统记录，您的账户目前有300元逾期未还。为了避免影响您的个人征信，建议您今天下午两点前处理一下。"
        elif "宽限" in full_input or "困难" in full_input:
            response = "我理解您的情况。这样吧，我帮您申请延期三天，您看可以吗？但需要您承诺在周五前处理完毕。"
        elif "好的" in full_input or "下午" in full_input:
            response = "好的，感谢您的配合。我已经为您做好记录了。请您务必按时处理。"
        else:
            response = "好的，我理解了。请您稍等，我帮您核实一下具体情况。"
            
        # 流式输出
        for char in response:
            yield char
            await asyncio.sleep(CONFIG['architecture']['strategy_stream_interval'])

# ==================== 覆盖式TTS管理器 ====================

class CoveringTTSManager:
    """覆盖式TTS管理器 - 支持投机覆盖"""
    
    def __init__(self, websocket):
        self.websocket = websocket
        self.current_session: Optional[dict] = None
        
    async def start_speculative_synthesis(
        self, 
        text_stream: AsyncIterator[str],
        player,
        version: int
    ) -> dict:
        """
        启动投机合成
        如果有正在进行的会话，先停止它（覆盖）
        
        Returns:
            包含session信息和性能数据的字典
        """
        session_id = str(uuid.uuid4())
        
        print(f"    🎤 TTS v{version} 开始合成...")
        
        # 如果有正在进行的会话，停止它
        if self.current_session and self.current_session.get('is_active'):
            old_version = self.current_session.get('version')
            print(f"    🛑 停止 TTS v{old_version}（被v{version}覆盖）")
            await finish_session(self.websocket, self.current_session['session_id'])
            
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
        
        # 开始新会话
        start_req = copy.deepcopy(base_request)
        start_req["event"] = EventType.StartSession
        
        session_start_time = time.time()
        
        await start_session(self.websocket, json.dumps(start_req).encode(), session_id)
        await wait_for_event(self.websocket, MsgType.FullServerResponse, EventType.SessionStarted)
        
        # 记录当前会话
        self.current_session = {
            'session_id': session_id,
            'version': version,
            'is_active': True,
            'start_time': session_start_time,
            'base_request': base_request
        }
        
        first_char_time = None
        first_audio_time = None
        chars_sent = 0
        audio_buffer = bytearray()
        
        # 异步发送文本
        async def send_text():
            nonlocal first_char_time, chars_sent
            
            async for char in text_stream:
                if not char:
                    continue
                    
                if first_char_time is None:
                    first_char_time = time.time()
                    
                req = copy.deepcopy(base_request)
                req["event"] = EventType.TaskRequest
                req["req_params"]["text"] = char
                
                await task_request(self.websocket, json.dumps(req).encode(), session_id)
                await asyncio.sleep(CONFIG['volcengine']['char_interval'])
                
                chars_sent += 1
                
            await finish_session(self.websocket, session_id)
            
            if self.current_session and self.current_session['session_id'] == session_id:
                self.current_session['is_active'] = False
                
        send_task = asyncio.create_task(send_text())
        
        # 接收音频
        audio_chunks = 0
        try:
            while True:
                msg = await receive_message(self.websocket)
                
                if msg.type == MsgType.FullServerResponse:
                    if msg.event == EventType.SessionFinished:
                        break
                elif msg.type == MsgType.AudioOnlyServer:
                    if first_audio_time is None:
                        first_audio_time = time.time()
                        tts_latency = (first_audio_time - first_char_time) * 1000 if first_char_time else 0
                        print(f"    🎵 TTS v{version} 首包: {tts_latency:.0f}ms")
                        
                    player.feed(msg.payload)
                    audio_buffer.extend(msg.payload)
                    audio_chunks += 1
                    
        except Exception as e:
            print(f"    ❌ TTS v{version} 错误: {e}")
            
        await send_task
        
        # 计算指标
        total_time = (time.time() - session_start_time) * 1000
        tts_latency = (first_audio_time - first_char_time) * 1000 if first_audio_time and first_char_time else 0
        
        return {
            'session_id': session_id,
            'version': version,
            'total_time': total_time,
            'tts_latency': tts_latency,
            'chars_sent': chars_sent,
            'audio_chunks': audio_chunks,
            'first_audio_time': first_audio_time,
            'audio_buffer': bytes(audio_buffer)
        }

# ==================== 音频播放器 ====================

class AudioPlayer:
    """音频播放器"""
    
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
            print("❌ 未找到 mpg123")
            raise
            
    def feed(self, data):
        if self.process and self.process.stdin:
            try:
                self.process.stdin.write(data)
                self.process.stdin.flush()
            except:
                pass
                
    def stop(self):
        if self.process:
            if self.process.stdin:
                self.process.stdin.close()
            self.process.terminate()
            self.process.wait()

# ==================== 生成式外呼引擎 ====================

class GenerativeOutboundEngine:
    """生成式外呼引擎 - 投机架构"""
    
    def __init__(self, websocket):
        self.websocket = websocket
        self.asr = MockASR()
        self.vad = MockVAD()
        self.speculative_agent = SpeculativeAgent()
        self.strategy_llm = StrategyLLM()
        self.tts = CoveringTTSManager(websocket)
        self.player = AudioPlayer()
        
    def start_player(self):
        self.player.start()
        
    def stop_player(self):
        self.player.stop()
        
    async def process_conversation(self, user_input: str):
        """处理一轮对话 - 完整投机流程"""
        print(f"\n{'='*70}")
        print(f"💬 用户说: {user_input}")
        print(f"{'='*70}\n")
        
        conversation_start = time.time()
        accumulated_text = ""
        speculative_version = 0
        latest_candidate: Optional[SpeculativeCandidate] = None
        tts_tasks = []
        
        print("🎙️  用户开始说话，ASR实时识别中...\n")
        
        # 阶段1: ASR切片 + 投机生成循环
        async for chunk in self.asr.simulate_speech(user_input):
            chunk_time = (chunk.timestamp - conversation_start) * 1000
            accumulated_text += " " + chunk.text
            self.vad.on_speech()
            
            print(f"  📝 [+{chunk_time:.0f}ms] ASR切片#{chunk.chunk_index}: {chunk.text}")
            print(f"     累积文本: {accumulated_text.strip()}")
            
            # 🔥 启动投机接话Agent
            speculative_version += 1
            print(f"  🧠 投机生成 v{speculative_version} 启动...")
            
            # 生成接话文本流
            reply_stream = self.speculative_agent.generate_reply(
                accumulated_text.strip(),
                speculative_version
            )
            
            # 🎤 启动覆盖式TTS（异步）
            tts_task = asyncio.create_task(
                self.tts.start_speculative_synthesis(
                    reply_stream,
                    self.player,
                    speculative_version
                )
            )
            tts_tasks.append(tts_task)
            
            latest_candidate = SpeculativeCandidate(
                version=speculative_version,
                text="",  # 文本会流式生成
                timestamp=time.time(),
                is_generating=True
            )
            
            print()
        
        # 阶段2: VAD沉默检测
        print(f"  ⏳ 用户停止说话，等待VAD确认...")
        silence_duration = await self.vad.wait_for_silence()
        vad_trigger_time = time.time()
        vad_latency = (vad_trigger_time - conversation_start) * 1000
        
        print(f"  ✅ [+{vad_latency:.0f}ms] VAD检测到沉默 ({silence_duration*1000:.0f}ms)\n")
        
        # 阶段3: 使用最新候选（可能正在生成）
        if latest_candidate:
            print(f"  🎯 使用投机候选 v{latest_candidate.version}")
            print(f"     状态: {'正在生成中' if latest_candidate.is_generating else '已完成'}")
            
            # 等待最新的TTS任务完成
            if tts_tasks:
                latest_tts_result = await tts_tasks[-1]
                
                playback_start_time = latest_tts_result.get('first_audio_time', time.time())
                if playback_start_time:
                    playback_latency = (playback_start_time - conversation_start) * 1000
                    print(f"  🔊 [+{playback_latency:.0f}ms] 开始播放接话！\n")
        
        # 等待接话播放完成（简化估算）
        await asyncio.sleep(1.5)
        
        # 阶段4: 策略LLM生成正式回复
        print(f"  🧠 策略LLM开始生成正式回复...")
        strategy_stream = self.strategy_llm.generate_reply(accumulated_text.strip())
        
        # TTS合成正式回复
        strategy_result = await self.tts.start_speculative_synthesis(
            strategy_stream,
            self.player,
            version=999  # 标记为策略回复
        )
        
        print(f"  🔊 正式回复播放中...\n")
        
        # 等待播放完成
        await asyncio.sleep(2)
        
        # 总结
        total_time = (time.time() - conversation_start) * 1000
        print(f"  {'─'*60}")
        print(f"  🎯 本轮性能总结:")
        print(f"     ├─ 总对话时长: {total_time:.0f}ms")
        print(f"     ├─ VAD触发时间: {vad_latency:.0f}ms")
        print(f"     ├─ 投机版本数: {speculative_version}")
        print(f"     └─ ✅ 投机架构成功！")
        print(f"  {'─'*60}\n")

# ==================== 主程序 ====================

async def main():
    print("\n" + "="*70)
    print("🚀 生成式外呼架构 v4 - 真实投机架构Mock")
    print("="*70)
    print("核心特性:")
    print("  • ASR每400ms切片")
    print("  • 每次切片触发投机接话（300ms生成 + 5ms流式输出）")
    print("  • 覆盖式TTS（stop机制）")
    print("  • VAD静音350ms触发")
    print("  • 策略LLM（300ms生成 + 5ms流式输出）")
    print("-" * 70)
    
    # 建立WebSocket连接
    print("\n🔌 正在建立TTS WebSocket连接...")
    connection_start = time.time()
    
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
    
    websocket = await websockets.connect(
        endpoint,
        additional_headers=headers,
        max_size=10 * 1024 * 1024,
        ssl=ssl_context
    )
    
    await start_connection(websocket)
    await wait_for_event(websocket, MsgType.FullServerResponse, EventType.ConnectionStarted)
    
    connection_time = (time.time() - connection_start) * 1000
    print(f"✅ WebSocket连接已建立! 耗时: {connection_time:.0f}ms\n")
    
    # 创建引擎
    engine = GenerativeOutboundEngine(websocket)
    engine.start_player()
    
    # 测试用例
    test_cases = [
        "我想咨询关于逾期的问题",
        "我现在确实有困难能不能宽限几天",
        "好的我今天下午就处理",
    ]
    
    print("📋 预设测试用例:")
    for i, case in enumerate(test_cases, 1):
        print(f"   {i}. {case}")
    print("\n输入 'q' 退出")
    print("=" * 70)
    
    try:
        while True:
            user_input = input("\n💬 请输入 (或数字): ").strip()
            
            if not user_input:
                continue
            if user_input.lower() == 'q':
                break
                
            if user_input.isdigit():
                idx = int(user_input) - 1
                if 0 <= idx < len(test_cases):
                    user_input = test_cases[idx]
                else:
                    print("  ⚠️  无效选项")
                    continue
                    
            await engine.process_conversation(user_input)
            
    except KeyboardInterrupt:
        print("\n\n👋 用户中断")
    except Exception as e:
        print(f"\n❌ 发生错误: {e}")
        import traceback
        traceback.print_exc()
    finally:
        print("\n🔌 正在关闭连接...")
        engine.stop_player()
        
        await finish_connection(websocket)
        await wait_for_event(websocket, MsgType.FullServerResponse, EventType.ConnectionFinished)
        await websocket.close()
        
        print("✅ 连接已关闭")
        print("👋 程序退出\n")

if __name__ == "__main__":
    asyncio.run(main())
