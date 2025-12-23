#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
生成式外呼架构 v3 - 修复版
关键修复：正确的WebSocket连接管理（复用连接，每次新会话）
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
from typing import AsyncIterator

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
    "timing": {
        "vad_silence_threshold": 0.35,      # VAD沉默阈值 350ms
        "quick_reply_decision": 0.05,       # 接话决策 50ms
        "strategy_first_token": 0.3,        # 策略首token 300ms
        "strategy_token_interval": 0.05,    # Token间隔 50ms
    }
}

# ==================== Mock 快速接话Agent ====================

class QuickReplyAgent:
    """快速接话Agent"""
    
    def __init__(self):
        self.templates = {
            "payment": "好的，关于还款的事情...",
            "question": "嗯，您说...",
            "complaint": "我理解您的心情...",
            "default": "嗯，我明白了..."
        }
        
    async def decide_reply(self, user_input: str) -> str:
        """决策接话内容"""
        await asyncio.sleep(CONFIG['timing']['quick_reply_decision'])
        
        if "逾期" in user_input or "还款" in user_input:
            return self.templates["payment"]
        elif "?" in user_input or "吗" in user_input:
            return self.templates["question"]
        else:
            return self.templates["default"]

# ==================== Mock 策略大模型 ====================

class StrategyLLM:
    """策略大模型"""
    
    async def generate_stream(self, user_input: str) -> AsyncIterator[str]:
        """流式生成"""
        # 首token延迟
        await asyncio.sleep(CONFIG['timing']['strategy_first_token'])
        
        # 生成回复
        if "逾期" in user_input or "咨询" in user_input:
            response = "我理解您的困难。根据系统记录，您的账户目前有300元逾期未还。为了避免影响您的个人征信，建议您今天下午两点前处理一下。我们也可以协商还款方案。"
        elif "宽限" in user_input or "困难" in user_input:
            response = "我理解您的情况。这样吧，我帮您申请延期三天，您看可以吗？但需要您承诺在周五前处理完毕。"
        elif "好的" in user_input or "下午" in user_input:
            response = "好的，感谢您的配合。我已经为您做好记录了。请您务必按时处理，如果还有其他问题，可以随时联系我们。"
        else:
            response = "好的，我理解了。请您稍等，我帮您核实一下具体情况，马上给您答复。"
            
        # 逐字输出
        for char in response:
            yield char
            await asyncio.sleep(CONFIG['timing']['strategy_token_interval'])

# ==================== TTS管理器 (关键修复) ====================

class TTSManager:
    """TTS管理器 - 连接复用"""
    
    def __init__(self, websocket):
        self.websocket = websocket  # 复用外部连接
        
    async def synthesize_text_stream(
        self, 
        text_stream: AsyncIterator[str], 
        player,
        show_text: bool = True
    ) -> dict:
        """
        流式合成文本
        
        Args:
            text_stream: 文本流
            player: 播放器
            show_text: 是否显示合成文本
            
        Returns:
            性能指标字典
        """
        # 每次合成使用新的session_id
        session_id = str(uuid.uuid4())
        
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
        
        # 开始会话
        start_req = copy.deepcopy(base_request)
        start_req["event"] = EventType.StartSession
        
        session_start_time = time.time()
        
        await start_session(self.websocket, json.dumps(start_req).encode(), session_id)
        await wait_for_event(self.websocket, MsgType.FullServerResponse, EventType.SessionStarted)
        
        first_char_time = None
        first_audio_time = None
        chars_sent = 0
        
        # 异步发送文本
        async def send_chars():
            nonlocal first_char_time, chars_sent
            
            if show_text:
                print(f"  📤 合成文本: ", end="", flush=True)
            
            async for chunk in text_stream:
                if not chunk:
                    continue
                    
                for char in chunk:
                    if first_char_time is None:
                        first_char_time = time.time()
                        
                    req = copy.deepcopy(base_request)
                    req["event"] = EventType.TaskRequest
                    req["req_params"]["text"] = char
                    
                    await task_request(self.websocket, json.dumps(req).encode(), session_id)
                    await asyncio.sleep(CONFIG['volcengine']['char_interval'])
                    
                    chars_sent += 1
                    
                    if show_text:
                        print(char, end="", flush=True)
                        
            if show_text:
                print()  # 换行
                
            await finish_session(self.websocket, session_id)
            
        send_task = asyncio.create_task(send_chars())
        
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
                        
                    player.feed(msg.payload)
                    audio_chunks += 1
                    
        except Exception as e:
            print(f"  ❌ TTS错误: {e}")
            
        await send_task
        
        # 计算指标
        session_latency = (first_audio_time - session_start_time) * 1000 if first_audio_time else 0
        tts_latency = (first_audio_time - first_char_time) * 1000 if first_audio_time and first_char_time else 0
        
        return {
            "session_start_time": session_start_time,
            "first_audio_time": first_audio_time,
            "session_latency": session_latency,
            "tts_latency": tts_latency,
            "chars_sent": chars_sent,
            "audio_chunks": audio_chunks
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
            print("❌ 未找到 mpg123，请安装: brew install mpg123")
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

# ==================== 外呼引擎 ====================

class OutboundEngine:
    """外呼引擎"""
    
    def __init__(self, websocket):
        self.websocket = websocket
        self.quick_agent = QuickReplyAgent()
        self.strategy_llm = StrategyLLM()
        self.tts = TTSManager(websocket)
        self.player = AudioPlayer()
        
    def start_player(self):
        self.player.start()
        
    def stop_player(self):
        self.player.stop()
        
    async def process_conversation_turn(self, user_input: str):
        """处理一轮对话"""
        print(f"\n{'='*70}")
        print(f"💬 用户说: {user_input}")
        print(f"{'='*70}\n")
        
        # ⏰ 从用户说完话开始计时
        turn_start = time.time()
        print(f"⏰ 用户说完话，系统开始响应...")
        
        # 阶段1: VAD沉默检测 (实际中在后台进行，这里模拟为立即完成)
        checkpoint_vad = time.time()
        elapsed_vad = (checkpoint_vad - turn_start) * 1000
        print(f"  ✅ [+{elapsed_vad:.0f}ms] VAD沉默检测完成\n")
        
        # 阶段2: 快速接话决策
        print(f"  🧠 快速接话Agent决策中...")
        quick_reply = await self.quick_agent.decide_reply(user_input)
        
        checkpoint_decision = time.time()
        elapsed_decision = (checkpoint_decision - turn_start) * 1000
        print(f"  ✅ [+{elapsed_decision:.0f}ms] 接话决策完成")
        print(f"     接话内容: \"{quick_reply}\"\n")
        
        # 阶段3: TTS合成快速接话
        print(f"  🎤 开始TTS合成接话...")
        
        async def quick_reply_stream():
            yield quick_reply
        
        quick_result = await self.tts.synthesize_text_stream(
            quick_reply_stream(),
            self.player,
            show_text=False
        )
        
        checkpoint_tts = time.time()
        elapsed_tts = (checkpoint_tts - turn_start) * 1000
        
        print(f"  ✅ [+{elapsed_tts:.0f}ms] TTS首包音频")
        print(f"     TTS首包延迟: {quick_result['tts_latency']:.0f}ms")
        print(f"  🔊 开始播放接话!\n")
        
        # 阶段4: 策略大模型生成正式回复（后台进行）
        print(f"  🧠 策略LLM后台生成正式回复...")
        
        # 等接话播完（粗略估算）
        quick_play_duration = len(quick_reply) * 0.15  # 每字约150ms
        await asyncio.sleep(quick_play_duration)
        
        print(f"\n  📝 正式回复合成中...")
        strategy_stream = self.strategy_llm.generate_stream(user_input)
        
        strategy_result = await self.tts.synthesize_text_stream(
            strategy_stream,
            self.player,
            show_text=True
        )
        
        print(f"  🔊 正式回复播放中...\n")
        
        # 等待播放完成（粗略估算）
        strategy_play_duration = strategy_result['chars_sent'] * 0.15
        await asyncio.sleep(strategy_play_duration)
        
        # 总结性能
        print(f"  {'─'*60}")
        print(f"  🎯 本轮性能指标:")
        print(f"     ├─ VAD检测: ~0ms (后台实时)")
        print(f"     ├─ 接话决策: +{elapsed_decision:.0f}ms")
        print(f"     ├─ TTS首包: +{quick_result['tts_latency']:.0f}ms")
        print(f"     ├─ 🔊 端到端延迟: {elapsed_tts:.0f}ms")
        print(f"     └─ 目标达成: {'✅' if elapsed_tts < 850 else '❌ 需优化'}")
        print(f"  {'─'*60}\n")

# ==================== 主程序 ====================

async def main():
    print("\n" + "="*70)
    print("🚀 生成式外呼架构 v3 - 完整Mock实现（修复版）")
    print("="*70)
    print("🎯 目标: 用户说完话 -> 听到声音 ≤ 850ms")
    print("💡 关键: WebSocket连接复用 + 正确的会话管理")
    print("-" * 70)
    
    # 建立WebSocket连接（只建立一次）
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
    engine = OutboundEngine(websocket)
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
            user_input = input("\n💬 请输入 (或数字选择预设): ").strip()
            
            if not user_input:
                continue
            if user_input.lower() == 'q':
                break
                
            # 检查是否选择预设
            if user_input.isdigit():
                idx = int(user_input) - 1
                if 0 <= idx < len(test_cases):
                    user_input = test_cases[idx]
                else:
                    print("  ⚠️  无效选项")
                    continue
                    
            await engine.process_conversation_turn(user_input)
            
    except KeyboardInterrupt:
        print("\n\n👋 用户中断")
    except Exception as e:
        print(f"\n❌ 发生错误: {e}")
        import traceback
        traceback.print_exc()
    finally:
        # 清理资源
        print("\n🔌 正在关闭连接...")
        engine.stop_player()
        
        await finish_connection(websocket)
        await wait_for_event(websocket, MsgType.FullServerResponse, EventType.ConnectionFinished)
        await websocket.close()
        
        print("✅ 连接已关闭")
        print("👋 程序退出\n")

if __name__ == "__main__":
    asyncio.run(main())
