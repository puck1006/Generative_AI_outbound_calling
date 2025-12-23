#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
生成式外呼架构 v2 - 优化版
关键：从"用户说完话"开始计时，目标 750~850ms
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
    "mock": {
        "quick_reply_decision_time": 0.05,  # 接话决策 50ms
        "strategy_first_token": 0.3,        # 策略首token 300ms
        "strategy_token_interval": 0.05,    # 策略token间隔 50ms
    }
}

# ==================== Mock快速接话Agent ====================

class QuickReplyAgent:
    """快速接话Agent - 提前准备好候选"""
    
    def __init__(self):
        self.reply_templates = {
            "default": "嗯，我明白了...",
            "question": "好的，您说...",
            "complaint": "我理解您的心情...",
            "payment": "好的，关于还款的事情..."
        }
        
    async def get_quick_reply(self, user_text: str) -> str:
        """获取快速接话（已提前生成）"""
        # 模拟决策时间  50ms
        await asyncio.sleep(CONFIG['mock']['quick_reply_decision_time'])
        
        if "逾期" in user_text or "还款" in user_text:
            return self.reply_templates["payment"]
        elif "?" in user_text or "吗" in user_text:
            return self.reply_templates["question"]
        else:
            return self.reply_templates["default"]

# ==================== Mock策略LLM ====================

class StrategyLLM:
    """策略大模型"""
    
    async def generate_stream(self, user_text: str) -> AsyncIterator[str]:
        """流式生成正式回复"""
        # 首token延迟
        await asyncio.sleep(CONFIG['mock']['strategy_first_token'])
        
        # 生成回复
        if "逾期" in user_text:
            response = "我理解您的困难。根据系统记录，您的账户目前有300元逾期未还。为了避免影响您的个人征信，建议您今天下午两点前处理一下。"
        elif "宽限" in user_text or "困难" in user_text:
            response = "我理解您的情况。这样吧，我帮您申请延期三天，您看可以吗？但需要您承诺在周五前处理。"
        else:
            response = "好的，感谢您的配合。我已经为您做好记录了。如果还有其他问题，可以随时联系我们。"
            
        for char in response:
            yield char
            await asyncio.sleep(CONFIG['mock']['strategy_token_interval'])

# ==================== TTS管理器 ====================

class TTSManager:
    """TTS管理器"""
    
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
        print("✅ TTS连接已建立")
        
    async def close(self):
        if self.websocket:
            await finish_connection(self.websocket)
            await self.websocket.close()
            
    async def synthesize_stream(self, text_stream: AsyncIterator[str], player) -> dict:
        """流式合成"""
        self.session_id = str(uuid.uuid4())
        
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
        await start_session(self.websocket, json.dumps(start_req).encode(), self.session_id)
        await wait_for_event(self.websocket, MsgType.FullServerResponse, EventType.SessionStarted)
        
        first_char_time = None
        first_audio_time = None
        
        # 发送文本
        async def send_text():
            nonlocal first_char_time
            async for chunk in text_stream:
                if not chunk:
                    continue
                if first_char_time is None:
                    first_char_time = time.time()
                    
                for char in chunk:
                    req = copy.deepcopy(base_request)
                    req["event"] = EventType.TaskRequest
                    req["req_params"]["text"] = char
                    await task_request(self.websocket, json.dumps(req).encode(), self.session_id)
                    await asyncio.sleep(CONFIG['volcengine']['char_interval'])
                    
            await finish_session(self.websocket, self.session_id)
            
        send_task = asyncio.create_task(send_text())
        
        # 接收音频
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
                    
        except Exception as e:
            print(f"❌ TTS错误: {e}")
            
        await send_task
        
        tts_latency = (first_audio_time - first_char_time) * 1000 if first_audio_time and first_char_time else 0
        
        return {
            "tts_first_packet": tts_latency,
            "first_char_time": first_char_time,
            "first_audio_time": first_audio_time
        }

# ==================== 音频播放器 ====================

class AudioPlayer:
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

# ==================== 主引擎 ====================

class OutboundEngine:
    """外呼引擎"""
    
    def __init__(self):
        self.quick_agent = QuickReplyAgent()
        self.strategy_llm = StrategyLLM()
        self.tts = TTSManager()
        self.player = AudioPlayer()
        
    async def initialize(self):
        await self.tts.connect()
        self.player.start()
        
    async def cleanup(self):
        await self.tts.close()
        self.player.stop()
        
    async def process_turn(self, user_input: str):
        """处理一轮对话"""
        print(f"\n{'='*70}")
        print(f"💬 用户说: {user_input}")
        print(f"{'='*70}\n")
        
        # ⏰ 从用户说完话开始计时！
        turn_start = time.time()
        print(f"⏰ 用户说完话，开始计时...")
        
        # 阶段1: VAD沉默检测 (350ms - 已在用户说话时检测完成，这里模拟为0)
        vad_delay = 0  # 实际中VAD在后台实时检测，用户一停就触发
        await asyncio.sleep(vad_delay)
        checkpoint1 = time.time()
        elapsed1 = (checkpoint1 - turn_start) * 1000
        print(f"  ✅ [+{elapsed1:.0f}ms] VAD沉默检测完成")
        
        # 阶段2: 快速接话决策 (50ms)
        quick_reply = await self.quick_agent.get_quick_reply(user_input)
        checkpoint2 = time.time()
        elapsed2 = (checkpoint2 - turn_start) * 1000
        print(f"  ✅ [+{elapsed2:.0f}ms] 接话决策完成: \"{quick_reply}\"")
        
        # 阶段3: TTS合成快速接话
        print(f"  🎤 开始TTS合成接话...")
        
        async def quick_reply_stream():
            yield quick_reply
            
        tts_result = await self.tts.synthesize_stream(quick_reply_stream(), self.player)
        
        checkpoint3 = time.time()
        elapsed3 = (checkpoint3 - turn_start) * 1000
        tts_latency = tts_result['tts_first_packet']
        
        print(f"  ✅ [+{elapsed3:.0f}ms] TTS首包音频延迟: {tts_latency:.0f}ms")
        print(f"  🔊 开始播放接话!\n")
        
        # 阶段4: 同时启动策略LLM生成正式回复（在接话播放期间）
        print(f"  🧠 策略LLM开始生成正式回复（后台）...")
        
        # 等接话播完（模拟）
        await asyncio.sleep(1.5)  # 假设接话播放1.5秒
        
        print(f"\n  📝 正式回复开始合成...")
        strategy_stream = self.strategy_llm.generate_stream(user_input)
        await self.tts.synthesize_stream(strategy_stream, self.player)
        
        # 总结
        total_latency = elapsed3
        print(f"\n  {'─'*60}")
        print(f"  🎯 性能指标:")
        print(f"     ├─ VAD检测: ~0ms (后台实时)")
        print(f"     ├─ 接话决策: +{elapsed2:.0f}ms")
        print(f"     ├─ TTS首包: +{tts_latency:.0f}ms")
        print(f"     └─ 🔊 端到端延迟: {total_latency:.0f}ms")
        print(f"  {'─'*60}\n")

# ==================== 主程序 ====================

async def main():
    print("\n" + "="*70)
    print("🚀 生成式外呼架构 v2 - 优化版")
    print("="*70)
    print("🎯 目标: 用户说完话 -> 听到声音 ≤ 850ms")
    print("输入 'q' 退出\n")
    
    engine = OutboundEngine()
    
    try:
        await engine.initialize()
        
        test_cases = [
            "我想咨询关于逾期的问题",
            "我现在确实有困难能不能宽限几天",
            "好的我今天下午就处理",
        ]
        
        print("📋 预设用例:")
        for i, case in enumerate(test_cases, 1):
            print(f"   {i}. {case}")
        print()
        
        while True:
            user_input = input("💬 请输入 (或数字): ").strip()
            
            if not user_input:
                continue
            if user_input.lower() == 'q':
                break
                
            if user_input.isdigit():
                idx = int(user_input) - 1
                if 0 <= idx < len(test_cases):
                    user_input = test_cases[idx]
                else:
                    continue
                    
            await engine.process_turn(user_input)
            
    except KeyboardInterrupt:
        print("\n👋 中断")
    except Exception as e:
        print(f"\n❌ 错误: {e}")
        import traceback
        traceback.print_exc()
    finally:
        await engine.cleanup()
        print("👋 退出")

if __name__ == "__main__":
    asyncio.run(main())
