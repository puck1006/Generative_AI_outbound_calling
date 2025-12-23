#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
生成式外呼 v4.Final - 连接复用 + 优化文案版本
参考 streaming_interactive.py 的成功模式
"""

import asyncio
import websockets
import json
import uuid
import time
import subprocess
import ssl
import sys
import os
import copy
from typing import Dict, AsyncIterator
from dataclasses import dataclass

# 添加 protocols 模块路径
sys.path.insert(0, os.path.join(os.path.dirname(__file__), 'volcengine_bidirection_demo (1)'))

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
        "asr_chunk_interval": 0.2,
        "vad_silence_threshold": 0.35,
        "agent_generation_time": 0.1,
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
            step = max(1, len(user_input) // 3)
            for i in range(0, len(user_input), step):
                chunks_text.append(user_input[:i+step])
        
        if chunks_text[-1] != user_input:
            chunks_text.append(user_input)
            
        unique_chunks = []
        seen = set()
        for c in chunks_text:
            if c not in seen:
                unique_chunks.append(c)
                seen.add(c)

        for i, text in enumerate(unique_chunks):
            if i > 0:
                await asyncio.sleep(CONFIG['architecture']['asr_chunk_interval'])
            yield ASRChunk(text, time.time(), i)

class SpeculativeAgent:
    async def generate_reply_text(self, partial_input: str, version: int) -> str:
        await asyncio.sleep(CONFIG['architecture']['agent_generation_time'])
        if "逾期" in partial_input: 
            return "好的，关于您提到的逾期还款这个问题，我这边帮您查询一下系统记录..."
        if "困难" in partial_input: 
            return "我理解您现在的困难情况，关于延期还款的申请，我来看看目前的政策..."
        if "下午" in partial_input: 
            return "好的，那您今天下午处理完之后，麻烦留意一下短信通知..."
        return "嗯，我在听，您请继续说，我这边正在记录您的需求..."

class StrategyLLM:
    async def generate_reply(self, full_input: str) -> str:
        await asyncio.sleep(1.5)
        if "逾期" in full_input:
            return "根据系统记录，您的账户目前有300元逾期未还。建议您今天下午两点前处理一下。"
        elif "宽限" in full_input:
            return "这样吧，我帮您申请延期三天，您看可以吗？"
        else:
            return "我已经为您做好记录了，感谢您的配合。"

# ==================== 音频播放器 ====================
class AudioPlayer:
    def __init__(self):
        self.process = None
        
    def start(self):
        if self.process: return
        try:
            self.process = subprocess.Popen(
                ['mpg123', '-q', '-'],
                stdin=subprocess.PIPE,
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL
            )
        except FileNotFoundError:
            print("❌ 未找到 mpg123，请安装: brew install mpg123")
            
    def feed(self, data):
        if self.process and self.process.stdin:
            try:
                self.process.stdin.write(data)
                self.process.stdin.flush()
            except:
                pass
                
    def wait_finish(self):
        if self.process:
            try:
                if self.process.stdin:
                    self.process.stdin.close()
                self.process.wait(timeout=10) 
            except:
                self.stop()
            finally:
                self.process = None

    def stop(self):
        if self.process:
            try:
                self.process.terminate()
                self.process.wait(timeout=1)
            except:
                try:
                    self.process.kill()
                except: pass
            self.process = None

    def restart(self):
        self.wait_finish()
        self.start()

# ==================== TTS 合成函数 ====================
async def synthesize_with_websocket(websocket, text: str, version: int, player: AudioPlayer):
    """使用已建立的 WebSocket 连接进行 TTS 合成"""
    session_start = time.time()
    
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
    session_id = str(uuid.uuid4())
    
    try:
        await start_session(websocket, json.dumps(start_req).encode(), session_id)
        await wait_for_event(websocket, MsgType.FullServerResponse, EventType.SessionStarted)
        
        # 发送和接收
        first_audio_time = None
        audio_buffer = bytearray()
        
        async def send_chars():
            for char in text:
                req = copy.deepcopy(base_request)
                req["event"] = EventType.TaskRequest
                req["req_params"]["text"] = char
                await task_request(websocket, json.dumps(req).encode(), session_id)
                await asyncio.sleep(CONFIG['volcengine']['char_interval'])
            await finish_session(websocket, session_id)
        
        send_task = asyncio.create_task(send_chars())
        
        # 接收音频
        while True:
            msg = await receive_message(websocket)
            if msg.type == MsgType.FullServerResponse:
                if msg.event == EventType.SessionFinished:
                    break
            elif msg.type == MsgType.AudioOnlyServer:
                if first_audio_time is None:
                    first_audio_time = time.time()
                    latency = (first_audio_time - session_start) * 1000
                    print(f"    🎵 TTS v{version} 首包: {latency:.0f}ms")
                audio_buffer.extend(msg.payload)
                player.feed(msg.payload)
        
        await send_task
        return audio_buffer, first_audio_time
        
    except Exception as e:
        print(f"    ❌ TTS v{version} 错误: {e}")
        return bytearray(), None

# ==================== 主引擎 ====================
class Engine:
    def __init__(self, websocket):
        self.websocket = websocket
        self.asr = MockASR()
        self.agent = SpeculativeAgent()
        self.strategy = StrategyLLM()
        self.player = AudioPlayer()
        
    async def process(self, user_input: str):
        print(f"\n{'='*60}")
        print(f"💬 用户说: {user_input}")
        print(f"{'='*60}\n")
        
        self.player.start()
        
        t0 = time.time()
        print(f"⏱️  [0ms] 交互开始")
        
        accumulated_text = ""
        version = 0
        latest_audio = bytearray()
        latest_first_time = None
        
        print("🎙️  用户开始说话 (模拟)...")
        
        # 投机生成阶段
        async for chunk in self.asr.simulate_speech(user_input):
            t_chunk = time.time()
            version += 1
            accumulated_text = chunk.text 
            print(f"  📝 [+{int((t_chunk-t0)*1000)}ms] ASR切片: {chunk.text}")
            
            text = await self.agent.generate_reply_text(accumulated_text, version)
            t_gen = time.time()
            print(f"  🧠 [+{int((t_gen-t0)*1000)}ms] 投机 v{version}: {text}")
            
            # 合成投机回复
            audio, first_time = await synthesize_with_websocket(
                self.websocket, text, version, self.player
            )
            latest_audio = audio
            latest_first_time = first_time
        
        t_speech_end = time.time()
        print(f"  ⏳ [+{int((t_speech_end-t0)*1000)}ms] 用户说完，等待VAD ({int(CONFIG['architecture']['vad_silence_threshold']*1000)}ms)...")
        
        await asyncio.sleep(CONFIG['architecture']['vad_silence_threshold'])
        
        vad_trigger_time = time.time()
        print(f"  ✅ [+{int((vad_trigger_time-t0)*1000)}ms] VAD触发！")
        
        print(f"  🚀 [+{int((time.time()-t0)*1000)}ms] 启动策略LLM任务 (后台并行)...")
        
        # 并行生成策略回复
        async def run_strategy():
            print(f"    🧠 策略LLM思考中 (模拟1500ms)...")
            reply = await self.strategy.generate_reply(user_input)
            t_strat = time.time()
            print(f"    📝 [+{int((t_strat-t0)*1000)}ms] 策略回复生成: {reply}")
            print(f"    🎤 [+{int((t_strat-t0)*1000)}ms] 启动策略TTS...")
            return reply
        
        strategy_future = asyncio.create_task(run_strategy())
        
        buffer_len = len(latest_audio)
        latency_vad = (time.time() - vad_trigger_time) * 1000 if latest_first_time else 0
        latency_total = (time.time() - t0) * 1000
        
        print(f"  🎯 选中任务 v{version}, Buffer: {buffer_len} bytes")
        print(f"  ⚡️ 播放延迟: {latency_vad:.0f}ms (相对于VAD)")
        print(f"  ⏱️ 总耗时: {latency_total:.0f}ms (相对于交互开始)")
        
        if buffer_len > 0:
            print(f"  🔊 投机接话播放中...")
        else:
            print(f"  ⚠️ 无音频数据")
        
        # 等待策略回复
        print(f"  ⏳ 等待策略任务就绪...")
        strategy_reply = await strategy_future
        
        # 切换播放器并播放策略回复
        print("  🔄 切换播放器...")
        self.player.restart()
        
        t_strat_play = time.time()
        print(f"  🔊 [+{int((t_strat_play-t0)*1000)}ms] 开始播放策略回复 (流式)...")
        
        # 合成策略回复
        await synthesize_with_websocket(
            self.websocket, strategy_reply, version + 1, self.player
        )
        
        print("  ⏳ 等待播放结束...")
        self.player.wait_finish()
        print("\n  ✅ 本轮对话结束")

async def main():
    # 建立 WebSocket 连接
    print("\n🚀 生成式外呼 v4.Final - 连接复用 + 优化文案版本")
    print("="*60)
    print("🔌 正在建立 WebSocket 连接...")
    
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
    
    print("✅ WebSocket 连接已建立!")
    print("="*60)
    print("📋 预设测试用例:")
    print("   1. 我想咨询关于逾期的问题")
    print("   2. 我现在确实有困难能不能宽限几天")
    print("   3. 好的我今天下午就处理")
    print("\n输入 'q' 退出\n")
    
    engine = Engine(websocket)
    
    try:
        while True:
            try:
                user_input = await asyncio.get_event_loop().run_in_executor(
                    None, input, "💬 请输入 (或数字): "
                )
                if not user_input: continue
                if user_input.lower() == 'q': break
                
                if user_input == '1': user_input = "我想咨询关于逾期的问题"
                elif user_input == '2': user_input = "我现在确实有困难能不能宽限几天"
                elif user_input == '3': user_input = "好的我今天下午就处理"
                
                await engine.process(user_input)
                
            except KeyboardInterrupt:
                print("\n👋 用户退出")
                break
            except Exception as e:
                print(f"\n❌ 发生错误: {e}")
                import traceback
                traceback.print_exc()
    finally:
        # 关闭连接
        print("\n🔌 正在关闭 WebSocket 连接...")
        try:
            await finish_connection(websocket)
            await wait_for_event(websocket, MsgType.FullServerResponse, EventType.ConnectionFinished)
        except:
            pass
        
        try:
            await websocket.close()
        except:
            pass
        
        if engine.player:
            engine.player.stop()
        
        print("✅ 连接已关闭")

if __name__ == "__main__":
    asyncio.run(main())
