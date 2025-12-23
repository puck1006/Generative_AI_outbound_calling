#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
生成式外呼 v5.Realtime - 全链路实时版本
集成: 麦克风 -> Deepgram ASR -> 接话/策略 Agent -> Volcengine TTS -> 扬声器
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
import sounddevice as sd
import requests
from typing import Dict, AsyncIterator, Optional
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
    "deepgram": {
        "api_key": "832113bf9ba290bad14a3ec81ee09b3ec84e02d3",
        "sample_rate": 16000,
        "channels": 1
    },
    "architecture": {
        "vad_silence_threshold": 0.5, # Deepgram 自带 VAD，这个参数主要用于本地逻辑辅助
    }
}

# ==================== Agent 组件 (真实API) ====================
class SpeculativeAgent:
    def _call_api(self, text: str) -> str:
        url = "http://za-aigc-platform.test.za.biz/v2/bots/b2024031417506609/s2025111414248727/execute"
        headers = {
            "access-key": "20240723155001PRWCVAXHZFDOCSXJYL",
            "access-channel": "xlink_touch",
            "Content-Type": "application/json",
            "stream": "true"
        }
        payload = {
            "skillParams": {"msg": text},
            "isNeedSession": False
        }
        
        full_text = ""
        try:
            resp = requests.post(url, json=payload, headers=headers, stream=True, timeout=5.0)
            if resp.status_code == 200:
                for line in resp.iter_lines():
                    if not line: continue
                    decoded_line = line.decode('utf-8')
                    if decoded_line.startswith("data:"):
                        json_str = decoded_line[5:]
                        try:
                            data_obj = json.loads(json_str)
                            chunk = data_obj.get("data", "")
                            full_text += chunk
                        except:
                            pass
                
                if full_text.startswith('"') and full_text.endswith('"'):
                    full_text = full_text[1:-1]
                full_text = full_text.replace('\\"', '"')
                return full_text
            else:
                print(f"⚠️ Spec API Error: {resp.status_code}")
                return ""
        except Exception as e:
            print(f"⚠️ Spec API Exception: {e}")
            return ""

    async def generate_reply_text(self, partial_input: str) -> str:
        loop = asyncio.get_running_loop()
        reply = await loop.run_in_executor(None, self._call_api, partial_input)
        if reply: return reply
        return "嗯，我在听..."

class StrategyLLM:
    def _call_api(self, history: str, current_msg: str, speculative_msg: str) -> str:
        url = "http://za-aigc-platform.test.za.biz/v2/bots/b2024031417506609/s2025112416478503/execute"
        headers = {
            "access-key": "20240723155001PRWCVAXHZFDOCSXJYL",
            "access-channel": "xlink_touch",
            "Content-Type": "application/json",
            "stream": "true"
        }
        payload = {
            "skillParams": {
                "history": history,
                "current_msg": current_msg,
                "speculative_msg": speculative_msg
            },
            "isNeedSession": False
        }
        
        full_text = ""
        try:
            resp = requests.post(url, json=payload, headers=headers, stream=True, timeout=10.0)
            if resp.status_code == 200:
                for line in resp.iter_lines():
                    if not line: continue
                    decoded_line = line.decode('utf-8')
                    if decoded_line.startswith("data:"):
                        json_str = decoded_line[5:]
                        try:
                            data_obj = json.loads(json_str)
                            chunk = data_obj.get("data", "")
                            full_text += chunk
                        except:
                            pass
                
                if full_text.startswith('"') and full_text.endswith('"'):
                    full_text = full_text[1:-1]
                full_text = full_text.replace('\\"', '"')
                return full_text
            else:
                print(f"⚠️ Strategy API Error: {resp.status_code}")
                return ""
        except Exception as e:
            print(f"⚠️ Strategy API Exception: {e}")
            return ""

    async def generate_strategy(self, full_input: str, speculative_text: str) -> str:
        loop = asyncio.get_running_loop()
        history = "" 
        print(f"    🧠 策略LLM思考中...")
        reply = await loop.run_in_executor(None, self._call_api, history, full_input, speculative_text)
        if reply:
            print(f"    📝 策略回复: {reply}")
            return reply
        return "建议您尽快处理欠款。"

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
            print("❌ 未找到 mpg123")
            
    def feed(self, data):
        if self.process and self.process.stdin:
            try:
                self.process.stdin.write(data)
                self.process.stdin.flush()
            except: pass
                
    def wait_finish(self):
        if self.process:
            try:
                if self.process.stdin: self.process.stdin.close()
                self.process.wait(timeout=10) 
            except: self.stop()
            finally: self.process = None

    def stop(self):
        if self.process:
            try:
                self.process.terminate()
                self.process.wait(timeout=1)
            except:
                try: self.process.kill()
                except: pass
            self.process = None

    def interrupt(self):
        """立即打断播放"""
        if self.process:
            try:
                self.process.terminate()
                self.process.wait(timeout=0.1)
            except: pass
            self.process = None

# ==================== 后台TTS任务 ====================
class TTSTask:
    def __init__(self, text: str, version: int):
        self.text = text
        self.version = version
        self.audio_buffer = bytearray()
        self.first_audio_time = None
        self.is_finished = False
        self.task = None
        self.data_ready_event = asyncio.Event()
        self.start_time = time.time()
        
    async def wait_ready(self, timeout: float = 2.0):
        """等待首包音频准备好"""
        try:
            await asyncio.wait_for(self.data_ready_event.wait(), timeout=timeout)
            return True
        except asyncio.TimeoutError:
            return False

    async def run(self):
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
        
        try:
            async with websockets.connect(endpoint, additional_headers=headers, max_size=10*1024*1024, ssl=ssl_context) as websocket:
                await start_connection(websocket)
                await wait_for_event(websocket, MsgType.FullServerResponse, EventType.ConnectionStarted)
                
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
                session_id = str(uuid.uuid4())
                
                await start_session(websocket, json.dumps(start_req).encode(), session_id)
                await wait_for_event(websocket, MsgType.FullServerResponse, EventType.SessionStarted)
                
                async def send_chars():
                    for char in self.text:
                        req = copy.deepcopy(base_request)
                        req["event"] = EventType.TaskRequest
                        req["req_params"]["text"] = char
                        await task_request(websocket, json.dumps(req).encode(), session_id)
                        await asyncio.sleep(CONFIG['volcengine']['char_interval'])
                    await finish_session(websocket, session_id)
                
                send_task = asyncio.create_task(send_chars())
                
                while True:
                    msg = await receive_message(websocket)
                    if msg.type == MsgType.FullServerResponse:
                        if msg.event == EventType.SessionFinished:
                            self.is_finished = True
                            break
                    elif msg.type == MsgType.AudioOnlyServer:
                        self.audio_buffer.extend(msg.payload)
                        if self.first_audio_time is None:
                            self.first_audio_time = time.time()
                            self.data_ready_event.set()
                
                await send_task
                
        except Exception as e:
            print(f"    ❌ TTS v{self.version} 错误: {e}")
            self.is_finished = True
            self.data_ready_event.set()
    
    def start(self):
        self.task = asyncio.create_task(self.run())
        return self.task

# ==================== Deepgram ASR ====================
class DeepgramASR:
    def __init__(self, output_queue: asyncio.Queue):
        self.output_queue = output_queue
        self.api_key = CONFIG['deepgram']['api_key']
        self.sample_rate = CONFIG['deepgram']['sample_rate']
        self.channels = CONFIG['deepgram']['channels']
        self.running = False
        
    async def start(self):
        self.running = True
        url = f"wss://api.deepgram.com/v1/listen?encoding=linear16&sample_rate={self.sample_rate}&channels={self.channels}&language=zh-CN&interim_results=true&endpointing=300"
        headers = {"Authorization": f"Token {self.api_key}"}
        
        print(f"🔌 连接 Deepgram ASR...")
        
        try:
            async with websockets.connect(url, additional_headers=headers) as ws:
                print("✅ ASR 连接成功！(请说话)")
                
                loop = asyncio.get_running_loop()
                audio_queue = asyncio.Queue()
                
                def callback(indata, frames, time, status):
                    if status: print(status, file=sys.stderr)
                    loop.call_soon_threadsafe(audio_queue.put_nowait, bytes(indata))

                stream = sd.RawInputStream(
                    samplerate=self.sample_rate, blocksize=4000, device=None, 
                    dtype='int16', channels=self.channels, callback=callback
                )
                
                with stream:
                    async def sender():
                        while self.running:
                            data = await audio_queue.get()
                            await ws.send(data)
                            
                    async def receiver():
                        async for msg in ws:
                            if not self.running: break
                            res = json.loads(msg)
                            if "channel" in res:
                                alts = res["channel"]["alternatives"]
                                if alts:
                                    transcript = alts[0]["transcript"]
                                    is_final = res.get("is_final", False)
                                    if transcript:
                                        await self.output_queue.put({
                                            "type": "final" if is_final else "interim",
                                            "text": transcript,
                                            "timestamp": time.time()
                                        })
                    
                    await asyncio.gather(sender(), receiver())
                    
        except Exception as e:
            print(f"❌ ASR 错误: {e}")
            self.running = False

# ==================== 主引擎 ====================
class Engine:
    def __init__(self):
        self.asr_queue = asyncio.Queue()
        self.asr = DeepgramASR(self.asr_queue)
        self.agent = SpeculativeAgent()
        self.strategy = StrategyLLM()
        self.player = AudioPlayer()
        self.current_speculative_text = ""
        self.is_playing = False
        self.is_system_speaking = False  # 🆕 标记系统是否在说话（防止回声）
        
    async def run(self):
        # 启动 ASR
        asyncio.create_task(self.asr.start())
        
        print("🚀 系统就绪，请开始对话...")
        
        last_interim_text = ""
        last_trigger_time = 0
        
        while True:
            event = await self.asr_queue.get()
            text = event['text']
            
            # 🆕 如果系统正在说话，忽略 ASR 输入（防止回声）
            if self.is_system_speaking:
                print(f"  🔇 [系统播放中，忽略] {text}")
                continue
            
            # 打断逻辑：如果用户开始说话，且机器正在播放，打断机器
            if self.is_playing:
                print("🛑 用户打断，停止播放")
                self.player.interrupt()
                self.is_playing = False
                self.is_system_speaking = False  # 🆕 重置标志
            
            if event['type'] == 'interim':
                # 简单的频次控制：文本变长且间隔一定时间
                if len(text) > len(last_interim_text) + 2 and time.time() - last_trigger_time > 0.5:
                    print(f"  📝 [临时] {text}")
                    last_interim_text = text
                    last_trigger_time = time.time()
                    
                    # 触发接话 Agent
                    spec_text = await self.agent.generate_reply_text(text)
                    print(f"  🧠 投机接话: {spec_text}")
                    self.current_speculative_text = spec_text
                    
                    # 立即 TTS 并播放 (抢话)
                    if self.player.process: 
                        self.player.interrupt()
                    
                    task = TTSTask(spec_text, 1)
                    task.start()
                    
                    # 🆕 等待 TTS 首包准备好
                    ready = await task.wait_ready(timeout=3.0)
                    if ready:
                        print(f"  🎵 接话音频准备完成，开始播放...")
                        self.player.start()
                        self.is_playing = True
                        self.is_system_speaking = True  # 🆕 标记系统开始说话
                        
                        # 异步播放接话，但立即设置标志
                        asyncio.create_task(self.play_tts(task, is_strategy=False))
                    else:
                        print(f"  ⚠️ 接话音频超时，跳过")
                    
            elif event['type'] == 'final':
                print(f"✅ [最终] {text}")
                last_interim_text = ""
                
                # 触发策略 Agent
                strategy_reply = await self.strategy.generate_strategy(text, self.current_speculative_text)
                
                task = TTSTask(strategy_reply, 2)
                task.start()
                
                # 等待接话播完
                if self.is_playing:
                    print("  🔄 等待接话播完...")
                    await asyncio.sleep(0.5)  # 给接话一点时间播完
                    self.player.wait_finish()
                
                # 等待策略 TTS 准备好
                ready = await task.wait_ready(timeout=3.0)
                if ready:
                    print(f"  🎵 策略音频准备完成，开始播放...")
                    self.player.start()
                    self.is_playing = True
                    self.is_system_speaking = True  # 🆕 标记系统开始说话
                    await self.play_tts(task, is_strategy=True)
                    self.is_playing = False
                    self.is_system_speaking = False  # 🆕 播放结束，重置标志
                    print("✅ 本轮结束")
                else:
                    print(f"  ⚠️ 策略音频超时")
                    self.is_system_speaking = False

    async def play_tts(self, task: TTSTask, is_strategy: bool):
        """播放 TTS 音频"""
        offset = 0
        chunk_count = 0
        while not task.is_finished or offset < len(task.audio_buffer):
            if offset < len(task.audio_buffer):
                chunk = task.audio_buffer[offset:]
                self.player.feed(chunk)
                offset += len(chunk)
                chunk_count += 1
            await asyncio.sleep(0.01)
        
        print(f"  ✅ {'策略' if is_strategy else '接话'}音频播放完成 (共 {chunk_count} 块)")
        
        if is_strategy:
            self.player.wait_finish()
            self.is_system_speaking = False  # 🆕 策略播完，重置标志

async def main():
    print("\n🚀 生成式外呼 v5.Realtime")
    print("="*60)
    
    engine = Engine()
    await engine.run()

if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        print("\n👋 退出")
