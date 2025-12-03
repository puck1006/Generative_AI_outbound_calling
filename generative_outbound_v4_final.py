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

import requests

class SpeculativeAgent:
    def _call_api(self, text: str) -> str:
        url = "http://za-aigc-platform.test.za.biz/v2/bots/b2024031417506609/s2025111414248727/execute"
        headers = {
            "access-key": "20240723155001PRWCVAXHZFDOCSXJYL",
            "access-channel": "xlink_touch",
            "Content-Type": "application/json",
            "stream": "true"  # 开启流式
        }
        payload = {
            "skillParams": {"msg": text},
            "isNeedSession": False
        }
        
        full_text = ""
        try:
            # 开启 stream=True
            resp = requests.post(url, json=payload, headers=headers, stream=True, timeout=5.0)
            
            if resp.status_code == 200:
                # 解析 SSE 格式: data: {...}
                for line in resp.iter_lines():
                    if not line: continue
                    
                    decoded_line = line.decode('utf-8')
                    if decoded_line.startswith("data:"):
                        json_str = decoded_line[5:] # 去掉 "data:" 前缀
                        try:
                            data_obj = json.loads(json_str)
                            chunk = data_obj.get("data", "")
                            full_text += chunk
                        except:
                            pass
                
                # 处理最终文本：去掉首尾的引号（如果有）
                # 注意：流式拼接后，引号可能在开头和结尾
                if full_text.startswith('"') and full_text.endswith('"'):
                    full_text = full_text[1:-1]
                
                # 再次清理可能残留的转义引号（如果服务端返回的是 "\"内容\""）
                full_text = full_text.replace('\\"', '"')
                
                return full_text
            else:
                print(f"⚠️ API Error: {resp.status_code} - {resp.text}")
                return ""
        except Exception as e:
            print(f"⚠️ API Exception: {e}")
            return ""

    async def generate_reply_text(self, partial_input: str, version: int) -> str:
        # 使用 run_in_executor 避免阻塞主循环
        loop = asyncio.get_running_loop()
        reply = await loop.run_in_executor(None, self._call_api, partial_input)
        
        if reply:
            return reply
            
        # 降级回复 (如果API失败)
        if "逾期" in partial_input: 
            return "好的，关于逾期的问题，我帮您查一下记录..."
        if "困难" in partial_input: 
            return "理解您的困难，我来看看相关的延期政策..."
        if "下午" in partial_input: 
            return "好的，那您下午处理完后，请留意短信..."
        return "嗯，我在听，您请继续说..."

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
                print(f"⚠️ Strategy API Error: {resp.status_code} - {resp.text}")
                return ""
        except Exception as e:
            print(f"⚠️ Strategy API Exception: {e}")
            return ""

    async def generate_strategy(self, full_input: str, speculative_text: str) -> str:
        # 使用 run_in_executor 避免阻塞
        loop = asyncio.get_running_loop()
        # 暂时 history 为空，实际项目中应维护对话历史
        history = "" 
        
        print(f"    🧠 策略LLM思考中 (调用真实API)...")
        reply = await loop.run_in_executor(None, self._call_api, history, full_input, speculative_text)
        
        if reply:
            print(f"    📝 [API] 策略回复生成: {reply}")
            return reply
            
        # 降级回复
        return "根据系统记录，您的账户目前有300元逾期未还。建议您今天下午两点前处理一下。"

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

    def interrupt(self):
        """立即打断播放 (抢话模式)"""
        if self.process:
            try:
                # 直接终止进程，不等待缓冲区播完
                self.process.terminate()
                self.process.wait(timeout=0.1)
            except:
                try:
                    self.process.kill()
                except: pass
            self.process = None

    def restart(self):
        self.wait_finish()
        self.start()

# ==================== TTS连接池 ====================
class TTSConnectionPool:
    """TTS WebSocket 连接池，预先建立连接，按需分配"""
    def __init__(self, pool_size: int = 3):
        self.pool_size = pool_size
        self.pool = asyncio.Queue()
        self.connections = []
        
    async def initialize(self):
        """预先建立 pool_size 个连接"""
        print(f"🔌 正在建立 TTS 连接池 (大小: {self.pool_size})...")
        
        endpoint = CONFIG['volcengine']['endpoint']
        ssl_context = ssl.create_default_context()
        ssl_context.check_hostname = False
        ssl_context.verify_mode = ssl.CERT_NONE
        
        for i in range(self.pool_size):
            headers = {
                "X-Api-App-Key": CONFIG['volcengine']['appid'],
                "X-Api-Access-Key": CONFIG['volcengine']['access_token'],
                "X-Api-Resource-Id": "volc.megatts.default",
                "X-Api-Connect-Id": str(uuid.uuid4()),
            }
            ws = await websockets.connect(
                endpoint, additional_headers=headers,
                max_size=10 * 1024 * 1024, ssl=ssl_context
            )
            await start_connection(ws)
            await wait_for_event(ws, MsgType.FullServerResponse, EventType.ConnectionStarted)
            
            self.connections.append(ws)
            await self.pool.put(ws)
            print(f"  ✅ 连接 {i+1}/{self.pool_size} 已建立")
        
        print(f"✅ TTS 连接池初始化完成")
    
    async def acquire(self):
        """获取一个连接（如果池空了会阻塞等待）"""
        return await self.pool.get()
    
    async def release(self, ws, discard: bool = False):
        """
        归还连接到池中
        :param ws: WebSocket连接对象
        :param discard: 是否废弃该连接（如果连接已脏）
        """
        if discard:
            print("    🗑️ 废弃脏连接，正在补充新连接...")
            # 1. 关闭旧连接
            try:
                await ws.close()
            except:
                pass
            
            # 2. 移除旧连接记录
            if ws in self.connections:
                self.connections.remove(ws)
            
            # 3. 创建新连接补充
            asyncio.create_task(self._add_new_connection())
        else:
            # 正常归还
            await self.pool.put(ws)

    async def _add_new_connection(self):
        """创建一个新连接并加入池中"""
        try:
            endpoint = CONFIG['volcengine']['endpoint']
            ssl_context = ssl.create_default_context()
            ssl_context.check_hostname = False
            ssl_context.verify_mode = ssl.CERT_NONE
            
            headers = {
                "X-Api-App-Key": CONFIG['volcengine']['appid'],
                "X-Api-Access-Key": CONFIG['volcengine']['access_token'],
                "X-Api-Resource-Id": "volc.megatts.default",
                "X-Api-Connect-Id": str(uuid.uuid4()),
            }
            ws = await websockets.connect(
                endpoint, additional_headers=headers,
                max_size=10 * 1024 * 1024, ssl=ssl_context
            )
            await start_connection(ws)
            await wait_for_event(ws, MsgType.FullServerResponse, EventType.ConnectionStarted)
            
            self.connections.append(ws)
            await self.pool.put(ws)
            print(f"    ✅ 新连接已补充 (当前池大小: {self.pool.qsize() + 1})")
        except Exception as e:
            print(f"    ❌ 补充连接失败: {e}")
    
    async def close_all(self):
        """关闭所有连接"""
        print("\n🔌 正在关闭 TTS 连接池...")
        for ws in self.connections:
            try:
                await finish_connection(ws)
                await wait_for_event(ws, MsgType.FullServerResponse, EventType.ConnectionFinished)
                await ws.close()
            except:
                pass
        print("✅ 连接池已关闭")


# ==================== 后台TTS任务（连接池架构）====================
class TTSTask:
    """后台TTS任务，从连接池获取连接"""
    def __init__(self, pool: TTSConnectionPool, text: str, version: int, pre_delay: float = 0.0):
        self.pool = pool
        self.text = text
        self.version = version
        self.pre_delay = pre_delay
        self.audio_buffer = bytearray()
        self.first_audio_time = None
        self.is_finished = False
        self.task = None
        self.data_ready_event = asyncio.Event()
        self.start_time = time.time()
        
    async def run(self):
        """执行TTS合成（后台异步）"""
        # 模拟等待文本生成的时间
        if self.pre_delay > 0:
            await asyncio.sleep(self.pre_delay)
        
        # 从连接池获取连接
        websocket = await self.pool.acquire()
        
        try:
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
            
            # 发送字符
            async def send_chars():
                for char in self.text:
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
                        self.is_finished = True
                        break
                elif msg.type == MsgType.AudioOnlyServer:
                    self.audio_buffer.extend(msg.payload)
                    if self.first_audio_time is None:
                        self.first_audio_time = time.time()
                        self.data_ready_event.set()
                        latency = (self.first_audio_time - self.start_time) * 1000
                        print(f"    🎵 TTS v{self.version} 首包: {latency:.0f}ms")
            
            await send_task
            
            self.is_finished = True # 标记为正常结束
            
        except asyncio.CancelledError:
            print(f"    🛑 TTS v{self.version} 已取消")
            self.data_ready_event.set()
            raise
        except Exception as e:
            print(f"    ❌ TTS v{self.version} 错误: {e}")
            self.data_ready_event.set()
        finally:
            # 只有正常结束（SessionFinished）的连接才是干净的
            # 被取消或报错的连接可能残留数据，必须废弃
            is_dirty = not self.is_finished
            await self.pool.release(websocket, discard=is_dirty)
    
    def start(self):
        """启动后台任务"""
        self.task = asyncio.create_task(self.run())
        return self.task
    
    async def wait_ready(self, timeout: float = 2.0):
        """等待首包音频准备好"""
        try:
            await asyncio.wait_for(self.data_ready_event.wait(), timeout=timeout)
            return True
        except asyncio.TimeoutError:
            return False

# ==================== 主引擎 ====================
class Engine:
    def __init__(self):
        self.asr = MockASR()
        self.agent = SpeculativeAgent()
        self.strategy = StrategyLLM()
        self.player = AudioPlayer()
        self.tasks = {}
        self.current_spec_task = None
        self.tts_pool = TTSConnectionPool(pool_size=3)  # 🆕 连接池
    
    async def initialize(self):
        """初始化 TTS 连接池"""
        await self.tts_pool.initialize()
    
    async def close(self):
        """关闭连接池"""
        await self.tts_pool.close_all()
        if self.player:
            self.player.stop()
        
    async def process(self, user_input: str):
        # 检测测试场景并调整参数
        scenario = "标准"
        original_asr = CONFIG['architecture']['asr_chunk_interval']
        original_agent = CONFIG['architecture']['agent_generation_time']
        tts_pre_delay = 0.0
        
        if "[缓存]" in user_input:
            scenario = "命中缓存（TTS已准备好）"
            CONFIG['architecture']['asr_chunk_interval'] = 0.8  # 用户说得慢
            CONFIG['architecture']['agent_generation_time'] = 0.05  # Agent生成快
        elif "[合成]" in user_input:
            scenario = "正在合成（TTS刚开始）"
            CONFIG['architecture']['asr_chunk_interval'] = 0.2  # 用户说得快
            CONFIG['architecture']['agent_generation_time'] = 0.05  # Agent生成快
        elif "[生成]" in user_input:
            scenario = "正在生成（Agent还在思考）"
            CONFIG['architecture']['asr_chunk_interval'] = 0.2  # 用户说得快
            CONFIG['architecture']['agent_generation_time'] = 0.05  # Agent生成快(Mock不阻塞)
            tts_pre_delay = 1.0 # 模拟 VAD 后还在生成文本，延迟 TTS 启动
        
        print(f"\n{'='*60}")
        if scenario != "标准":
            print(f"🧪 测试场景: {scenario}")
        print(f"💬 用户说: {user_input}")
        print(f"{'='*60}\n")
        
        self.player.start()
        
        t0 = time.time()
        print(f"⏱️  [0ms] 交互开始")
        
        accumulated_text = ""
        version = 0
        self.tasks.clear()
        
        print("🎙️  用户开始说话 (模拟)...")
        
        text = "" # 初始化接话文本
        
        # 投机生成阶段：启动后台TTS任务
        async for chunk in self.asr.simulate_speech(user_input):
            t_chunk = time.time()
            version += 1
            accumulated_text = chunk.text 
            print(f"  📝 [+{int((t_chunk-t0)*1000)}ms] ASR切片: {chunk.text}")
            
            text = await self.agent.generate_reply_text(accumulated_text, version)
            t_gen = time.time()
            print(f"  🧠 [+{int((t_gen-t0)*1000)}ms] 投机 v{version}: {text}")
            
            # 🆕 取消旧的接话任务（如果存在）
            if self.current_spec_task and not self.current_spec_task.is_finished:
                print(f"    🛑 取消旧接话 TTS v{version-1}")
                self.current_spec_task.task.cancel()
                # 等待旧任务结束（会自动归还连接）
                try:
                    await self.current_spec_task.task
                except asyncio.CancelledError:
                    pass
            
            # 启动新的接话TTS任务（从连接池获取）
            task = TTSTask(self.tts_pool, text, version, pre_delay=tts_pre_delay)
            self.tasks[version] = task
            self.current_spec_task = task
            task.start()
        
        t_speech_end = time.time()
        print(f"  ⏳ [+{int((t_speech_end-t0)*1000)}ms] 用户说完，等待VAD ({int(CONFIG['architecture']['vad_silence_threshold']*1000)}ms)...")
        
        await asyncio.sleep(CONFIG['architecture']['vad_silence_threshold'])
        
        vad_trigger_time = time.time()
        print(f"  ✅ [+{int((vad_trigger_time-t0)*1000)}ms] VAD触发！")
        
        # 启动策略LLM任务 (立即启动，并行执行)
        print(f"  🚀 [+{int((time.time()-t0)*1000)}ms] 启动策略LLM任务 (后台并行)...")
        
        async def run_strategy():
            # print(f"    🧠 策略LLM思考中 (模拟1500ms)...") # 移除旧日志
            reply = await self.strategy.generate_strategy(user_input, text)
            t_strat = time.time()
            # print(f"    📝 [+{int((t_strat-t0)*1000)}ms] 策略回复生成: {reply}") # 移除旧日志，新方法里已有
            return reply
        
        strategy_future = asyncio.create_task(run_strategy())
        
        # 播放投机接话 (流式喂入，直到策略完成)
        latest_task = self.tasks.get(version)
        if latest_task:
            buffer_len = len(latest_task.audio_buffer)
            is_ready = latest_task.data_ready_event.is_set()
            
            # 判断场景
            if is_ready and buffer_len > 10000:
                print(f"  📊 场景检测: ✅ TTS已准备好（缓存命中）- Buffer: {buffer_len} bytes")
            elif is_ready:
                print(f"  📊 场景检测: ⏳ TTS正在合成 - Buffer: {buffer_len} bytes")
            else:
                print(f"  📊 场景检测: ⏰ 等待首包或Agent生成 - Buffer: {buffer_len} bytes")
            
            # 等待首包
            if not is_ready:
                print(f"  ⏳ 等待TTS首包...")
                try:
                    await asyncio.wait_for(latest_task.data_ready_event.wait(), timeout=2.0)
                except asyncio.TimeoutError:
                    print("  ⚠️ 等待首包超时")
            
            # 测量VAD后到实际可播放的延迟
            play_start_time = time.time()
            vad_to_play_latency = (play_start_time - vad_trigger_time) * 1000
            print(f"  🎯 选中任务 v{version}, Buffer: {len(latest_task.audio_buffer)} bytes")
            print(f"  ⚡️ VAD→播放延迟: {vad_to_play_latency:.0f}ms ⭐⭐")
            
            if len(latest_task.audio_buffer) > 0:
                print(f"  🔊 开始播放投机接话 (流式)...")
                offset = 0
                # 循环喂入数据，直到策略生成完成
                while not strategy_future.done():
                    # 喂入新数据
                    if offset < len(latest_task.audio_buffer):
                        chunk = latest_task.audio_buffer[offset:]
                        self.player.feed(chunk)
                        offset += len(chunk)
                    
                    # 如果TTS结束且数据都喂完了，且策略还没好，就等待
                    if latest_task.is_finished and offset >= len(latest_task.audio_buffer):
                        await asyncio.sleep(0.05)
                    else:
                        await asyncio.sleep(0.01)
                
                
                # 策略生成完成了，继续喂入剩余接话音频，确保接话播完
                print("  📝 策略生成完毕，继续喂入剩余接话音频...")
                while not latest_task.is_finished or offset < len(latest_task.audio_buffer):
                    if offset < len(latest_task.audio_buffer):
                        chunk = latest_task.audio_buffer[offset:]
                        self.player.feed(chunk)
                        offset += len(chunk)
                    await asyncio.sleep(0.01)
                    
            else:
                print(f"  ⚠️ 无音频数据")
        else:
            print(f"  ⚠️ 无投机任务")
            
        # 等待策略回复结果
        strategy_reply = await strategy_future
        
        # 切换播放器并播放策略回复
        print("  🔄 切换播放器 (等待接话播完)...")
        self.player.wait_finish()  # 等待接话完整播完
        self.player.start()       # 重启播放器
        
        t_strat_play = time.time()
        print(f"  🔊 [+{int((t_strat_play-t0)*1000)}ms] 开始播放策略回复...")
        
        # 合成并播放策略回复（从连接池获取）
        strategy_task = TTSTask(self.tts_pool, strategy_reply, version + 1)
        strategy_task.start()
        
        # 流式播放策略回复
        await strategy_task.wait_ready(timeout=5.0)
        offset = 0
        while not strategy_task.is_finished or offset < len(strategy_task.audio_buffer):
            if offset < len(strategy_task.audio_buffer):
                chunk = strategy_task.audio_buffer[offset:]
                self.player.feed(chunk)
                offset += len(chunk)
            await asyncio.sleep(0.01)
        
        print("  ⏳ 等待播放结束...")
        self.player.wait_finish()
        print("\n  ✅ 本轮对话结束")
        
        # 恢复原始参数
        CONFIG['architecture']['asr_chunk_interval'] = original_asr
        CONFIG['architecture']['agent_generation_time'] = original_agent

async def main():
    print("\n🚀 生成式外呼 v4.Final - 连接池架构 (生产级)")
    print("="*60)
    
    engine = Engine()
    await engine.initialize()  # 初始化连接池
    
    print("="*60)
    print("📋 预设测试用例:")
    print("   1. 我想咨询关于逾期的问题")
    print("   2. 我现在确实有困难能不能宽限几天")
    print("   3. 好的我今天下午就处理")
    print("\n📊 延迟测试场景:")
    print("   4. [缓存] 我想咨询一下关于那个逾期还款的具体政策")
    print("   5. [合成] 逾期问题")
    print("   6. [生成] 逾期")
    print("\n输入 'q' 退出\n")
    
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
                elif user_input == '4': user_input = "[缓存] 我想咨询一下关于那个逾期还款的具体政策"
                elif user_input == '5': user_input = "[合成] 逾期问题"
                elif user_input == '6': user_input = "[生成] 逾期"
                
                await engine.process(user_input)
                
            except KeyboardInterrupt:
                print("\n👋 用户退出")
                break
            except Exception as e:
                print(f"\n❌ 发生错误: {e}")
                import traceback
                traceback.print_exc()
    finally:
        await engine.close()

if __name__ == "__main__":
    asyncio.run(main())
