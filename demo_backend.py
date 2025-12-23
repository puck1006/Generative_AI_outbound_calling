#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
生成式外呼系统 - Web Demo 后端
基于 FastAPI + WebSocket 实现双层架构
"""

import asyncio
import json
import uuid
import time
import ssl
import copy
from typing import Dict, List, Optional
from pathlib import Path
import sys
import os

import yaml
import websockets
from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.responses import HTMLResponse
from fastapi.staticfiles import StaticFiles
import httpx

# 添加 protocols 模块路径
sys.path.insert(0, os.path.join(os.path.dirname(__file__), 'volcengine_bidirection_demo (1)'))

from protocols.protocols import (
    MsgType, EventType,
    start_connection, finish_connection,
    start_session, finish_session,
    task_request,
    receive_message, wait_for_event
)

# ==================== 配置加载 ====================

def load_config():
    """加载配置文件"""
    config_path = Path(__file__).parent / "config.yaml"
    with open(config_path, 'r', encoding='utf-8') as f:
        return yaml.safe_load(f)

CONFIG = load_config()

# ==================== FastAPI 应用 ====================

app = FastAPI(title="生成式外呼系统 Demo")

# 挂载静态文件
app.mount("/static", StaticFiles(directory=str(Path(__file__).parent / "static")), name="static")


# ==================== 覆盖式 TTS 管理器 ====================

class CoveringTTSManager:
    """
    覆盖式TTS管理器
    利用火山引擎的 stop 机制实现投机生成
    """
    
    def __init__(self, config: Dict):
        self.config = config
        self.websocket = None
        self.current_request_id = None
        self.confirmed_request_id = None
        self.audio_buffers: Dict[str, bytearray] = {}
        self.session_id = None
        self.is_connected = False
        
    async def connect(self):
        """建立 WebSocket 连接"""
        if self.is_connected:
            return
            
        endpoint = self.config['volcengine']['endpoint']
        headers = {
            "X-Api-App-Key": self.config['volcengine']['appid'],
            "X-Api-Access-Key": self.config['volcengine']['access_token'],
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
        
        self.is_connected = True
        print("✅ TTS WebSocket 连接已建立")
    
    async def disconnect(self):
        """断开连接"""
        if self.websocket and self.is_connected:
            try:
                await finish_connection(self.websocket)
                await self.websocket.close()
            except:
                pass
            self.is_connected = False
            print("✅ TTS WebSocket 连接已关闭")
    
    async def update_quick_reply(self, text: str) -> str:
        """
        更新接话内容（每400ms调用一次）
        返回 request_id
        """
        # 1. Stop 旧的任务
        if self.current_request_id:
            await self._send_stop(self.current_request_id)
        
        # 2. 创建新任务
        new_request_id = str(uuid.uuid4())
        self.current_request_id = new_request_id
        self.audio_buffers[new_request_id] = bytearray()
        
        # 3. 开始新会话
        await self._start_new_session()
        
        # 4. 发送文本（流式发送）
        asyncio.create_task(self._send_text_stream(text))
        
        # 5. 在后台接收音频
        asyncio.create_task(self._receive_audio(new_request_id))
        
        return new_request_id
    
    async def confirm_final_reply(self):
        """用户停止说话时调用，确认最终的接话"""
        self.confirmed_request_id = self.current_request_id
    
    async def get_final_audio(self) -> bytes:
        """获取最终确认的音频"""
        if not self.confirmed_request_id:
            return b""
        
        # 等待音频生成完成
        max_wait = 2.0  # 最多等待2秒
        start_time = time.time()
        while time.time() - start_time < max_wait:
            if self.confirmed_request_id in self.audio_buffers:
                # 简单判断：如果音频数据不再增长，认为完成
                await asyncio.sleep(0.1)
                return bytes(self.audio_buffers[self.confirmed_request_id])
            await asyncio.sleep(0.05)
        
        return b""
    
    async def _send_stop(self, request_id: str):
        """发送 stop 消息"""
        try:
            stop_msg = {
                "action": "stop",
                "request_id": request_id
            }
            # 注意：火山引擎的实际stop机制可能需要通过finish_session实现
            # 这里先实现基础逻辑，实际可能需要调整
            if self.session_id:
                await finish_session(self.websocket, self.session_id)
        except Exception as e:
            print(f"⚠️ Stop失败: {e}")
    
    async def _start_new_session(self):
        """开始新会话"""
        base_request = {
            "user": {"uid": str(uuid.uuid4())},
            "namespace": "BidirectionalTTS",
            "req_params": {
                "model": self.config['volcengine']['model'],
                "speaker": self.config['volcengine']['speaker_id'],
                "audio_params": self.config['volcengine']['audio'],
                "additions": json.dumps({"disable_markdown_filter": False}),
            },
        }
        
        start_session_request = copy.deepcopy(base_request)
        start_session_request["event"] = EventType.StartSession
        self.session_id = str(uuid.uuid4())
        
        await start_session(
            self.websocket, 
            json.dumps(start_session_request).encode(), 
            self.session_id
        )
        await wait_for_event(
            self.websocket, 
            MsgType.FullServerResponse, 
            EventType.SessionStarted
        )
    
    async def _send_text_stream(self, text: str):
        """流式发送文本"""
        base_request = {
            "user": {"uid": str(uuid.uuid4())},
            "namespace": "BidirectionalTTS",
            "req_params": {
                "model": self.config['volcengine']['model'],
                "speaker": self.config['volcengine']['speaker_id'],
                "audio_params": self.config['volcengine']['audio'],
            },
        }
        
        char_interval = self.config['volcengine']['performance']['char_interval']
        
        for i, char in enumerate(text):
            synthesis_request = copy.deepcopy(base_request)
            synthesis_request["event"] = EventType.TaskRequest
            synthesis_request["req_params"]["text"] = char
            
            await task_request(
                self.websocket,
                json.dumps(synthesis_request).encode(),
                self.session_id
            )
            
            if i < len(text) - 1:
                await asyncio.sleep(char_interval)
        
        await finish_session(self.websocket, self.session_id)
    
    async def _receive_audio(self, request_id: str):
        """接收音频数据"""
        try:
            while True:
                msg = await receive_message(self.websocket)
                
                if msg.type == MsgType.FullServerResponse:
                    if msg.event == EventType.SessionFinished:
                        break
                elif msg.type == MsgType.AudioOnlyServer:
                    if request_id in self.audio_buffers:
                        self.audio_buffers[request_id].extend(msg.payload)
        except Exception as e:
            print(f"⚠️ 接收音频失败: {e}")


# ==================== 灵犀技能 API 客户端 ====================

class LingxiClient:
    """灵犀技能 API 客户端（SSE流式响应）"""
    
    def __init__(self, config: Dict):
        self.config = config
        self.endpoint = config['lingxi']['endpoint']
        self.session_token = None
    
    async def chat_stream(self, user_input: str):
        """
        流式调用灵犀技能API
        返回异步生成器，逐步yield文本片段
        """
        headers = {
            "Content-Type": "application/json",
        }
        
        # 如果有session token，添加到header
        if self.session_token:
            headers["x-usercenter-session"] = self.session_token
        
        payload = {
            "messages": [
                {
                    "role": "user",
                    "content": user_input
                }
            ],
            "stream": True
        }
        
        async with httpx.AsyncClient(timeout=30.0) as client:
            async with client.stream('POST', self.endpoint, json=payload, headers=headers) as response:
                # 提取session token
                if 'x-usercenter-session' in response.headers:
                    self.session_token = response.headers['x-usercenter-session']
                
                # 逐行读取SSE响应
                async for line in response.aiter_lines():
                    if line.startswith('data: '):
                        data = line[6:]  # 去掉 "data: " 前缀
                        if data.strip() == '[DONE]':
                            break
                        try:
                            chunk = json.loads(data)
                            if 'content' in chunk:
                                yield chunk['content']
                        except json.JSONDecodeError:
                            continue


# ==================== 音频调度器 ====================

class AudioScheduler:
    """
    音频调度器
    负责协调接话和正式回复的播放
    """
    
    def __init__(self, config: Dict):
        self.config = config
        self.tts_manager = CoveringTTSManager(config)
        self.lingxi_client = LingxiClient(config)
        self.state = "idle"  # idle, processing
    
    async def initialize(self):
        """初始化"""
        await self.tts_manager.connect()
    
    async def shutdown(self):
        """关闭"""
        await self.tts_manager.disconnect()
    
    async def process_user_input(self, user_input: str, websocket: WebSocket):
        """
        处理用户输入
        实现双层架构：接话 + 正式回复
        """
        self.state = "processing"
        
        start_time = time.time()
        
        # 向前端发送状态
        await websocket.send_json({
            "type": "status",
            "message": "正在处理..."
        })
        
        # ===== 第一层：快速接话 =====
        quick_reply_start = time.time()
        
        # 简单的接话逻辑（这里可以替换为接话Agent）
        quick_reply_text = "嗯，好的"
        
        # 使用覆盖式TTS生成接话
        await self.tts_manager.update_quick_reply(quick_reply_text)
        await self.tts_manager.confirm_final_reply()
        
        quick_reply_audio = await self.tts_manager.get_final_audio()
        quick_reply_latency = (time.time() - quick_reply_start) * 1000
        
        # 发送接话音频和延迟信息
        await websocket.send_json({
            "type": "quick_reply",
            "text": quick_reply_text,
            "latency": quick_reply_latency,
            "audio": quick_reply_audio.hex() if quick_reply_audio else ""
        })
        
        # ===== 第二层：正式回复 =====
        formal_reply_start = time.time()
        
        # 调用灵犀技能API（流式）
        full_response = ""
        first_chunk = True
        first_chunk_latency = 0
        
        await websocket.send_json({
            "type": "formal_reply_start"
        })
        
        async for text_chunk in self.lingxi_client.chat_stream(user_input):
            if first_chunk:
                first_chunk_latency = (time.time() - formal_reply_start) * 1000
                first_chunk = False
            
            full_response += text_chunk
            
            # 发送文本片段到前端
            await websocket.send_json({
                "type": "formal_reply_chunk",
                "text": text_chunk,
                "full_text": full_response
            })
        
        # 正式回复完成
        total_latency = (time.time() - start_time) * 1000
        
        await websocket.send_json({
            "type": "formal_reply_complete",
            "full_text": full_response,
            "first_chunk_latency": first_chunk_latency,
            "total_latency": total_latency
        })
        
        # TODO: 将完整文本发送给TTS生成音频
        
        self.state = "idle"


# ==================== WebSocket 端点 ====================

scheduler = AudioScheduler(CONFIG)

@app.on_event("startup")
async def startup_event():
    """应用启动时初始化"""
    await scheduler.initialize()
    print("🚀 音频调度器已初始化")

@app.on_event("shutdown")
async def shutdown_event():
    """应用关闭时清理"""
    await scheduler.shutdown()
    print("👋 音频调度器已关闭")


@app.websocket("/ws")
async def websocket_endpoint(websocket: WebSocket):
    """WebSocket 主端点"""
    await websocket.accept()
    print("🔌 新的 WebSocket 连接")
    
    try:
        while True:
            # 接收前端消息
            data = await websocket.receive_json()
            
            if data['type'] == 'user_input':
                user_input = data['message']
                print(f"📩 收到用户输入: {user_input}")
                
                # 处理用户输入
                await scheduler.process_user_input(user_input, websocket)
            
    except WebSocketDisconnect:
        print("❌ WebSocket 连接断开")


# ==================== HTTP 端点 ====================

@app.get("/", response_class=HTMLResponse)
async def get_index():
    """返回主页面"""
    html_path = Path(__file__).parent / "templates" / "demo.html"
    if html_path.exists():
        return html_path.read_text(encoding='utf-8')
    else:
        return """
        <html>
            <body>
                <h1>请创建 templates/demo.html 文件</h1>
            </body>
        </html>
        """

@app.get("/health")
async def health_check():
    """健康检查"""
    return {
        "status": "ok",
        "scheduler_state": scheduler.state,
        "tts_connected": scheduler.tts_manager.is_connected
    }


# ==================== 主函数 ====================

if __name__ == "__main__":
    import uvicorn
    
    uvicorn.run(
        app,
        host=CONFIG['web']['host'],
        port=CONFIG['web']['port'],
        log_level="info"
    )
