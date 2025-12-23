#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
简化版 Web Demo - 专注于核心功能
输入文本 -> TTS合成 -> 音频播放 -> 延迟测量
"""

import asyncio
import json
import uuid
import time
import ssl
import copy
import base64
from pathlib import Path
import sys
import os

import yaml
import websockets
from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.responses import HTMLResponse, FileResponse
from fastapi.staticfiles import StaticFiles
from contextlib import asynccontextmanager

# 添加 protocols 模块路径
sys.path.insert(0, os.path.join(os.path.dirname(__file__), 'volcengine_bidirection_demo (1)'))

from protocols.protocols import (
    MsgType, EventType,
    start_connection, finish_connection,
    start_session, finish_session,
    task_request,
    receive_message, wait_for_event
)

# 加载配置
def load_config():
    config_path = Path(__file__).parent / "config.yaml"
    with open(config_path, 'r', encoding='utf-8') as f:
        return yaml.safe_load(f)

CONFIG = load_config()

# 全局TTS连接
tts_websocket = None
tts_lock = asyncio.Lock()


# ==================== TTS管理器 ====================

class SimpleTTSManager:
    """简化的TTS管理器 - 只做最核心的功能"""
    
    def __init__(self):
        self.websocket = None
        self.is_connected = False
        
    async def connect(self):
        """建立 WebSocket 连接"""
        if self.is_connected:
            return
            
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
    
    async def synthesize_stream(self, text: str, websocket_client: WebSocket):
        """
        流式合成文本 - 边接收边发送给前端
        
        Args:
            text: 要合成的文本
            websocket_client: 前端WebSocket连接，用于实时发送音频
        """
        start_time = time.time()
        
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
        start_session_request = copy.deepcopy(base_request)
        start_session_request["event"] = EventType.StartSession
        session_id = str(uuid.uuid4())
        
        await start_session(
            self.websocket,
            json.dumps(start_session_request).encode(),
            session_id
        )
        await wait_for_event(
            self.websocket,
            MsgType.FullServerResponse,
            EventType.SessionStarted
        )
        
        # 时间戳
        first_char_send_time = None
        first_audio_recv_time = None
        audio_chunks_sent = 0
        total_audio_size = 0
        
        # 异步发送文本
        async def send_text():
            nonlocal first_char_send_time
            char_interval = CONFIG['volcengine']['performance']['char_interval']
            
            for i, char in enumerate(text):
                if i == 0:
                    first_char_send_time = time.time()
                
                synthesis_request = copy.deepcopy(base_request)
                synthesis_request["event"] = EventType.TaskRequest
                synthesis_request["req_params"]["text"] = char
                
                await task_request(
                    self.websocket,
                    json.dumps(synthesis_request).encode(),
                    session_id
                )
                
                if i < len(text) - 1:
                    await asyncio.sleep(char_interval)
            
            await finish_session(self.websocket, session_id)
        
        # 启动发送任务
        send_task = asyncio.create_task(send_text())
        
        try:
            # 🎯 关键：边接收边发送给前端！
            while True:
                msg = await receive_message(self.websocket)
                
                if msg.type == MsgType.FullServerResponse:
                    if msg.event == EventType.SessionFinished:
                        break
                elif msg.type == MsgType.AudioOnlyServer:
                    # 第一包音频
                    if first_audio_recv_time is None:
                        first_audio_recv_time = time.time()
                        first_packet_latency = (first_audio_recv_time - first_char_send_time) * 1000
                        
                        # 发送首包延迟
                        await websocket_client.send_json({
                            "type": "first_packet",
                            "latency": first_packet_latency
                        })
                        print(f"  🎵 首包延迟: {first_packet_latency:.1f}ms")
                    
                    # 🔥 立即发送音频数据给前端（流式）
                    audio_chunk_base64 = base64.b64encode(msg.payload).decode('utf-8')
                    await websocket_client.send_json({
                        "type": "audio_chunk",
                        "data": audio_chunk_base64,
                        "chunk_index": audio_chunks_sent
                    })
                    
                    audio_chunks_sent += 1
                    total_audio_size += len(msg.payload)
            
            # 等待发送任务完成
            await send_task
            
            # 计算总延迟
            total_time = (time.time() - start_time) * 1000
            first_packet_latency = (first_audio_recv_time - first_char_send_time) * 1000 if first_audio_recv_time else 0
            
            # 发送完成信号
            await websocket_client.send_json({
                "type": "synthesis_complete",
                "total_latency": total_time,
                "first_packet_latency": first_packet_latency,
                "audio_size": total_audio_size,
                "chunks_sent": audio_chunks_sent
            })
            
            print(f"  ✅ 流式合成完成: 总延迟 {total_time:.1f}ms, 发送 {audio_chunks_sent} 个音频块")
            
        except Exception as e:
            print(f"  ❌ 流式合成失败: {e}")
            raise


# ==================== FastAPI 应用 ====================

tts_manager = SimpleTTSManager()

@asynccontextmanager
async def lifespan(app: FastAPI):
    # 启动时
    await tts_manager.connect()
    print("🚀 TTS管理器已初始化")
    yield
    # 关闭时
    await tts_manager.disconnect()
    print("👋 TTS管理器已关闭")

app = FastAPI(title="生成式外呼系统 Demo", lifespan=lifespan)

# 创建static目录
static_dir = Path(__file__).parent / "static"
static_dir.mkdir(exist_ok=True)


@app.websocket("/ws")
async def websocket_endpoint(websocket: WebSocket):
    """WebSocket 主端点"""
    await websocket.accept()
    print("🔌 新的 WebSocket 连接")
    
    try:
        while True:
            data = await websocket.receive_json()
            
            if data['type'] == 'synthesize':
                text = data['text']
                print(f"📩 收到合成请求: {text}")
                
                # 通知开始处理
                await websocket.send_json({
                    "type": "status",
                    "message": "正在合成..."
                })
                
                try:
                    # 🎯 使用流式合成！
                    await tts_manager.synthesize_stream(text, websocket)
                    
                except Exception as e:
                    print(f"❌ 合成失败: {e}")
                    import traceback
                    traceback.print_exc()
                    await websocket.send_json({
                        "type": "error",
                        "message": str(e)
                    })
            
    except WebSocketDisconnect:
        print("❌ WebSocket 连接断开")


@app.get("/", response_class=HTMLResponse)
async def get_index():
    """返回主页面"""
    html_path = Path(__file__).parent / "simple_demo.html"
    if html_path.exists():
        return html_path.read_text(encoding='utf-8')
    else:
        return "<h1>请创建 simple_demo.html 文件</h1>"


@app.get("/health")
async def health_check():
    """健康检查"""
    return {
        "status": "ok",
        "tts_connected": tts_manager.is_connected
    }


if __name__ == "__main__":
    import uvicorn
    
    uvicorn.run(
        app,
        host="0.0.0.0",
        port=8080,
        log_level="info"
    )
