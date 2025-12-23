#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
基于火山引擎双向TTS的覆盖式接话方案
利用官方 stop 机制实现真正的"投机生成"
"""

import asyncio
import websockets
import json
import uuid
import time
from typing import Optional, Dict


class 覆盖式TTS管理器:
    """
    核心能力：
    1. 每400ms接收新的接话文本
    2. 立即stop旧的request_id
    3. 发送新的request_id开始生成
    4. 只播放最后确认的版本
    
    基于火山引擎官方能力：
    - stop机制：立即中止当前任务
    - 多request_id：支持快速切换
    - 连接复用：一个连接多次合成
    """
    
    def __init__(self, websocket):
        self.websocket = websocket
        self.current_request_id: Optional[str] = None
        self.audio_buffers: Dict[str, bytearray] = {}
        self.confirmed_request_id: Optional[str] = None
        self.is_user_speaking = True
        
    async def update_接话(self, new_text: str):
        """
        每400ms调用一次，更新接话内容
        
        流程：
        1. stop 当前正在生成的 request_id
        2. 创建新的 request_id
        3. 发送新文本开始生成
        4. 接收音频到缓冲区（但不播放）
        """
        # 1. Stop 旧的任务
        if self.current_request_id:
            await self._send_stop(self.current_request_id)
            print(f"  🛑 停止旧任务: {self.current_request_id[:8]}")
        
        # 2. 创建新任务
        new_request_id = str(uuid.uuid4())
        self.current_request_id = new_request_id
        self.audio_buffers[new_request_id] = bytearray()
        
        print(f"  🆕 开始新任务: {new_request_id[:8]} - 文本: '{new_text}'")
        
        # 3. 发送新文本（流式发送）
        await self._send_text_stream(new_request_id, new_text)
        
        # 4. 在后台接收音频（不阻塞）
        asyncio.create_task(self._receive_audio(new_request_id))
    
    async def confirm_final_接话(self):
        """
        用户停止说话时调用
        确认最后一个 request_id 为最终版本
        """
        self.is_user_speaking = False
        self.confirmed_request_id = self.current_request_id
        print(f"  ✅ 确认最终版本: {self.confirmed_request_id[:8]}")
    
    async def get_final_audio(self) -> bytes:
        """
        获取最终确认的音频
        如果还没生成完，等待生成完成
        """
        if not self.confirmed_request_id:
            raise ValueError("未确认最终版本")
        
        # 等待音频生成完成
        while self.confirmed_request_id not in self.audio_buffers:
            await asyncio.sleep(0.01)
        
        # 可能还在生成中，等待一小段时间确保收到足够音频
        # 或者等待 finish 事件
        await asyncio.sleep(0.1)
        
        return bytes(self.audio_buffers[self.confirmed_request_id])
    
    async def _send_stop(self, request_id: str):
        """发送 stop 消息"""
        stop_msg = {
            "action": "stop",
            "request_id": request_id
        }
        await self.websocket.send(json.dumps(stop_msg))
    
    async def _send_text_stream(self, request_id: str, text: str):
        """流式发送文本（每5ms一个字符）"""
        for char in text:
            msg = {
                "action": "synthesize",
                "request_id": request_id,
                "text": char,
                # ... 其他参数
            }
            await self.websocket.send(json.dumps(msg))
            await asyncio.sleep(0.005)
        
        # 发送结束标记
        finish_msg = {
            "action": "finish",
            "request_id": request_id
        }
        await self.websocket.send(json.dumps(finish_msg))
    
    async def _receive_audio(self, request_id: str):
        """接收音频到缓冲区"""
        try:
            while True:
                # 接收消息
                msg = await self.websocket.recv()
                data = json.loads(msg)
                
                # 检查是否是这个 request_id 的音频
                if data.get("request_id") != request_id:
                    continue
                
                # 如果是音频数据
                if data.get("type") == "audio":
                    audio_chunk = data.get("audio")  # base64 或 binary
                    self.audio_buffers[request_id].extend(audio_chunk)
                
                # 如果任务完成
                if data.get("event") == "finished":
                    print(f"  ✅ 任务完成: {request_id[:8]}")
                    break
                
        except Exception as e:
            print(f"  ❌ 接收音频失败: {e}")


class 生成式外呼接话系统:
    """
    完整的接话系统
    """
    
    def __init__(self):
        self.websocket = None
        self.tts_manager = None
        self.asr_buffer = ""
        
    async def connect(self):
        """建立 WebSocket 连接"""
        # ... 连接逻辑
        self.tts_manager = 覆盖式TTS管理器(self.websocket)
    
    async def on_asr_chunk_400ms(self, asr_text: str):
        """
        每400ms的ASR结果
        
        场景：用户还在说话
        """
        self.asr_buffer += asr_text
        
        # 1. 接话Agent快速预测（100ms内）
        接话文本 = await self._predict_接话(self.asr_buffer)
        
        # 2. 更新TTS（stop旧的 + 开始新的）
        await self.tts_manager.update_接话(接话文本)
    
    async def on_user_stop_speaking(self):
        """
        用户停止说话（VAD检测）
        """
        # 1. 确认最终版本
        await self.tts_manager.confirm_final_接话()
        
        # 2. 获取音频（可能已经生成好了，也可能还在生成）
        接话音频 = await self.tts_manager.get_final_audio()
        
        # 3. 播放接话
        await self._play_audio(接话音频)
        
        # 4. 同时启动业务回复生成
        asyncio.create_task(self._generate_business_response())
    
    async def _predict_接话(self, partial_asr: str) -> str:
        """
        接话Agent预测
        
        示例逻辑：
        - 如果包含"产品"、"价格" → "好的，关于这个问题"
        - 如果包含"不想" → "我明白您的顾虑"
        - 默认 → "嗯，好的"
        """
        # 这里可以接入轻量级模型
        if "产品" in partial_asr or "价格" in partial_asr:
            return "好的，关于这个问题"
        elif "不想" in partial_asr or "不需要" in partial_asr:
            return "我明白您的顾虑"
        else:
            return "嗯，好的"
    
    async def _play_audio(self, audio_data: bytes):
        """播放音频"""
        # 使用 mpg123 或其他播放器
        pass
    
    async def _generate_business_response(self):
        """生成业务回复"""
        # 调用业务Agent
        # 流式推送给TTS
        pass


# ============================================
# 实际使用示例
# ============================================

async def demo():
    """
    模拟真实场景
    """
    系统 = 生成式外呼接话系统()
    await 系统.connect()
    
    # 模拟用户说话过程
    print("\n【场景】用户正在说话...")
    print()
    
    # 400ms: "我想问一下"
    print("⏱️  400ms - ASR: '我想问一下'")
    await 系统.on_asr_chunk_400ms("我想问一下")
    await asyncio.sleep(0.4)
    
    # 800ms: "我想问一下这个产品"
    print("⏱️  800ms - ASR: '这个产品'")
    await 系统.on_asr_chunk_400ms("这个产品")
    await asyncio.sleep(0.4)
    
    # 1200ms: "我想问一下这个产品的价格"
    print("⏱️  1200ms - ASR: '的价格'")
    await 系统.on_asr_chunk_400ms("的价格")
    await asyncio.sleep(0.4)
    
    # 1600ms: 用户停止说话
    print("⏱️  1600ms - 用户停止说话")
    print()
    await 系统.on_user_stop_speaking()
    
    print("\n【结果】")
    print("  - 接话已播放（最后一次生成的版本）")
    print("  - 业务回复正在生成中...")


# ============================================
# 关键时间线分析
# ============================================

"""
时间线（用户说话1.6秒的场景）：

0ms: 用户开始说话
  ↓
400ms: ASR第1次切片 "我想问一下"
  → 接话Agent预测: "嗯，好的" (100ms)
  → TTS开始生成 request_id=A
  ↓
800ms: ASR第2次切片 "这个产品"
  → 接话Agent预测: "好的，关于这个问题" (100ms)
  → stop request_id=A (< 80ms)
  → TTS开始生成 request_id=B
  ↓
1200ms: ASR第3次切片 "的价格"
  → 接话Agent预测: "好的，关于这个问题" (100ms, 和上次一样)
  → stop request_id=B (< 80ms)
  → TTS开始生成 request_id=C
  ↓
1600ms: 用户停止说话
  → 确认 request_id=C 为最终版本
  → 等待 C 生成完成（可能已经生成了50%+）
  → 播放 C 的音频
  
总延迟分析：
- 如果 C 已经生成完（用户说话1.6秒，C生成了0.4秒）：
  延迟 = 0ms（立即播放）✅✅✅
  
- 如果 C 还没生成完（需要再等0.2秒）：
  延迟 = 200ms ✅
  
对比原方案（用户停止后才开始生成）：
  延迟 = 500ms（TTS首帧）❌

优势：节省 300-500ms！
"""


if __name__ == "__main__":
    asyncio.run(demo())

