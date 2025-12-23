#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
流式TTS Web演示 - Flask后端
提供WebSocket连接复用和流式TTS服务
"""

import queue
import threading
from protocols import (
    EventType,
    MsgType,
    finish_connection,
    finish_session,
    receive_message,
    start_connection,
    start_session,
    task_request,
    wait_for_event,
)
import copy
import websockets
import ssl
import uuid
import time
import json
import asyncio
from flask_cors import CORS
from flask import Flask, render_template, request, jsonify, Response
import sys
import os
sys.path.insert(0, os.path.join(os.path.dirname(
    __file__), 'volcengine_bidirection_demo (1)'))


app = Flask(__name__)
CORS(app)

# 火山引擎配置
APPID = "5016422345"
ACCESS_TOKEN = "5bn0pKbGbFACgimTnDCKUgNwNd51bZPJ"
SPEAKER_ID = "S_kZXOHRXI1"

# 全局WebSocket连接
ws_connection = None
ws_lock = threading.Lock()
connection_time = 0


async def ensure_websocket_connection():
    """确保WebSocket连接已建立"""
    global ws_connection, connection_time

    if ws_connection is not None:
        try:
            # 测试连接是否还活着
            await asyncio.wait_for(ws_connection.ping(), timeout=1.0)
            return ws_connection, 0  # 连接已存在，耗时为0
        except:
            ws_connection = None

    # 建立新连接
    start_time = time.time()

    endpoint = "wss://openspeech.bytedance.com/api/v3/tts/bidirection"
    headers = {
        "X-Api-App-Key": APPID,
        "X-Api-Access-Key": ACCESS_TOKEN,
        "X-Api-Resource-Id": "volc.megatts.default",
        "X-Api-Connect-Id": str(uuid.uuid4()),
    }

    ssl_context = ssl.create_default_context()
    ssl_context.check_hostname = False
    ssl_context.verify_mode = ssl.CERT_NONE

    ws_connection = await asyncio.wait_for(
        websockets.connect(
            endpoint,
            additional_headers=headers,
            max_size=10 * 1024 * 1024,
            ssl=ssl_context,
            open_timeout=30,
            close_timeout=10
        ),
        timeout=30
    )

    await start_connection(ws_connection)
    await wait_for_event(
        ws_connection, MsgType.FullServerResponse, EventType.ConnectionStarted
    )

    connection_time = (time.time() - start_time) * 1000
    return ws_connection, connection_time


async def synthesize_streaming(text: str, char_interval: float = 0.005):
    """
    流式合成文本，返回事件流
    """
    websocket, conn_time = await ensure_websocket_connection()

    # 发送连接时间
    yield f"data: {json.dumps({'type': 'connection', 'time': conn_time})}\n\n"

    session_start_time = time.time()

    base_request = {
        "user": {"uid": str(uuid.uuid4())},
        "namespace": "BidirectionalTTS",
        "req_params": {
            "model": "seed-tts-1.1",
            "speaker": SPEAKER_ID,
            "audio_params": {
                "format": "mp3",
                "sample_rate": 24000,
                "enable_timestamp": True,
            },
            "additions": json.dumps({"disable_markdown_filter": False}),
        },
    }

    # 开始会话
    start_session_request = copy.deepcopy(base_request)
    start_session_request["event"] = EventType.StartSession
    session_id = str(uuid.uuid4())
    await start_session(
        websocket, json.dumps(start_session_request).encode(), session_id
    )
    await wait_for_event(
        websocket, MsgType.FullServerResponse, EventType.SessionStarted
    )

    first_char_send_time = None
    first_audio_recv_time = None
    audio_chunks_received = 0
    send_finished = False

    # 发送任务
    async def send_chars():
        nonlocal first_char_send_time, send_finished
        for i, char in enumerate(text):
            if i == 0:
                first_char_send_time = time.time()

            synthesis_request = copy.deepcopy(base_request)
            synthesis_request["event"] = EventType.TaskRequest
            synthesis_request["req_params"]["text"] = char
            await task_request(
                websocket, json.dumps(synthesis_request).encode(), session_id
            )

            if i < len(text) - 1:
                await asyncio.sleep(char_interval)

        await finish_session(websocket, session_id)
        send_finished = True

    # 创建发送任务（后台运行）
    send_task = asyncio.create_task(send_chars())

    # 发送开始计时事件
    yield f"data: {json.dumps({'type': 'timer_start', 'time': 0})}\n\n"

    # 接收音频
    audio_data = bytearray()
    last_progress_report = 0

    # 等待第一个字符发送
    while first_char_send_time is None:
        await asyncio.sleep(0.01)

    while True:
        try:
            # 使用超时接收消息，这样可以定期报告进度
            msg = await asyncio.wait_for(receive_message(websocket), timeout=0.1)

            if msg.type == MsgType.FullServerResponse:
                if msg.event == EventType.SessionFinished:
                    break
            elif msg.type == MsgType.AudioOnlyServer:
                if first_audio_recv_time is None:
                    first_audio_recv_time = time.time()
                    latency = (first_audio_recv_time -
                               first_char_send_time) * 1000
                    # 发送首包音频事件（停止计时）
                    yield f"data: {json.dumps({'type': 'first_audio', 'latency': latency})}\n\n"

                audio_chunks_received += 1
                # 发送音频数据（base64编码）
                import base64
                audio_b64 = base64.b64encode(msg.payload).decode('utf-8')
                yield f"data: {json.dumps({'type': 'audio', 'data': audio_b64, 'chunk': audio_chunks_received})}\n\n"

                audio_data.extend(msg.payload)

        except asyncio.TimeoutError:
            # 超时，报告文字发送进度
            if first_char_send_time and not first_audio_recv_time:
                elapsed = (time.time() - first_char_send_time) * 1000
                # 每100ms报告一次进度
                if elapsed - last_progress_report >= 100:
                    # 估算已发送字符数（基于时间和间隔）
                    estimated_chars = int(elapsed / (char_interval * 1000))
                    if estimated_chars > len(text):
                        estimated_chars = len(text)
                    yield f"data: {json.dumps({'type': 'text_progress', 'index': estimated_chars, 'total': len(text), 'elapsed': elapsed})}\n\n"
                    last_progress_report = elapsed

    # 等待发送任务完成
    await send_task

    # 发送完成事件
    total_time = (time.time() - first_char_send_time) * 1000
    yield f"data: {json.dumps({'type': 'complete', 'total_time': total_time, 'audio_size': len(audio_data)})}\n\n"


def run_async_generator(async_gen):
    """在同步上下文中运行异步生成器"""
    loop = asyncio.new_event_loop()
    asyncio.set_event_loop(loop)

    try:
        agen = async_gen.__aiter__()
        while True:
            try:
                yield loop.run_until_complete(agen.__anext__())
            except StopAsyncIteration:
                break
    finally:
        loop.close()


@app.route('/')
def index():
    return render_template('tts_demo.html')


@app.route('/synthesize', methods=['POST'])
def synthesize():
    """流式合成接口"""
    data = request.json
    text = data.get('text', '')
    char_interval = data.get('char_interval', 0.005)

    return Response(
        run_async_generator(synthesize_streaming(text, char_interval)),
        mimetype='text/event-stream',
        headers={
            'Cache-Control': 'no-cache',
            'X-Accel-Buffering': 'no'
        }
    )


@app.route('/close_connection', methods=['POST'])
def close_connection():
    """关闭WebSocket连接"""
    global ws_connection

    async def close():
        global ws_connection
        if ws_connection:
            try:
                await finish_connection(ws_connection)
                await wait_for_event(
                    ws_connection, MsgType.FullServerResponse, EventType.ConnectionFinished
                )
                await ws_connection.close()
            except:
                pass
            ws_connection = None

    loop = asyncio.new_event_loop()
    asyncio.set_event_loop(loop)
    loop.run_until_complete(close())
    loop.close()

    return jsonify({'status': 'ok'})


if __name__ == '__main__':
    # 创建templates目录
    os.makedirs('templates', exist_ok=True)

    print("\n" + "=" * 70)
    print("🎤 流式TTS Web演示服务")
    print("=" * 70)
    print("\n📡 服务地址: http://localhost:5001")
    print("💡 在浏览器中打开上述地址即可使用\n")

    app.run(debug=True, host='0.0.0.0', port=5001, threaded=True)
