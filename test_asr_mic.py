#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
火山引擎 ASR 实时测试脚本（麦克风版）
"""

import asyncio
import websockets
import json
import uuid
import ssl
import gzip
import base64
import hmac
from hashlib import sha256
from urllib.parse import urlparse
import sounddevice as sd
import sys

# ASR 配置
appid = "8553949156"
token = "JtW8i-jT1AeU66f6h2CXPnWhMTqgqf3m"
secret = "N2G8gg8LSMHPxlzhGKBRt0LynQSP1FKK"
cluster = "volcengine_streaming_common"
endpoint = "wss://openspeech.bytedance.com/api/v2/asr"

PROTOCOL_VERSION = 0b0001
CLIENT_FULL_REQUEST = 0b0001
CLIENT_AUDIO_ONLY_REQUEST = 0b0010
SERVER_FULL_RESPONSE = 0b1001

NO_SEQUENCE = 0b0000
JSON = 0b0001
GZIP = 0b0001

def generate_header(
    version=PROTOCOL_VERSION,
    message_type=CLIENT_FULL_REQUEST,
    message_type_specific_flags=NO_SEQUENCE,
    serial_method=JSON,
    compression_type=GZIP,
    reserved_data=0x00
):
    header = bytearray()
    header_size = 1
    header.append((version << 4) | header_size)
    header.append((message_type << 4) | message_type_specific_flags)
    header.append((serial_method << 4) | compression_type)
    header.append(reserved_data)
    return header

def parse_response(res):
    header_size = res[0] & 0x0f
    message_type = res[1] >> 4
    message_compression = res[2] & 0x0f
    serialization_method = res[2] >> 4
    
    payload = res[header_size * 4:]
    result = {}
    
    if message_type == SERVER_FULL_RESPONSE:
        payload_size = int.from_bytes(payload[:4], "big", signed=True)
        payload_msg = payload[4:]
    else:
        return result
    
    if message_compression == GZIP:
        payload_msg = gzip.decompress(payload_msg)
    
    if serialization_method == JSON:
        payload_msg = json.loads(str(payload_msg, "utf-8"))
    
    result['payload_msg'] = payload_msg
    return result

def signature_auth(data):
    """生成签名认证 Header"""
    header_dicts = {'Custom': 'auth_custom'}
    url_parse = urlparse(endpoint)
    input_str = 'GET {} HTTP/1.1\n'.format(url_parse.path)
    auth_headers = 'Custom'
    for header in auth_headers.split(','):
        input_str += '{}\n'.format(header_dicts[header])
    input_data = bytearray(input_str, 'utf-8')
    input_data += data
    mac = base64.urlsafe_b64encode(
        hmac.new(secret.encode('utf-8'), input_data, digestmod=sha256).digest())
    header_dicts['Authorization'] = 'HMAC256; access_token="{}"; mac="{}"; h="{}"'.format(
        token, str(mac, 'utf-8'), auth_headers)
    return header_dicts

async def test_asr():
    print("🚀 开始测试火山引擎 ASR（麦克风实时）")
    print("=" * 60)
    
    # 1. 检查麦克风设备
    print("\n📋 可用音频设备:")
    devices = sd.query_devices()
    for i, dev in enumerate(devices):
        if dev['max_input_channels'] > 0:
            print(f"  [{i}] {dev['name']} (输入通道: {dev['max_input_channels']})")
    
    print(f"\n🎤 使用默认输入设备: {sd.query_devices(kind='input')['name']}")
    print("=" * 60)
    
    # 2. 构造初始请求
    reqid = str(uuid.uuid4())
    req_params = {
        'app': {
            'appid': appid,
            'cluster': cluster,
            'token': token,
        },
        'user': {'uid': "test_user"},
        'request': {
            'reqid': reqid,
            'nbest': 1,
            'workflow': "audio_in,resample,partition,vad,fe,decode,itn,nlu_punctuate",
            'show_language': False,
            'show_utterances': False,
            'result_type': "full",
            "sequence": 1
        },
        'audio': {
            'format': "wav",
            'rate': 16000,
            'language': "zh-CN",
            'bits': 16,
            'channel': 1,
            'codec': "raw"
        }
    }
    
    payload_bytes = json.dumps(req_params).encode('utf-8')
    payload_bytes = gzip.compress(payload_bytes)
    
    full_client_request = bytearray(generate_header())
    full_client_request.extend((len(payload_bytes)).to_bytes(4, 'big'))
    full_client_request.extend(payload_bytes)
    
    # 3. 连接 WebSocket
    headers = signature_auth(full_client_request)
    
    ssl_context = ssl.create_default_context()
    ssl_context.check_hostname = False
    ssl_context.verify_mode = ssl.CERT_NONE
    
    try:
        async with websockets.connect(
            endpoint, 
            additional_headers=headers, 
            max_size=10*1024*1024, 
            ssl=ssl_context
        ) as ws:
            print("\n✅ WebSocket 连接成功！")
            
            # 发送初始请求
            await ws.send(full_client_request)
            
            # 接收初始响应
            init_res = await ws.recv()
            init_result = parse_response(init_res)
            code = init_result.get('payload_msg', {}).get('code', 0)
            
            if code != 1000:
                print(f"❌ 初始化失败: {init_result}")
                return
            
            print("✅ ASR 初始化成功！")
            print("\n🎤 开始录音... (请说话，按 Ctrl+C 停止)")
            print("=" * 60)
            
            # 4. 启动录音
            loop = asyncio.get_running_loop()
            audio_queue = asyncio.Queue()
            running = True
            
            def callback(indata, frames, time, status):
                if status:
                    print(f"⚠️ 音频状态: {status}", file=sys.stderr)
                loop.call_soon_threadsafe(audio_queue.put_nowait, bytes(indata))
            
            stream = sd.RawInputStream(
                samplerate=16000, 
                blocksize=3200, 
                device=None, 
                dtype='int16', 
                channels=1, 
                callback=callback
            )
            
            with stream:
                print(f"📡 音频流已启动 (采样率: 16000Hz, 块大小: 3200)")
                
                async def sender():
                    count = 0
                    first_chunk = True
                    wav_buffer = bytearray()
                    
                    while running:
                        try:
                            data = await asyncio.wait_for(audio_queue.get(), timeout=0.1)
                            count += 1
                            
                            # 如果是第一个块，需要添加 WAV header
                            if first_chunk:
                                import wave
                                import io
                                
                                # 创建临时 WAV 文件（只是为了生成 header）
                                wav_io = io.BytesIO()
                                with wave.open(wav_io, 'wb') as wav_file:
                                    wav_file.setnchannels(1)
                                    wav_file.setsampwidth(2)  # 16-bit = 2 bytes
                                    wav_file.setframerate(16000)
                                    wav_file.writeframes(data)
                                
                                # 获取完整的 WAV 数据（包括 header）
                                chunk_to_send = wav_io.getvalue()
                                first_chunk = False
                                print(f"  📤 发送第一个块（包含 WAV header，共 {len(chunk_to_send)} 字节）")
                            else:
                                chunk_to_send = data
                            
                            # 压缩并发送
                            payload_bytes = gzip.compress(chunk_to_send)
                            audio_req = bytearray(generate_header(message_type=CLIENT_AUDIO_ONLY_REQUEST))
                            audio_req.extend((len(payload_bytes)).to_bytes(4, 'big'))
                            audio_req.extend(payload_bytes)
                            
                            await ws.send(audio_req)
                            
                            if count % 50 == 0:
                                print(f"  📤 已发送 {count} 个音频块")
                        except asyncio.TimeoutError:
                            continue
                
                async def receiver():
                    resp_count = 0
                    while running:
                        try:
                            res = await ws.recv()
                            result = parse_response(res)
                            resp_count += 1
                            
                            # 打印所有响应（前10个详细，后面只计数）
                            if resp_count <= 10:
                                print(f"  📥 响应 #{resp_count}: {result}")
                            elif resp_count % 50 == 0:
                                print(f"  📥 已收到 {resp_count} 个响应")
                            
                            # 打印识别结果
                            if 'payload_msg' in result and 'result' in result['payload_msg']:
                                text_result = result['payload_msg']['result']
                                if text_result:
                                    text = text_result[0].get('text', '')
                                    is_final = result['payload_msg'].get('sequence', 0) < 0
                                    
                                    if text:
                                        status = "【最终】" if is_final else "【临时】"
                                        print(f"\n🎯 {status} {text}\n")
                        except Exception as e:
                            print(f"\n❌ 接收错误: {e}")
                            break
                
                try:
                    await asyncio.gather(sender(), receiver())
                except KeyboardInterrupt:
                    print("\n\n👋 用户中断，正在退出...")
                    running = False
                    
    except Exception as e:
        print(f"\n❌ 测试失败: {e}")
        import traceback
        traceback.print_exc()

if __name__ == "__main__":
    try:
        asyncio.run(test_asr())
    except KeyboardInterrupt:
        print("\n👋 退出")
