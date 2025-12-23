#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
生成式外呼 v5.Speculative - 投机版本选择架构
每次 ASR interim 都启动投机任务，VAD 触发后选择已就绪的最新版本

特点：
1. 投机版本选择：延时更低，VAD后可能0ms延迟
2. 提示词传参：接话Agent和策略Agent的提示词通过代码传递
3. 对话历史：维护多轮对话上下文
4. 客户信息：支持传递欠款信息等业务参数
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
import gzip
import sounddevice as sd
import base64
import hmac
from hashlib import sha256
from urllib.parse import urlparse
from typing import Dict, AsyncIterator
from dataclasses import dataclass

# 添加 protocols 模块路径
sys.path.insert(
    0, os.path.join(os.path.dirname(__file__), "volcengine_bidirection_demo (1)")
)

from protocols.protocols import (
    MsgType,
    EventType,
    Message,
    MsgTypeFlagBits,
    start_connection,
    finish_connection,
    start_session,
    finish_session,
    task_request,
    receive_message,
    wait_for_event,
)

# ==================== 配置 ====================
CONFIG = {
    "volcengine": {
        "appid": "5016422345",
        "access_token": "5bn0pKbGbFACgimTnDCKUgNwNd51bZPJ",
        "speaker_id": "S_wb5xvg7B1",
        "endpoint": "wss://openspeech.bytedance.com/api/v3/tts/bidirection",
        "model": "seed-tts-1.1",
        "audio": {"format": "mp3", "sample_rate": 24000, "enable_timestamp": True},
        "char_interval": 0.005,
    },
    "architecture": {
        "asr_chunk_interval": 0.2,
        "vad_silence_threshold": 0.35,
        "agent_generation_time": 0.1,
    },
}

# ==================== 投机架构调优参数 ====================
SPEC_TUNING = {
    "vad_silence_ms": 500,  # VAD 静默阈值
    "tts_ready_timeout_sec": 2.0,  # TTS 就绪超时
}

# ==================== 提示词模板 ====================
# 接话 Agent 提示词
SPECULATIVE_AGENT_PROMPT = """你是众安贷的催收员，正在打电话。你的任务是：在对方说完话后，**直接回应**。

# 核心要求
- 你的回复必须是一个**完整的短句**，以"。"或"？"结尾
- 长度：8-20个字
- **绝对禁止重复对方的话！** 不要复述对方说了什么

# 禁止（非常重要！）
- ❌ 禁止重复对方的话："明天处理？" "没钱？" "卡被冻结了？" 这些都不行！
- ❌ 禁止说半句话
- ❌ 禁止客套话

# 正确的回应方式
1. 对方说"明天处理" → 直接说 "今天最好，明天费用又涨了。"
2. 对方说"没钱" → 直接说 "先还一部分也行，能还多少？"
3. 对方说"卡被冻结了" → 直接说 "支付宝或微信能转吗？"
4. 对方在找借口 → 直接说 "那这笔账你打算怎么处理？"
5. 对方在骂人 → 直接说 "骂人解决不了问题。"
6. 对方要挂电话 → 直接说 "先别挂，听我说完。"
7. 对方问金额 → 直接说 "一共{total_due}元。"
8. 对方答应还款 → 直接说 "好，几点能转？"
9. 对方问是谁 → 直接说 "众安贷催收。"

# 客户信息
- 应还总额：{total_due}元

# 对话历史
{history}

# 客户刚说
{current_msg}

# 输出
直接回应，不要重复对方的话！必须以"。"或"？"结尾。"""

# 策略 Agent 提示词
STRATEGY_AGENT_PROMPT = """你是众安贷的催收员，正在和客户沟通。
你的搭档刚刚说了："{speculative_msg}"
你的任务是：**接着搭档的话继续说**，不要重复搭档说过的内容。

# ❌ 绝对禁止（非常重要！）
- 禁止重复搭档说过的话！搭档说了"众安贷催收"，你就不能再说"众安贷催收"
- 禁止重复开头！直接说新的内容

# ✅ 正确的接话方式
- 搭档说"众安贷催收。" → 你接着说"您这笔4016元逾期28天了，方便聊聊吗？"
- 搭档说"先还一部分也行。" → 你接着说"哪怕500也行，咱们申请个分期。"
- 搭档说"那这笔账你打算怎么还？" → 你接着说"是今天处理还是明天？"

# 客户信息
- 应还总额：{total_due}元
- 逾期天数：{overdue_days}天

# 对话历史
{history}

# 客户刚说
{current_msg}

# 🔥 多元策略（根据客户态度选择）

## 策略1：了解情况（客户说有困难时）
- "具体是什么情况？"
- "是资金问题还是其他原因？"

## 策略2：共情+推进（客户确实有困难时）
- "我理解，但账得处理。能还多少？"
- "谁都有难处，先还一部分行吗？"

## 策略3：提供方案（客户愿意沟通时）
- "先还500也行，我帮你申请分期。"
- "每个月还一点，压力也小。"

## 策略4：确认跟进（客户答应还款时）
- "好，几点能转？"
- "行，我下午再联系你确认。"

## 策略5：温和提醒
- "早处理早安心。"
- "越早处理费用越少。"

## 策略6：施压（客户恶意拖延时才用）
- "再拖费用更高。"
- "逾期记录已上报了。"

# 输出规则
- 直接接着搭档的话说，不要重复搭档的内容
- 15-40个字"""


# ==================== 协议常量 ====================
PROTOCOL_VERSION = 0b0001
CLIENT_FULL_REQUEST = 0b0001
CLIENT_AUDIO_ONLY_REQUEST = 0b0010
SERVER_FULL_RESPONSE = 0b1001
SERVER_ACK = 0b1011
SERVER_ERROR_RESPONSE = 0b1111

NO_SEQUENCE = 0b0000
POS_SEQUENCE = 0b0001
NEG_SEQUENCE = 0b0010
NEG_SEQUENCE_1 = 0b0011

NO_SERIALIZATION = 0b0000
JSON = 0b0001
GZIP = 0b0001


def generate_header(
    version=PROTOCOL_VERSION,
    message_type=CLIENT_FULL_REQUEST,
    message_type_specific_flags=NO_SEQUENCE,
    serial_method=JSON,
    compression_type=GZIP,
    reserved_data=0x00,
):
    header = bytearray()
    header_size = 1
    header.append((version << 4) | header_size)
    header.append((message_type << 4) | message_type_specific_flags)
    header.append((serial_method << 4) | compression_type)
    header.append(reserved_data)
    return header


def parse_response(res):
    protocol_version = res[0] >> 4
    header_size = res[0] & 0x0F
    message_type = res[1] >> 4
    message_type_specific_flags = res[1] & 0x0F
    serialization_method = res[2] >> 4
    message_compression = res[2] & 0x0F
    reserved = res[3]

    payload = res[header_size * 4 :]
    result = {}
    payload_msg = None
    payload_size = 0

    if message_type == SERVER_FULL_RESPONSE:
        payload_size = int.from_bytes(payload[:4], "big", signed=True)
        payload_msg = payload[4:]
    elif message_type == SERVER_ACK:
        seq = int.from_bytes(payload[:4], "big", signed=True)
        if len(payload) >= 8:
            payload_size = int.from_bytes(payload[4:8], "big", signed=False)
            payload_msg = payload[8:]
        result["seq"] = seq
    elif message_type == SERVER_ERROR_RESPONSE:
        code = int.from_bytes(payload[:4], "big", signed=False)
        result["code"] = code
        payload_size = int.from_bytes(payload[4:8], "big", signed=False)
        payload_msg = payload[8:]
    else:
        return result

    if payload_msg is not None:
        if message_compression == GZIP:
            payload_msg = gzip.decompress(payload_msg)
        if serialization_method == JSON:
            payload_msg = json.loads(str(payload_msg, "utf-8"))
        result["payload_msg"] = payload_msg

    return result


# ==================== Volcengine ASR ====================
class VolcASR:
    def __init__(self, output_queue: asyncio.Queue):
        self.output_queue = output_queue
        self.appid = "8553949156"
        self.token = "JtW8i-jT1AeU66f6h2CXPnWhMTqgqf3m"
        self.secret = "N2G8gg8LSMHPxlzhGKBRt0LynQSP1FKK"
        self.cluster = "volcengine_streaming_common"
        self.endpoint = "wss://openspeech.bytedance.com/api/v2/asr"
        self.sample_rate = 16000
        self.channels = 1
        self.running = False
        self.muted = False
        self.task = None
        self._should_restart = False

    def signature_auth(self, data):
        header_dicts = {"Custom": "auth_custom"}
        url_parse = urlparse(self.endpoint)
        input_str = "GET {} HTTP/1.1\n".format(url_parse.path)
        auth_headers = "Custom"
        for header in auth_headers.split(","):
            input_str += "{}\n".format(header_dicts[header])
        input_data = bytearray(input_str, "utf-8")
        input_data += data
        mac = base64.urlsafe_b64encode(
            hmac.new(self.secret.encode("utf-8"), input_data, digestmod=sha256).digest()
        )
        header_dicts["Authorization"] = (
            'HMAC256; access_token="{}"; mac="{}"; h="{}"'.format(
                self.token, str(mac, "utf-8"), auth_headers
            )
        )
        return header_dicts

    async def restart_session(self):
        self._should_restart = True
        print("  🔄 ASR 会话将在下一轮重建")

    async def start(self):
        self.running = True
        while self.running:
            self._should_restart = False
            await self._run_session()
            if self._should_restart:
                print("  🔄 正在重建 ASR 连接...")
                while not self.output_queue.empty():
                    try:
                        self.output_queue.get_nowait()
                    except:
                        break
                await asyncio.sleep(0.1)
            else:
                break

    async def _run_session(self):
        print(f"🔌 连接 Volcengine ASR...")
        ssl_context = ssl.create_default_context()
        ssl_context.check_hostname = False
        ssl_context.verify_mode = ssl.CERT_NONE

        reqid = str(uuid.uuid4())
        req_params = {
            "app": {"appid": self.appid, "cluster": self.cluster, "token": self.token},
            "user": {"uid": "user_1"},
            "request": {
                "reqid": reqid,
                "nbest": 1,
                "workflow": "audio_in,resample,partition,vad,fe,decode,itn,nlu_punctuate",
                "show_language": False,
                "show_utterances": False,
                "result_type": "full",
                "sequence": 1,
            },
            "audio": {
                "format": "wav",
                "rate": self.sample_rate,
                "language": "zh-CN",
                "bits": 16,
                "channel": self.channels,
                "codec": "raw",
            },
        }

        payload_bytes = json.dumps(req_params).encode("utf-8")
        payload_bytes = gzip.compress(payload_bytes)
        full_client_request = bytearray(generate_header())
        full_client_request.extend((len(payload_bytes)).to_bytes(4, "big"))
        full_client_request.extend(payload_bytes)
        headers = self.signature_auth(full_client_request)

        try:
            async with websockets.connect(
                self.endpoint,
                additional_headers=headers,
                max_size=10 * 1024 * 1024,
                ssl=ssl_context,
            ) as ws:
                print("✅ ASR 连接成功！(请说话)")
                await ws.send(full_client_request)

                init_res = await ws.recv()
                init_result = parse_response(init_res)
                print(f"  📥 初始化响应: {init_result}")

                if "payload_msg" in init_result:
                    code = init_result["payload_msg"].get("code", 0)
                    if code != 1000:
                        print(f"  ❌ 初始化失败，code={code}")
                        return
                    else:
                        print(f"  ✅ 初始化成功！")

                loop = asyncio.get_running_loop()
                audio_queue = asyncio.Queue()

                def callback(indata, frames, time_info, status):
                    if status:
                        print(status, file=sys.stderr)
                    loop.call_soon_threadsafe(audio_queue.put_nowait, bytes(indata))

                mic_device = 1  # MacBook Pro麦克风
                print(f"🎤 使用麦克风: {sd.query_devices(mic_device)['name']}")

                stream = sd.RawInputStream(
                    samplerate=self.sample_rate,
                    blocksize=3200,
                    device=mic_device,
                    dtype="int16",
                    channels=self.channels,
                    callback=callback,
                )

                with stream:

                    async def sender():
                        count = 0
                        first_chunk = True
                        while self.running and not self._should_restart:
                            try:
                                data = await asyncio.wait_for(
                                    audio_queue.get(), timeout=0.5
                                )
                            except asyncio.TimeoutError:
                                continue

                            if self.muted:
                                continue

                            count += 1
                            if first_chunk:
                                import wave
                                import io

                                wav_io = io.BytesIO()
                                with wave.open(wav_io, "wb") as wav_file:
                                    wav_file.setnchannels(self.channels)
                                    wav_file.setsampwidth(2)
                                    wav_file.setframerate(self.sample_rate)
                                    wav_file.writeframes(data)
                                chunk_to_send = wav_io.getvalue()
                                first_chunk = False
                                print(f"  📤 发送第一个音频块（包含 WAV header）")
                            else:
                                chunk_to_send = data

                            payload_bytes = gzip.compress(chunk_to_send)
                            audio_req = bytearray(
                                generate_header(message_type=CLIENT_AUDIO_ONLY_REQUEST)
                            )
                            audio_req.extend((len(payload_bytes)).to_bytes(4, "big"))
                            audio_req.extend(payload_bytes)
                            await ws.send(audio_req)

                    async def receiver():
                        while self.running and not self._should_restart:
                            try:
                                res = await asyncio.wait_for(ws.recv(), timeout=1.0)
                                result = parse_response(res)
                                if (
                                    "payload_msg" in result
                                    and "result" in result["payload_msg"]
                                ):
                                    text_result = result["payload_msg"]["result"]
                                    if text_result:
                                        text = text_result[0].get("text", "")
                                        is_final = (
                                            result["payload_msg"].get("sequence", 0) < 0
                                        )
                                        if text:
                                            status_icon = "✅" if is_final else "💬"
                                            print(f"{status_icon} ASR: {text}")
                                            await self.output_queue.put(
                                                {
                                                    "type": (
                                                        "final"
                                                        if is_final
                                                        else "interim"
                                                    ),
                                                    "text": text,
                                                    "timestamp": time.time(),
                                                }
                                            )
                            except asyncio.TimeoutError:
                                continue
                            except Exception as e:
                                print(f"ASR Receive Error: {e}")
                                break

                    await asyncio.gather(sender(), receiver())

        except Exception as e:
            print(f"❌ ASR 错误: {e}")
            import traceback

            traceback.print_exc()


# ==================== 投机 Agent（提示词传参）====================
import requests


class SpeculativeAgent:
    def _call_api(self, text: str, history: str = "", total_due: int = 0) -> str:
        """调用投机 Agent API，使用提示词传参"""
        url = "http://za-aigc-platform.test.za.biz/v2/bots/b2024031417506609/s2025111414248727/execute"
        headers = {
            "access-key": "20240723155001PRWCVAXHZFDOCSXJYL",
            "access-channel": "xlink_touch",
            "Content-Type": "application/json",
            "stream": "true",
        }

        # 使用提示词模板，通过 msg 参数传递完整提示词
        prompt = SPECULATIVE_AGENT_PROMPT.format(
            history=history or "（无历史对话）", current_msg=text, total_due=total_due
        )

        payload = {
            "skillParams": {"msg": prompt},
            "isNeedSession": False,
        }

        full_text = ""
        try:
            resp = requests.post(
                url, json=payload, headers=headers, stream=True, timeout=5.0
            )
            if resp.status_code == 200:
                for line in resp.iter_lines():
                    if not line:
                        continue
                    decoded_line = line.decode("utf-8")
                    if decoded_line.startswith("data:"):
                        json_str = decoded_line[5:]
                        try:
                            data_obj = json.loads(json_str)
                            chunk = data_obj.get("data", "")
                            full_text += chunk
                        except:
                            pass

                # 清理引号
                if full_text.startswith('"') and full_text.endswith('"'):
                    full_text = full_text[1:-1]
                full_text = full_text.replace('\\"', '"')
                return full_text
            else:
                print(f"⚠️ API Error: {resp.status_code} - {resp.text}")
                return ""
        except Exception as e:
            print(f"⚠️ API Exception: {e}")
            return ""

    async def generate_reply_text(
        self,
        partial_input: str,
        history: str = "",
        version: int = 0,
        total_due: int = 0,
    ) -> str:
        loop = asyncio.get_running_loop()
        reply = await loop.run_in_executor(
            None, self._call_api, partial_input, history, total_due
        )
        if reply:
            return reply
        return "嗯，"


# ==================== 策略 Agent（提示词传参）====================
class StrategyLLM:
    def _stream_api(
        self,
        history: str,
        current_msg: str,
        speculative_msg: str,
        customer_info: dict = None,
    ):
        """流式调用策略 API，使用提示词传参"""
        url = "http://za-aigc-platform.test.za.biz/v2/bots/b2024031417506609/s2025112416478503/execute"
        headers = {
            "access-key": "20240723155001PRWCVAXHZFDOCSXJYL",
            "access-channel": "xlink_touch",
            "Content-Type": "application/json",
            "stream": "true",
        }

        # 使用提示词模板
        prompt = STRATEGY_AGENT_PROMPT.format(
            speculative_msg=speculative_msg or "",
            overdue_days=customer_info.get("overdue_days", 0) if customer_info else 0,
            total_due=customer_info.get("total_due", 0) if customer_info else 0,
            history=history or "（无历史对话）",
            current_msg=current_msg or "",
        )

        payload = {
            "skillParams": {
                "history": history,
                "current_msg": prompt,  # 把完整提示词放在 current_msg
                "speculative_msg": speculative_msg,
            },
            "isNeedSession": False,
        }

        try:
            api_start = time.time()
            resp = requests.post(
                url, json=payload, headers=headers, stream=True, timeout=10.0
            )
            chunk_count = 0
            total_chars = 0
            if resp.status_code == 200:
                for line in resp.iter_lines():
                    if not line:
                        continue
                    decoded_line = line.decode("utf-8")
                    if decoded_line.startswith("data:"):
                        json_str = decoded_line[5:]
                        try:
                            data_obj = json.loads(json_str)
                            chunk = data_obj.get("data", "")
                            if chunk:
                                chunk_count += 1
                                elapsed = (time.time() - api_start) * 1000
                                # 清理引号
                                if chunk.startswith('"'):
                                    chunk = chunk[1:]
                                if chunk.endswith('"'):
                                    chunk = chunk[:-1]
                                chunk = chunk.replace('\\"', '"')
                                total_chars += len(chunk)
                                print(
                                    f"    📦 chunk#{chunk_count}: +{elapsed:.0f}ms [{len(chunk)}字] {chunk[:15]}..."
                                )
                                yield chunk
                        except:
                            pass
                print(f"    📊 策略API: {chunk_count}个chunk, 共{total_chars}字")
            else:
                print(f"⚠️ Strategy API Error: {resp.status_code}")
        except Exception as e:
            print(f"⚠️ Strategy API Exception: {e}")

    def start_strategy_stream(
        self,
        full_input: str,
        speculative_text: str,
        history: str = "",
        customer_info: dict = None,
    ) -> asyncio.Queue:
        loop = asyncio.get_running_loop()
        chunk_queue = asyncio.Queue()

        def stream_worker():
            try:
                for chunk in self._stream_api(
                    history, full_input, speculative_text, customer_info or {}
                ):
                    loop.call_soon_threadsafe(chunk_queue.put_nowait, chunk)
            finally:
                loop.call_soon_threadsafe(chunk_queue.put_nowait, None)

        loop.run_in_executor(None, stream_worker)
        return chunk_queue

    async def generate_strategy(self, full_input: str, speculative_text: str) -> str:
        full_text = ""
        for chunk in self._stream_api("", full_input, speculative_text, {}):
            full_text += chunk
        return full_text


# ==================== 音频播放器 ====================
class AudioPlayer:
    def __init__(self):
        self.process = None

    def start(self):
        if self.process:
            return  # Already running
        try:
            self.process = subprocess.Popen(
                ["mpg123", "-q", "-"],
                stdin=subprocess.PIPE,
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
            )
            print(f"    🔊 播放器已启动 (PID: {self.process.pid})")
        except FileNotFoundError:
            print("⚠️ 请安装 mpg123: brew install mpg123")

    def feed(self, audio_bytes: bytes):
        if self.process and self.process.stdin and audio_bytes:
            try:
                self.process.stdin.write(audio_bytes)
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
                except:
                    pass
            self.process = None

    def restart(self):
        self.wait_finish()
        self.start()


# ==================== TTS连接池 ====================
class TTSConnectionPool:
    def __init__(self, pool_size: int = 3):
        self.pool_size = pool_size
        self.pool = asyncio.Queue()
        self.connections = []

    async def initialize(self):
        print(f"🔌 正在建立 TTS 连接池 (大小: {self.pool_size})...")
        endpoint = CONFIG["volcengine"]["endpoint"]
        ssl_context = ssl.create_default_context()
        ssl_context.check_hostname = False
        ssl_context.verify_mode = ssl.CERT_NONE

        for i in range(self.pool_size):
            headers = {
                "X-Api-App-Key": CONFIG["volcengine"]["appid"],
                "X-Api-Access-Key": CONFIG["volcengine"]["access_token"],
                "X-Api-Resource-Id": "volc.megatts.default",
                "X-Api-Connect-Id": str(uuid.uuid4()),
            }
            ws = await websockets.connect(
                endpoint,
                additional_headers=headers,
                max_size=10 * 1024 * 1024,
                ssl=ssl_context,
            )
            await start_connection(ws)
            await wait_for_event(
                ws, MsgType.FullServerResponse, EventType.ConnectionStarted
            )
            self.connections.append(ws)
            await self.pool.put(ws)
            print(f"  ✅ 连接 {i+1}/{self.pool_size} 已建立")

        print(f"✅ TTS 连接池初始化完成")

    async def acquire(self):
        return await self.pool.get()

    async def release(self, ws, discard: bool = False):
        if discard:
            print("    🗑️ 废弃脏连接，正在补充新连接...")
            try:
                await ws.close()
            except:
                pass

            endpoint = CONFIG["volcengine"]["endpoint"]
            ssl_context = ssl.create_default_context()
            ssl_context.check_hostname = False
            ssl_context.verify_mode = ssl.CERT_NONE
            headers = {
                "X-Api-App-Key": CONFIG["volcengine"]["appid"],
                "X-Api-Access-Key": CONFIG["volcengine"]["access_token"],
                "X-Api-Resource-Id": "volc.megatts.default",
                "X-Api-Connect-Id": str(uuid.uuid4()),
            }
            try:
                new_ws = await websockets.connect(
                    endpoint,
                    additional_headers=headers,
                    max_size=10 * 1024 * 1024,
                    ssl=ssl_context,
                )
                await start_connection(new_ws)
                await wait_for_event(
                    new_ws, MsgType.FullServerResponse, EventType.ConnectionStarted
                )
                await self.pool.put(new_ws)
                print("    ✅ 新连接已补充")
            except Exception as e:
                print(f"    ❌ 补充连接失败: {e}")
        else:
            await self.pool.put(ws)

    async def close_all(self):
        print("🔌 正在关闭 TTS 连接池...")
        for ws in self.connections:
            try:
                await ws.close()
            except:
                pass
        print("✅ 连接池已关闭")


# ==================== TTS任务（非流式）====================
class TTSTask:
    def __init__(self, pool: TTSConnectionPool, text: str, version: int):
        self.pool = pool
        self.text = text
        self.version = version
        self.audio_buffer = bytearray()
        self.is_complete = False
        self.is_ready = False
        self.is_finished = False
        self.task = None
        self.ws = None
        self.start_time = None
        self.first_audio_time = None
        self.data_ready_event = asyncio.Event()

    def start(self):
        self.start_time = time.time()
        self.task = asyncio.create_task(self._run())

    async def _run(self):
        self.ws = await self.pool.acquire()
        try:
            base_request = {
                "user": {"uid": str(uuid.uuid4())},
                "namespace": "BidirectionalTTS",
                "req_params": {
                    "model": CONFIG["volcengine"]["model"],
                    "speaker": CONFIG["volcengine"]["speaker_id"],
                    "audio_params": CONFIG["volcengine"]["audio"],
                    "additions": json.dumps({"disable_markdown_filter": False}),
                },
            }

            start_req = copy.deepcopy(base_request)
            start_req["event"] = EventType.StartSession
            session_id = str(uuid.uuid4())

            await start_session(self.ws, json.dumps(start_req).encode(), session_id)
            await wait_for_event(
                self.ws, MsgType.FullServerResponse, EventType.SessionStarted
            )

            # 发送字符
            async def send_chars():
                for char in self.text:
                    req = copy.deepcopy(base_request)
                    req["event"] = EventType.TaskRequest
                    req["req_params"]["text"] = char
                    await task_request(self.ws, json.dumps(req).encode(), session_id)
                    await asyncio.sleep(CONFIG["volcengine"]["char_interval"])
                await finish_session(self.ws, session_id)

            send_task = asyncio.create_task(send_chars())

            # 接收音频
            while True:
                msg = await receive_message(self.ws)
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
            self.is_complete = True
            self.is_finished = True
            if len(self.audio_buffer) > 0:
                self.is_ready = True
                self.data_ready_event.set()
        except asyncio.CancelledError:
            print(f"    🛑 TTS v{self.version} 已取消")
            self.data_ready_event.set()
            # 不要 raise，让 finally 正常执行
        except Exception as e:
            print(f"    ❌ TTS v{self.version} 错误: {e}")
            self.data_ready_event.set()
        finally:
            if self.ws:
                is_dirty = not self.is_finished
                await self.pool.release(self.ws, discard=is_dirty)

    async def wait_ready(self, timeout: float = 2.0) -> bool:
        try:
            await asyncio.wait_for(self.data_ready_event.wait(), timeout=timeout)
            return True
        except asyncio.TimeoutError:
            return False

    def cancel(self):
        """取消 TTS 任务"""
        if self.task and not self.task.done():
            self.task.cancel()


# ==================== 流式 TTS 任务 ====================
class StreamingTTSTask:
    def __init__(
        self,
        pool: TTSConnectionPool,
        text_queue: asyncio.Queue,
        version: int,
        skip_prefix: str = "",
    ):
        self.pool = pool
        self.text_queue = text_queue
        self.version = version
        self.audio_buffer = bytearray()
        self.is_complete = False
        self.is_ready = False
        self.is_finished = False
        self.task = None
        self.ws = None
        self.start_time = None
        self.first_audio_time = None
        self.first_text_time = None
        self.data_ready_event = asyncio.Event()
        self.full_text = ""
        # 用于过滤策略开头与投机重复的部分
        self.skip_prefix = skip_prefix
        self.prefix_skipped = False
        self.accumulated_text = ""

    def start(self):
        self.start_time = time.time()
        self.task = asyncio.create_task(self._run())

    async def _run(self):
        self.ws = await self.pool.acquire()
        try:
            base_request = {
                "user": {"uid": str(uuid.uuid4())},
                "namespace": "BidirectionalTTS",
                "req_params": {
                    "model": CONFIG["volcengine"]["model"],
                    "speaker": CONFIG["volcengine"]["speaker_id"],
                    "audio_params": CONFIG["volcengine"]["audio"],
                    "additions": json.dumps({"disable_markdown_filter": False}),
                },
            }

            start_req = copy.deepcopy(base_request)
            start_req["event"] = EventType.StartSession
            session_id = str(uuid.uuid4())

            await start_session(self.ws, json.dumps(start_req).encode(), session_id)
            await wait_for_event(
                self.ws, MsgType.FullServerResponse, EventType.SessionStarted
            )

            # 流式发送字符（从 asyncio.Queue 读取）
            async def send_chars():
                char_count = 0
                accumulated = ""
                prefix_len = len(self.skip_prefix)
                prefix_checked = False if self.skip_prefix else True

                try:
                    while True:
                        chunk = await self.text_queue.get()
                        if chunk is None:
                            break

                        # 记录第一个chunk的时间
                        if self.first_text_time is None:
                            self.first_text_time = time.time()
                            text_latency = (
                                self.first_text_time - self.start_time
                            ) * 1000
                            print(f"    📝 策略首文本: +{text_latency:.0f}ms")

                        self.full_text += chunk

                        # 如果还没检查过前缀，先累积文本
                        if not prefix_checked:
                            accumulated += chunk
                            # 当累积文本长度 >= skip_prefix 长度时，检查是否重复
                            if len(accumulated) >= prefix_len:
                                # 计算共同前缀长度
                                common_prefix_len = 0
                                for i in range(min(len(accumulated), prefix_len)):
                                    if accumulated[i] == self.skip_prefix[i]:
                                        common_prefix_len += 1
                                    else:
                                        break

                                # 跳过共同前缀部分（至少2个字符才跳过）
                                if common_prefix_len >= 2:
                                    remaining = accumulated[common_prefix_len:]
                                    print(
                                        f"    🔇 跳过重复前缀({common_prefix_len}字): {accumulated[:common_prefix_len]}"
                                    )
                                    accumulated = remaining

                                prefix_checked = True
                                # 发送累积的非重复部分
                                for char in accumulated:
                                    req = copy.deepcopy(base_request)
                                    req["event"] = EventType.TaskRequest
                                    req["req_params"]["text"] = char
                                    await task_request(
                                        self.ws, json.dumps(req).encode(), session_id
                                    )
                                    await asyncio.sleep(
                                        CONFIG["volcengine"]["char_interval"]
                                    )
                                    char_count += 1
                                accumulated = ""
                        else:
                            # 正常发送
                            for char in chunk:
                                req = copy.deepcopy(base_request)
                                req["event"] = EventType.TaskRequest
                                req["req_params"]["text"] = char
                                await task_request(
                                    self.ws, json.dumps(req).encode(), session_id
                                )
                                await asyncio.sleep(
                                    CONFIG["volcengine"]["char_interval"]
                                )
                                char_count += 1

                    # 如果有剩余累积的文本（不够 prefix_len），也发送出去
                    if accumulated:
                        for char in accumulated:
                            req = copy.deepcopy(base_request)
                            req["event"] = EventType.TaskRequest
                            req["req_params"]["text"] = char
                            await task_request(
                                self.ws, json.dumps(req).encode(), session_id
                            )
                            await asyncio.sleep(CONFIG["volcengine"]["char_interval"])
                            char_count += 1

                    await finish_session(self.ws, session_id)
                    print(f"    📤 策略共发送 {char_count} 字符")
                except Exception as e:
                    # 如果连接已关闭，忽略错误
                    pass

            send_task = asyncio.create_task(send_chars())

            # 接收音频
            while True:
                msg = await receive_message(self.ws)
                if msg.type == MsgType.FullServerResponse:
                    if msg.event == EventType.SessionFinished:
                        self.is_finished = True
                        break
                elif msg.type == MsgType.AudioOnlyServer:
                    self.audio_buffer.extend(msg.payload)
                    if self.first_audio_time is None:
                        self.first_audio_time = time.time()
                        self.data_ready_event.set()
                        total_latency = (self.first_audio_time - self.start_time) * 1000
                        if self.first_text_time:
                            tts_latency = (
                                self.first_audio_time - self.first_text_time
                            ) * 1000
                            print(
                                f"    🎵 策略TTS 首包: {total_latency:.0f}ms (文本→音频: {tts_latency:.0f}ms)"
                            )

            await send_task
            self.is_complete = True
            self.is_finished = True
            if len(self.audio_buffer) > 0:
                self.is_ready = True
                self.data_ready_event.set()
        except asyncio.CancelledError:
            print(f"    🛑 策略TTS 已取消")
            self.data_ready_event.set()
            # 不要 raise，让 finally 正常执行
        except Exception as e:
            print(f"    ❌ StreamingTTS v{self.version} 错误: {e}")
            self.data_ready_event.set()
        finally:
            if self.ws:
                is_dirty = not self.is_finished
                await self.pool.release(self.ws, discard=is_dirty)

    async def wait_ready(self, timeout: float = 2.0) -> bool:
        try:
            await asyncio.wait_for(self.data_ready_event.wait(), timeout=timeout)
            return True
        except asyncio.TimeoutError:
            return False


# ==================== 主引擎（投机版本选择架构）====================
class Engine:
    def __init__(self):
        self.asr_queue = asyncio.Queue()
        self.asr = VolcASR(self.asr_queue)
        self.agent = SpeculativeAgent()
        self.strategy = StrategyLLM()
        self.player = AudioPlayer()
        self.tts_pool = TTSConnectionPool(pool_size=3)
        self.current_spec_task = None
        self.current_speculative_text = ""
        self.is_playing = False
        self.is_system_speaking = False

        # 对话历史
        self.history = []

        # 客户信息（生产时从数据库获取）
        self.customer_info = {
            "customer_name": "周先生",
            "principal": 3860,
            "overdue_days": 28,
            "penalty": 156,
            "total_due": 4016,
        }

    def get_history_text(self):
        if not self.history:
            return ""
        lines = []
        for item in self.history[-6:]:
            lines.append(f"{item['role']}：{item['content']}")
        return "\n".join(lines)

    def add_to_history(self, role: str, content: str):
        self.history.append({"role": role, "content": content})

    async def initialize(self):
        await self.tts_pool.initialize()

    async def close(self):
        await self.tts_pool.close_all()
        if self.player:
            self.player.stop()

    async def warmup(self):
        print("🔥 预热中...")
        try:
            print("  ⏳ 预热投机 Agent...")
            await self.agent.generate_reply_text("你好", history="", version=0)
            print("  ✅ 投机 Agent 预热完成")

            print("  ⏳ 预热策略 Agent...")
            await self.strategy.generate_strategy("你好", "你好")
            print("  ✅ 策略 Agent 预热完成")

            print("  ⏳ 预热 TTS...")
            warmup_tts = TTSTask(self.tts_pool, "测试", version=0)
            warmup_tts.start()
            await warmup_tts.wait_ready(timeout=3.0)
            print("  ✅ TTS 预热完成")
        except Exception as e:
            print(f"  ⚠️ 预热时发生错误: {e}")
        print("✅ 预热完成！")

    async def run(self):
        await self.warmup()
        asyncio.create_task(self.asr.start())
        print("🚀 系统就绪，请开始对话...")

        while True:
            await self.handle_one_turn()

    async def handle_one_turn(self):
        """
        处理一轮完整对话 - 投机文字 + 延迟TTS
        ASR interim 时只投机生成文字，VAD 后再生成 TTS
        """
        print("\n🎤 等待用户说话...")

        # 清空 ASR 队列
        while not self.asr_queue.empty():
            try:
                self.asr_queue.get_nowait()
            except:
                break

        last_interim_text = ""
        last_change_time = None
        VAD_SILENCE_SEC = SPEC_TUNING.get("vad_silence_ms", 500) / 1000.0

        # 投机状态 - 只保存文字任务（不启动 TTS）
        speculative_version = 0
        spec_text_tasks = []  # [(version, text_task, user_text), ...]

        # ========== 第一阶段：ASR 实时识别 + 投机文字生成 ==========
        while True:
            try:
                if last_change_time is None:
                    timeout = None
                else:
                    elapsed = time.time() - last_change_time
                    remaining = VAD_SILENCE_SEC - elapsed
                    if remaining <= 0:
                        print(f"  ⏱️ 静默 {VAD_SILENCE_SEC*1000:.0f}ms，VAD 触发")
                        break
                    timeout = remaining

                event = await asyncio.wait_for(self.asr_queue.get(), timeout=timeout)
                text = event["text"]

                if event["type"] == "interim":
                    if text != last_interim_text:
                        print(f"  📝 [{len(text)}字] {text}")
                        last_interim_text = text
                        last_change_time = time.time()

                        # 🔥 只生成投机文字，不启动 TTS
                        speculative_version += 1
                        print(f"     🧠 投机文字 v{speculative_version}...")

                        history_text = self.get_history_text()
                        text_task = asyncio.create_task(
                            self.agent.generate_reply_text(
                                text,
                                history=history_text,
                                version=speculative_version,
                                total_due=self.customer_info.get("total_due", 0),
                            )
                        )
                        spec_text_tasks.append((speculative_version, text_task, text))
                    else:
                        if time.time() - last_change_time > VAD_SILENCE_SEC:
                            print(f"  ⏱️ 静默 {VAD_SILENCE_SEC*1000:.0f}ms，VAD 触发")
                            break

                elif event["type"] == "final":
                    print(f"✅ [VAD尾点] {text}")
                    last_interim_text = text
                    break

            except asyncio.TimeoutError:
                print(f"  ⏱️ 静默 {VAD_SILENCE_SEC*1000:.0f}ms，VAD 触发")
                break

        # ========== 记录 VAD 触发时刻 ==========
        vad_trigger_time = time.time()

        if not last_interim_text:
            print("  ⚠️ 没有检测到语音内容")
            return

        # 静默 ASR
        self.asr.muted = True
        print("  🔇 ASR 已静默")

        # ========== 第二阶段：获取最新投机文字，启动 TTS ==========
        spec_text = None

        if spec_text_tasks:
            print(f"  🔍 检查 {len(spec_text_tasks)} 个投机文字版本...")

            # 优先取最新版本
            for version, task, user_text in reversed(spec_text_tasks):
                try:
                    if task.done():
                        spec_text = task.result()
                        if spec_text:
                            print(f"     ✓ v{version} 已就绪: {spec_text[:20]}...")
                            break
                    else:
                        # 等一下最新任务
                        spec_text = await asyncio.wait_for(task, timeout=0.3)
                        if spec_text:
                            print(f"     ✓ v{version} 等待后就绪: {spec_text[:20]}...")
                            break
                except asyncio.TimeoutError:
                    print(f"     ○ v{version} 超时")
                except Exception as e:
                    print(f"     ○ v{version} 异常: {e}")

            # 取消其他未完成的任务
            for version, task, user_text in spec_text_tasks:
                if not task.done():
                    task.cancel()

        # 如果没有投机结果，同步生成
        if not spec_text:
            print(f"  ⚠️ 无投机结果，同步生成...")
            history_text = self.get_history_text()
            spec_text = await self.agent.generate_reply_text(
                last_interim_text,
                history=history_text,
                version=1,
                total_due=self.customer_info.get("total_due", 0),
            )
            print(f"  ✓ 接话: {spec_text[:30]}...")

        # ========== 第三阶段：启动 TTS 并播放 ==========
        # 启动接话 TTS
        spec_tts_task = TTSTask(self.tts_pool, spec_text, version=1)
        spec_tts_task.start()

        # 同时启动策略生成（并行）
        print(f"  ⏳ 策略流式生成中...")
        history_text = self.get_history_text()
        strategy_queue = self.strategy.start_strategy_stream(
            last_interim_text,
            spec_text,
            history=history_text,
            customer_info=self.customer_info,
        )
        strategy_tts_task = StreamingTTSTask(
            self.tts_pool,
            strategy_queue,
            version=999,
            skip_prefix=spec_text or "",
        )
        strategy_tts_task.start()

        # 等待接话 TTS 就绪
        ready = await spec_tts_task.wait_ready(timeout=2.0)
        if ready:
            self.player.start()
            # 真正的端到端延迟 = 用户停止说话 → AI 开始播放
            total_latency = (time.time() - last_change_time) * 1000
            vad_latency = VAD_SILENCE_SEC * 1000
            post_vad_latency = (time.time() - vad_trigger_time) * 1000
            print(
                f"  ⏱️ 【端到端延迟】{total_latency:.0f}ms (VAD等待{vad_latency:.0f}ms + 后处理{post_vad_latency:.0f}ms)"
            )
            print(f"  🎵 接话音频就绪，开始播放...")
            await self.play_tts_sync(spec_tts_task, wait_finish=False)
            print(f"  ✅ 接话播放完成")
        else:
            print(f"  ⚠️ 接话 TTS 超时")

        # ========== 第四阶段：策略 TTS 播放 ==========
        ai_response = ""
        ready = await strategy_tts_task.wait_ready(timeout=2.0)
        if ready:
            print(f"  🎵 策略音频就绪，开始播放...")
            if not spec_tts_task.is_ready:
                self.player.start()
            await self.play_tts_sync(strategy_tts_task, wait_finish=True)
            print(f"  ✅ 策略播放完成")
            ai_response = (spec_text or "") + (strategy_tts_task.full_text or "")
        else:
            print(f"  ⚠️ 策略音频超时")

        # ========== 更新对话历史 ==========
        if last_interim_text:
            self.add_to_history("客户", last_interim_text)
        if ai_response:
            self.add_to_history("AI", ai_response)
            print(f"  📝 本轮AI回复: {ai_response[:30]}...")

        # ========== 本轮结束，重建 ASR 连接 ==========
        self.asr.muted = False
        await self.asr.restart_session()
        print("=" * 50)

    async def _start_speculative_pipeline(self, text: str, version: int):
        """投机管道：Agent 生成 + TTS 启动"""
        try:
            history_text = self.get_history_text()
            spec_text = await self.agent.generate_reply_text(
                text,
                history=history_text,
                version=version,
                total_due=self.customer_info.get("total_due", 0),
            )
            print(f"     ✓ 投机 v{version}: {spec_text[:20]}...")

            tts_task = TTSTask(self.tts_pool, spec_text, version)
            tts_task.start()

            return (spec_text, tts_task)
        except Exception as e:
            print(f"     ✗ 投机 v{version} 失败: {e}")
            return ("", None)

    async def play_tts_sync(self, tts_task, wait_finish: bool = True):
        """同步播放 TTS 音频

        Args:
            tts_task: TTS 任务
            wait_finish: 是否等待播放器缓冲区清空。设为 False 可实现无缝衔接。
        """
        total_fed = 0
        while True:
            if len(tts_task.audio_buffer) > total_fed:
                chunk = bytes(tts_task.audio_buffer[total_fed:])
                self.player.feed(chunk)
                total_fed += len(chunk)

            if tts_task.is_complete and total_fed >= len(tts_task.audio_buffer):
                break
            await asyncio.sleep(0.01)

        print(f"    📊 共喂入 {total_fed} bytes 音频数据")

        if wait_finish:
            # 等待播放器缓冲区清空
            loop = asyncio.get_running_loop()
            await loop.run_in_executor(None, self.player.wait_finish)
            print(f"    📊 播放器缓冲区已清空")


# ==================== 主程序入口 ====================
async def main():
    print("\n🚀 生成式外呼 v5.Speculative - 投机版本选择架构")
    print("=" * 60)

    engine = Engine()
    try:
        await engine.initialize()
        await engine.run()
    except KeyboardInterrupt:
        print("\n⏹️ 收到中断信号...")
    finally:
        await engine.close()


if __name__ == "__main__":
    asyncio.run(main())
