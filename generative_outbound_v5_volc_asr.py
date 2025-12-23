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

# ==================== Demo 效果调优（不追求"上线完美"）====================
# 目标：更快"听到声音"、更稳、更像在对话
DEMO_TUNING = {
    # ========= 接话=前缀（PrefixContract）=========
    # 只在"值得接话"的时机触发前缀，避免每次ASR抖动都触发导致不稳
    "prefix_only_once_per_turn": True,
    "prefix_trigger_min_interval_ms": 350,  # 触发前缀的最小间隔（仅用于防抖）
    "prefix_min_chars_to_trigger": 3,  # interim 至少多少字才开始触发前缀（改小，让短句也能触发）
    "prefix_max_chars": 18,  # 前缀最多多少字（前半句=有业务信息+争取策略时间；建议14~22）
    "prefix_min_chars_for_tts": 3,  # 保留字段（当前未使用）
    "prefix_trigger_keywords": [
        "没钱",
        "困难",
        "再说",
        "下次",
        "明天",
        "后天",
        "下周",
        "等几天",
        "不方便",
        "现在不行",
        "缓一缓",
        "拖",
        "你好",  # 开场也触发
        "喂",
        "哪里",
        "什么",
    ],

    # ========= 策略续写（Continuation）=========
    # 策略Bot按约定输出“以prefix开头的完整回复”，这里把prefix从策略流里剥离，避免音频重复
    "strategy_strip_prefix_from_stream": True,

    # ========= VAD / TTS（演示观感）=========
    "vad_silence_ms": 420,  # 350~600ms 按现场观感调
    "tts_initial_burst_chars": 8,  # 前N字突发发送，加快首包
    "tts_ready_timeout_sec": 2.0,

    # ========= 兜底（演示稳态）=========
    # 没触发前缀时，至少要有一个"可续写"的开头（建议以逗号/冒号结尾）
    "fallback_quick_reply_text": "您好，这边是众安贷，",

    # ========= 兼容旧字段（保留，不再作为主逻辑）=========
    "spec_trigger_min_interval_ms": 250,
    "spec_trigger_min_delta_chars": 4,
    "spec_max_chars": 14,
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
                chunks_text.append(user_input[: i + step])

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
                await asyncio.sleep(CONFIG["architecture"]["asr_chunk_interval"])
            yield ASRChunk(text, time.time(), i)


import sounddevice as sd

# ==================== Volcengine ASR (基于成功 Demo 改造) ====================

# 协议常量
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
        result["seq"] = seq
        if len(payload) >= 8:
            payload_size = int.from_bytes(payload[4:8], "big", signed=False)
            payload_msg = payload[8:]
    elif message_type == SERVER_ERROR_RESPONSE:
        code = int.from_bytes(payload[:4], "big", signed=False)
        result["code"] = code
        payload_size = int.from_bytes(payload[4:8], "big", signed=False)
        payload_msg = payload[8:]

    if payload_msg is None:
        return result

    if message_compression == GZIP:
        payload_msg = gzip.decompress(payload_msg)

    if serialization_method == JSON:
        payload_msg = json.loads(str(payload_msg, "utf-8"))
    elif serialization_method != NO_SERIALIZATION:
        payload_msg = str(payload_msg, "utf-8")

    result["payload_msg"] = payload_msg
    return result


class VolcASR:
    def __init__(self, output_queue: asyncio.Queue):
        self.output_queue = output_queue
        # 使用用户提供的 ASR 专用凭证
        self.appid = "8553949156"
        self.token = "JtW8i-jT1AeU66f6h2CXPnWhMTqgqf3m"
        self.secret = "N2G8gg8LSMHPxlzhGKBRt0LynQSP1FKK"
        self.cluster = "volcengine_streaming_common"
        self.endpoint = "wss://openspeech.bytedance.com/api/v2/asr"
        self.sample_rate = 16000
        self.channels = 1
        self.running = False
        self.muted = False  # 系统说话时暂停发送音频
        self.task = None  # 后台任务引用
        self._should_restart = False  # 是否需要重启连接

    def signature_auth(self, data):
        """生成签名认证 Header"""
        header_dicts = {
            "Custom": "auth_custom",
        }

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
        """重启 ASR 会话（在每轮对话结束后调用）"""
        self._should_restart = True
        print("  🔄 ASR 会话将在下一轮重建")

    async def start(self):
        """启动 ASR（带自动重连循环）"""
        self.running = True

        while self.running:
            self._should_restart = False
            await self._run_session()

            if self._should_restart:
                print("  � 正在重建 ASR 连接...")
                # 清空队列
                while not self.output_queue.empty():
                    try:
                        self.output_queue.get_nowait()
                    except:
                        break
                await asyncio.sleep(0.1)  # 短暂延迟
            else:
                break  # 正常退出

    async def _run_session(self):
        """运行单个 ASR 会话"""
        print(f"🔌 连接 Volcengine ASR...")

        ssl_context = ssl.create_default_context()
        ssl_context.check_hostname = False
        ssl_context.verify_mode = ssl.CERT_NONE

        # 先构造 full_client_request（用于生成签名）
        reqid = str(uuid.uuid4())
        req_params = {
            "app": {
                "appid": self.appid,
                "cluster": self.cluster,
                "token": self.token,
            },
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

        # 使用 full_client_request 生成签名认证 headers
        headers = self.signature_auth(full_client_request)

        try:
            async with websockets.connect(
                self.endpoint,
                additional_headers=headers,
                max_size=10 * 1024 * 1024,
                ssl=ssl_context,
            ) as ws:
                print("✅ ASR 连接成功！(请说话)")

                # 1. 发送 Full Client Request
                await ws.send(full_client_request)

                # 接收并检查初始响应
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

                # 2. 启动录音和发送/接收循环
                loop = asyncio.get_running_loop()
                audio_queue = asyncio.Queue()

                def callback(indata, frames, time_info, status):
                    if status:
                        print(status, file=sys.stderr)
                    loop.call_soon_threadsafe(audio_queue.put_nowait, bytes(indata))

                # 使用 MacBook Pro 内置麦克风 (设备 2)
                mic_device = 2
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

                            # 如果系统正在说话，丢弃音频数据
                            if self.muted:
                                continue

                            count += 1

                            # 如果是第一个块，需要添加 WAV header
                            if first_chunk:
                                import wave
                                import io

                                # 创建临时 WAV 文件（只是为了生成 header）
                                wav_io = io.BytesIO()
                                with wave.open(wav_io, "wb") as wav_file:
                                    wav_file.setnchannels(self.channels)
                                    wav_file.setsampwidth(2)  # 16-bit = 2 bytes
                                    wav_file.setframerate(self.sample_rate)
                                    wav_file.writeframes(data)

                                # 获取完整的 WAV 数据（包括 header）
                                chunk_to_send = wav_io.getvalue()
                                first_chunk = False
                                print(f"  📤 发送第一个音频块（包含 WAV header）")
                            else:
                                chunk_to_send = data

                            # 压缩音频
                            payload_bytes = gzip.compress(chunk_to_send)

                            # 构造 Audio Only Request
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
                                        # sequence < 0 表示最终结果
                                        is_final = (
                                            result["payload_msg"].get("sequence", 0) < 0
                                        )

                                        if text:
                                            import time as time_module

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
                                                    "timestamp": time_module.time(),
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


# ==================== Deepgram ASR (已废弃) ====================
import requests


class SpeculativeAgent:
    def _call_api(self, text: str, history: str = "") -> str:
        url = "http://za-aigc-platform.test.za.biz/v2/bots/b2024031417506609/s2025111414248727/execute"
        headers = {
            "access-key": "20240723155001PRWCVAXHZFDOCSXJYL",
            "access-channel": "xlink_touch",
            "Content-Type": "application/json",
            "stream": "true",  # 开启流式
        }
        payload = {
            "skillParams": {
                "msg": text,
                "history": history,
            },
            "isNeedSession": False,
        }

        full_text = ""
        try:
            # 开启 stream=True
            resp = requests.post(
                url, json=payload, headers=headers, stream=True, timeout=5.0
            )

            if resp.status_code == 200:
                # 解析 SSE 格式: data: {...}
                for line in resp.iter_lines():
                    if not line:
                        continue

                    decoded_line = line.decode("utf-8")
                    if decoded_line.startswith("data:"):
                        json_str = decoded_line[5:]  # 去掉 "data:" 前缀
                        try:
                            data_obj = json.loads(json_str)
                            chunk = data_obj.get("data", "")
                            full_text += chunk
                        except:
                            pass

                    # 🎯 Demo 优化：接话不需要等完整句子，截到一定长度就返回
                    # 这样可以显著降低接话首声延迟（尤其网络抖动时）
                    cleaned = full_text
                    if cleaned.startswith('"'):
                        cleaned = cleaned[1:]
                    cleaned = cleaned.replace('\\"', '"')
                    if len(cleaned.strip()) >= DEMO_TUNING["spec_max_chars"]:
                        break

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

    def start_prefix_stream(
        self,
        partial_input: str,
        history: str = "",
    ) -> asyncio.Queue:
        """
        启动“前缀接话”流式生成，返回一个 asyncio.Queue。

        生产者（API线程）将文本 chunk 放入队列；
        消费者（StreamingTTSTask）从队列读取并边合成边出音频。

        Returns:
            asyncio.Queue: 文本 chunk 队列，None 表示结束
        """
        loop = asyncio.get_running_loop()
        chunk_queue: asyncio.Queue = asyncio.Queue()

        max_chars = int(DEMO_TUNING.get("prefix_max_chars", 18))

        def stream_worker():
            accumulated = ""
            try:
                # ==================== PrefixAgent（演示版：提示词写死，不走传参）====================
                # 固定客户信息（演示口径）：平台=众安贷，逾期2天，欠款金额固定
                # 如需调整，直接改这里即可（不依赖外部传参）
                fixed_platform = "众安贷"
                fixed_customer_name = "周先生"
                fixed_overdue_days = 2
                fixed_total_due_yuan = 4016  # 欠款金额（演示用，可改）

                prefix_system_prompt = f"""你是{fixed_platform}的复催坐席“前缀生成器”(PrefixAgent)。
你的输出会被立刻拿去做语音播放，并且必须成为最终回复的“前半句”，策略模型会在同一句里无缝续写。

固定业务信息（演示口径）：
- 平台：{fixed_platform}
- 客户称呼：{fixed_customer_name}
- 逾期：{fixed_overdue_days}天
- 欠款金额：{fixed_total_due_yuan}元

【硬约束】
1) 只输出一段中文前缀，不要解释、不要换行、不要加引号。
2) 长度 ≤ {max_chars} 字；要“短但有信息量”，用于争取策略生成时间。
3) 必须以“，”或“：”结尾（让后续能自然接上）。
4) 绝对不要复述/回显客户原话（不要把客户说的词原样放进输出里）。
5) 禁止威胁/高投诉词：上门、起诉、报警、曝光、坐牢、拉黑、通知家人单位通讯录等。

【目标】
- 前半句里可以包含业务信息（平台/身份/这笔账/逾期/金额择一或两项），但别把整段都说完。
- 语气：坚定推进、礼貌克制；为“时间点/二选一”铺垫。

【优秀前缀示例（按场景选一类）】
- 客户问“你是哪位/哪里”： “您好，这边是{fixed_platform}，我跟您确认下，”
- 客户说“没钱/困难”： “理解您的情况，这笔{fixed_total_due_yuan}我先跟您确认下，”
- 客户抱怨“别打了”： “理解您的感受，这边把处理时间确认一下，”
- 客户含糊/嗯嗯啊啊： “好的，那我把这笔情况跟您对一下，”

现在只输出前缀："""

                url = "http://za-aigc-platform.test.za.biz/v2/bots/b2024031417506609/s2025111414248727/execute"
                headers = {
                    "access-key": "20240723155001PRWCVAXHZFDOCSXJYL",
                    "access-channel": "xlink_touch",
                    "Content-Type": "application/json",
                    "stream": "true",
                }

                # 把提示词直接塞到msg里，避免改平台端字段；history也直接拼进msg，减少传参复杂度
                msg = (
                    prefix_system_prompt
                    + "\n\n【对话历史】\n"
                    + (history or "")
                    + "\n\n【客户刚说】\n"
                    + partial_input
                    + "\n\n现在只输出前缀："
                )
                skill_params = {"msg": msg, "mode": "prefix"}

                payload = {
                    "skillParams": skill_params,
                    "isNeedSession": False,
                }

                resp = requests.post(
                    url, json=payload, headers=headers, stream=True, timeout=5.0
                )
                if resp.status_code != 200:
                    return

                for line in resp.iter_lines():
                    if not line:
                        continue
                    decoded_line = line.decode("utf-8")
                    if not decoded_line.startswith("data:"):
                        continue

                    json_str = decoded_line[5:]
                    try:
                        data_obj = json.loads(json_str)
                    except Exception:
                        continue

                    chunk = data_obj.get("data", "")
                    if not chunk:
                        continue

                    # 清理引号/转义
                    if chunk.startswith('"'):
                        chunk = chunk[1:]
                    if chunk.endswith('"'):
                        chunk = chunk[:-1]
                    chunk = chunk.replace('\\"', '"')

                    remaining = max_chars - len(accumulated)
                    if remaining <= 0:
                        break
                    if len(chunk) > remaining:
                        chunk = chunk[:remaining]

                    if chunk:
                        accumulated += chunk
                        loop.call_soon_threadsafe(chunk_queue.put_nowait, chunk)

                    if len(accumulated) >= max_chars:
                        break
            finally:
                loop.call_soon_threadsafe(chunk_queue.put_nowait, None)

        loop.run_in_executor(None, stream_worker)
        return chunk_queue

    async def generate_reply_text(
        self, partial_input: str, history: str = "", version: int = 0
    ) -> str:
        # 使用 run_in_executor 避免阻塞主循环
        loop = asyncio.get_running_loop()
        reply = await loop.run_in_executor(None, self._call_api, partial_input, history)

        if reply:
            return reply

        # 降级回复 (如果API失败)
        return "嗯，"


class StrategyLLM:
    def _stream_api(
        self,
        history: str,
        current_msg: str,
        speculative_msg: str,
        customer_info: dict = None,
    ):
        """
        流式调用策略 API，yield 每个 chunk
        """
        url = "http://za-aigc-platform.test.za.biz/v2/bots/b2024031417506609/s2025112416478503/execute"
        headers = {
            "access-key": "20240723155001PRWCVAXHZFDOCSXJYL",
            "access-channel": "xlink_touch",
            "Content-Type": "application/json",
            "stream": "true",
        }

        # 构建技能参数，包含客户信息
        # ==================== ContinuationAgent（演示版：提示词在代码里拼接）====================
        # 目的：和 PrefixAgent 一致，用“传参传提示词”的方式驱动策略续写，避免平台侧复杂配置。
        fixed_platform = "众安贷"
        fixed_customer_name = (customer_info or {}).get("customer_name") or "周先生"
        fixed_overdue_days = 2
        fixed_total_due_yuan = (customer_info or {}).get("total_due") or 4016

        continuation_system_prompt = f"""你是{fixed_platform}复催坐席的“策略续写生成器”(ContinuationAgent)。
你的任务：基于 PrefixAgent 已经说出的【前缀】，只输出“后半句/续写部分”，让整句听起来像一个人一口气说完。

业务背景（演示口径）：平台{fixed_platform}；客户{fixed_customer_name}；逾期{fixed_overdue_days}天；欠款{fixed_total_due_yuan}元。

【硬约束】
1) 只输出续写内容：不要重复【前缀】里的任何字（不要重新说一遍开头）。
2) 不要重新自我介绍/重复平台信息（除非前缀完全没提到身份）。
3) 不要复述客户原话；不要输出任何标签/括号标记。
4) 1~2 句为主，推进“明确时间点/二选一”；给台阶但保持压力。
5) 禁止：上门、起诉、报警、曝光、坐牢、拉黑、通知家人单位通讯录；不自称AI/机器人/系统。

输出格式：只输出续写正文，不要换行。"""

        # 为了兼容服务端既有参数结构：仍传 history/current_msg/speculative_msg，
        # 但把提示词拼进 current_msg，确保模型一定“看到并遵守”契约。
        combined_current_msg = (
            continuation_system_prompt
            + "\n\n对话历史：\n"
            + (history or "")
            + "\n\n前缀（已经说出，不要重复）：\n"
            + (speculative_msg or "")
            + "\n\n客户最终话语：\n"
            + (current_msg or "")
            + "\n\n现在只输出续写部分："
        )

        skill_params = {
            "history": history,
            "current_msg": combined_current_msg,
            "speculative_msg": speculative_msg,
            "mode": "continuation",
        }

        # 添加客户信息
        if customer_info:
            skill_params.update(
                {
                    "customer_name": customer_info.get("customer_name", "客户"),
                    "principal": str(customer_info.get("principal", 0)),
                    "overdue_days": str(customer_info.get("overdue_days", 0)),
                    "penalty": str(customer_info.get("penalty", 0)),
                    "total_due": str(customer_info.get("total_due", 0)),
                }
            )

        payload = {
            "skillParams": skill_params,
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
        """
        启动策略流式生成，返回一个 asyncio.Queue

        生产者（API线程）将 chunks 放入队列
        消费者（TTS任务）从队列读取

        Returns:
            asyncio.Queue: 文本 chunk 队列，None 表示结束
        """
        loop = asyncio.get_running_loop()

        # 使用 asyncio.Queue 实现跨线程通信
        chunk_queue = asyncio.Queue()

        def stream_worker():
            try:
                for chunk in self._stream_api(
                    history, full_input, speculative_text, customer_info or {}
                ):
                    # 在事件循环中安全地放入队列
                    loop.call_soon_threadsafe(chunk_queue.put_nowait, chunk)
            finally:
                loop.call_soon_threadsafe(chunk_queue.put_nowait, None)

        # 在后台线程中执行 API 调用
        loop.run_in_executor(None, stream_worker)

        return chunk_queue

    # 保留旧方法作为兼容
    async def generate_strategy_stream(self, full_input: str, speculative_text: str):
        """异步生成器接口（兼容）"""
        queue = self.start_strategy_stream(full_input, speculative_text)
        first_chunk = True
        while True:
            chunk = await queue.get()
            if chunk is None:
                break
            if first_chunk:
                print(f"    📝 策略首token: {chunk[:10]}...")
                first_chunk = False
            yield chunk

    async def generate_strategy(self, full_input: str, speculative_text: str) -> str:
        """兼容旧接口：等待完整回复"""
        full_text = ""
        async for chunk in self.generate_strategy_stream(full_input, speculative_text):
            full_text += chunk
        return full_text


# ==================== 音频播放器 ====================
class AudioPlayer:
    def __init__(self):
        self.process = None

    def start(self):
        if self.process:
            return
        try:
            self.process = subprocess.Popen(
                ["mpg123", "-q", "-"],
                stdin=subprocess.PIPE,
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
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
                except:
                    pass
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
                except:
                    pass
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
            print(f"    ✅ 新连接已补充 (当前池大小: {self.pool.qsize() + 1})")
        except Exception as e:
            print(f"    ❌ 补充连接失败: {e}")

    async def close_all(self):
        """关闭所有连接"""
        print("\n🔌 正在关闭 TTS 连接池...")
        for ws in self.connections:
            try:
                await finish_connection(ws)
                await wait_for_event(
                    ws, MsgType.FullServerResponse, EventType.ConnectionFinished
                )
                await ws.close()
            except:
                pass
        print("✅ 连接池已关闭")


# ==================== 后台TTS任务（连接池架构）====================
class TTSTask:
    """后台TTS任务，从连接池获取连接"""

    def __init__(
        self, pool: TTSConnectionPool, text: str, version: int, pre_delay: float = 0.0
    ):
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
                    "model": CONFIG["volcengine"]["model"],
                    "speaker": CONFIG["volcengine"]["speaker_id"],
                    "audio_params": CONFIG["volcengine"]["audio"],
                    "additions": json.dumps({"disable_markdown_filter": False}),
                },
            }

            start_req = copy.deepcopy(base_request)
            start_req["event"] = EventType.StartSession
            session_id = str(uuid.uuid4())

            await start_session(websocket, json.dumps(start_req).encode(), session_id)
            await wait_for_event(
                websocket, MsgType.FullServerResponse, EventType.SessionStarted
            )

            # 发送字符
            async def send_chars():
                burst_n = DEMO_TUNING.get("tts_initial_burst_chars", 0)
                for char in self.text:
                    req = copy.deepcopy(base_request)
                    req["event"] = EventType.TaskRequest
                    req["req_params"]["text"] = char
                    await task_request(websocket, json.dumps(req).encode(), session_id)
                    # Demo：前 burst_n 个字符不 sleep，尽快把上下文“喂给服务端”
                    if burst_n > 0:
                        burst_n -= 1
                    else:
                        await asyncio.sleep(CONFIG["volcengine"]["char_interval"])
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

            self.is_finished = True  # 标记为正常结束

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


class StreamingTTSTask:
    """
    流式 TTS 任务 - 支持异步文本流输入
    边接收文本边合成，实现低延迟
    """

    def __init__(self, pool: TTSConnectionPool, text_stream, version: int = 0):
        self.pool = pool
        self.text_stream = text_stream  # 异步生成器
        self.version = version
        self.audio_buffer = bytearray()
        self.first_audio_time = None
        self.first_text_time = None  # 第一个文本chunk到达时间
        self.is_finished = False
        self.task = None
        self.data_ready_event = asyncio.Event()
        self.start_time = time.time()
        self.full_text = ""  # 累积的完整文本

    async def run(self):
        """执行流式 TTS 合成"""
        websocket = await self.pool.acquire()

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

            await start_session(websocket, json.dumps(start_req).encode(), session_id)
            await wait_for_event(
                websocket, MsgType.FullServerResponse, EventType.SessionStarted
            )

            # 流式发送字符（从 asyncio.Queue 读取）
            async def send_chars():
                char_count = 0
                burst_n = DEMO_TUNING.get("tts_initial_burst_chars", 0)
                while True:
                    # 从队列获取 chunk（阻塞等待）
                    chunk = await self.text_stream.get()
                    if chunk is None:
                        break

                    # 记录第一个chunk的时间
                    if self.first_text_time is None:
                        self.first_text_time = time.time()
                        text_latency = (self.first_text_time - self.start_time) * 1000
                        print(f"    📝 策略首文本: +{text_latency:.0f}ms")

                    self.full_text += chunk
                    for char in chunk:
                        req = copy.deepcopy(base_request)
                        req["event"] = EventType.TaskRequest
                        req["req_params"]["text"] = char
                        await task_request(
                            websocket, json.dumps(req).encode(), session_id
                        )
                        if burst_n > 0:
                            burst_n -= 1
                        else:
                            await asyncio.sleep(CONFIG["volcengine"]["char_interval"])
                        char_count += 1
                await finish_session(websocket, session_id)
                print(f"    📤 策略共发送 {char_count} 字符")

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
                        total_latency = (self.first_audio_time - self.start_time) * 1000
                        if self.first_text_time:
                            tts_latency = (
                                self.first_audio_time - self.first_text_time
                            ) * 1000
                            print(
                                f"    🎵 策略TTS 首包: {total_latency:.0f}ms (文本→音频: {tts_latency:.0f}ms)"
                            )

            await send_task
            self.is_finished = True

        except asyncio.CancelledError:
            print(f"    🛑 策略TTS 已取消")
            self.data_ready_event.set()
            raise
        except Exception as e:
            print(f"    ❌ 策略TTS 错误: {e}")
            self.data_ready_event.set()
        finally:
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


# ==================== 主引擎 (实时版本) ====================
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
        self.fallback_quick_audio = b""

        # 对话历史
        self.history = []  # [{"role": "AI"/"客户", "content": "..."}, ...]

        # 模拟客户信息（生产时从数据库获取）
        self.customer_info = {
            "customer_name": "周先生",
            "principal": 3860,  # 欠款本金
            "overdue_days": 28,  # 逾期天数
            "penalty": 156,  # 罚息
            "total_due": 4016,  # 应还总额
        }

    def get_history_text(self):
        """将历史记录格式化为文本"""
        if not self.history:
            return ""
        lines = []
        for item in self.history[-6:]:  # 只取最近6轮
            lines.append(f"{item['role']}：{item['content']}")
        return "\n".join(lines)

    def add_to_history(self, role: str, content: str):
        """添加到对话历史"""
        self.history.append({"role": role, "content": content})

    async def initialize(self):
        """初始化 TTS 连接池"""
        await self.tts_pool.initialize()

    async def close(self):
        """关闭资源"""
        await self.tts_pool.close_all()
        if self.player:
            self.player.stop()

    async def warmup(self):
        """预热各组件，减少首次交互延迟"""
        print("🔥 预热中...")

        try:
            # 预热投机 Agent
            print("  ⏳ 预热投机 Agent...")
            await self.agent.generate_reply_text("你好", history="", version=0)
            print("  ✅ 投机 Agent 预热完成")

            # 预热策略 Agent
            print("  ⏳ 预热策略 Agent...")
            await self.strategy.generate_strategy("你好", "你好")
            print("  ✅ 策略 Agent 预热完成")

            # 预热 TTS（发送一个短文本）
            print("  ⏳ 预热 TTS...")
            warmup_tts = TTSTask(self.tts_pool, "测试", version=0)
            warmup_tts.start()
            await warmup_tts.wait_ready(timeout=3.0)
            print("  ✅ TTS 预热完成")

            # 预热“兜底接话”音频：VAD触发但投机未就绪时，保证立刻有声（演示效果最关键）
            print("  ⏳ 预热兜底接话音频...")
            fallback = TTSTask(
                self.tts_pool, DEMO_TUNING["fallback_quick_reply_text"], version=9998
            )
            fallback.start()
            ready = await fallback.wait_ready(timeout=4.0)
            if ready:
                # 等它稍微多积累一点 buffer（不必等完整播完）
                await asyncio.sleep(0.3)
                self.fallback_quick_audio = bytes(fallback.audio_buffer)
                print(f"  ✅ 兜底接话已缓存 ({len(self.fallback_quick_audio)} bytes)")
            else:
                print("  ⚠️ 兜底接话预热超时，将使用文本降级")

        except Exception as e:
            print(f"  ⚠️ 预热时发生错误: {e}")

        print("✅ 预热完成！")

    async def run(self):
        """主循环 - 完整的对话流程"""
        # 预热各组件
        await self.warmup()

        # 启动 ASR
        asyncio.create_task(self.asr.start())

        print("🚀 系统就绪，请开始对话...")

        while True:
            # 等待用户说话
            await self.handle_one_turn()

    async def handle_one_turn(self):
        """
        处理一轮完整对话 - 真正的投机架构（优化版）

        优化：VAD 触发时使用 TTS 已就绪的最新版本，而不是等待最新但未就绪的版本
        """
        print("\n🎤 等待用户说话...")

        # Demo：每轮开始重置本轮状态，避免沿用上一轮的投机结果影响决策
        self.current_speculative_text = ""

        # 清空 ASR 队列（ASR 重建后应该是干净的，但以防万一）
        while not self.asr_queue.empty():
            try:
                self.asr_queue.get_nowait()
            except:
                break

        last_interim_text = ""
        last_change_time = None
        VAD_SILENCE_MS = DEMO_TUNING.get("vad_silence_ms", 500)

        # ==================== Demo：前缀契约（接话=最终回复前半段）====================
        # 目标：用户停顿（VAD）后，立刻播出前缀；随后同一条音频流无缝续写策略内容
        prefix_started = False
        prefix_sent_text = ""
        last_prefix_trigger_time = 0.0
        stop_prefix_forwarding = False
        prefix_forward_task = None

        combined_text_queue = None
        combined_tts_task = None

        async def ensure_combined_tts_started():
            """确保本轮只有一个 StreamingTTSTask（同一条音频流：prefix + continuation）"""
            nonlocal combined_text_queue, combined_tts_task
            if combined_tts_task is None:
                combined_text_queue = asyncio.Queue()
                combined_tts_task = StreamingTTSTask(
                    self.tts_pool, combined_text_queue, version=900
                )
                combined_tts_task.start()
            return combined_text_queue, combined_tts_task

        def should_trigger_prefix(interim_text: str) -> bool:
            """门控：不是每句话都触发prefix，优先稳态演示观感"""
            nonlocal last_prefix_trigger_time
            if prefix_started and DEMO_TUNING.get("prefix_only_once_per_turn", True):
                return False

            now = time.time()
            min_interval = DEMO_TUNING.get("prefix_trigger_min_interval_ms", 350) / 1000.0
            if now - last_prefix_trigger_time < min_interval:
                return False

            min_chars = int(DEMO_TUNING.get("prefix_min_chars_to_trigger", 10))
            keywords = DEMO_TUNING.get("prefix_trigger_keywords", []) or []
            hit_kw = any(k in interim_text for k in keywords) if keywords else False

            if len(interim_text) >= min_chars or hit_kw:
                last_prefix_trigger_time = now
                return True
            return False

        async def forward_prefix_chunks(prefix_queue: asyncio.Queue):
            """把 PrefixAgent 的chunk喂给同一个 StreamingTTSTask（不结束会话）"""
            nonlocal prefix_sent_text
            max_chars = int(DEMO_TUNING.get("prefix_max_chars", 14))

            while True:
                # 用 wait_for 替代无限阻塞，这样 stop 信号能及时生效
                try:
                    chunk = await asyncio.wait_for(prefix_queue.get(), timeout=0.1)
                except asyncio.TimeoutError:
                    # 超时检查是否该停止
                    if stop_prefix_forwarding:
                        break
                    continue

                if chunk is None:
                    break
                if not chunk:
                    continue

                remaining = max_chars - len(prefix_sent_text)
                if remaining <= 0:
                    break
                if len(chunk) > remaining:
                    chunk = chunk[:remaining]

                if chunk:
                    prefix_sent_text += chunk
                    await combined_text_queue.put(chunk)
                    print(f"     📤 prefix chunk: {chunk}")

                if len(prefix_sent_text) >= max_chars:
                    break

        # ========== 第一阶段：ASR 实时识别 + 投机生成 ==========
        while True:
            try:
                if last_change_time is None:
                    timeout = None
                else:
                    elapsed = (time.time() - last_change_time) * 1000
                    remaining = (VAD_SILENCE_MS - elapsed) / 1000.0
                    if remaining <= 0:
                        print(f"  ⏱️ 静默 {VAD_SILENCE_MS}ms，VAD 触发")
                        break
                    timeout = remaining

                event = await asyncio.wait_for(self.asr_queue.get(), timeout=timeout)
                text = event["text"]

                if event["type"] == "interim":
                    if text != last_interim_text:
                        print(f"  📝 [{len(text)}字] {text}")
                        last_interim_text = text
                        last_change_time = time.time()
                        # ========== 前缀门控触发 ==========
                        if not prefix_started and should_trigger_prefix(text):
                            prefix_started = True
                            print("     🧩 PrefixAgent 启动（前缀契约）...")

                            # 启动本轮“单一”流式TTS会话（prefix+continuation同流）
                            await ensure_combined_tts_started()

                            history_text = self.get_history_text()
                            prefix_queue = self.agent.start_prefix_stream(
                                text,
                                history=history_text,
                            )
                            prefix_forward_task = asyncio.create_task(
                                forward_prefix_chunks(prefix_queue)
                            )

                elif event["type"] == "final":
                    print(f"✅ [VAD尾点] {text}")
                    last_interim_text = text
                    break

            except asyncio.TimeoutError:
                print(f"  ⏱️ 静默 {VAD_SILENCE_MS}ms，VAD 触发")
                break

        # ========== 记录 VAD 触发时刻 ==========
        vad_trigger_time = time.time()

        if not last_interim_text:
            print("  ⚠️ 没有检测到语音内容")
            return

        # 静默 ASR
        self.asr.muted = True
        print("  🔇 ASR 已静默")

        # VAD触发后：让 prefix 继续完成喂入（不要粗暴取消，否则接话会断）
        # 只是标记 stop，让 forward_prefix_chunks 自然结束
        stop_prefix_forwarding = True
        if prefix_forward_task:
            try:
                # 给 prefix 一点时间完成（最多 300ms），避免接话断掉
                await asyncio.wait_for(prefix_forward_task, timeout=0.3)
            except asyncio.TimeoutError:
                prefix_forward_task.cancel()
            except Exception:
                pass

        # 启动“同一条音频流”会话（如果前缀没触发，用兜底前缀）
        text_queue, tts_task = await ensure_combined_tts_started()
        if not prefix_sent_text:
            prefix_sent_text = DEMO_TUNING.get("fallback_quick_reply_text", "嗯，好，我在听，")
            await text_queue.put(prefix_sent_text)
            prefix_started = True
        else:
            # Demo：前缀尽量以逗号/冒号结尾，更自然也更易续写
            if prefix_sent_text[-1] not in ("，", "：", ",", ":"):
                # 这里同时补到文本流里，保证TTS里也有这个停顿
                prefix_sent_text += "，"
                await text_queue.put("，")

        # 启动策略流式（要求策略Bot输出以prefix_sent_text开头）
        print("  ⏳ 策略流式生成中（续写前缀）...")
        history_text = self.get_history_text()
        strategy_queue = self.strategy.start_strategy_stream(
            last_interim_text,
            prefix_sent_text,
            history=history_text,
            customer_info=self.customer_info,
        )

        async def forward_strategy_chunks():
            """将策略流接到同一条TTS会话。
            设计意图：策略默认只输出“续写部分”，不重复前缀；
            兜底：如果策略仍重复了前缀，用字符级跳过避免重复播报。
            """

            def _sanitize(s: str) -> str:
                for tag in ("【前缀】", "【对话历史】", "【客户最终话语】"):
                    s = s.replace(tag, "")
                s = s.replace("前缀：", "").replace("前缀:", "")
                s = s.replace("对话历史：", "").replace("对话历史:", "")
                s = s.replace("客户最终话语：", "").replace("客户最终话语:", "")
                return s

            def _norm_char(c: str) -> str:
                # 轻量归一化：半角标点→全角，去空白
                if c in (" ", "\t", "\n", "\r"):
                    return ""
                if c == ",":
                    return "，"
                if c == ":":
                    return "："
                return c

            prefix = prefix_sent_text or ""
            skip_i = 0  # 已跳过的 prefix 字符数（按原字符序列）
            first_forwarded = False

            try:
                while True:
                    chunk = await strategy_queue.get()
                    if chunk is None:
                        break
                    if not chunk:
                        continue

                    chunk = _sanitize(chunk)
                    if not chunk:
                        continue

                    out_chars = []

                    # 兜底跳过：如果策略仍然从头重复 prefix，就把这部分字符级丢掉
                    for ch in chunk:
                        if skip_i < len(prefix):
                            pc = _norm_char(prefix[skip_i])
                            cc = _norm_char(ch)
                            # 跳过空白的比较（两边都可能为空）
                            if pc == "":
                                skip_i += 1
                                # 当前 ch 还没消费，继续用同一个 ch 对齐下一位 prefix
                                # （简单处理：把 ch 再走一轮）
                                if cc != "":
                                    # 用 while 的方式不方便，这里直接继续到下一字符会丢失；
                                    # 所以退而求其次：当 prefix 位是空白时，不消费 chunk 字符。
                                    out_chars.append(ch)
                                continue
                            if cc == "":
                                continue
                            if cc == pc:
                                skip_i += 1
                                continue
                            # 一旦不匹配，停止跳过（说明策略本来就没重复前缀 or 有偏差）
                            skip_i = len(prefix)
                            out_chars.append(ch)
                        else:
                            out_chars.append(ch)

                    out = "".join(out_chars).lstrip()

                    # 首个输出块做个“标点去重”：prefix 已以逗号/冒号结尾时，续写不要再来一个
                    if not first_forwarded and out:
                        if prefix and prefix[-1] in ("，", "：", ",", ":") and out[0] in (
                            "，",
                            "：",
                            ",",
                            ":",
                        ):
                            out = out[1:].lstrip()
                        first_forwarded = True
                        print(f"     📤 续写首块: {out[:10]}...")

                    if out:
                        await text_queue.put(out)
            finally:
                # 结束同一条TTS会话
                await text_queue.put(None)

        asyncio.create_task(forward_strategy_chunks())

        # 播放：只播一个任务（prefix+continuation同流，不会出现“接话/策略两段重复”）
        ai_response = ""
        ready_timeout = float(DEMO_TUNING.get("tts_ready_timeout_sec", 2.0))
        ready = await tts_task.wait_ready(timeout=ready_timeout)
        if not ready:
            print(f"  ⚠️ TTS 首包超时({ready_timeout:.1f}s)，仍继续等待播放（演示兜底）")
        self.player.start()
        await self.play_tts_sync(tts_task)
        ai_response = tts_task.full_text or ""

        # ========== 更新对话历史 ==========
        if last_interim_text:
            self.add_to_history("客户", last_interim_text)
        if ai_response:
            self.add_to_history("AI", ai_response)
            print(f"  📝 本轮AI回复: {ai_response[:30]}...")

        # ========== 本轮结束，重建 ASR 连接 ==========
        self.asr.muted = False
        await self.asr.restart_session()  # 重建 ASR 以获得干净状态
        print("=" * 50)

    async def _start_speculative_pipeline(self, text: str, version: int):
        """
        投机管道：Agent 生成 + TTS 启动

        Returns:
            (spec_text, tts_task) 元组
        """
        try:
            # 1. 调用投机 Agent（传递history）
            history_text = self.get_history_text()
            spec_text = await self.agent.generate_reply_text(
                text, history=history_text, version=version
            )
            print(f"     ✓ 投机 v{version}: {spec_text[:20]}...")

            # 2. 启动 TTS
            tts_task = TTSTask(self.tts_pool, spec_text, version)
            tts_task.start()

            return (spec_text, tts_task)

        except Exception as e:
            print(f"     ✗ 投机 v{version} 失败: {e}")
            return ("", None)

    async def _start_strategy_pipeline(self, user_text: str, spec_text: str):
        """
        策略管道：流式策略 Agent + 流式 TTS（边生成边合成）

        Returns:
            tts_task - 策略 TTS 任务
        """
        try:
            print(f"  ⏳ 策略流式生成中...")

            # 启动策略 API 流式调用，传递 history 和 customer_info
            history_text = self.get_history_text()
            text_queue = self.strategy.start_strategy_stream(
                user_text,
                spec_text,
                history=history_text,
                customer_info=self.customer_info,
            )

            # 创建流式 TTS 任务，直接消费 Queue
            tts_task = StreamingTTSTask(self.tts_pool, text_queue, version=999)
            tts_task.start()

            return tts_task

        except Exception as e:
            print(f"  ✗ 策略管道失败: {e}")
            return None

    async def play_tts_sync(self, task: TTSTask, wait_for_finish: bool = True):
        """同步播放 TTS 音频，直到播放完成"""
        offset = 0
        total_fed = 0

        while not task.is_finished or offset < len(task.audio_buffer):
            if offset < len(task.audio_buffer):
                chunk = task.audio_buffer[offset:]
                self.player.feed(chunk)
                total_fed += len(chunk)
                offset += len(chunk)
            await asyncio.sleep(0.01)

        print(f"    📊 共喂入 {total_fed} bytes 音频数据")

        # 使用 run_in_executor 避免阻塞事件循环
        if wait_for_finish:
            loop = asyncio.get_running_loop()
            await loop.run_in_executor(None, self.player.wait_finish)
            print(f"    📊 播放器缓冲区已清空")


async def main():
    print("\n🚀 生成式外呼 v5.VolcASR - 全链路实时版本 (火山引擎)")
    print("=" * 60)

    engine = Engine(p
    await engine.initialize()
    try:
        await engine.run()
    finally:
        await engine.close()


if __name__ == "__main__":
    asyncio.run(main())
