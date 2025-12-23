#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
训练新的声音复刻模型 - ZZH音色
"""

import base64
import json
import requests
import uuid
import time
import os
import re
from datetime import datetime


class VoiceCloneClient:
    def __init__(self, appid, access_token, speaker_id):
        self.appid = appid
        self.access_token = access_token
        self.speaker_id = speaker_id
        self.base_url = "https://openspeech.bytedance.com"

    def upload_and_train(self, audio_file_path, language=0, model_type=1, text=None):
        """
        上传音频并开始训练
        """

        # 检查文件是否存在
        if not os.path.exists(audio_file_path):
            raise FileNotFoundError(f"音频文件不存在: {audio_file_path}")

        # 读取音频文件并进行base64编码
        with open(audio_file_path, 'rb') as f:
            audio_data = f.read()

        audio_base64 = base64.b64encode(audio_data).decode('utf-8')

        # 获取音频格式
        audio_format = os.path.splitext(audio_file_path)[1][1:].lower()
        if audio_format not in ['wav', 'mp3', 'ogg', 'm4a', 'aac', 'pcm']:
            raise ValueError(f"不支持的音频格式: {audio_format}")

        # 构建请求数据
        request_data = {
            "speaker_id": self.speaker_id,
            "appid": self.appid,
            "audios": [{
                "audio_bytes": audio_base64,
                "audio_format": audio_format
            }],
            "source": 2,
            "language": language,
            "model_type": model_type
        }

        # 如果提供了文本，添加到请求中
        if text:
            request_data["audios"][0]["text"] = text

        # 设置请求头
        headers = {
            "Authorization": f"Bearer;{self.access_token}",
            "Resource-Id": "volc.megatts.voiceclone",
            "Content-Type": "application/json"
        }

        # 发送请求
        url = f"{self.base_url}/api/v1/mega_tts/audio/upload"

        print(f"正在上传音频文件: {audio_file_path}")
        print(f"音频格式: {audio_format}")
        print(f"音频大小: {len(audio_data) / 1024 / 1024:.2f} MB")
        print(f"语种: {language}")
        print(f"模型类型: {model_type}")
        print(f"Speaker ID: {self.speaker_id}")

        try:
            response = requests.post(
                url, headers=headers, json=request_data, timeout=60)
            response.raise_for_status()

            result = response.json()
            print("上传成功!")
            print(f"响应: {json.dumps(result, indent=2, ensure_ascii=False)}")

            return result

        except requests.exceptions.RequestException as e:
            print(f"请求失败: {e}")
            if hasattr(e, 'response') and e.response is not None:
                print(f"响应状态码: {e.response.status_code}")
                print(f"响应内容: {e.response.text}")
            raise

    def check_status(self):
        """
        查询训练状态
        """
        request_data = {
            "appid": self.appid,
            "speaker_id": self.speaker_id
        }

        headers = {
            "Authorization": f"Bearer;{self.access_token}",
            "Resource-Id": "volc.megatts.voiceclone",
            "Content-Type": "application/json"
        }

        url = f"{self.base_url}/api/v1/mega_tts/status"

        try:
            response = requests.post(
                url, headers=headers, json=request_data, timeout=30)
            response.raise_for_status()

            result = response.json()
            print(
                f"状态查询结果: {json.dumps(result, indent=2, ensure_ascii=False)}")

            return result

        except requests.exceptions.RequestException as e:
            print(f"状态查询失败: {e}")
            if hasattr(e, 'response') and e.response is not None:
                print(f"响应状态码: {e.response.status_code}")
                print(f"响应内容: {e.response.text}")
            raise

    def wait_for_completion(self, check_interval=30, max_wait_time=3600):
        """
        等待训练完成
        """
        start_time = time.time()

        print(f"开始等待训练完成，每{check_interval}秒检查一次状态...")

        while time.time() - start_time < max_wait_time:
            try:
                result = self.check_status()

                if result.get("BaseResp", {}).get("StatusCode") == 0:
                    status = result.get("status")

                    if status == 2:  # Success
                        print("✅ 训练成功完成!")
                        demo_audio = result.get("demo_audio")
                        if demo_audio:
                            print(f"🎵 试听音频: {demo_audio}")
                        return True
                    elif status == 3:  # Failed
                        print("❌ 训练失败!")
                        return False
                    elif status == 1:  # Training
                        print("🔄 训练中...")
                    elif status == 0:  # NotFound
                        print("❓ 未找到训练记录")
                    elif status == 4:  # Active
                        print("✅ 音色已激活，可以使用!")
                        return True
                    else:
                        print(f"🤔 未知状态: {status}")

                time.sleep(check_interval)

            except Exception as e:
                print(f"状态检查出错: {e}")
                time.sleep(check_interval)

        print(f"⏰ 等待超时 ({max_wait_time}秒)")
        return False


class TTSClient:
    def __init__(self, appid, access_token, voice_type, output_dir="tts_output"):
        self.appid = appid
        self.access_token = access_token
        self.voice_type = voice_type
        self.base_url = "https://openspeech.bytedance.com"
        self.output_dir = output_dir

        # 创建输出目录
        if not os.path.exists(self.output_dir):
            os.makedirs(self.output_dir)
            print(f"📁 创建输出目录: {self.output_dir}")

    def generate_filename(self, text, encoding="wav"):
        """
        根据文本前10个字生成文件名
        """
        # 取前10个字符
        prefix = text[:10]

        # 移除不适合文件名的字符
        safe_prefix = re.sub(r'[<>:"/\\|?*]', '', prefix)
        safe_prefix = safe_prefix.replace(
            ' ', '_').replace('\t', '_').replace('\n', '_')

        # 如果处理后为空，使用默认名称
        if not safe_prefix:
            safe_prefix = "tts_audio"

        # 生成时间戳避免重名
        timestamp = datetime.now().strftime("%H%M%S")
        filename = f"{safe_prefix}_{timestamp}.{encoding}"

        return os.path.join(self.output_dir, filename)

    def synthesize_text(self, text, output_file=None, encoding="wav", speed_ratio=1.0, loudness_ratio=1.0):
        """
        合成文本为语音
        """

        if output_file is None:
            output_file = self.generate_filename(text, encoding)

        # 生成唯一的请求ID
        reqid = str(uuid.uuid4())

        # 构建请求数据
        request_data = {
            "app": {
                "appid": self.appid,
                "token": self.access_token,
                "cluster": "volcano_icl"  # 使用声音复刻的cluster
            },
            "user": {
                "uid": "user_001"
            },
            "audio": {
                "voice_type": self.voice_type,
                "encoding": encoding,
                "speed_ratio": speed_ratio,
                "loudness_ratio": loudness_ratio,
                "rate": 24000  # 采样率
            },
            "request": {
                "reqid": reqid,
                "text": text,
                "text_type": "plain",
                "operation": "query"  # HTTP模式使用query
            }
        }

        # 设置请求头
        headers = {
            "Authorization": f"Bearer;{self.access_token}",
            "Content-Type": "application/json"
        }

        # 发送请求
        url = f"{self.base_url}/api/v1/tts"

        print(f"🎯 开始合成语音...")
        print(f"📝 文本: {text}")
        print(f"🎤 声音: {self.voice_type}")
        print(f"🔊 音频格式: {encoding}")
        print(f"⚡ 语速: {speed_ratio}x")
        print(f"📢 音量: {loudness_ratio}x")
        print(f"📁 输出文件: {output_file}")
        print("-" * 50)

        try:
            response = requests.post(
                url, headers=headers, json=request_data, timeout=60)
            response.raise_for_status()

            result = response.json()

            # 检查响应状态
            if result.get("code") == 3000:
                print("✅ 合成成功!")

                # 解码音频数据
                audio_data_base64 = result.get("data")
                if audio_data_base64:
                    audio_data = base64.b64decode(audio_data_base64)

                    # 保存音频文件
                    with open(output_file, 'wb') as f:
                        f.write(audio_data)

                    file_size = len(audio_data) / 1024
                    duration = result.get("addition", {}).get("duration", "未知")

                    print(f"💾 文件已保存: {output_file}")
                    print(f"📏 文件大小: {file_size:.2f} KB")
                    print(f"⏱️  音频时长: {duration} ms")

                    return output_file
                else:
                    print("❌ 响应中没有音频数据")
                    return None
            else:
                error_code = result.get("code")
                error_message = result.get("message", "未知错误")
                print(f"❌ 合成失败!")
                print(f"错误码: {error_code}")
                print(f"错误信息: {error_message}")
                return None

        except requests.exceptions.RequestException as e:
            print(f"❌ 请求失败: {e}")
            if hasattr(e, 'response') and e.response is not None:
                print(f"响应状态码: {e.response.status_code}")
                print(f"响应内容: {e.response.text}")
            return None
        except Exception as e:
            print(f"❌ 发生错误: {e}")
            return None


def main():
    # 配置参数
    APPID = "5016422345"
    ACCESS_TOKEN = "5bn0pKbGbFACgimTnDCKUgNwNd51bZPJ"
    NEW_SPEAKER_ID = "S_kZXOHRXI1"  # 真人广式配音音色Speaker ID
    AUDIO_FILE = "ZZH.WAV"

    # 训练参数
    LANGUAGE = 0  # 0=中文
    MODEL_TYPE = 1  # 1=2.0效果(ICL)
    TEXT = None  # 可以提供对应的文本内容

    # TTS测试文本
    TEST_TEXT = "难道...外面也一样？...不可能..."

    print("🎤 鸭子哭腔音色训练和TTS合成")
    print("=" * 60)
    print(f"AppID: {APPID}")
    print(f"新Speaker ID: {NEW_SPEAKER_ID}")
    print(f"音频文件: {AUDIO_FILE}")
    print(f"语种: {LANGUAGE} (0=中文)")
    print(f"模型类型: {MODEL_TYPE} (1=2.0效果)")
    print("=" * 60)

    try:
        # 步骤1: 训练新音色
        print("\n🎯 步骤1: 训练新音色")
        voice_client = VoiceCloneClient(APPID, ACCESS_TOKEN, NEW_SPEAKER_ID)

        upload_result = voice_client.upload_and_train(
            audio_file_path=AUDIO_FILE,
            language=LANGUAGE,
            model_type=MODEL_TYPE,
            text=TEXT
        )

        # 步骤2: 等待训练完成
        print("\n⏳ 步骤2: 等待训练完成")
        success = voice_client.wait_for_completion(
            check_interval=15, max_wait_time=3600)

        if success:
            print(f"\n🎉 音色训练完成! Speaker ID: {NEW_SPEAKER_ID}")

            # 步骤3: 使用新音色进行TTS合成
            print("\n🎵 步骤3: 使用新音色进行TTS合成")
            tts_client = TTSClient(APPID, ACCESS_TOKEN,
                                   NEW_SPEAKER_ID, "tts_output")

            result_file = tts_client.synthesize_text(
                text=TEST_TEXT,
                output_file=None,  # 自动生成文件名
                encoding="wav",
                speed_ratio=1.0,
                loudness_ratio=1.0
            )

            if result_file:
                print(f"\n🎉 TTS合成完成!")
                print(f"📁 输出文件: {result_file}")
                print(f"💡 你可以播放这个文件来听取新音色的合成效果")
            else:
                print("\n😞 TTS合成失败")
        else:
            print("\n😞 音色训练失败或超时")

    except Exception as e:
        print(f"\n❌ 发生错误: {e}")


if __name__ == "__main__":
    main()
