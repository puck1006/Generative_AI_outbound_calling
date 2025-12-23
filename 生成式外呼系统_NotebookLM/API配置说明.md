# API 配置说明

## 火山引擎 ASR（语音识别）

### 服务信息

- **服务名称**: 火山引擎流式语音识别
- **协议**: WebSocket + 自定义二进制协议
- **端点**: `wss://openspeech.bytedance.com/api/v2/asr`

### 认证方式

使用 HMAC-SHA256 签名认证：

```python
def generate_signature(app_key, access_token):
    timestamp = int(time.time())
    nonce = str(uuid.uuid4())
    signature = hmac.new(
        access_token.encode(),
        f"{app_key}{timestamp}{nonce}".encode(),
        hashlib.sha256
    ).hexdigest()
    return {
        "X-Api-App-Key": app_key,
        "X-Api-Access-Key": access_token,
        "X-Api-Signature": signature,
        "X-Api-Timestamp": str(timestamp),
        "X-Api-Signature-Nonce": nonce,
    }
```

### 关键配置

```python
ASR_CONFIG = {
    "app_key": "xxx",
    "access_token": "xxx",
    "format": "wav",
    "sample_rate": 16000,
    "bits": 16,
    "channel": 1,
    "language": "zh-CN",
}
```

---

## 火山引擎 TTS（语音合成）

### 服务信息

- **服务名称**: 火山引擎双向流式 TTS (Seed-TTS)
- **协议**: WebSocket
- **端点**: `wss://openspeech.bytedance.com/api/v3/tts/bidirection`

### 认证方式

使用 Header Token 认证：

```python
headers = {
    "X-Api-App-Key": appid,
    "X-Api-Access-Key": access_token,
    "X-Api-Resource-Id": "volc.megatts.default",
    "X-Api-Connect-Id": str(uuid.uuid4()),
}
```

### 关键配置

```python
TTS_CONFIG = {
    "appid": "xxx",
    "access_token": "xxx",
    "speaker_id": "S_xxx",  # 音色ID
    "model": "seed-tts-1.1",
    "audio": {
        "format": "mp3",
        "sample_rate": 24000,
        "enable_timestamp": True
    },
}
```

### 音色列表

| 音色 ID     | 名称   | 特点     |
| ----------- | ------ | -------- |
| S_wb5xvg7B1 | 男声 1 | 成熟稳重 |
| S_Ryrxvg7B1 | 男声 2 | 年轻活力 |

---

## AIGC 平台（大语言模型）

### 服务信息

- **服务名称**: 众安 AIGC 平台
- **协议**: HTTP REST API
- **端点**: `https://aigc-platform-gateway.zaproxy.zhinst.com/api/chat/completion`

### 认证方式

使用 Bearer Token：

```python
headers = {
    "Content-Type": "application/json",
    "Authorization": "Bearer xxx",
}
```

### 关键配置

```python
AIGC_CONFIG = {
    "app_id": "xxx",
    "model": "qwen-max",  # 或 doubao-pro-32k
    "temperature": 0.7,
    "max_tokens": 100,
}
```

### 流式调用示例

```python
response = requests.post(
    url,
    json={
        "appId": app_id,
        "messages": [
            {"role": "system", "content": system_prompt},
            {"role": "user", "content": user_input},
        ],
        "stream": True,
    },
    headers=headers,
    stream=True,
)

for line in response.iter_lines():
    if line.startswith(b"data: "):
        data = json.loads(line[6:])
        chunk = data["choices"][0]["delta"].get("content", "")
        yield chunk
```

---

## 环境变量（推荐）

生产环境建议使用环境变量存储敏感配置：

```bash
export VOLC_ASR_APP_KEY="xxx"
export VOLC_ASR_ACCESS_TOKEN="xxx"
export VOLC_TTS_APPID="xxx"
export VOLC_TTS_ACCESS_TOKEN="xxx"
export AIGC_APP_ID="xxx"
export AIGC_TOKEN="xxx"
```

```python
import os

CONFIG = {
    "volcengine": {
        "appid": os.getenv("VOLC_TTS_APPID"),
        "access_token": os.getenv("VOLC_TTS_ACCESS_TOKEN"),
        ...
    },
}
```
