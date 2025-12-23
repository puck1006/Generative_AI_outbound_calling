# 火山引擎双向流式TTS使用说明

## 📋 概述

这个项目使用火山引擎的双向流式WebSocket API进行语音合成（TTS），支持使用你训练的声音复刻音色。

## 🎯 已完成的配置

### 1. 账号信息
- **APP ID**: `5016422345`
- **Access Token**: `5bn0pKbGbFACgimTnDCKUgNwNd51bZPJ`
- **音色ID**: `S_kZXOHRXI1` (真人广式配音音色)

### 2. 已安装的依赖
- Python 3.11
- websockets 15.0.1
- volc-speech-python-sdk 0.1.0

## 📁 文件说明

### 核心文件

1. **`run_bidirection_tts.py`** - 完整版TTS合成脚本
   - 支持命令行参数
   - 详细的日志输出
   - 支持按句子分割合成

2. **`tts_simple.py`** - 简化版TTS合成脚本（推荐使用）
   - 代码简洁易懂
   - 批量合成多个文本
   - 自动生成文件名

3. **`train_new_voice.py`** - 声音复刻训练脚本
   - 上传音频文件
   - 训练新音色
   - 查询训练状态

### 辅助文件

- **`volcengine_bidirection_demo (1)/`** - 火山引擎官方SDK
  - `protocols/` - WebSocket协议实现
  - `examples/` - 官方示例代码

## 🚀 快速开始

### 方法1：使用简化版脚本（推荐）

1. 编辑 `tts_simple.py` 文件，修改要合成的文本：

```python
texts = [
    "难道...外面也一样？...不可能...",
    "你好，这是一个测试。",
    "今天天气真不错。",
]
```

2. 运行脚本：

```bash
python3 tts_simple.py
```

3. 生成的音频文件会保存在 `tts_output/` 目录下

### 方法2：使用完整版脚本

```bash
# 基本用法
python3 run_bidirection_tts.py --text "你要合成的文本"

# 指定音频格式
python3 run_bidirection_tts.py --text "你要合成的文本" --encoding wav

# 指定输出目录
python3 run_bidirection_tts.py --text "你要合成的文本" --output_dir my_audio

# 使用其他音色
python3 run_bidirection_tts.py --text "你要合成的文本" --voice_type 其他音色ID
```

## 🎨 支持的音频格式

- **mp3** (默认) - 压缩格式，文件小
- **wav** - 无损格式，音质最好
- **ogg_opus** - 压缩格式，适合网络传输

## 📊 输出示例

运行成功后会看到类似输出：

```
============================================================
🎤 TTS语音合成
============================================================
音色ID: S_kZXOHRXI1
待合成文本数量: 3
============================================================

[1/3] 正在合成: 难道...外面也一样？...不可能...
✅ 成功! 文件: tts_output/output_181796.mp3
   大小: 18.8 KB

[2/3] 正在合成: 你好，这是一个测试。
✅ 成功! 文件: tts_output/output_181803.mp3
   大小: 15.2 KB

============================================================
🎉 全部完成!
============================================================
```

## 🔧 高级功能

### 1. 在代码中直接调用

```python
import asyncio
from tts_simple import synthesize

async def my_tts():
    # 合成单个文本
    output_file = await synthesize(
        text="你好，世界！",
        output_file="my_audio.mp3",
        encoding="mp3"
    )
    print(f"生成文件: {output_file}")

asyncio.run(my_tts())
```

### 2. 修改音频参数

编辑脚本中的 `audio_params` 部分：

```python
"audio_params": {
    "format": "mp3",
    "sample_rate": 24000,  # 采样率: 8000/16000/24000/48000
    "enable_timestamp": True,  # 是否返回时间戳
}
```

### 3. 添加额外参数

在 `additions` 中可以添加更多参数：

```python
"additions": json.dumps({
    "disable_markdown_filter": False,  # 是否过滤Markdown
    "speech_rate": 0,  # 语速 [-50, 100]
    "loudness_rate": 0,  # 音量 [-50, 100]
    "emotion": "happy",  # 情感（如果音色支持）
})
```

## 📝 注意事项

1. **SSL证书**: 代码中已禁用SSL证书验证（仅用于开发测试）
2. **Resource ID**: 复刻音色使用 `volc.megatts.default`
3. **文本长度**: 建议单次合成文本不超过500字
4. **并发限制**: 同一个WebSocket连接不支持同时多个session

## 🐛 常见问题

### Q1: 提示 "HTTP 403" 错误
**A**: 检查以下几点：
- APP ID 和 Access Token 是否正确
- 音色ID是否已激活
- Resource ID 是否匹配音色类型

### Q2: 提示 "SSL证书验证失败"
**A**: 代码已处理此问题，如果仍有问题，确保已更新到最新版本的脚本

### Q3: 生成的音频没有声音
**A**: 检查：
- 音色是否训练完成
- 文本是否为空
- 音频格式是否支持

### Q4: 如何查看音色训练状态
**A**: 运行 `train_new_voice.py` 中的状态查询功能

## 📚 相关文档

- [火山引擎TTS API文档](https://www.volcengine.com/docs/6561/1329505)
- [音色列表](https://www.volcengine.com/docs/6561/97465)
- [控制台](https://console.volcengine.com/speech/service)

## 🎉 成功案例

已成功生成的音频文件：
- `tts_output/S_kZXOHRXI1_session_0.mp3` (25 KB)
- `tts_output/output_181796.mp3` (19 KB)
- `tts_output/output_181803.mp3` (15 KB)
- `tts_output/output_181811.mp3` (17 KB)

## 💡 使用建议

1. **批量合成**: 使用 `tts_simple.py` 批量合成多个文本
2. **音质优先**: 使用 `wav` 格式获得最佳音质
3. **文件大小**: 使用 `mp3` 格式节省空间
4. **实时合成**: 使用双向流式API可以边发边收，降低延迟

## 🔄 更新日志

### 2024-11-14
- ✅ 成功配置双向流式TTS
- ✅ 解决SSL证书验证问题
- ✅ 创建简化版和完整版脚本
- ✅ 成功生成多个测试音频

