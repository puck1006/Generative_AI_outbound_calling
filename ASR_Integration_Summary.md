# 火山引擎流式 ASR 集成工作总结报告

## 1. 项目背景与目标

本项目旨在构建一个低延迟、高自然的**生成式外呼系统**。

- **前期成果**：已完成 TTS（语音合成）模块的深度优化，实现了"连接池 + 脏连接丢弃"架构，确保了极低的播放延迟和高稳定性。
- **当前目标**：集成**火山引擎流式 ASR（语音识别）**，替代之前的 Mock ASR，实现真正的全链路实时语音交互。系统需要能够实时采集麦克风音频，流式传输给 ASR 服务，并实时获取识别结果以驱动对话 Agent。

## 2. 集成过程与遇到的挑战

在集成过程中，我们经历了一系列的探索和调试，主要挑战如下：

### 2.1 协议混淆与接口误用

- **问题**：最初误以为 ASR 服务使用与 TTS 服务完全相同的自定义二进制协议（基于 `protocols.py`）。
- **现象**：代码报错 `name 'Message' is not defined`，且无法建立连接。
- **修正**：经查阅文档和 Demo，确认 ASR 使用一套独立的 WebSocket 协议（虽然相似，但在 Header 定义、Payload 结构和压缩方式上有细微差别）。

### 2.2 接口版本与鉴权失败

- **问题**：尝试使用 v3 接口 (`v3/sauc/bigmodel`) 并复用 TTS 的 Token 鉴权方式。
- **现象**：服务器返回 `HTTP 404`（接口路径错误）或 `HTTP 403` / `401 missing Authorization header`（鉴权失败）。
- **修正**：
  - 切换回 **v2 接口**：`wss://openspeech.bytedance.com/api/v2/asr`。
  - 确认 v2 接口需要 **签名认证 (Signature Authentication)**，而非简单的 Token Header。我们需要使用 Access Key 和 Access Secret 进行 HMAC-SHA256 签名。

### 2.3 连接成功但无识别结果

- **问题**：解决了鉴权问题后，WebSocket 连接成功，音频数据也能正常发送（收到服务器 ACK），但始终**没有返回识别出的文字**。
- **现象**：服务器持续返回 `code: 1000` 的成功响应，但 `result` 字段为空。
- **关键发现**：通过对比官方 Demo，发现一个非显式的关键要求 —— **在 `format: wav` 模式下，发送给服务器的第一个音频包必须包含完整的 WAV Header**（44 字节），即使后续发送的是 Raw PCM 数据。
- **修正**：在 `VolcASR` 类的发送逻辑中，增加了首包自动添加 WAV Header 的处理。

## 3. 最终技术方案

经过调试，最终确定的可行方案如下：

### 3.1 服务配置

- **Endpoint**: `wss://openspeech.bytedance.com/api/v2/asr`
- **Cluster**: `volcengine_streaming_common`
- **Audio Format**: 16k 采样率, 16-bit 位深, 单声道 (pcm/wav)

### 3.2 鉴权机制

- 使用 **HMAC-SHA256 签名**。
- 必须提供 `Access Key` 和 `Access Secret`（注意：ASR 的凭证与 TTS 可能不同，需使用 ASR 专属凭证）。

### 3.3 协议细节

- **Header**: 4 字节自定义头 (Version, Type, Flags, Serialization/Compression) + 1 字节 Reserved。
- **Payload**: 4 字节 Big Endian 长度 + GZIP 压缩的 JSON/Audio 数据。
- **流程**:
  1. 发送 `FullClientRequest` (包含签名 Header)。
  2. 接收初始化响应。
  3. 发送音频流（**首包需含 WAV Header**）。
  4. 实时接收 `AudioOnlyResponse` 获取识别结果。

## 4. 当前进度

- **独立验证通过**：编写了 `test_asr_mic.py` 脚本，成功验证了"麦克风采集 -> 签名鉴权 -> 发送音频 -> 获取识别结果"的完整流程。
- **系统集成完成**：已将验证通过的 `VolcASR` 类完整集成到主程序 `generative_outbound_v5_volc_asr.py` 中。
  - 实现了 `signature_auth` 签名逻辑。
  - 实现了首包 WAV Header 注入逻辑。
  - 实现了 GZIP 压缩和协议封装。

## 5. 后续计划

接下来在新的 Context 中，建议执行以下步骤：

1.  **全链路联调**：
    - 运行 `generative_outbound_v5_volc_asr.py`。
    - 测试完整对话闭环：用户说话 -> ASR 识别 -> Agent 生成回复 -> TTS 合成 -> 播放。
2.  **打断逻辑验证**：
    - 验证在 TTS 播放过程中，用户说话是否能触发 `interim` 结果，从而及时打断 TTS 播放（"Barge-in" 功能）。
3.  **性能调优**：
    - 观察 ASR 的首字延迟和尾点延迟。
    - 检查系统资源占用（特别是 GZIP 压缩和 WebSocket 通信的开销）。

## 6. 关键文件说明

- `generative_outbound_v5_volc_asr.py`: **主程序**，集成了最新的 ASR 代码。
- `test_asr_mic.py`: **ASR 独立测试脚本**，用于排查 ASR 相关问题。
- `streaming_asr_demo (1).py`: **参考 Demo**，包含了正确的协议定义和签名逻辑。
