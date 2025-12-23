# 常见问题与解决方案

## 1. 两个声音同时播放

### 现象

一说话就听到两个声音同时回复

### 原因

多个 Python 进程同时运行，都在监听麦克风和播放音频

### 解决方案

```bash
# 杀掉所有相关进程
killall -9 python python3 mpg123

# 重新启动单个进程
cd /path/to/project
python v5_spec_text.py
```

---

## 2. 重复触发问题

### 现象

用户只说了一句话，但系统回复了两轮

### 原因

ASR 重建期间，旧的识别结果被当作新输入

### 解决方案

在每轮结束后清空 ASR 队列：

```python
# 等待 ASR 重建完成
await asyncio.sleep(0.3)

# 清空残留数据
while not self.asr_queue.empty():
    self.asr_queue.get_nowait()
```

---

## 3. TTS 机械感

### 现象

语音播放听起来机械、不自然

### 可能原因

1. 接话和策略音频之间有停顿
2. 字符发送间隔太大

### 解决方案

1. 减少字符发送间隔：

```python
"char_interval": 0,  # 改为0
```

2. 并行等待策略 TTS：

```python
# 边播放接话边等待策略
play_task = asyncio.create_task(播放接话)
strategy_ready = asyncio.create_task(策略TTS.wait_ready)
await play_task
await strategy_ready
播放(策略TTS)
```

---

## 4. 策略单一

### 现象

策略 Agent 只会说"转 100/500"，不够灵活

### 原因

提示词示例太固定，缺少策略多样性

### 解决方案

优化策略 Agent 提示词，增加策略库：

```markdown
## 客户说"没钱"时

- 了解情况："什么时候能周转开？"
- 降低门槛："微信红包里有多少？"
- 提供方案："我帮你申请分期。"
- 施压："逾期记录已上报了。"
```

---

## 5. 延迟过高

### 现象

端到端延迟超过 1.5 秒

### 排查步骤

1. 检查 LLM 首 token 时间：

```
📦 chunk#1: +xxxms  ← 这个时间应该<500ms
```

2. 检查 TTS 首包时间：

```
🎵 TTS v1 首包: xxxms  ← 这个时间应该<500ms
```

3. 检查网络延迟：

```bash
ping openspeech.bytedance.com
```

### 解决方案

- 使用投机生成架构（v5_spec_text.py）
- 确保网络稳定
- 考虑使用更快的 LLM 模型

---

## 6. ASR 连接失败

### 现象

```
❌ ASR 连接失败: HTTP 403/404
```

### 原因

1. App Key 或 Access Token 错误
2. 签名计算错误
3. 时间戳不同步

### 解决方案

1. 检查凭证是否正确
2. 确保本机时间准确：

```bash
sudo sntp -sS time.apple.com
```

---

## 7. TTS 连接池耗尽

### 现象

```
⚠️ TTS 连接池为空
```

### 原因

并发 TTS 任务过多，或废弃任务未正确释放连接

### 解决方案

1. 增加连接池大小：

```python
TTSConnectionPool(pool_size=5)  # 默认是3
```

2. 确保取消任务时释放连接：

```python
finally:
    if self.ws:
        await self.pool.release(self.ws, discard=is_dirty)
```

---

## 8. mpg123 未安装

### 现象

```
⚠️ 请安装 mpg123: brew install mpg123
```

### 解决方案

```bash
# macOS
brew install mpg123

# Ubuntu
sudo apt-get install mpg123
```

---

## 9. 麦克风权限问题

### 现象

```
OSError: [Errno -9996] Invalid input device
```

### 解决方案

1. macOS: 系统偏好设置 → 安全性与隐私 → 麦克风 → 允许终端访问
2. 检查音频设备：

```python
import sounddevice as sd
print(sd.query_devices())
```
