# 火山引擎双向流式TTS - 快速参考

## 🎯 核心概念

### 流式文字调用
```
发送第一个字符 ──→ 发送第二个字符 ──→ 发送第三个字符
     ↓                  ↓                  ↓
  收到音频1        收到音频2        收到音频3
```

### 首包延迟
```
发送第一个字符 ────────────────→ 收到第一包音频
              首包延迟 (~800ms)
```

---

## 📊 测试结果一览

| 项目 | 结果 |
|------|------|
| 平均首包延迟 | **789.8ms** |
| 最快首包延迟 | **495.5ms** |
| 最慢首包延迟 | **939.6ms** |
| 流式效果 | ✅ 清晰可见 |
| 生产就绪 | ✅ 是 |

---

## 🚀 快速开始

### 1. 运行演示
```bash
python3 streaming_demo.py
```

### 2. 在代码中使用
```python
from tts_simple import synthesize_streaming

output_file, latency = await synthesize_streaming(
    text="你好世界",
    char_interval=0.1,
    show_latency=True
)

print(f"首包延迟: {latency:.1f}ms")
```

### 3. 查看详细报告
- [完整测试报告](STREAMING_TEST_REPORT.md)
- [使用指南](STREAMING_GUIDE.md)
- [改造总结](SUMMARY.md)

---

## 💡 关键参数

### char_interval (字符发送间隔)
```python
0.05  # 快速 - 总耗时短
0.1   # 中等 - 平衡方案 ⭐ 推荐
0.2   # 慢速 - 首包延迟可能更短
```

### show_latency (显示首包延迟)
```python
True   # 显示详细日志 ⭐ 推荐
False  # 静默模式
```

---

## 📈 性能指标

### 流式 vs 一次性发送

```
流式发送:
  首包延迟: 783.4ms ⭐
  总耗时: 7239.3ms
  优势: 用户更快听到声音

一次性发送:
  首包延迟: 无法测量
  总耗时: 7288.1ms
  劣势: 用户需要等待
```

---

## 🎯 应用场景

### ✅ 适合
- 实时对话系统
- 直播/流媒体
- 虚拟主播
- 游戏NPC

### ❌ 不适合
- 离线批量处理
- 对延迟不敏感的应用

---

## 🔧 常见问题

### Q: 首包延迟为什么这么长?
A: 这是正常的。服务端需要时间处理文本并生成音频。~800ms是可接受的。

### Q: 如何降低首包延迟?
A: 
1. 减少文本长度
2. 加快字符发送速度 (减小char_interval)
3. 优化网络连接

### Q: 可以一次发送多少字符?
A: 建议 < 10字符。更长的文本会增加首包延迟。

### Q: 流式和一次性发送有什么区别?
A: 流式发送首包延迟更短，用户体验更好。

---

## 📁 文件说明

| 文件 | 说明 |
|------|------|
| `streaming_demo.py` | 可视化演示脚本 |
| `tts_simple.py` | 改造后的TTS脚本 |
| `STREAMING_TEST_REPORT.md` | 详细测试报告 |
| `STREAMING_GUIDE.md` | 完整使用指南 |
| `SUMMARY.md` | 改造总结 |
| `QUICK_REFERENCE.md` | 本文件 |

---

## 🎓 理解流式的关键

### 1. 不是简单的逐字发送
```
❌ 错误理解: 发送一个字 → 等待 → 发送下一个字

✅ 正确理解: 发送字符1 → 同时接收音频1
            发送字符2 → 同时接收音频2
            发送字符3 → 同时接收音频3
```

### 2. 首包延迟很重要
```
首包延迟 < 500ms  → 非常流畅
首包延迟 < 1000ms → 可接受 ✅ 当前系统
首包延迟 > 2000ms → 用户感觉卡顿
```

### 3. 文本长度有影响
```
2字符  → 495.5ms
6字符  → 934.4ms
10字符 → 可能 > 1000ms
```

---

## 🔍 验证流式效果

运行演示后，你会看到:

```
【演示1】"你好"
  📤 [   0ms] 发送: '你'
  📤 [ 151ms] 发送: '好'
  🎵 [ 495ms] 收到第一包音频 ⭐
```

**这证明了:**
- ✅ 字符逐个发送 (0ms, 151ms)
- ✅ 音频实时返回 (495ms)
- ✅ 发送和接收同时进行

---

## 💻 代码片段

### 基础用法
```python
output_file, latency = await synthesize_streaming("你好")
```

### 自定义参数
```python
output_file, latency = await synthesize_streaming(
    text="这是一个演示",
    char_interval=0.1,
    show_latency=True
)
```

### 实时对话
```python
async def chat():
    while True:
        text = input("输入: ")
        file, latency = await synthesize_streaming(text)
        print(f"延迟: {latency:.0f}ms")
```

---

## 📞 获取帮助

1. **查看演示**
   ```bash
   python3 streaming_demo.py
   ```

2. **查看报告**
   - [STREAMING_TEST_REPORT.md](STREAMING_TEST_REPORT.md)

3. **查看指南**
   - [STREAMING_GUIDE.md](STREAMING_GUIDE.md)

4. **查看官方文档**
   - https://www.volcengine.com/docs/6561/1329505

---

## ✅ 检查清单

- [ ] 运行了 `streaming_demo.py`
- [ ] 看到了清晰的时间轴
- [ ] 理解了首包延迟的含义
- [ ] 了解了流式的优势
- [ ] 准备集成到应用中

---

**最后更新**: 2024-11-14  
**状态**: ✅ 完成  
**生产就绪**: ✅ 是

