# 生成式外呼架构 - Mock 实现进度报告

## ✅ 已完成

### 1. 架构文档理解

参考文档：`生成式外呼架构.html`

**核心目标：**

- 端到端延迟目标：750~850ms (从用户说完话到听到声音)

**关键时序：**

```
用户说完话 (t=0)
  ↓
VAD沉默检测完成 (+350ms)
  ↓
接话Agent决策 (+300ms累计+50ms)
  ↓
火山TTS首包 (+470ms)
  ↓
用户听到声音！(总计~850ms) ✅
```

### 2. 已 Mock 的组件

#### ✅ MockASR

- 模拟每 400ms 切片
- 文件：`generative_outbound_mock.py` 第 24-37 行

#### ✅ MockVAD

- 模拟沉默检测 (≥350ms 触发)
- 文件：`generative_outbound_mock.py` 第 41-53 行

#### ✅ MockSpeculativeAgent

- 投机接话 Agent，每 400ms 生成候选
- 文件：`generative_outbound_mock.py` 第 57-82 行

#### ✅ MockStrategyLLM

- 策略大模型，模拟 2000ms 生成
- 文件：`generative_outbound_mock.py` 第 86-110 行

#### ✅ ResponseDispatcher

- 响应调度器，决定播放什么
- 文件：`generative_outbound_mock.py` 第 114-133 行

#### ✅ CoveringTTSManager

- 双向 TTS 管理器（支持 stop 覆盖机制）
- 文件：`generative_outbound_mock.py` 第 137-223 行

#### ✅ StreamingAudioPlayer

- 流式音频播放器 (mpg123)
- 文件：`generative_outbound_mock.py` 第 227-242 行

### 3. 已验证的真实组件

#### ✅ 火山引擎双向 TTS

- 首包延迟：~470ms ✅
- 连接复用：已实现
- 文件：`streaming_interactive.py` (完整可用)

## ⚠️ 当前问题

### 问题 1：TTS 连接管理

**症状：**

```
ConnectionClosedError: no close frame received or sent
```

**原因：**
在 `generative_outbound_v2.py` 中，每次 synthesize 都重新开启 session，但 WebSocket 连接可能已经被火山引擎关闭或超时。

**解决方案：**

1. **方案 A**：每轮对话前重新连接 TTS (简单但慢)
2. **方案 B**：保持长连接并正确管理会话生命周期 (复杂但优)
3. **方案 C**：参考 `streaming_demo_reuse.py` 的连接复用逻辑 ✅ **推荐**

### 问题 2：架构完整性验证

**当前状态：**

- 各组件已 Mock 完成
- 但完整链路未跑通 (WebSocket 问题)

**待验证：**

1. VAD 检测 → 接话决策 → TTS → 播放 (快速接话路径)
2. VAD 检测 → 策略生成 → TTS → 播放 (正式回复路径)
3. 投机覆盖机制 (用户说话期间不断更新)

## 📋 下一步行动计划

### Step 1: 修复 TTS 连接问题 ⏰ 优先

**方法：**
参考 `streaming_demo_reuse.py` 的会话管理逻辑

**关键代码：**

```python
# streaming_demo_reuse.py 第184-201行
# 每次合成用新session_id，但复用同一个WebSocket连接
```

### Step 2: 完整链路验证

**测试用例：**

```python
test_cases = [
    {
        "input": "我想咨询关于逾期的问题",
        "expected_latency": "< 850ms",
        "flow": "VAD → 快速接话 → 策略回复"
    },
    {
        "input": "好的我今天下午就处理",
        "expected_latency": "< 750ms",
        "flow": "VAD → 快速接话 (用户确认，无需策略)"
    }
]
```

### Step 3: 实现投机覆盖机制

**关键：**

- 用户说话期间，每 400ms 生成一次候选
- 使用 TTS 的 stop 机制覆盖之前的生成
- VAD 沉默后，播放最后一次的候选

**参考：**
`生成式外呼架构.html` 第 254-328 行的投机覆盖详解

### Step 4: 性能优化

1. 调优 VAD 阈值 (当前 350ms)
2. 调优接话决策时间 (当前 50ms Mock)
3. 测试真实网络延迟下的表现

### Step 5: 替换 Mock 组件

**替换顺序：**

1. ASR: 接入真实 ASR API (如阿里云、火山)
2. VAD: 集成真实 VAD 算法
3. 接话 Agent: 接入小模型 API (如 Qwen-7B)
4. 策略 LLM: 接入灵犀技能 API

## 📊 Mock vs 真实对比

| 组件       | Mock 延迟  | 预期真实延迟 | 替换优先级 |
| ---------- | ---------- | ------------ | ---------- |
| VAD        | 0ms        | 50-100ms     | 高         |
| ASR        | 0ms (切片) | 200-400ms    | 高         |
| 接话 Agent | 50ms       | 100-200ms    | 中         |
| 策略 LLM   | 300ms 首包 | 300-500ms    | 低         |
| TTS        | ~470ms ✅  | ~470ms ✅    | 已真实     |

## 🎯 里程碑

### 里程碑 1：Mock 链路跑通 ⏰ 当前

- [ ] 修复 WebSocket 连接问题
- [ ] 完整跑通快速接话流程
- [ ] 验证端到端延迟 < 850ms

### 里程碑 2：投机覆盖机制

- [ ] 实现每 400ms 覆盖生成
- [ ] 测试 stop 机制
- [ ] 验证切换延迟 < 80ms

### 里程碑 3：真实组件替换

- [ ] 接入真实 ASR
- [ ] 接入真实 VAD
- [ ] 接入接话 Agent 模型

### 里程碑 4：生产就绪

- [ ] 异常处理完善
- [ ] 性能监控
- [ ] 压力测试

## 📁 关键文件

```
/Users/tom/Desktop/九四录音/
├── 生成式外呼架构.html              # 架构文档 ✅
├── streaming_interactive.py         # TTS基础Demo (可用) ✅
├── streaming_demo_reuse.py          # TTS连接复用 (参考) ✅
├── generative_outbound_mock.py      # 完整Mock v1 (WebSocket问题)
├── generative_outbound_v2.py        # 优化版 v2 (WebSocket问题)
└── config.yaml                      # 配置文件
```

## 🔧 推荐的下一步

**立即修复 WebSocket 问题：**
参考 `streaming_demo_reuse.py` 创建一个稳定的 `generative_outbound_v3.py`，
专注于：

1. 正确的会话管理
2. 单轮完整链路跑通
3. 准确的延迟测量

**完成后即可：**

- 向领导演示 Mock 架构
- 说明如何逐步替换真实组件
- 展示延迟优化路径
