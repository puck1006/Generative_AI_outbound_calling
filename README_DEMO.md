# 生成式外呼系统 Web Demo

## 🎯 项目概述

这是一个基于**双层架构**的生成式外呼系统演示，实现了：

- **第一层：快速接话** - 使用覆盖式TTS，目标延迟 0-200ms
- **第二层：正式回复** - 集成灵犀技能AI，流式生成智能回复

## 🚀 快速启动

### 1. 安装依赖

```bash
pip install -r requirements_demo.txt
```

### 2. 启动服务

```bash
python demo_backend.py
```

或者使用：

```bash
uvicorn demo_backend:app --host 0.0.0.0 --port 8000 --reload
```

### 3. 访问界面

打开浏览器访问：**http://localhost:8000**

## 📁 文件结构

```
├── demo_backend.py          # FastAPI 后端（双层架构实现）
├── templates/
│   └── demo.html           # Web 前端界面
├── config.yaml             # 配置文件
├── requirements_demo.txt   # 依赖列表
└── README_DEMO.md         # 本文档
```

## 🎨 核心功能

### 1. 覆盖式TTS管理器 (`CoveringTTSManager`)
- 利用火山引擎的 `stop` 机制
- 每400ms更新接话内容
- 投机生成，降低延迟

### 2. 灵犀技能客户端 (`LingxiClient`)
- SSE 流式响应
- Session 管理
- 实时文本流处理

### 3. 音频调度器 (`AudioScheduler`)
- 协调接话和正式回复
- 状态管理
- WebSocket 实时通信

## 📊 性能指标

| 指标 | 目标 | 说明 |
|------|------|------|
| 接话延迟 | 0-200ms | 从用户停止说话到播放接话 |
| 首包延迟 | ~500ms | 灵犀API首帧响应时间 |
| 端到端延迟 | ~800-1000ms | 完整对话周期 |

## 🎭 演示场景

界面内置4个预设场景：
1. **首催** - 催收逾期款项
2. **复催** - 二次提醒还款
3. **异议处理** - 处理客户疑问
4. **承诺还款** - 确认还款计划

## ⚙️ 配置说明

编辑 `config.yaml` 文件修改配置：

```yaml
volcengine:
  appid: "您的APPID"
  access_token: "您的TOKEN"
  speaker_id: "音色ID"

lingxi:
  endpoint: "灵犀技能API地址"

quick_reply:
  mode: "覆盖式TTS"  # 或 "预置音频库"
```

## 🐛 调试

### 查看日志
后端会输出详细日志到终端，包括：
- WebSocket 连接状态
- TTS 生成进度
- 延迟统计

### 常见问题

**Q: WebSocket 连接失败？**
A: 检查端口 8000 是否被占用，或尝试更换端口

**Q: TTS 没有声音？**
A: 确保 `mpg123` 已安装：`brew install mpg123`

**Q: 灵犀API调用失败？**
A: 检查 `config.yaml` 中的 endpoint 和网络连接

## 📈 下一步优化

- [ ] 添加实际的接话Agent（目前使用固定文本）
- [ ] 实现真正的音频播放（目前只返回音频数据）
- [ ] 添加性能图表可视化
- [ ] 支持录音输入（ASR集成）
- [ ] 添加打断功能（VAD检测）

## 💡 技术亮点

1. **FastAPI 原生 async/await** - 解决了Flask的事件循环冲突问题
2. **WebSocket 双向通信** - 实时推送延迟指标
3. **流式响应** - 灵犀API和前端都是流式处理
4. **现代化UI** - 深色主题，渐变色，丝滑动画

## 📞 联系方式

项目路径：`/Users/tom/Desktop/九四录音`
