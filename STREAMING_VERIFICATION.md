## 流式TTS验证报告

### 测试目标
验证新的 `simple_demo_backend.py` 是否实现了真正的流式播放

### 代码分析

#### ✅ 后端已实现流式发送
```python
# simple_demo_backend.py - synthesize_stream()
while True:
    msg = await receive_message(self.websocket)
    if msg.type == MsgType.AudioOnlyServer:
        # 🔥 立即发送音频数据给前端（流式）
        audio_chunk_base64 = base64.b64encode(msg.payload).decode('utf-8')
        await websocket_client.send_json({
            "type": "audio_chunk",
            "data": audio_chunk_base64,
            "chunk_index": audio_chunks_sent
        })
```

**关键改进：**
- ✅ 从TTS API收到音频块后**立即**通过WebSocket发送给前端
- ✅ 不再等待所有音频接收完才返回
- ✅ 发送首包延迟指标

#### ⚠️ 前端还未实现真正的流式播放
```javascript
// simple_demo.html - finalizeStreamAudio()
// 当前实现：等所有块接收完后，合并再播放
const mergedAudio = new Uint8Array(totalSize);
// ... 合并所有块 ...
audioPlayer.src = url;
audioPlayer.play();  // 在最后才播放
```

**问题：**
- ❌ 虽然边接收边存储音频块，但还是等所有块收完才播放
- ❌ 没有实现 MediaSource API 的真正流式播放
- ❌ 因此文字多，播放延迟还是会增加

### 流式播放的正确实现方案

有两种方式实现真正的流式播放：

#### 方案A：使用 MediaSource API（复杂，真正流式）
```javascript
mediaSource = new MediaSource();
audioPlayer.src = URL.createObjectURL(mediaSource);

mediaSource.addEventListener('sourceopen', () => {
    sourceBuffer = mediaSource.addSourceBuffer('audio/mpeg');
    sourceBuffer.mode = 'sequence';
});

// 收到音频块时
sourceBuffer.appendBuffer(audioChunk);  // 边收边播
```

**优点：** 真正的流式，边收边播
**缺点：** MP3格式支持有限，浏览器兼容性问题

#### 方案B：前端预缓冲播放（简单，接近流式）
```javascript
// 收到第3个音频块时就开始播放
if (audioChunks.length >= 3) {
    startPlayback();  // 先播放已收到的
    continueBuffering();  // 后台继续接收
}
```

**优点：** 实现简单，兼容性好
**缺点：** 不是完全流式，但延迟大幅降低

#### 方案C：参考 streaming_interactive.py（最简单）
保持后端边收边播的方式，但在服务端直接用 `mpg123` 播放，不传输到浏览器：
```python
# 永远保持~470ms的首包播放延迟
player = StreamingAudioPlayer()
player.start()

while True:
    msg = await receive_message(websocket):
        player.feed(msg.payload)  # 边收边播！
```

**优点：** 代码已验证可用，延迟稳定在470ms
**缺点：** 无法在Web界面展示

### 推荐方案

**对于Web Demo给领导看：**
采用**方案B（前端预缓冲）**，可以做到：
- 收到2-3个音频块就开始播放（约200-300ms）
- 虽然不是完全流式，但延迟已大幅降低
- 实现简单，兼容性好

**对于实际系统部署：**
采用**方案C（服务端mpg123）**，因为：
- 延迟最稳定（~470ms）
- 实际外呼场景是电话，不需要浏览器播放
- 代码已验证

### 下一步行动

1. ✅ **已完成：** 后端实现流式发送
2. ⏳ **待完成：** 前端实现预缓冲播放
3. ⏳ **待完成：** 实测验证首包延迟是否稳定

### 验证方法

测试两段不同长度的文本：
- 短文本（20字）：`"您好，我是众安贷客服"`
- 长文本（100字）：`"您好，我是众安贷客服。您的账户目前有三百元逾期未还..."`

**如果是流式：** 首包延迟应该都在470-600ms之间
**如果不是流式：** 长文本的延迟会明显变长（~1500-2000ms）
