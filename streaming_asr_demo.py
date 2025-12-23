import asyncio
import websockets
import json
import ssl

import sounddevice as sd
import sys

# 配置
DEEPGRAM_API_KEY = "832113bf9ba290bad14a3ec81ee09b3ec84e02d3"
SAMPLE_RATE = 16000
CHANNELS = 1

async def run_deepgram():
    # Deepgram WebSocket URL
    # encoding=linear16 对应 raw PCM
    url = f"wss://api.deepgram.com/v1/listen?encoding=linear16&sample_rate={SAMPLE_RATE}&channels={CHANNELS}&language=zh-CN&interim_results=true"
    
    headers = {
        "Authorization": f"Token {DEEPGRAM_API_KEY}"
    }
    
    print(f"🔌 连接 Deepgram: {url}")
    
    try:
        async with websockets.connect(url, additional_headers=headers) as ws:
            print("✅ 连接成功！请对着麦克风说话...")
            
            loop = asyncio.get_running_loop()
            audio_queue = asyncio.Queue()
            
            def callback(indata, frames, time, status):
                if status:
                    print(status, file=sys.stderr)
                # 将音频数据放入队列
                loop.call_soon_threadsafe(audio_queue.put_nowait, bytes(indata))

            # 启动录音流
            stream = sd.RawInputStream(
                samplerate=SAMPLE_RATE, 
                blocksize=4000, 
                device=None, 
                dtype='int16',
                channels=CHANNELS, 
                callback=callback
            )
            
            async def sender():
                with stream:
                    while True:
                        data = await audio_queue.get()
                        await ws.send(data)

            async def receiver():
                try:
                    async for msg in ws:
                        res = json.loads(msg)
                        if "channel" in res:
                            alts = res["channel"]["alternatives"]
                            if alts:
                                transcript = alts[0]["transcript"]
                                is_final = res.get("is_final", False)
                                if transcript:
                                    prefix = "✅ [最终]" if is_final else "📝 [临时]"
                                    print(f"{prefix} {transcript}")
                except Exception as e:
                    print(f"❌ 接收错误: {e}")

            await asyncio.gather(sender(), receiver())
            
    except Exception as e:
        print(f"❌ 连接错误: {e}")
        print("💡 提示: 请检查 API Key 是否正确，以及网络是否能访问 api.deepgram.com")

if __name__ == "__main__":
    if DEEPGRAM_API_KEY == "YOUR_DEEPGRAM_API_KEY":
        print("⚠️ 请先在脚本中填入 Deepgram API Key！")
    else:
        asyncio.run(run_deepgram())
