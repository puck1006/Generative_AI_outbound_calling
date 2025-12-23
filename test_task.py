import asyncio
import sys
sys.path.insert(0, '/Users/tom/Desktop/九四录音')

from generative_outbound_v4_final import IndependentTTSTask

async def test():
    print("测试单个 IndependentTTSTask...")
    task = IndependentTTSTask("测试文本，看看能否正常合成", 1)
    task.start()
    
    # 等待首包
    await task.data_ready_event.wait()
    print(f"✅ 收到首包，buffer: {len(task.audio_buffer)} bytes")
    
    # 等待完成
    while not task.is_finished:
        await asyncio.sleep(0.1)
    
    print(f"✅ 任务完成，总共: {len(task.audio_buffer)} bytes")

if __name__ == "__main__":
    asyncio.run(test())
