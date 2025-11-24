import requests
import json
import time

# 配置信息 (需要用户提供或从某处获取)
# 暂时使用占位符，如果用户有提供请替换
API_URL = "http://za-aigc-platform.test.za.biz/v2/bots/b2024031417506609/s2025111414248727/execute"
ACCESS_KEY = "20240723155001PRWCVAXHZFDOCSXJYL"
ACCESS_CHANNEL = "xlink_touch"

def test_stream_agent(text="你好"):
    headers = {
        "access-key": ACCESS_KEY,
        "access-channel": ACCESS_CHANNEL,
        "Content-Type": "application/json",
        "stream": "true"
    }
    
    payload = {
        "skillParams": {"msg": text},
        "isNeedSession": False
    }
    
    print(f"🚀 发起请求: {API_URL}")
    print(f"📝 参数: {json.dumps(payload, ensure_ascii=False)}")
    
    try:
        start_time = time.time()
        # 开启 stream=True 以支持流式响应
        response = requests.post(API_URL, json=payload, headers=headers, stream=True)
        
        print(f"📡 状态码: {response.status_code}")
        
        if response.status_code == 200:
            print("✅ 连接成功，开始接收流式数据:")
            first_chunk_time = None
            
            # 迭代接收流式数据
            for chunk in response.iter_content(chunk_size=None):
                if chunk:
                    current_time = time.time()
                    if first_chunk_time is None:
                        first_chunk_time = current_time
                        latency = (first_chunk_time - start_time) * 1000
                        print(f"⚡️ 首包延迟: {latency:.2f}ms")
                    
                    try:
                        # 尝试解码为文本
                        text_chunk = chunk.decode('utf-8')
                        print(f"📦 收到数据块: {text_chunk}")
                    except:
                        print(f"📦 收到二进制数据: {len(chunk)} bytes")
        else:
            print(f"❌ 请求失败: {response.text}")
            
    except Exception as e:
        print(f"❌ 发生错误: {e}")

if __name__ == "__main__":
    # 测试调用
    test_stream_agent("我想咨询关于逾期的问题")
