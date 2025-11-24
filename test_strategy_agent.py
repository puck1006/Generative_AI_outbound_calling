import requests
import json
import time

# 配置信息
API_URL = "http://za-aigc-platform.test.za.biz/v2/bots/b2024031417506609/s2025112416478503/execute"
ACCESS_KEY = "20240723155001PRWCVAXHZFDOCSXJYL"
ACCESS_CHANNEL = "xlink_touch"

def test_strategy_agent():
    headers = {
        "access-key": ACCESS_KEY,
        "access-channel": ACCESS_CHANNEL,
        "Content-Type": "application/json",
        "stream": "true"
    }
    
    # 模拟输入
    history = "User: 你好\nAssistant: 您好，我是银行客服。"
    current_msg = "我想咨询关于逾期的问题"
    speculative_msg = "先生，其实是这样的哈。"
    
    payload = {
        "skillParams": {
            "history": history,
            "current_msg": current_msg,
            "speculative_msg": speculative_msg
        },
        "isNeedSession": False
    }
    
    print(f"🚀 发起策略 Agent 请求: {API_URL}")
    print(f"📝 参数: {json.dumps(payload, ensure_ascii=False)}")
    
    try:
        start_time = time.time()
        # 开启 stream=True
        response = requests.post(API_URL, json=payload, headers=headers, stream=True, timeout=10.0)
        
        print(f"📡 状态码: {response.status_code}")
        
        if response.status_code == 200:
            print("✅ 连接成功，开始接收流式数据:")
            first_chunk_time = None
            full_text = ""
            
            for line in response.iter_lines():
                if not line: continue
                
                decoded_line = line.decode('utf-8')
                if decoded_line.startswith("data:"):
                    current_time = time.time()
                    if first_chunk_time is None:
                        first_chunk_time = current_time
                        latency = (first_chunk_time - start_time) * 1000
                        print(f"⚡️ 首包延迟: {latency:.2f}ms")
                    
                    json_str = decoded_line[5:]
                    try:
                        data_obj = json.loads(json_str)
                        chunk = data_obj.get("data", "")
                        print(f"📦 chunk: {chunk}")
                        full_text += chunk
                    except:
                        pass
            
            # 处理最终文本
            if full_text.startswith('"') and full_text.endswith('"'):
                full_text = full_text[1:-1]
            full_text = full_text.replace('\\"', '"')
            
            print(f"\n📝 完整回复: {full_text}")
            
        else:
            print(f"❌ 请求失败: {response.text}")
            
    except Exception as e:
        print(f"❌ 发生错误: {e}")

if __name__ == "__main__":
    test_strategy_agent()
