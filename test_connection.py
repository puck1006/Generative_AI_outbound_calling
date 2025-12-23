import asyncio
import websockets
import json
import uuid
import ssl

print(f"Websockets version in test: {websockets.__version__}")

CONFIG = {
    "volcengine": {
        "appid": "5016422345",
        "access_token": "5bn0pKbGbFACgimTnDCKUgNwNd51bZPJ",
        "endpoint": "wss://openspeech.bytedance.com/api/v3/tts/bidirection",
        "speaker_id": "S_kZXOHRXI1",
        "model": "seed-tts-1.1",
        "audio": {
            "format": "mp3",
            "sample_rate": 24000,
            "enable_timestamp": True
        },
    }
}

async def test():
    endpoint = CONFIG['volcengine']['endpoint']
    headers = {
        "X-Api-App-Key": CONFIG['volcengine']['appid'],
        "X-Api-Access-Key": CONFIG['volcengine']['access_token'],
        "X-Api-Resource-Id": "volc.megatts.default",
        "X-Api-Connect-Id": str(uuid.uuid4()),
    }
    ssl_context = ssl.create_default_context()
    ssl_context.check_hostname = False
    ssl_context.verify_mode = ssl.CERT_NONE
    
    print(f"Connecting to {endpoint}...")
    try:
        async with websockets.connect(
            endpoint, 
            extra_headers=headers, 
            ssl=ssl_context
        ) as websocket:
            print("✅ Connected!")
            
            # 1. Start Connection
            payload = json.dumps({"user": {"uid": str(uuid.uuid4())}}).encode('utf-8')
            header = bytearray([0x10, 0x10, 0x10, 0x00])
            print(f"Sending Start Connection payload: {payload}")
            await websocket.send(header + payload)
            
            print("Waiting for ConnectionStarted...")
            res = await websocket.recv()
            print(f"✅ Received: {len(res)} bytes")
            
            # 2. Start Session
            session_id = str(uuid.uuid4())
            base_request = {
                "user": {"uid": str(uuid.uuid4())},
                "namespace": "BidirectionalTTS",
                "req_params": {
                    "model": CONFIG['volcengine']['model'],
                    "speaker": CONFIG['volcengine']['speaker_id'],
                    "audio_params": CONFIG['volcengine']['audio'],
                    # "additions": json.dumps({"disable_markdown_filter": False}),
                },
                "event": "StartSession"
            }
            payload = json.dumps(base_request).encode('utf-8')
            # header = bytearray([0x10, 0x10, 0x10, 0x00]) # Old
            header = bytearray([0x1B, 0x10, 0x10, 0x00]) # New: Header Size 11
            header.extend(len(session_id).to_bytes(4, 'big'))
            header.extend(session_id.encode('utf-8'))
            
            print(f"Sending Start Session payload...")
            await websocket.send(header + payload)
            
            print("Waiting for SessionStarted...")
            res = await websocket.recv()
            print(f"✅ Received: {len(res)} bytes")
            
    except Exception as e:
        print(f"❌ Error: {e}")
        import traceback
        traceback.print_exc()

if __name__ == "__main__":
    asyncio.run(test())
