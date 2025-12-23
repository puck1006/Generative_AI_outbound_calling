#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
简单的HTTP服务器 - 用于调用streaming_demo.py并返回结果
"""

from http.server import HTTPServer, BaseHTTPRequestHandler
import json
import subprocess
import os
import time
import re

class SimpleHandler(BaseHTTPRequestHandler):
    def do_OPTIONS(self):
        self.send_response(200)
        self.send_header('Access-Control-Allow-Origin', '*')
        self.send_header('Access-Control-Allow-Methods', 'POST, GET, OPTIONS')
        self.send_header('Access-Control-Allow-Headers', 'Content-Type')
        self.end_headers()

    def do_POST(self):
        if self.path == '/run_demo':
            content_length = int(self.headers['Content-Length'])
            post_data = self.rfile.read(content_length)
            data = json.loads(post_data.decode('utf-8'))
            
            text = data.get('text', '')
            
            try:
                # 修改streaming_demo.py中的文本
                demo_file = 'streaming_demo.py'
                with open(demo_file, 'r', encoding='utf-8') as f:
                    content = f.read()
                
                # 备份原文件
                backup_file = 'streaming_demo.py.bak'
                with open(backup_file, 'w', encoding='utf-8') as f:
                    f.write(content)
                
                # 替换文本
                # 查找 text = "..." 这一行并替换
                new_content = re.sub(
                    r'text\s*=\s*["\'].*?["\']',
                    f'text = "{text}"',
                    content
                )
                
                with open(demo_file, 'w', encoding='utf-8') as f:
                    f.write(new_content)
                
                # 运行脚本
                start_time = time.time()
                result = subprocess.run(
                    ['python3', demo_file],
                    capture_output=True,
                    text=True,
                    timeout=60
                )
                
                # 恢复原文件
                with open(backup_file, 'r', encoding='utf-8') as f:
                    original_content = f.read()
                with open(demo_file, 'w', encoding='utf-8') as f:
                    f.write(original_content)
                os.remove(backup_file)
                
                # 解析输出
                output = result.stdout
                latency = None
                output_file = None
                
                # 提取首包延迟
                match = re.search(r'首包播放延迟:\s*(\d+\.?\d*)ms', output)
                if match:
                    latency = float(match.group(1))
                
                # 提取输出文件
                match = re.search(r'tts_output/[^\s]+\.mp3', output)
                if match:
                    output_file = match.group(0)
                
                response = {
                    'success': True,
                    'latency': latency or 0,
                    'output_file': output_file or 'unknown',
                    'stdout': output,
                    'stderr': result.stderr
                }
                
            except Exception as e:
                response = {
                    'success': False,
                    'error': str(e)
                }
            
            self.send_response(200)
            self.send_header('Content-Type', 'application/json')
            self.send_header('Access-Control-Allow-Origin', '*')
            self.end_headers()
            self.wfile.write(json.dumps(response).encode('utf-8'))
        else:
            self.send_response(404)
            self.end_headers()

    def log_message(self, format, *args):
        # 自定义日志格式
        print(f"[{self.log_date_time_string()}] {format % args}")


if __name__ == '__main__':
    port = 8000
    server = HTTPServer(('localhost', port), SimpleHandler)
    print("\n" + "=" * 70)
    print("🌐 简单HTTP服务器")
    print("=" * 70)
    print(f"\n📡 服务地址: http://localhost:{port}")
    print(f"💡 打开 tts_demo_simple.html 即可使用\n")
    print("按 Ctrl+C 停止服务\n")
    
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print("\n\n👋 服务已停止")
        server.shutdown()

