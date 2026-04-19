#!/usr/bin/env python3
"""
飞腾派V3 数据接收服务
功能: 接收来自GD32VW553的UDP数据, 实时显示和Web展示

依赖: pip install flask flask-socketio eventlet
运行: python receiver.py
"""

import socket
import json
import threading
import time
from flask import Flask, render_template, jsonify
from flask_socketio import SocketIO, emit

#============================================
# 配置
#============================================
UDP_IP = "0.0.0.0"        # 监听所有网卡
UDP_PORT = 8888           # 与GD32VW553配置的端口一致
DEBUG = True

# Flask配置
app = Flask(__name__)
app.config['SECRET_KEY'] = 'gd32vw553_bridge'
socketio = SocketIO(app, cors_allowed_origins="*", async_mode='eventlet')

# 全局数据存储
latest_data = {
    "timestamp": 0,
    "distance": 0,
    "accel": {"x": 0, "y": 0, "z": 0},
    "gyro": {"x": 0, "y": 0, "z": 0},
    "servos": [90, 90, 90, 90, 90, 90],
    "rssi": 0
}
data_lock = threading.Lock()

# 统计数据
stats = {
    "packets_received": 0,
    "packets_lost": 0,
    "last_seq": -1,
    "start_time": time.time()
}

#============================================
# UDP接收线程
#============================================
def udp_receiver():
    global latest_data, stats

    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    sock.bind((UDP_IP, UDP_PORT))
    sock.settimeout(0.5)

    print(f"[Receiver] Listening on UDP {UDP_IP}:{UDP_PORT}")

    while True:
        try:
            data, addr = sock.recvfrom(1024)
            data_str = data.decode('utf-8').strip()

            if DEBUG:
                print(f"[Receiver] From {addr}: {data_str[:80]}...")

            # 解析JSON
            try:
                parsed = json.loads(data_str)

                with data_lock:
                    # 更新最新数据
                    latest_data["timestamp"] = parsed.get("t", 0)
                    latest_data["distance"] = parsed.get("d", 0)
                    latest_data["accel"] = {
                        "x": parsed.get("ax", 0),
                        "y": parsed.get("ay", 0),
                        "z": parsed.get("az", 0)
                    }
                    latest_data["gyro"] = {
                        "x": parsed.get("gx", 0),
                        "y": parsed.get("gy", 0),
                        "z": parsed.get("gz", 0)
                    }
                    latest_data["servos"] = parsed.get("s", [90, 90, 90, 90, 90, 90])

                    # 更新统计
                    stats["packets_received"] += 1

                    # 检查序列号(如果有的话)
                    seq = parsed.get("seq", -1)
                    if stats["last_seq"] >= 0 and seq > 0:
                        expected = stats["last_seq"] + 1
                        if seq != expected:
                            lost = seq - expected
                            if lost > 0:
                                stats["packets_lost"] += lost
                                print(f"[Warning] Lost {lost} packets")

                    stats["last_seq"] = seq

                # 通过WebSocket推送更新
                socketio.emit('data_update', latest_data)

            except json.JSONDecodeError as e:
                print(f"[Error] JSON parse failed: {e}")

        except socket.timeout:
            continue
        except Exception as e:
            print(f"[Error] UDP receiver: {e}")
            time.sleep(0.1)

#============================================
# Flask路由
#============================================
@app.route('/')
def index():
    """主页"""
    return render_template('index.html')

@app.route('/api/data')
def get_data():
    """获取当前数据"""
    with data_lock:
        return jsonify(latest_data)

@app.route('/api/stats')
def get_stats():
    """获取统计信息"""
    with data_lock:
        uptime = time.time() - stats["start_time"]
        return jsonify({
            "packets_received": stats["packets_received"],
            "packets_lost": stats["packets_lost"],
            "uptime_seconds": int(uptime),
            "loss_rate": stats["packets_lost"] / max(1, stats["packets_received"]) * 100
        })

@socketio.on('connect')
def on_connect():
    print("[WebSocket] Client connected")
    emit('data_update', latest_data)

@socketio.on('disconnect')
def on_disconnect():
    print("[WebSocket] Client disconnected")

#============================================
# 主函数
#============================================
if __name__ == '__main__':
    # 启动UDP接收线程
    receiver_thread = threading.Thread(target=udp_receiver, daemon=True)
    receiver_thread.start()

    print("=" * 50)
    print("  Phytium Pi V3 - GD32VW553 Data Receiver")
    print("=" * 50)
    print(f"  UDP Listen: {UDP_IP}:{UDP_PORT}")
    print(f"  Web Interface: http://0.0.0.0:5000")
    print("=" * 50)

    # 启动Web服务
    socketio.run(app, host='0.0.0.0', port=5000, debug=DEBUG)