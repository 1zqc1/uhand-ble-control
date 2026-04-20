#!/usr/bin/env python3
"""
飞腾派V3 BLE双向控制服务
功能:
  - 接收Arduino传感器数据 (JSON格式)
  - 发送控制命令给Arduino (舵机角度等)
  - Web界面实时显示和控制

依赖: pip install bleak flask flask-socketio eventlet
运行: python ble_receiver.py
"""

import asyncio
import json
import threading
import time
from bleak import BleakClient, BleakScanner
from flask import Flask, render_template, jsonify
from flask_socketio import SocketIO, emit

#============================================
# 配置
#============================================
# BLE UUID - DX-BT24 模块常用
BLE_SERVICE_UUID = "0000FFE0-0000-1000-8000-00805F9B34FB"
BLE_CHAR_UUID = "0000FFE1-0000-1000-8000-00805F9B34FB"

# 备用UUID
ALT_SERVICE_UUID = "6E400001-B5A3-F393-E0A9-E50E24DCCA9E"
ALT_CHAR_UUID = "6E400003-B5A3-F393-E0A9-E50E24DCCA9E"

DEVICE_NAME_PREFIX = "DX-BT24"  # 扫描时匹配的设备名前缀
DEBUG = True

# Flask配置
app = Flask(__name__)
app.config['SECRET_KEY'] = 'ble_bridge'
socketio = SocketIO(app, cors_allowed_origins="*", async_mode='eventlet')

# 全局数据存储
latest_data = {
    "timestamp": 0,
    "distance": 0,
    "accel": {"x": 0, "y": 0, "z": 0},
    "gyro": {"x": 0, "y": 0, "z": 0},
    "servos": [90, 90, 90, 90, 90, 90],
    "rgb": {"r": 0, "g": 0, "b": 0},
    "buzzer": False,
    "rssi": 0
}
data_lock = threading.Lock()

# 连接状态
ble_state = {
    "connected": False,
    "device_name": "",
    "device_addr": "",
    "last_seen": 0,
    "last_cmd_time": 0
}

# 统计数据
stats = {
    "packets_received": 0,
    "packets_error": 0,
    "commands_sent": 0,
    "start_time": time.time()
}

# BLE客户端引用（用于发送命令）
ble_client = None
send_lock = threading.Lock()

#============================================
# BLE命令发送
#============================================
def send_command(cmd):
    """发送命令给Arduino"""
    global ble_client, stats

    if ble_client and ble_client.is_connected:
        try:
            with send_lock:
                ble_client.write(cmd.encode('utf-8'))
                stats["commands_sent"] += 1
                ble_state["last_cmd_time"] = time.time()
                if DEBUG:
                    print(f"[BLE] TX: {cmd.strip()}")
        except Exception as e:
            print(f"[BLE] Write error: {e}")

#============================================
# 命令格式化函数
#============================================
def set_servo(index, angle):
    """设置单个舵机角度"""
    cmd = chr(ord('A') + index) + str(angle) + "$"
    send_command(cmd)

def set_rgb(r, g, b):
    """设置RGB颜色"""
    send_command(f"G{r}$")
    send_command(f"H{g}$")
    send_command(f"I{b}$")
    send_command("J$")

def set_buzzer(on):
    """设置蜂鸣器"""
    cmd = f"Z{'1' if on else '0'}$"
    send_command(cmd)

def set_all_servos(angles):
    """一次性设置所有舵机角度"""
    for i, angle in enumerate(angles):
        if 0 <= i < 6:
            cmd = chr(ord('A') + i) + str(angle) + "$"
            send_command(cmd)

#============================================
# BLE接收任务
#============================================
async def ble_receiver():
    """BLE接收协程"""
    global ble_client, ble_state, latest_data, stats

    while True:
        try:
            if DEBUG:
                print("[BLE] Scanning for devices...")

            # 扫描BLE设备
            devices = await BleakScanner.discover(timeout=5.0)

            target_device = None
            for d in devices:
                if d.name and (DEVICE_NAME_PREFIX in d.name or "BLE" in d.name or "UART" in d.name):
                    target_device = d
                    break

            if not target_device:
                if DEBUG:
                    print(f"[BLE] No target device found, retrying in 5s...")
                await asyncio.sleep(5)
                continue

            print(f"[BLE] Found: {target_device.name} ({target_device.address})")

            # 连接
            async with BleakClient(target_device.address) as client:
                ble_client = client
                print(f"[BLE] Connected to {target_device.name}")

                ble_state["connected"] = True
                ble_state["device_name"] = target_device.name
                ble_state["device_addr"] = target_device.address
                ble_state["last_seen"] = time.time()

                # 获取RSSI
                try:
                    rssi = await client.read_rssi()
                    latest_data["rssi"] = rssi
                except:
                    pass

                # 查找服务
                services = client.services
                target_service = None
                target_char = None

                for service in services:
                    if service.uuid.upper() in [BLE_SERVICE_UUID.upper(), ALT_SERVICE_UUID.upper()]:
                        target_service = service
                        for char in service.characteristics:
                            if char.uuid.upper() in [BLE_CHAR_UUID.upper(), ALT_CHAR_UUID.upper()]:
                                target_char = char
                                break
                        break

                if target_service and target_char:
                    print(f"[BLE] Using Service: {target_service.uuid}")
                    print(f"[BLE] Using Characteristic: {target_char.uuid}")

                    # 订阅通知
                    def notification_handler(sender, data):
                        """BLE通知回调"""
                        global latest_data, stats

                        try:
                            data_str = data.decode('utf-8').strip()
                            if DEBUG:
                                print(f"[BLE] RX: {data_str[:80]}...")

                            stats["packets_received"] += 1
                            ble_state["last_seen"] = time.time()

                            # 判断是JSON还是控制命令
                            if data_str.startswith('{') and data_str.endswith('}'):
                                # JSON格式 - 传感器数据
                                parse_json_data(data_str)
                            elif len(data_str) >= 2 and data_str[-1] == '$':
                                # 控制命令格式 - 透传的命令回复
                                parse_command_response(data_str)
                            else:
                                # 其他数据
                                if DEBUG:
                                    print(f"[BLE] Unknown format: {data_str[:60]}")

                            # 通过WebSocket推送更新
                            socketio.emit('data_update', latest_data)
                            socketio.emit('ble_state', ble_state)

                        except Exception as e:
                            stats["packets_error"] += 1
                            print(f"[Error] Parse failed: {e}")

                    await client.start_notify(target_char.uuid, notification_handler)
                    print("[BLE] Notifications enabled")

                    # 保持连接
                    while client.is_connected:
                        await asyncio.sleep(1)
                        try:
                            rssi = await client.read_rssi()
                            latest_data["rssi"] = rssi
                        except:
                            pass

                else:
                    print("[BLE] Target service/char not found")

        except asyncio.TimeoutError:
            print("[BLE] Scan timeout, retrying...")
        except Exception as e:
            print(f"[BLE] Error: {e}")
            ble_state["connected"] = False

        await asyncio.sleep(2)

#============================================
# JSON数据解析 (Arduino发送的传感器数据)
#============================================
def parse_json_data(data_str):
    """解析Arduino发送的JSON传感器数据"""
    global latest_data

    try:
        parsed = json.loads(data_str)

        with data_lock:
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
            latest_data["servos"] = parsed.get("s", latest_data["servos"])

    except json.JSONDecodeError as e:
        if DEBUG:
            print(f"[Error] JSON parse failed: {e}")

#============================================
# 命令响应解析 (Arduino透传的命令回显)
#============================================
def parse_command_response(data_str):
    """解析Arduino透传的命令回显"""
    global latest_data

    if len(data_str) < 2:
        return

    cmd = data_str[0]
    value_str = data_str[1:-1].strip()  # 去掉首字符和末尾$

    try:
        value = int(value_str) if value_str else 0
    except:
        value = 0

    with data_lock:
        if cmd == 'A':
            latest_data["servos"][0] = value
        elif cmd == 'B':
            latest_data["servos"][1] = value
        elif cmd == 'C':
            latest_data["servos"][2] = value
        elif cmd == 'D':
            latest_data["servos"][3] = value
        elif cmd == 'E':
            latest_data["servos"][4] = value
        elif cmd == 'F':
            latest_data["servos"][5] = value
        elif cmd == 'G':
            latest_data["rgb"]["r"] = value
        elif cmd == 'H':
            latest_data["rgb"]["g"] = value
        elif cmd == 'I':
            latest_data["rgb"]["b"] = value
        elif cmd == 'Z':
            latest_data["buzzer"] = (value_str == '1')

#============================================
# Flask路由
#============================================
@app.route('/')
def index():
    """主页"""
    return render_template('ble_index.html')

@app.route('/api/data')
def get_data():
    """获取当前数据"""
    with data_lock:
        return jsonify(latest_data)

@app.route('/api/ble_state')
def get_ble_state():
    """获取BLE连接状态"""
    return jsonify(ble_state)

@app.route('/api/stats')
def get_stats():
    """获取统计信息"""
    uptime = time.time() - stats["start_time"]
    return jsonify({
        "packets_received": stats["packets_received"],
        "packets_error": stats["packets_error"],
        "commands_sent": stats["commands_sent"],
        "uptime_seconds": int(uptime),
        "error_rate": stats["packets_error"] / max(1, stats["packets_received"]) * 100
    })

#============================================
# WebSocket事件
#============================================
@socketio.on('connect')
def on_connect():
    print("[WebSocket] Client connected")
    emit('data_update', latest_data)
    emit('ble_state', ble_state)

@socketio.on('disconnect')
def on_disconnect():
    print("[WebSocket] Client disconnected")

@socketio.on('control')
def handle_control(data):
    """处理控制命令"""
    cmd_type = data.get('type')
    if cmd_type == 'servo':
        index = data.get('index', 0)
        angle = data.get('angle', 90)
        set_servo(index, angle)
    elif cmd_type == 'rgb':
        r = data.get('r', 0)
        g = data.get('g', 0)
        b = data.get('b', 0)
        set_rgb(r, g, b)
    elif cmd_type == 'buzzer':
        on = data.get('on', False)
        set_buzzer(on)
    elif cmd_type == 'all_servos':
        angles = data.get('angles', [90, 90, 90, 90, 90, 90])
        set_all_servos(angles)
    emit('data_update', latest_data)

#============================================
# 主函数
#============================================
def main():
    """主入口"""
    print("=" * 50)
    print("  Phytium Pi V3 - BLE双向控制服务")
    print("=" * 50)
    print(f"  Device prefix: {DEVICE_NAME_PREFIX}")
    print(f"  Web Interface: http://0.0.0.0:5000")
    print("=" * 50)

    # 启动BLE接收协程
    ble_thread = threading.Thread(target=lambda: asyncio.run(ble_receiver()), daemon=True)
    ble_thread.start()

    # 启动Web服务
    socketio.run(app, host='0.0.0.0', port=5000, debug=DEBUG)

if __name__ == '__main__':
    main()