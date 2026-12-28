"""Gửi kết quả điểm danh lên ThingsBoard qua MQTT (cách gửi giống Lab 4)."""

import json
import os
from datetime import datetime

import paho.mqtt.publish as publish

HOST = "127.0.0.1"
PORT = 1883
TOPIC = "v1/devices/me/telemetry"


def send_attendance(timestamp, room_id, student_name):
    # Token đọc từ biến môi trường, không ghi thẳng vào code
    token = os.environ.get("THINGSBOARD_ACCESS_TOKEN", "").strip()
    if not token:
        raise RuntimeError("Chua dat bien THINGSBOARD_ACCESS_TOKEN")

    data = {
        "timestamp": timestamp,
        "roomId": room_id,
        "studentName": student_name,
    }
    publish.single(TOPIC, json.dumps(data), qos=1,
                   hostname=HOST, port=PORT, auth={"username": token})
    return data


# Chạy riêng file này để gửi thử một bản ghi
if __name__ == "__main__":
    now = datetime.now().strftime("%H:%M:%S %d/%m/%Y")
    print("Da gui:", send_attendance(now, "P101", "Test"))
