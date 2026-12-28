"""Client: chụp ảnh, gửi qua Kafka, chờ kết quả nhận diện rồi in ra màn hình."""

import argparse
import base64
import json
import time
import uuid
from urllib.request import urlopen

from kafka import KafkaConsumer, KafkaProducer, TopicPartition

import config

TIMEOUT = 30  # số giây tối đa chờ kết quả


# ----- 1. Kết nối Kafka -----
def connect():
    producer = KafkaProducer(bootstrap_servers=[config.kafka_ip])
    consumer = KafkaConsumer(bootstrap_servers=[config.kafka_ip])
    # Chỉ đọc kết quả mới, bỏ qua kết quả cũ trong topic
    partition = TopicPartition("receive_result", 0)
    consumer.assign([partition])
    consumer.seek_to_end(partition)
    consumer.position(partition)
    return producer, consumer


# ----- 2. Chụp ảnh, trả về dữ liệu JPEG -----
class Webcam:
    """Webcam của laptop, đọc bằng OpenCV."""

    def __init__(self):
        import cv2  # chỉ cần khi dùng webcam, PuppyPi không phải cài OpenCV
        self.cv2 = cv2
        self.camera = cv2.VideoCapture(0)
        if not self.camera.isOpened():
            raise SystemExit("Khong mo duoc camera")

    def capture(self):
        # Đọc bỏ vài khung hình cũ để lấy ảnh mới nhất
        for _ in range(10):
            ok, frame = self.camera.read()
        if not ok:
            raise OSError("webcam khong tra ve anh")
        ok, jpeg = self.cv2.imencode(".jpg", frame)
        if not ok:
            raise OSError("khong nen duoc anh JPEG")
        return jpeg.tobytes()

    def close(self):
        self.camera.release()


class PuppyCamera:
    """Camera PuppyPi: ROS đang giữ camera nên lấy ảnh qua web_video_server."""

    def __init__(self, url):
        self.url = url

    def capture(self):
        with urlopen(self.url, timeout=10) as response:
            jpeg = response.read()
        if not jpeg.startswith(b"\xff\xd8"):  # 2 byte mở đầu của mọi file JPEG
            raise OSError("du lieu nhan ve khong phai anh JPEG")
        return jpeg

    def close(self):
        pass


# ----- 3. Gửi một ảnh và chờ đúng kết quả của ảnh đó -----
def ask_server(producer, consumer, jpeg, client_id, room_id):
    request_id = uuid.uuid4().hex
    message = {
        "client_id": client_id,
        "request_id": request_id,
        "room_id": room_id,
        "image": base64.b64encode(jpeg).decode("ascii"),
    }
    producer.send("send_image", json.dumps(message).encode("utf-8"))
    producer.flush()

    deadline = time.time() + TIMEOUT
    while time.time() < deadline:
        for records in consumer.poll(timeout_ms=500).values():
            for record in records:
                try:
                    result = json.loads(record.value)
                except ValueError:
                    continue  # không phải JSON, ví dụ ảnh từ code mẫu
                if (result.get("client_id"), result.get("request_id")) == (client_id, request_id):
                    return result
    return None


# ----- 4. Vòng lặp chính -----
def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--client-id", default="laptop-1")
    parser.add_argument("--room", default="P101")
    parser.add_argument("--camera-url", help="dia chi lay anh cua PuppyPi, bo trong de dung webcam")
    args = parser.parse_args()

    camera = PuppyCamera(args.camera_url) if args.camera_url else Webcam()
    producer, consumer = connect()

    try:
        while input("Nhan Enter de diem danh, go q de thoat: ").strip().lower() != "q":
            try:
                jpeg = camera.capture()
            except OSError as error:
                print(f"Khong chup duoc anh: {error}")
                continue

            print("Da chup anh, dang cho ket qua...")
            result = ask_server(producer, consumer, jpeg, args.client_id, args.room)
            if result is None:
                print("Qua thoi gian cho, kiem tra server da chay chua")
            else:
                print(f"=> {result['name']} ({result['confidence']:.1%})"
                      f" | phong {result['room_id']} | {result['timestamp']}")
    except KeyboardInterrupt:
        pass
    finally:
        camera.close()
        producer.close()
        consumer.close()


if __name__ == "__main__":
    main()
