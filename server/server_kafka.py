"""Edge server: nhận ảnh từ Kafka, nhận diện bằng FaceNet, trả kết quả qua Kafka
và lưu điểm danh lên ThingsBoard."""

import base64
import json
import os
import pickle
import sys
from datetime import datetime
from pathlib import Path

# Báo ngay nếu quên đặt token, khỏi chờ nạp mô hình
if not os.environ.get("THINGSBOARD_ACCESS_TOKEN", "").strip():
    sys.exit("Chua dat bien THINGSBOARD_ACCESS_TOKEN")
print("Dang nap mo hinh, cho 1-2 phut, dung nhan Ctrl+C...", flush=True)

import cv2
import numpy as np
import tensorflow as tf
from kafka import KafkaConsumer, KafkaProducer

import config
from thingsboard import send_attendance

# Mã nguồn FaceNet và mô hình dùng lại từ Lab 5
HERE = Path(__file__).resolve().parent
SRC = HERE / "facenet_src"
MODELS = HERE / "models"  # đặt facemodel.pkl và 20180402-114759.pb vào đây
sys.path.insert(0, str(SRC))
import align.detect_face
import facenet

THRESHOLD = 0.5  # xác suất thấp hơn mức này thì trả Unknown
MIN_FACE = 80    # bỏ qua khuôn mặt nhỏ hơn 80 pixel để MTCNN chạy nhanh

# ----- 1. Nạp mô hình (chỉ một lần khi khởi động) -----
with open(MODELS / "facemodel.pkl", "rb") as f:
    svm, class_names = pickle.load(f)

graph = tf.Graph()
with graph.as_default():
    sess = tf.compat.v1.Session(graph=graph)
    with sess.as_default():
        facenet.load_model(str(MODELS / "20180402-114759.pb"))
        pnet, rnet, onet = align.detect_face.create_mtcnn(sess, str(SRC / "align"))
images_ph = graph.get_tensor_by_name("input:0")
embeddings = graph.get_tensor_by_name("embeddings:0")
phase_ph = graph.get_tensor_by_name("phase_train:0")


# ----- 2. Nhận diện một ảnh -----
def get_embedding(batch):
    return sess.run(embeddings, feed_dict={images_ph: batch, phase_ph: False})


def recognize(frame):
    rgb = cv2.cvtColor(frame, cv2.COLOR_BGR2RGB)
    height, width = rgb.shape[:2]

    # MTCNN tìm khuôn mặt
    boxes, _ = align.detect_face.detect_face(
        rgb, MIN_FACE, pnet, rnet, onet, [0.6, 0.7, 0.7], 0.709)
    if len(boxes) == 0:
        return "No face", 0.0

    # Lấy khuôn mặt lớn nhất, nới thêm 16 pixel mỗi phía
    x1, y1, x2, y2 = max(boxes, key=lambda b: (b[2] - b[0]) * (b[3] - b[1]))[:4]
    face = rgb[int(max(y1 - 16, 0)):int(min(y2 + 16, height)),
               int(max(x1 - 16, 0)):int(min(x2 + 16, width))]
    face = cv2.resize(face, (160, 160), interpolation=cv2.INTER_CUBIC)

    # FaceNet tính embedding, SVM đoán tên
    batch = facenet.prewhiten(face)[np.newaxis, ...]
    embedding = get_embedding(batch)
    probs = svm.predict_proba(embedding)[0]
    best = int(np.argmax(probs))
    confidence = float(probs[best])
    return (class_names[best] if confidence > THRESHOLD else "Unknown"), confidence


# ----- 3. Nhận ảnh từ Kafka và trả kết quả -----
def main():
    # Lần chạy FaceNet đầu tiên rất chậm, nên chạy nháp trước khi nhận ảnh
    get_embedding(np.zeros((1, 160, 160, 3), dtype=np.float32))

    consumer = KafkaConsumer(
        "send_image",
        bootstrap_servers=[config.kafka_ip],
        auto_offset_reset="latest",
    )
    producer = KafkaProducer(bootstrap_servers=[config.kafka_ip])
    print("Server san sang, dang cho anh...", flush=True)

    for message in consumer:
        try:
            data = json.loads(message.value)
            jpeg = np.frombuffer(base64.b64decode(data["image"]), dtype=np.uint8)
            frame = cv2.imdecode(jpeg, cv2.IMREAD_COLOR)
            if frame is None:
                raise ValueError("khong giai ma duoc anh")
            name, confidence = recognize(frame)
            result = {
                "client_id": data["client_id"],
                "request_id": data["request_id"],
                "room_id": data["room_id"],
                "name": name,
                "confidence": round(confidence, 3),
                "timestamp": datetime.now().strftime("%H:%M:%S %d/%m/%Y"),
            }
        except (ValueError, KeyError, TypeError, cv2.error) as error:
            print("Bo qua message loi:", error, flush=True)
            continue

        producer.send("receive_result", json.dumps(result).encode("utf-8"))
        producer.flush()
        print(result, flush=True)

        # Chỉ lưu khi nhận ra thành viên, bỏ qua Unknown và No face
        if name in class_names:
            try:
                send_attendance(result["timestamp"], result["room_id"], name)
                print("Da luu len ThingsBoard:", name, flush=True)
            except Exception as error:  # ThingsBoard lỗi thì server vẫn chạy tiếp
                print("Khong luu duoc len ThingsBoard:", error, flush=True)


if __name__ == "__main__":
    main()
