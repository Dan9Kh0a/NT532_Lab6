"""Client dạng web: bấm nút trên trình duyệt để điểm danh, thay cho nhấn Enter."""

import argparse
import json
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from client_kafka import PuppyCamera, ask_server, connect

PAGE = """<!DOCTYPE html>
<html lang="vi">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>Điểm danh</title>
<style>
  body { font-family: "Segoe UI", sans-serif; background: #f3f5f8; color: #1d2733;
         box-sizing: border-box; height: 100vh; max-width: 640px; margin: 0 auto; padding: 12px;
         display: flex; flex-direction: column; gap: 10px; text-align: center; }
  h1 { font-size: 22px; margin: 0; }
  /* Hình camera co giãn theo chỗ còn trống để cả trang vừa một màn hình */
  img { flex: 1; min-height: 0; width: 100%; object-fit: contain; }
  button { width: 100%; padding: 12px; font-size: 20px; font-weight: 600;
           color: white; background: #1f5fa8; border: 0; border-radius: 8px; cursor: pointer; }
  button:disabled { background: #8a97a6; cursor: wait; }
  #name { font-size: 30px; line-height: 38px; font-weight: 700; min-height: 38px; }
  #detail { font-size: 17px; line-height: 24px; min-height: 24px; }
  .ok { color: #1b7a3d; }
  .fail { color: #b3341f; }
</style>
</head>
<body>
<h1>Điểm danh phòng <span id="room"></span></h1>
<img id="camera" alt="Hình từ camera">
<div>
  <div id="name"></div>
  <div id="detail"></div>
</div>
<button id="button">Điểm danh</button>
<script>
const $ = id => document.getElementById(id);
$("room").textContent = ROOM_ID;

// Tải lại ảnh liên tục để thấy hình trực tiếp
const camera = $("camera");
const refresh = () => camera.src = "/camera.jpg?t=" + Date.now();
camera.onload = () => setTimeout(refresh, 200);
camera.onerror = () => setTimeout(refresh, 2000);
refresh();

function show(name, detail, ok) {
  $("name").textContent = name;
  $("name").className = ok ? "ok" : "fail";
  $("detail").textContent = detail;
}

$("button").onclick = async () => {
  $("button").disabled = true;
  show("", "Đang nhận diện...", true);
  try {
    const result = await (await fetch("/attend", { method: "POST" })).json();
    if (result.error) {
      show("Chưa điểm danh được", result.error, false);
    } else {
      const detail = `${(result.confidence * 100).toFixed(1)}% | phòng ${result.room_id} | ${result.timestamp}`;
      show(result.name, detail, !["Unknown", "No face"].includes(result.name));
    }
  } catch {
    show("Chưa điểm danh được", "Mất kết nối tới robot", false);
  }
  $("button").disabled = false;
};
</script>
</body>
</html>"""


class Handler(BaseHTTPRequestHandler):
    def do_GET(self):
        path = self.path.split("?")[0]
        if path == "/":
            page = PAGE.replace("ROOM_ID", json.dumps(self.server.room_id))
            self.reply(200, "text/html; charset=utf-8", page.encode("utf-8"))
        elif path == "/camera.jpg":
            try:
                self.reply(200, "image/jpeg", self.server.camera.capture())
            except OSError:
                self.reply(503, "text/plain", b"Khong lay duoc anh")
        else:
            self.reply(404, "text/plain", b"Khong co trang nay")

    def do_POST(self):
        if self.path != "/attend":
            self.reply(404, "text/plain", b"Khong co trang nay")
            return
        result = self.attend()
        print(result, flush=True)
        self.reply(200, "application/json", json.dumps(result).encode("utf-8"))

    # Chụp ảnh, gửi vào Kafka và chờ kết quả, giống một lần nhấn Enter
    def attend(self):
        server = self.server
        with server.lock:  # mỗi lần chỉ xử lý một lượt bấm nút
            try:
                jpeg = server.camera.capture()
            except OSError:
                return {"error": "Không chụp được ảnh từ camera"}
            try:
                result = ask_server(server.producer, server.consumer, jpeg,
                                    server.client_id, server.room_id)
            except Exception as error:
                print("Loi Kafka:", error, flush=True)
                return {"error": "Không gửi được ảnh qua Kafka"}
        return result or {"error": "Quá thời gian chờ, kiểm tra server đã chạy chưa"}

    def reply(self, status, content_type, body):
        self.send_response(status)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        try:
            self.wfile.write(body)
        except ConnectionError:
            pass  # trình duyệt đã đóng trang

    def log_message(self, *args):
        pass  # không in từng lần tải ảnh camera


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--client-id", default="puppypi-1")
    parser.add_argument("--room", default="P101")
    parser.add_argument("--port", type=int, default=8000)
    parser.add_argument("--camera-url",
                        default="http://127.0.0.1:8080/snapshot?topic=/usb_cam/image_raw")
    args = parser.parse_args()

    server = ThreadingHTTPServer(("0.0.0.0", args.port), Handler)
    server.daemon_threads = True
    server.camera = PuppyCamera(args.camera_url)
    server.producer, server.consumer = connect()
    server.lock = threading.Lock()
    server.client_id, server.room_id = args.client_id, args.room

    print(f"Mo trinh duyet: http://<IP cua robot>:{args.port} (Ctrl+C de dung)", flush=True)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.producer.close()
        server.consumer.close()


if __name__ == "__main__":
    main()
