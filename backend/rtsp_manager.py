"""
PLANT LEVEL CONFIG: CAMERA IP AT PLANT -> Via OpenCV separate frames & Decide FPS.
Handles mobile RTSP & MJPEG streams (including iOS IP Camera & Android IP Webcam):
- Auto-corrects common URL typos (e.g., rstp:// -> rtsp://)
- Auto-probes TCP RTSP, UDP RTSP, default `admin:admin@` credentials, and `:8081/video` MJPEG fallback
- Surfaces exact network diagnostics (e.g., Errno 65 macOS Local Network / iOS background sleep)
"""
import os
import socket
import threading
import time
from urllib.parse import urlparse, urlunparse
from typing import Dict, Any, List, Optional

import cv2


def normalize_stream_url(raw_url: str) -> str:
    url = raw_url.strip()
    if url.lower().startswith("rstp://"):
        url = "rtsp://" + url[7:]
    elif url.lower().startswith("rtps://"):
        url = "rtsp://" + url[7:]
    elif "://" not in url:
        url = "rtsp://" + url
    return url


def build_candidate_urls(primary_url: str) -> List[str]:
    """Generates smart fallback candidates for iOS 'IP Camera' and Android 'IP Webcam' apps."""
    candidates = [primary_url]
    parsed = urlparse(primary_url)
    host = parsed.hostname
    if not host:
        return candidates

    # If no username/password was supplied, also try `admin:admin@` (default on iOS IP Camera app)
    if not parsed.username:
        netloc_auth = f"admin:admin@{host}" + (f":{parsed.port}" if parsed.port else "")
        auth_url = urlunparse((parsed.scheme, netloc_auth, parsed.path, "", parsed.query, ""))
        candidates.append(auth_url)

    # If user entered :8554/live (iOS IP Camera RTSP), also add :8081/video MJPEG fallback
    if parsed.port == 8554:
        candidates.append(f"http://{host}:8081/video")
        candidates.append(f"http://admin:admin@{host}:8081/video")

    return candidates


def precheck_tcp_host(url: str) -> Optional[str]:
    parsed = urlparse(url)
    host = parsed.hostname
    port = parsed.port or (8554 if parsed.scheme == "rtsp" else 80)
    if not host:
        return "Invalid hostname in URL"
    s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    s.settimeout(2.0)
    try:
        s.connect((host, port))
        return None
    except OSError as e:
        if e.errno == 65:
            return (
                f"No route to {host}:{port} (Errno 65). Keep the IP Camera app open on the iPhone screen, "
                f"and check macOS System Settings -> Privacy & Security -> Local Network."
            )
        if e.errno == 61:
            return f"Connection refused by {host}:{port} — ensure server is started in phone app."
        return f"Cannot reach {host}:{port} ({e})"
    finally:
        s.close()


class RTSPCameraWorker:
    def __init__(self, camera_id: str, stream_url: str, target_fps: int = 20):
        self.camera_id = camera_id
        self.stream_url = normalize_stream_url(stream_url)
        self.active_url = self.stream_url
        self.target_fps = max(1, min(60, target_fps))
        self.status = "CONNECTING"
        self.last_error: Optional[str] = None
        self.latest_jpeg: Optional[bytes] = None
        self.latest_ts: float = 0.0
        self.frames_captured: int = 0
        self.measured_fps: float = 0.0
        self.resolution: str = "--"

        self._stop_event = threading.Event()
        self._lock = threading.Lock()
        self._thread = threading.Thread(target=self._run_loop, daemon=True)
        self._thread.start()

    def set_target_fps(self, fps: int):
        self.target_fps = max(1, min(60, fps))

    def stop(self):
        self._stop_event.set()
        self.status = "STOPPED"

    def _open_any_candidate(self) -> Optional[cv2.VideoCapture]:
        tcp_err = precheck_tcp_host(self.stream_url)
        if tcp_err:
            self.last_error = tcp_err
            return None

        for cand in build_candidate_urls(self.stream_url):
            # Try TCP transport first, then UDP
            for transport_opts in (
                "rtsp_transport;tcp|fflags;nobuffer|flags;low_delay|stimeout;3500000",
                "rtsp_transport;udp|fflags;nobuffer|flags;low_delay|stimeout;3500000",
            ):
                if self._stop_event.is_set():
                    return None
                os.environ["OPENCV_FFMPEG_CAPTURE_OPTIONS"] = transport_opts
                cap = cv2.VideoCapture(cand, cv2.CAP_FFMPEG)
                if cap.isOpened():
                    ok, test_frame = cap.read()
                    if ok and test_frame is not None:
                        cap.set(cv2.CAP_PROP_BUFFERSIZE, 1)
                        self.active_url = cand
                        self._save_encoded_frame(test_frame)
                        return cap
                cap.release()
                # HTTP MJPEG only needs one attempt per URL
                if cand.startswith("http"):
                    break

        self.last_error = (
            f"Port reachable, but RTSP/MJPEG auth or path rejected on {self.stream_url}. "
            f"Check username/password in phone app settings."
        )
        return None

    def _save_encoded_frame(self, frame):
        h, w = frame.shape[:2]
        self.resolution = f"{w}x{h}"
        resized = (
            cv2.resize(frame, (640, 360), interpolation=cv2.INTER_AREA)
            if (w != 640 or h != 360)
            else frame
        )
        ok_jpg, buf = cv2.imencode(".jpg", resized, [int(cv2.IMWRITE_JPEG_QUALITY), 80])
        if ok_jpg:
            with self._lock:
                self.latest_jpeg = buf.tobytes()
                self.latest_ts = time.time()
                self.frames_captured += 1

    def _run_loop(self):
        last_encode_time = 0.0
        fps_timer = time.time()
        fps_counter = 0

        while not self._stop_event.is_set():
            self.status = "CONNECTING" if self.frames_captured == 0 else "RECONNECTING"
            cap = self._open_any_candidate()
            if cap is None:
                self.status = "ERROR"
                self._stop_event.wait(2.5)
                continue

            self.status = "STREAMING"
            self.last_error = None

            while not self._stop_event.is_set():
                ok, frame = cap.read()
                if not ok or frame is None:
                    self.last_error = "Phone stream paused/locked; waiting to reconnect..."
                    break

                now = time.time()
                if now - last_encode_time < (1.0 / float(self.target_fps)):
                    continue

                last_encode_time = now
                self._save_encoded_frame(frame)
                fps_counter += 1
                elapsed_fps = now - fps_timer
                if elapsed_fps >= 1.0:
                    self.measured_fps = round(fps_counter / elapsed_fps, 1)
                    fps_counter = 0
                    fps_timer = now

            cap.release()
            if not self._stop_event.is_set():
                self._stop_event.wait(1.2)

    def get_latest_jpeg(self) -> Optional[bytes]:
        with self._lock:
            return self.latest_jpeg

    def get_info(self) -> Dict[str, Any]:
        return {
            "camera_id": self.camera_id,
            "stream_url": self.stream_url,
            "active_url": self.active_url,
            "status": self.status,
            "target_fps": self.target_fps,
            "measured_fps": self.measured_fps,
            "resolution": self.resolution,
            "frames_captured": self.frames_captured,
            "last_frame_age_ms": round((time.time() - self.latest_ts) * 1000)
            if self.latest_ts > 0
            else None,
            "last_error": self.last_error,
        }


class RTSPStreamManager:
    def __init__(self):
        self.workers: Dict[str, RTSPCameraWorker] = {}
        self._lock = threading.Lock()

    def connect_stream(
        self, camera_id: str, stream_url: str, target_fps: int = 20
    ) -> Dict[str, Any]:
        with self._lock:
            if camera_id in self.workers:
                self.workers[camera_id].stop()
            worker = RTSPCameraWorker(camera_id, stream_url, target_fps)
            self.workers[camera_id] = worker
        for _ in range(25):
            if worker.status in ("STREAMING", "ERROR"):
                break
            time.sleep(0.1)
        return worker.get_info()

    def disconnect_stream(self, camera_id: str) -> Dict[str, Any]:
        with self._lock:
            worker = self.workers.pop(camera_id, None)
            if worker:
                worker.stop()
                return {"ok": True, "camera_id": camera_id, "disconnected": True}
        return {"ok": True, "camera_id": camera_id, "disconnected": False}

    def update_all_fps(self, target_fps: int):
        with self._lock:
            for w in self.workers.values():
                w.set_target_fps(target_fps)

    def get_frame_jpeg(self, camera_id: str) -> Optional[bytes]:
        with self._lock:
            worker = self.workers.get(camera_id)
        if not worker:
            return None
        return worker.get_latest_jpeg()

    def get_all_status(self) -> Dict[str, Dict[str, Any]]:
        with self._lock:
            return {cid: w.get_info() for cid, w in self.workers.items()}
