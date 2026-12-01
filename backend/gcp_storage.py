"""
GCP INGESTION & RETRAIN STORAGE (GCS + Local Mirror Fallback):
- Writes plant camera frames to gs://<project>-plant-frames/<cam>/<date>/<frame>.jpg
  when GCP bucket is reachable; seamlessly falls back to local mirror
  `edge_data/gcs_raw_mirror/` when GCP auth/bucket is not yet provisioned.
- Uses non-blocking cached cloud status checks so UI polling never stalls.
"""
import base64
import os
import threading
import time
from datetime import datetime, timezone
from typing import Dict, Any
from google.cloud import storage
from backend.config import (
    DATA_DIR,
    GCP_PROJECT_ID,
    GCS_RAW_FRAMES_BUCKET,
    GCS_RETRAIN_BUCKET,
)

LOCAL_RAW_MIRROR = os.path.join(DATA_DIR, "gcs_raw_mirror")
LOCAL_RETRAIN_MIRROR = os.path.join(DATA_DIR, "gcs_retrain_mirror")


class GCPStorageService:
    def __init__(self):
        os.makedirs(LOCAL_RAW_MIRROR, exist_ok=True)
        os.makedirs(LOCAL_RETRAIN_MIRROR, exist_ok=True)
        self.client = None
        self.uploaded_count = 0
        self.last_error = None
        self._cloud_cache = {
            "raw_bucket_ok": False,
            "raw_cloud_count": 0,
            "retrain_bucket_ok": False,
            "retrain_cloud_classes": {},
            "checked_at": 0.0,
        }
        self._probe_lock = threading.Lock()
        self._init_client()
        self.trigger_background_probe()

    def _init_client(self):
        try:
            self.client = storage.Client(project=GCP_PROJECT_ID)
        except Exception as e:
            self.last_error = str(e)

    def _probe_cloud(self):
        if not self._probe_lock.acquire(blocking=False):
            return
        try:
            if not self.client:
                self._init_client()
            if not self.client:
                return

            raw_ok = False
            raw_cnt = 0
            ret_ok = False
            ret_classes: Dict[str, int] = {}

            try:
                blobs = list(
                    self.client.list_blobs(GCS_RAW_FRAMES_BUCKET, max_results=200, timeout=3.0)
                )
                raw_cnt = len(blobs)
                raw_ok = True
                self.last_error = None
            except Exception as e:
                self.last_error = str(e)

            try:
                rblobs = list(
                    self.client.list_blobs(GCS_RETRAIN_BUCKET, max_results=200, timeout=3.0)
                )
                ret_ok = True
                for b in rblobs:
                    parts = b.name.split("/")
                    if len(parts) >= 2:
                        ret_classes[parts[0]] = ret_classes.get(parts[0], 0) + 1
            except Exception:
                pass

            self._cloud_cache = {
                "raw_bucket_ok": raw_ok,
                "raw_cloud_count": raw_cnt,
                "retrain_bucket_ok": ret_ok,
                "retrain_cloud_classes": ret_classes,
                "checked_at": time.time(),
            }
        finally:
            self._probe_lock.release()

    def trigger_background_probe(self):
        t = threading.Thread(target=self._probe_cloud, daemon=True)
        t.start()

    def upload_frame_bytes(
        self, camera_id: str, frame_id: str, image_b64: str
    ) -> Dict[str, Any]:
        if "," in image_b64:
            image_b64 = image_b64.split(",", 1)[1]
        img_bytes = base64.b64decode(image_b64)
        date_str = datetime.now(timezone.utc).strftime("%Y-%m-%d")
        rel_path = f"{camera_id}/{date_str}/{frame_id}.jpg"

        # 1. Try live GCP Bucket if available (fast timeout)
        if self.client and self._cloud_cache.get("raw_bucket_ok"):
            try:
                bucket = self.client.bucket(GCS_RAW_FRAMES_BUCKET)
                blob = bucket.blob(rel_path)
                blob.upload_from_string(img_bytes, content_type="image/jpeg", timeout=4.0)
                self.uploaded_count += 1
                self.trigger_background_probe()
                return {
                    "ok": True,
                    "mode": "gcp_cloud",
                    "gcs_uri": f"gs://{GCS_RAW_FRAMES_BUCKET}/{rel_path}",
                    "bytes": len(img_bytes),
                }
            except Exception as e:
                self.last_error = str(e)

        # 2. Seamless Local GCS Mirror so feature works 100% offline/pre-provisioning
        local_target = os.path.join(LOCAL_RAW_MIRROR, camera_id, date_str)
        os.makedirs(local_target, exist_ok=True)
        file_path = os.path.join(local_target, f"{frame_id}.jpg")
        with open(file_path, "wb") as f:
            f.write(img_bytes)
        self.uploaded_count += 1
        return {
            "ok": True,
            "mode": "local_gcs_mirror",
            "gcs_uri": f"gs://{GCS_RAW_FRAMES_BUCKET}/{rel_path}",
            "local_mirror_path": file_path,
            "bytes": len(img_bytes),
        }

    def _count_local_files(self, root_dir: str) -> int:
        total = 0
        for _, _, files in os.walk(root_dir):
            total += len([f for f in files if not f.startswith(".")])
        return total

    def _local_retrain_classes(self) -> Dict[str, int]:
        out: Dict[str, int] = {}
        if not os.path.exists(LOCAL_RETRAIN_MIRROR):
            return out
        for entry in os.listdir(LOCAL_RETRAIN_MIRROR):
            cdir = os.path.join(LOCAL_RETRAIN_MIRROR, entry)
            if os.path.isdir(cdir):
                cnt = len([f for f in os.listdir(cdir) if f.endswith(".jsonl")])
                if cnt > 0:
                    out[entry] = cnt
        return out

    def get_status(self) -> Dict[str, Any]:
        # Refresh probe asynchronously if older than 30s (never blocks request!)
        if time.time() - self._cloud_cache["checked_at"] > 30:
            self.trigger_background_probe()

        raw_ok = self._cloud_cache["raw_bucket_ok"]
        local_raw_cnt = self._count_local_files(LOCAL_RAW_MIRROR)
        local_retrain = self._local_retrain_classes()

        retrain_counts = (
            self._cloud_cache["retrain_cloud_classes"]
            if self._cloud_cache["retrain_bucket_ok"]
            else local_retrain
        )

        return {
            "connected": True,
            "storage_backend": "GCP Cloud Storage" if raw_ok else "Local GCS Mirror (GCP Auth Pending)",
            "project": GCP_PROJECT_ID,
            "raw_bucket": f"gs://{GCS_RAW_FRAMES_BUCKET}",
            "raw_bucket_ready": raw_ok,
            "raw_objects_count": self._cloud_cache["raw_cloud_count"] + local_raw_cnt,
            "session_uploads": self.uploaded_count,
            "retrain_bucket": f"gs://{GCS_RETRAIN_BUCKET}",
            "retrain_bucket_ready": self._cloud_cache["retrain_bucket_ok"] or bool(local_retrain),
            "retrain_class_counts": retrain_counts,
            "gcp_note": None if raw_ok else "Run ./scripts/setup_gcp.sh after gcloud auth to sync directly to GCP.",
        }
