"""
PLANT LEVEL CONFIG: Disk Storage + SQLite Local Frame/Event Buffer.
Mirrors the edge node at a manufacturing plant: captures frames at target FPS,
writes image bytes to local disk + event JSON to SQLite so zero frames are lost
even if Cloud VPN connectivity fluctuates, then marks rows synced once uploaded to GCS.
"""
import os
import json
import sqlite3
import base64
import time
from typing import Dict, Any, List, Optional
from backend.config import DATA_DIR, LOCAL_FRAMES_DIR, SQLITE_DB_PATH


class EdgeSQLiteBuffer:
    def __init__(self):
        os.makedirs(DATA_DIR, exist_ok=True)
        os.makedirs(LOCAL_FRAMES_DIR, exist_ok=True)
        self.db_path = SQLITE_DB_PATH
        self._init_db()

    def _conn(self):
        conn = sqlite3.connect(self.db_path, check_same_thread=False)
        conn.row_factory = sqlite3.Row
        return conn

    def _init_db(self):
        with self._conn() as conn:
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS edge_frames (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    frame_id TEXT UNIQUE NOT NULL,
                    camera_id TEXT NOT NULL,
                    plant_zone TEXT NOT NULL,
                    captured_at REAL NOT NULL,
                    fps_setting INTEGER NOT NULL,
                    local_path TEXT,
                    gcs_uri TEXT,
                    event_json TEXT NOT NULL,
                    sync_status TEXT NOT NULL DEFAULT 'LOCAL_BUFFERED'
                )
                """
            )
            conn.execute(
                "CREATE INDEX IF NOT EXISTS idx_edge_cam_time ON edge_frames(camera_id, captured_at DESC)"
            )

    def save_frame_and_event(
        self,
        frame_id: str,
        camera_id: str,
        plant_zone: str,
        fps_setting: int,
        event_payload: Dict[str, Any],
        image_b64: Optional[str] = None,
    ) -> Dict[str, Any]:
        local_path = None
        if image_b64:
            # Strip data URL prefix if present
            if "," in image_b64:
                image_b64 = image_b64.split(",", 1)[1]
            cam_dir = os.path.join(LOCAL_FRAMES_DIR, camera_id)
            os.makedirs(cam_dir, exist_ok=True)
            local_path = os.path.join(cam_dir, f"{frame_id}.jpg")
            try:
                with open(local_path, "wb") as f:
                    f.write(base64.b64decode(image_b64))
            except Exception:
                local_path = None

        now = time.time()
        with self._conn() as conn:
            conn.execute(
                """
                INSERT OR REPLACE INTO edge_frames
                (frame_id, camera_id, plant_zone, captured_at, fps_setting, local_path, event_json, sync_status)
                VALUES (?, ?, ?, ?, ?, ?, ?, 'LOCAL_BUFFERED')
                """,
                (
                    frame_id,
                    camera_id,
                    plant_zone,
                    now,
                    fps_setting,
                    local_path,
                    json.dumps(event_payload),
                ),
            )
        return {"frame_id": frame_id, "local_path": local_path, "captured_at": now}

    def mark_uploaded(self, frame_id: str, gcs_uri: str):
        with self._conn() as conn:
            conn.execute(
                "UPDATE edge_frames SET gcs_uri = ?, sync_status = 'UPLOADED_TO_GCS' WHERE frame_id = ?",
                (gcs_uri, frame_id),
            )

    def get_stats(self) -> Dict[str, Any]:
        with self._conn() as conn:
            total = conn.execute("SELECT COUNT(*) FROM edge_frames").fetchone()[0]
            uploaded = conn.execute(
                "SELECT COUNT(*) FROM edge_frames WHERE sync_status = 'UPLOADED_TO_GCS'"
            ).fetchone()[0]
            local_only = total - uploaded
            per_cam = conn.execute(
                "SELECT camera_id, COUNT(*) as cnt FROM edge_frames GROUP BY camera_id"
            ).fetchall()
            recent = conn.execute(
                "SELECT frame_id, camera_id, plant_zone, fps_setting, sync_status, gcs_uri, captured_at "
                "FROM edge_frames ORDER BY id DESC LIMIT 6"
            ).fetchall()

        return {
            "db_path": self.db_path,
            "total_buffered_events": total,
            "uploaded_to_gcs": uploaded,
            "pending_sync": local_only,
            "per_camera": {r["camera_id"]: r["cnt"] for r in per_cam},
            "recent_frames": [dict(r) for r in recent],
        }
