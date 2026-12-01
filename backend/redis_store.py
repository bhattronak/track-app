"""
GKE -> REDIS (READ/WRITE):
Stores real-time active track state, per-camera telemetry, and live cross-camera
registry in Redis so any stateless GKE tracking replica or Admin UI screen can
read/write low-latency state concurrently.
"""
import json
import time
from typing import Dict, Any, List
import redis
from backend.config import REDIS_HOST, REDIS_PORT, REDIS_DB


class RedisTrackStore:
    def __init__(self):
        self.client = redis.Redis(
            host=REDIS_HOST,
            port=REDIS_PORT,
            db=REDIS_DB,
            decode_responses=True,
            socket_connect_timeout=1.5,
        )
        self.connected = False
        self.last_error = None
        self._check_connection()

    def _check_connection(self) -> bool:
        try:
            self.client.ping()
            self.connected = True
            self.last_error = None
            return True
        except Exception as e:
            self.connected = False
            self.last_error = str(e)
            return False

    def write_camera_state(
        self,
        camera_id: str,
        algorithm: str,
        fps: float,
        tracks: List[Dict[str, Any]],
        low_rescues: int,
        id_switches: int,
    ) -> Dict[str, Any]:
        if not self.connected and not self._check_connection():
            return {"ok": False, "error": self.last_error}

        now = time.time()
        key_tracks = f"mot:camera:{camera_id}:tracks"
        key_meta = f"mot:camera:{camera_id}:meta"

        pipe = self.client.pipeline()
        pipe.set(key_tracks, json.dumps(tracks), ex=120)
        pipe.hset(
            key_meta,
            mapping={
                "camera_id": camera_id,
                "algorithm": algorithm,
                "fps": f"{fps:.1f}",
                "active_tracks": str(len(tracks)),
                "low_rescues": str(low_rescues),
                "id_switches": str(id_switches),
                "updated_at": f"{now:.3f}",
            },
        )
        pipe.expire(key_meta, 120)
        pipe.sadd("mot:cameras:active", camera_id)
        pipe.incr("mot:stats:redis_writes")
        pipe.execute()
        return {"ok": True, "key": key_tracks}

    def read_camera_tracks(self, camera_id: str) -> List[Dict[str, Any]]:
        if not self.connected and not self._check_connection():
            return []
        raw = self.client.get(f"mot:camera:{camera_id}:tracks")
        self.client.incr("mot:stats:redis_reads")
        return json.loads(raw) if raw else []

    def get_cluster_overview(self) -> Dict[str, Any]:
        if not self._check_connection():
            return {
                "connected": False,
                "host": f"{REDIS_HOST}:{REDIS_PORT}",
                "error": self.last_error,
                "cameras": {},
                "total_writes": 0,
                "total_reads": 0,
            }

        cam_ids = sorted(list(self.client.smembers("mot:cameras:active")))
        cameras = {}
        for cid in cam_ids:
            meta = self.client.hgetall(f"mot:camera:{cid}:meta")
            if meta:
                cameras[cid] = meta

        writes = int(self.client.get("mot:stats:redis_writes") or 0)
        reads = int(self.client.get("mot:stats:redis_reads") or 0)
        keys_count = len(self.client.keys("mot:*"))

        return {
            "connected": True,
            "host": f"{REDIS_HOST}:{REDIS_PORT}",
            "keys_count": keys_count,
            "total_writes": writes,
            "total_reads": reads,
            "cameras": cameras,
        }
