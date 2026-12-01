"""
GCP INGESTION & OUTPUTS -> PUB/SUB SERVICE (Hybrid GCP Pub/Sub + Local Redis Pub/Sub):
Implements the two Pub/Sub stages in the architecture diagram:
  1. Ingestion Topic (`mot-events-in`): Publishes frame arrival Event JSON keyed by `camera_id`.
  2. Results Topic (`mot-results-out`): Publishes tracked object results keyed by `camera_id`.

Uses Redis Pub/Sub locally at sub-millisecond latency (₹0) and supports Google Cloud Pub/Sub
(10 GB/month Always Free tier) with `ordering_key=camera_id` so frames from the same camera
are delivered strictly in frame order while different cameras process in parallel.
"""
import json
import threading
import time
from collections import deque
from typing import Dict, Any, Optional
import redis

from backend.config import GCP_PROJECT_ID, REDIS_HOST, REDIS_PORT, REDIS_DB, ENABLE_PUBSUB

TOPIC_INGEST_IN = "mot-events-in"
TOPIC_RESULTS_OUT = "mot-results-out"


class HybridPubSubBus:
    def __init__(self):
        self.redis_pub = redis.Redis(
            host=REDIS_HOST, port=REDIS_PORT, db=REDIS_DB, decode_responses=True
        )
        self.gcp_publisher = None
        self.gcp_enabled = ENABLE_PUBSUB
        self.published_in_count = 0
        self.published_out_count = 0
        self.consumed_in_count = 0
        self.recent_messages = deque(maxlen=12)

        if self.gcp_enabled:
            try:
                from google.cloud import pubsub_v1

                publisher_options = pubsub_v1.types.PublisherOptions(
                    enable_message_ordering=True
                )
                self.gcp_publisher = pubsub_v1.PublisherClient(
                    publisher_options=publisher_options
                )
            except Exception:
                self.gcp_publisher = None

        # Start local subscriber listener thread on `mot-events-in` & `mot-results-out`
        self._start_local_subscriber()

    def _start_local_subscriber(self):
        def _listen():
            while True:
                try:
                    sub_client = redis.Redis(
                        host=REDIS_HOST, port=REDIS_PORT, db=REDIS_DB, decode_responses=True
                    )
                    pubsub = sub_client.pubsub(ignore_subscribe_messages=True)
                    pubsub.subscribe(TOPIC_INGEST_IN, TOPIC_RESULTS_OUT)
                    for msg in pubsub.listen():
                        if msg and msg.get("type") == "message":
                            ch = msg.get("channel")
                            if ch == TOPIC_INGEST_IN:
                                self.consumed_in_count += 1
                            try:
                                payload = json.loads(msg["data"])
                            except Exception:
                                payload = {"raw": str(msg["data"])}
                            self.recent_messages.appendleft(
                                {
                                    "topic": ch,
                                    "ordering_key": payload.get("camera_id", "unknown"),
                                    "frame_id": payload.get("frame_id"),
                                    "ts": round(time.time(), 3),
                                }
                            )
                except Exception:
                    time.sleep(2.0)

        threading.Thread(target=_listen, daemon=True).start()

    def publish_ingest_event(
        self, camera_id: str, frame_id: str, gcs_uri: str, target_fps: int
    ):
        event = {
            "event_type": "FRAME_INGESTED",
            "camera_id": camera_id,
            "ordering_key": camera_id,
            "frame_id": frame_id,
            "gcs_uri": gcs_uri,
            "target_fps": target_fps,
            "ts": time.time(),
        }
        data_str = json.dumps(event)
        try:
            self.redis_pub.publish(TOPIC_INGEST_IN, data_str)
            self.published_in_count += 1
        except Exception:
            pass

        if self.gcp_publisher:
            try:
                topic_path = self.gcp_publisher.topic_path(GCP_PROJECT_ID, TOPIC_INGEST_IN)
                self.gcp_publisher.publish(
                    topic_path, data_str.encode("utf-8"), ordering_key=camera_id
                )
            except Exception:
                pass

    def publish_tracking_results(
        self, camera_id: str, frame_id: str, algorithm: str, track_count: int
    ):
        result_msg = {
            "event_type": "TRACKING_RESULT",
            "camera_id": camera_id,
            "ordering_key": camera_id,
            "frame_id": frame_id,
            "algorithm": algorithm,
            "track_count": track_count,
            "ts": time.time(),
        }
        data_str = json.dumps(result_msg)
        try:
            self.redis_pub.publish(TOPIC_RESULTS_OUT, data_str)
            self.published_out_count += 1
        except Exception:
            pass

        if self.gcp_publisher:
            try:
                topic_path = self.gcp_publisher.topic_path(GCP_PROJECT_ID, TOPIC_RESULTS_OUT)
                self.gcp_publisher.publish(
                    topic_path, data_str.encode("utf-8"), ordering_key=camera_id
                )
            except Exception:
                pass

    def get_status(self) -> Dict[str, Any]:
        return {
            "active": True,
            "broker": "GCP Pub/Sub + Redis Pub/Sub"
            if self.gcp_publisher
            else "Local Redis Pub/Sub Broker (GCP Pub/Sub Ready — 10GB Free Tier)",
            "ordering_strategy": "ordering_key = camera_id (strict per-camera FIFO, parallel across cameras)",
            "topics": {
                "ingestion_topic": TOPIC_INGEST_IN,
                "results_topic": TOPIC_RESULTS_OUT,
            },
            "published_ingest_events": self.published_in_count,
            "consumed_ingest_events": self.consumed_in_count,
            "published_result_events": self.published_out_count,
            "recent_bus_traffic": list(self.recent_messages)[:6],
        }
