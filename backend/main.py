"""
VANGUARD MOT — FastAPI Backend & Architecture Orchestrator
Serves the Multi-Camera Spatial Intelligence Workbench with strict anti-cache headers
for instant frontend updates, batch multi-camera telemetry ingestion, and non-blocking
status endpoints for SQLite, Redis, Vector DB, GCS, BigQuery, Dataflow, and MLflow.
"""
import os
import subprocess
import sys
import uuid
from typing import Dict, Any, List, Optional

from fastapi import FastAPI, Response
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse
from pydantic import BaseModel

from backend.config import (
    GCP_PROJECT_ID,
    GCP_REGION,
    GCP_ACCOUNT,
    ARTIFACT_REGISTRY_REPO,
    ARTIFACT_IMAGE_NAME,
    ENABLE_PUBSUB,
    ENABLE_TRITON,
)
from backend.edge_sqlite import EdgeSQLiteBuffer
from backend.redis_store import RedisTrackStore
from backend.vector_db import InMemoryVectorDB
from backend.gcp_storage import GCPStorageService
from backend.bigquery_sink import BigQueryDatalakeSink
from backend.rtsp_manager import RTSPStreamManager
from backend.pubsub_bus import HybridPubSubBus

ROOT_DIR = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
NO_CACHE_HEADERS = {
    "Cache-Control": "no-store, no-cache, must-revalidate, max-age=0",
    "Pragma": "no-cache",
    "Expires": "0",
}

app = FastAPI(title="VANGUARD Multi-Camera MOT Platform", version="3.0.0")
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)

edge_sqlite = EdgeSQLiteBuffer()
redis_store = RedisTrackStore()
vector_db = InMemoryVectorDB()
gcs_service = GCPStorageService()
bq_sink = BigQueryDatalakeSink()
rtsp_manager = RTSPStreamManager()
pubsub_bus = HybridPubSubBus()

pipeline_runs: Dict[str, Any] = {
    "dataflow_last_run": None,
    "mlflow_last_run": None,
    "artifact_registry_uri": f"{GCP_REGION}-docker.pkg.dev/{GCP_PROJECT_ID}/{ARTIFACT_REGISTRY_REPO}/{ARTIFACT_IMAGE_NAME}:latest",
}


class TrackItem(BaseModel):
    id: int
    className: str
    score: float
    bbox: List[float]
    matchStage: str = "high"
    embedding: Optional[List[float]] = None


class FrameIngestRequest(BaseModel):
    camera_id: str
    plant_zone: str
    algorithm: str
    fps: float
    target_fps: int
    low_rescues: int = 0
    id_switches: int = 0
    tracks: List[TrackItem]
    image_b64: Optional[str] = None
    upload_to_gcs: bool = False


class BatchIngestRequest(BaseModel):
    frames: List[FrameIngestRequest]


class VectorSearchRequest(BaseModel):
    embedding: List[float]
    class_name: Optional[str] = None
    top_k: int = 5


class RTSPConnectRequest(BaseModel):
    camera_id: str
    stream_url: str
    target_fps: int = 20


class RTSPFpsRequest(BaseModel):
    target_fps: int


@app.post("/api/rtsp/connect")
def connect_rtsp_camera(req: RTSPConnectRequest):
    info = rtsp_manager.connect_stream(req.camera_id, req.stream_url, req.target_fps)
    return {"ok": info["status"] != "ERROR", "stream": info}


@app.post("/api/rtsp/disconnect/{camera_id}")
def disconnect_rtsp_camera(camera_id: str):
    return rtsp_manager.disconnect_stream(camera_id)


@app.post("/api/rtsp/fps")
def update_rtsp_fps(req: RTSPFpsRequest):
    rtsp_manager.update_all_fps(req.target_fps)
    return {"ok": True, "target_fps": req.target_fps}


@app.get("/api/rtsp/status")
def get_rtsp_status():
    return {"streams": rtsp_manager.get_all_status()}


@app.get("/api/rtsp/frame/{camera_id}.jpg")
def get_rtsp_frame(camera_id: str):
    jpg = rtsp_manager.get_frame_jpeg(camera_id)
    if not jpg:
        return Response(status_code=204, headers=NO_CACHE_HEADERS)
    return Response(content=jpg, media_type="image/jpeg", headers=NO_CACHE_HEADERS)


def _process_single_frame(req: FrameIngestRequest) -> Dict[str, Any]:
    frame_id = f"{req.camera_id}_{uuid.uuid4().hex[:10]}"
    tracks_dicts = [t.model_dump() for t in req.tracks]

    edge_sqlite.save_frame_and_event(
        frame_id=frame_id,
        camera_id=req.camera_id,
        plant_zone=req.plant_zone,
        fps_setting=req.target_fps,
        event_payload={
            "camera_id": req.camera_id,
            "algorithm": req.algorithm,
            "track_count": len(tracks_dicts),
        },
        image_b64=req.image_b64 if req.upload_to_gcs else None,
    )

    gcs_uri = ""
    upload_info = None
    if req.upload_to_gcs and req.image_b64:
        upload_info = gcs_service.upload_frame_bytes(
            req.camera_id, frame_id, req.image_b64
        )
        if upload_info.get("ok"):
            gcs_uri = upload_info["gcs_uri"]
            edge_sqlite.mark_uploaded(frame_id, gcs_uri)

    # Publish Ingestion Event JSON to `mot-events-in` ordered by camera_id
    pubsub_bus.publish_ingest_event(
        camera_id=req.camera_id,
        frame_id=frame_id,
        gcs_uri=gcs_uri,
        target_fps=req.target_fps,
    )

    redis_res = redis_store.write_camera_state(
        camera_id=req.camera_id,
        algorithm=req.algorithm,
        fps=req.fps,
        tracks=tracks_dicts,
        low_rescues=req.low_rescues,
        id_switches=req.id_switches,
    )

    for t in req.tracks:
        if t.embedding:
            vector_db.upsert(req.camera_id, t.id, t.className, t.embedding)

    if tracks_dicts:
        bq_sink.enqueue_tracks(
            camera_id=req.camera_id,
            plant_zone=req.plant_zone,
            frame_id=frame_id,
            algorithm=req.algorithm,
            tracks=tracks_dicts,
            gcs_image_uri=gcs_uri,
        )

    # Publish Tracking Results JSON to `mot-results-out` ordered by camera_id
    pubsub_bus.publish_tracking_results(
        camera_id=req.camera_id,
        frame_id=frame_id,
        algorithm=req.algorithm,
        track_count=len(tracks_dicts),
    )

    return {
        "ok": True,
        "frame_id": frame_id,
        "camera_id": req.camera_id,
        "gcs_uri": gcs_uri,
        "storage_mode": upload_info.get("mode") if upload_info else None,
        "redis_ok": redis_res.get("ok", False),
        "bq_buffered": len(bq_sink.buffer),
    }


@app.post("/api/ingest/frame")
def ingest_frame(req: FrameIngestRequest):
    return _process_single_frame(req)


@app.post("/api/ingest/batch")
def ingest_batch(req: BatchIngestRequest):
    results = [_process_single_frame(f) for f in req.frames]
    return {
        "ok": True,
        "processed": len(results),
        "bq_buffered": len(bq_sink.buffer),
    }


@app.post("/api/bigquery/flush")
def flush_bigquery():
    return bq_sink.flush_to_bigquery()


class BigQuerySQLRequest(BaseModel):
    sql: str


@app.post("/api/bigquery/query")
def query_bigquery(req: BigQuerySQLRequest):
    return bq_sink.run_sql_query(req.sql)


@app.get("/api/dataflow/manifests")
def get_dataflow_manifests():
    import json as _json
    from backend.gcp_storage import LOCAL_RETRAIN_MIRROR

    classes_summary = []
    total_partitioned_samples = 0
    if os.path.exists(LOCAL_RETRAIN_MIRROR):
        for cls_name in sorted(os.listdir(LOCAL_RETRAIN_MIRROR)):
            cdir = os.path.join(LOCAL_RETRAIN_MIRROR, cls_name)
            if not os.path.isdir(cdir):
                continue
            files = sorted([f for f in os.listdir(cdir) if f.endswith(".jsonl")], reverse=True)
            sample_count = 0
            preview_rows = []
            for fn in files:
                fpath = os.path.join(cdir, fn)
                with open(fpath, "r") as f:
                    lines = [ln.strip() for ln in f if ln.strip()]
                sample_count += len(lines)
                if not preview_rows and lines:
                    for ln in lines[:8]:
                        try:
                            preview_rows.append(_json.loads(ln))
                        except Exception:
                            pass
            total_partitioned_samples += sample_count
            classes_summary.append(
                {
                    "class_key": cls_name,
                    "gcs_prefix": f"gs://{GCP_PROJECT_ID}-retrain-dataset/{cls_name}/",
                    "manifest_files": len(files),
                    "latest_file": files[0] if files else None,
                    "total_samples": sample_count,
                    "preview_rows": preview_rows,
                }
            )

    return {
        "ok": True,
        "total_classes": len(classes_summary),
        "total_partitioned_samples": total_partitioned_samples,
        "last_run": pipeline_runs["dataflow_last_run"],
        "classes": classes_summary,
    }


@app.post("/api/vector/search")
def search_vector_db(req: VectorSearchRequest):
    return {
        "matches": vector_db.search_similar(req.embedding, req.class_name, req.top_k)
    }


@app.post("/api/dataflow/trigger")
def trigger_dataflow_retrain_prep(mode: str = "local_direct"):
    script_path = os.path.join(
        ROOT_DIR, "pipelines", "dataflow", "retrain_prep_pipeline.py"
    )
    cmd = [sys.executable, script_path, "--mode", mode]
    try:
        proc = subprocess.run(cmd, capture_output=True, text=True, timeout=45)
        gcs_service.trigger_background_probe()
        result = {
            "ok": proc.returncode == 0,
            "mode": mode,
            "stdout": proc.stdout[-2000:],
            "stderr": proc.stderr[-800:],
        }
        pipeline_runs["dataflow_last_run"] = result
        return result
    except Exception as e:
        result = {"ok": False, "mode": mode, "error": str(e)}
        pipeline_runs["dataflow_last_run"] = result
        return result


@app.post("/api/mlflow/trigger")
def trigger_mlflow_retrain():
    script_path = os.path.join(ROOT_DIR, "mlops", "retrain_mlflow.py")
    cmd = [sys.executable, script_path]
    try:
        proc = subprocess.run(cmd, capture_output=True, text=True, timeout=30)
        result = {
            "ok": proc.returncode == 0,
            "stdout": proc.stdout[-2000:],
            "stderr": proc.stderr[-800:],
        }
        pipeline_runs["mlflow_last_run"] = result
        return result
    except Exception as e:
        result = {"ok": False, "error": str(e)}
        pipeline_runs["mlflow_last_run"] = result
        return result


@app.get("/api/redis/camera/{camera_id}")
def get_redis_camera_tracks(camera_id: str):
    return {"camera_id": camera_id, "tracks": redis_store.read_camera_tracks(camera_id)}


@app.get("/api/gke/config")
def get_gke_config():
    gke_yaml_path = os.path.join(ROOT_DIR, "k8s", "gke-deployment.yaml")
    redis_yaml_path = os.path.join(ROOT_DIR, "k8s", "redis.yaml")
    with open(gke_yaml_path, "r") as f:
        gke_yaml = f.read()
    with open(redis_yaml_path, "r") as f:
        redis_yaml = f.read()
    return {
        "runtime_mode": "Local Uvicorn Pod Simulation (₹0 Cost Guard Active — Cloud GKE Nodes Not Provisioned)",
        "gcp_gke_console_url": f"https://console.cloud.google.com/kubernetes/list/overview?project={GCP_PROJECT_ID}",
        "gcp_workloads_url": f"https://console.cloud.google.com/kubernetes/workload/overview?project={GCP_PROJECT_ID}",
        "artifact_image": pipeline_runs["artifact_registry_uri"],
        "redis_State": redis_store.get_cluster_overview(),
        "manifests": {
            "k8s/gke-deployment.yaml": gke_yaml,
            "k8s/redis.yaml": redis_yaml,
        },
    }


@app.get("/api/architecture/status")
def architecture_status():
    return {
        "gcp_project": GCP_PROJECT_ID,
        "gcp_region": GCP_REGION,
        "gcp_account": GCP_ACCOUNT,
        "optional_flags": {
            "pubsub_enabled": ENABLE_PUBSUB,
            "tensorrt_triton_enabled": ENABLE_TRITON,
        },
        "cells": {
            "edge_sqlite": {
                **edge_sqlite.get_stats(),
                "rtsp_streams": rtsp_manager.get_all_status(),
            },
            "gcs_storage": gcs_service.get_status(),
            "pubsub": pubsub_bus.get_status(),
            "redis": redis_store.get_cluster_overview(),
            "vector_db": vector_db.get_stats(),
            "bigquery": bq_sink.get_status(),
            "dataflow": {
                "pipeline_file": "pipelines/dataflow/retrain_prep_pipeline.py",
                "console_url": f"https://console.cloud.google.com/dataflow/jobs?project={GCP_PROJECT_ID}",
                "last_run": pipeline_runs["dataflow_last_run"],
            },
            "mlflow": {
                "script_file": "mlops/retrain_mlflow.py",
                "last_run": pipeline_runs["mlflow_last_run"],
            },
            "artifact_registry": {
                "image_uri": pipeline_runs["artifact_registry_uri"],
                "repo": ARTIFACT_REGISTRY_REPO,
                "free_tier": "500 MB free / 2500 Cloud Build mins free",
            },
        },
    }


@app.get("/")
def serve_index():
    return FileResponse(os.path.join(ROOT_DIR, "index.html"), headers=NO_CACHE_HEADERS)


@app.get("/{filename}")
def serve_root_asset(filename: str):
    if filename in ("styles.css", "trackers.js", "app.js"):
        return FileResponse(
            os.path.join(ROOT_DIR, filename), headers=NO_CACHE_HEADERS
        )
    return FileResponse(os.path.join(ROOT_DIR, "index.html"), headers=NO_CACHE_HEADERS)
