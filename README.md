# VANGUARD // Multi-Camera Spatial Intelligence & MOT Pipeline

End-to-end **Multi-Object Tracking (MOT)** and **GCP MLOps** platform supporting **ByteTrack**, **DeepSORT**, and **SORT** across 4 concurrent optical/RTSP/Webcam/MP4 camera streams.

## Architecture Overview

1. **Plant Edge (`backend/rtsp_manager.py`, `backend/edge_sqlite.py`):**
   - Multi-threaded OpenCV + FFmpeg RTSP ingestion (`CAMERA IP AT PLANT -> Separate Frames & Decide FPS`).
   - Store-and-forward local SQLite (`edge_data/plant_buffer.db`) + JPEG disk buffer.
2. **GCP Ingestion (`backend/gcp_storage.py`, `backend/pubsub_bus.py`):**
   - Raw frame bytes stored in **GCS** (`gs://track-app-516315-plant-frames`).
   - Lightweight Event JSON published to **Pub/Sub** (`mot-events-in`) with `ordering_key = camera_id` for strict per-camera FIFO ordering.
3. **GKE Core Processing (`backend/main.py`, `backend/redis_store.py`, `backend/vector_db.py`, `k8s/`):**
   - Stateless object detection (`COCO-SSD` / YOLO Triton ready) + 24-D spatial RGB embeddings.
   - Per-camera **ByteTrack / DeepSORT / SORT** tracking (`trackers.js`) with **Redis** (`READ/WRITE`) for stateless horizontal scaling and **Vector DB** for cosine-similarity Re-ID.
4. **Outputs & Datalake (`backend/bigquery_sink.py`):**
   - Real-time results published to **Pub/Sub** (`mot-results-out`).
   - Free batch-load ingestion into **BigQuery** (`track-app-516315.mot_datalake.tracking_events`).
5. **Retraining & Observability (`pipelines/dataflow/retrain_prep_pipeline.py`, `mlops/retrain_mlflow.py`, `Dockerfile`, `cloudbuild.yaml`):**
   - **Apache Beam / Dataflow** mines BigQuery for low-confidence occluded hard examples and partitions them into class-wise **GCS** buckets (`gs://track-app-516315-retrain-dataset/<class>/`).
   - **MLflow** evaluates class balance & `mAP@50`, and **Cloud Build** pushes slim Docker images to **Google Artifact Registry** for zero-downtime **GKE** rolling updates.

## Quick Start (Local)

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
redis-server --port 6379 --daemonize yes
uvicorn backend.main:app --host 0.0.0.0 --port 8080
```
Open **http://localhost:8080**.
