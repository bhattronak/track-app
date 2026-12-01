#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT_DIR="$(cd "${SCRIPT_DIR}/.." && pwd)"

# Strictly isolate gcloud & ADC inside workspace so ~/.config/gcloud & Antigravity settings are untouched
export CLOUDSDK_CONFIG="${ROOT_DIR}/.gcloud_isolated"
export GOOGLE_APPLICATION_CREDENTIALS="${CLOUDSDK_CONFIG}/application_default_credentials.json"

PROJECT_ID="track-app-516315"
REGION="us-central1"
ACCOUNT="bhattronak14@gmail.com"

echo "=== 1. Setting isolated GCP project to ${PROJECT_ID} (Account: ${ACCOUNT}) ==="
gcloud config set account "${ACCOUNT}"
gcloud config set project "${PROJECT_ID}"
gcloud auth application-default set-quota-project "${PROJECT_ID}" || true

echo "=== 2. Enabling required APIs (GCS, BigQuery, Dataflow, Artifact Registry, Cloud Build) ==="
gcloud services enable \
  storage.googleapis.com \
  bigquery.googleapis.com \
  dataflow.googleapis.com \
  artifactregistry.googleapis.com \
  cloudbuild.googleapis.com

echo "=== 3. Creating Always-Free GCS Buckets in ${REGION} (5 GB Standard Free Tier) ==="
for BUCKET in "${PROJECT_ID}-plant-frames" "${PROJECT_ID}-retrain-dataset" "${PROJECT_ID}-dataflow-temp"; do
  if ! gcloud storage buckets describe "gs://${BUCKET}" >/dev/null 2>&1; then
    gcloud storage buckets create "gs://${BUCKET}" \
      --location="${REGION}" \
      --default-storage-class=STANDARD \
      --uniform-bucket-level-access
  else
    echo "Bucket gs://${BUCKET} already exists."
  fi
done

echo "=== 4. Creating BigQuery Datalake Dataset & Table (10 GB Free Storage / 1 TB Free Queries) ==="
bq --project_id="${PROJECT_ID}" mk --location=US --dataset "${PROJECT_ID}:mot_datalake" 2>/dev/null || echo "Dataset mot_datalake already exists."
bq --project_id="${PROJECT_ID}" mk --table \
  "${PROJECT_ID}:mot_datalake.tracking_events" \
  event_ts:TIMESTAMP,camera_id:STRING,plant_zone:STRING,frame_id:STRING,track_id:INTEGER,class_name:STRING,confidence:FLOAT,tracker_algo:STRING,match_stage:STRING,bbox_x:FLOAT,bbox_y:FLOAT,bbox_w:FLOAT,bbox_h:FLOAT,gcs_image_uri:STRING \
  2>/dev/null || echo "Table mot_datalake.tracking_events already exists."

echo "=== 5. Creating Artifact Registry Docker Repo (500 MB Free Tier) ==="
gcloud artifacts repositories create mot-platform \
  --repository-format=docker \
  --location="${REGION}" \
  --description="MOT Plant Vision Platform Docker Images" 2>/dev/null || echo "Artifact Registry repo mot-platform already exists."

echo "=== 6. Syncing Captured Local Mirror Images & Retrain Manifests to GCP Buckets ==="
if [ -d "${ROOT_DIR}/edge_data/gcs_raw_mirror" ] && [ "$(ls -A "${ROOT_DIR}/edge_data/gcs_raw_mirror" 2>/dev/null)" ]; then
  gcloud storage cp -r "${ROOT_DIR}/edge_data/gcs_raw_mirror/"* "gs://${PROJECT_ID}-plant-frames/"
fi
if [ -d "${ROOT_DIR}/edge_data/gcs_retrain_mirror" ] && [ "$(ls -A "${ROOT_DIR}/edge_data/gcs_retrain_mirror" 2>/dev/null)" ]; then
  gcloud storage cp -r "${ROOT_DIR}/edge_data/gcs_retrain_mirror/"* "gs://${PROJECT_ID}-retrain-dataset/"
fi

echo "=== DONE! Isolated GCP setup complete for ${PROJECT_ID}. ==="
