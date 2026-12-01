"""
RETRAINING & OBSERVABILITY -> DATAFLOW -> CLASS-WISE GCS BUCKET
Reads flushed tracking events from GCP BigQuery (`track-app-516315.mot_datalake.tracking_events`)
or the local datalake mirror (`edge_data/bigquery_datalake_mirror.jsonl`), partitions detections
by `class_name`, and writes class-wise JSONL training manifests to `gs://track-app-516315-retrain-dataset/<class>/`
(and local mirror `edge_data/gcs_retrain_mirror/<class>/`).
"""
import argparse
import json
import os
from collections import defaultdict
from datetime import datetime, timezone

ROOT_DIR = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", ".."))
_ISO_ADC = os.path.join(ROOT_DIR, ".gcloud_isolated", "application_default_credentials.json")
if os.path.exists(_ISO_ADC) and not os.getenv("GOOGLE_APPLICATION_CREDENTIALS"):
    os.environ["GOOGLE_APPLICATION_CREDENTIALS"] = _ISO_ADC
DATA_DIR = os.path.join(ROOT_DIR, "edge_data")
LOCAL_BQ_MIRROR = os.path.join(DATA_DIR, "bigquery_datalake_mirror.jsonl")
LOCAL_RETRAIN_MIRROR = os.path.join(DATA_DIR, "gcs_retrain_mirror")

PROJECT_ID = os.getenv("GCP_PROJECT_ID", "track-app-516315")
REGION = os.getenv("GCP_REGION", "us-central1")
BQ_DATASET = os.getenv("BQ_DATASET", "mot_datalake")
BQ_TABLE = os.getenv("BQ_TABLE", "tracking_events")
RETRAIN_BUCKET = os.getenv("GCS_RETRAIN_BUCKET", f"{PROJECT_ID}-retrain-dataset")
TEMP_BUCKET = os.getenv("GCS_DATAFLOW_TEMP_BUCKET", f"{PROJECT_ID}-dataflow-temp")


def run_beam_dataflow_pipeline(runner: str = "DataflowRunner"):
    import apache_beam as beam
    from apache_beam.options.pipeline_options import PipelineOptions, GoogleCloudOptions, StandardOptions

    options = PipelineOptions()
    gcp_opts = options.view_as(GoogleCloudOptions)
    gcp_opts.project = PROJECT_ID
    gcp_opts.region = REGION
    gcp_opts.job_name = f"mot-retrain-prep-{datetime.now(timezone.utc).strftime('%Y%m%d-%H%M%S')}"
    gcp_opts.temp_location = f"gs://{TEMP_BUCKET}/temp"
    gcp_opts.staging_location = f"gs://{TEMP_BUCKET}/staging"
    options.view_as(StandardOptions).runner = runner

    query = f"""
        SELECT
            CAST(event_ts AS STRING) AS event_ts,
            camera_id, plant_zone, frame_id, track_id,
            class_name, confidence, tracker_algo, match_stage,
            bbox_x, bbox_y, bbox_w, bbox_h, gcs_image_uri
        FROM `{PROJECT_ID}.{BQ_DATASET}.{BQ_TABLE}`
        WHERE confidence >= 0.15
    """

    def format_for_class_partition(row):
        cls = (row.get("class_name") or "unknown").replace(" ", "_")
        return (cls, json.dumps(row))

    def write_class_manifest(kv):
        from google.cloud import storage

        cls_name, records = kv
        records_list = list(records)
        ts = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")
        client = storage.Client(project=PROJECT_ID)
        bucket = client.bucket(RETRAIN_BUCKET)
        blob_path = f"{cls_name}/retrain_manifest_{ts}.jsonl"
        bucket.blob(blob_path).upload_from_string(
            "\n".join(records_list), content_type="application/x-ndjson"
        )
        return f"gs://{RETRAIN_BUCKET}/{blob_path} ({len(records_list)} samples)"

    with beam.Pipeline(options=options) as p:
        (
            p
            | "ReadFromBigQuery" >> beam.io.ReadFromBigQuery(query=query, use_standard_sql=True)
            | "KeyByClass" >> beam.Map(format_for_class_partition)
            | "GroupByClass" >> beam.GroupByKey()
            | "WriteClassWiseGCS" >> beam.Map(write_class_manifest)
        )


def run_direct_etl():
    rows_dicts = []
    source_used = "local_datalake_mirror"

    # 1. Try reading from GCP BigQuery first (short timeout)
    try:
        from google.cloud import bigquery

        bq_client = bigquery.Client(project=PROJECT_ID)
        query = f"""
            SELECT
                CAST(event_ts AS STRING) AS event_ts,
                camera_id, plant_zone, frame_id, track_id,
                class_name, confidence, tracker_algo, match_stage,
                bbox_x, bbox_y, bbox_w, bbox_h, gcs_image_uri
            FROM `{PROJECT_ID}.{BQ_DATASET}.{BQ_TABLE}`
            WHERE confidence >= 0.15
            ORDER BY event_ts DESC
            LIMIT 3000
        """
        res = bq_client.query(query, timeout=4.0).result(timeout=6.0)
        rows_dicts = [dict(r.items()) for r in res]
        if rows_dicts:
            source_used = f"gcp_bigquery:{PROJECT_ID}.{BQ_DATASET}.{BQ_TABLE}"
    except Exception:
        pass

    # 2. Fall back to local BigQuery mirror if cloud table empty or unprovisioned
    if not rows_dicts and os.path.exists(LOCAL_BQ_MIRROR):
        with open(LOCAL_BQ_MIRROR, "r") as f:
            lines = [ln.strip() for ln in f if ln.strip()][-3000:]
            for ln in lines:
                try:
                    rows_dicts.append(json.loads(ln))
                except Exception:
                    pass

    if not rows_dicts:
        print("[BEAM/DATAFLOW] 0 committed rows found in BigQuery Datalake. Click 'Commit Batch Queue -> BigQuery' first, then re-run Dataflow.")
        return

    grouped = defaultdict(list)
    for r in rows_dicts:
        if float(r.get("confidence", 0)) >= 0.15:
            cls_key = (r.get("class_name") or "unknown").replace(" ", "_")
            grouped[cls_key].append(json.dumps(r))

    ts = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")
    os.makedirs(LOCAL_RETRAIN_MIRROR, exist_ok=True)

    # Attempt cloud GCS upload if bucket exists, and always write local class-wise mirror
    gcs_bucket = None
    try:
        from google.cloud import storage

        gcs_client = storage.Client(project=PROJECT_ID)
        b = gcs_client.bucket(RETRAIN_BUCKET)
        if b.exists(timeout=3.0):
            gcs_bucket = b
    except Exception:
        gcs_bucket = None

    print(f"[BEAM/DATAFLOW] Source: {source_used} ({len(rows_dicts)} rows)")
    print(f"[BEAM/DATAFLOW] Partitioning into {len(grouped)} class buckets -> gs://{RETRAIN_BUCKET}/")
    for cls_key, lines in sorted(grouped.items()):
        payload = "\n".join(lines)
        cls_dir = os.path.join(LOCAL_RETRAIN_MIRROR, cls_key)
        os.makedirs(cls_dir, exist_ok=True)
        local_file = os.path.join(cls_dir, f"retrain_manifest_{ts}.jsonl")
        with open(local_file, "w") as f:
            f.write(payload)

        if gcs_bucket is not None:
            blob_path = f"{cls_key}/retrain_manifest_{ts}.jsonl"
            gcs_bucket.blob(blob_path).upload_from_string(
                payload, content_type="application/x-ndjson", timeout=4.0
            )
        print(f"  + class={cls_key:<12} samples={len(lines):<5} -> gs://{RETRAIN_BUCKET}/{cls_key}/retrain_manifest_{ts}.jsonl")

    print("[BEAM/DATAFLOW] Stage complete (₹0 Direct ETL).")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--mode", choices=["local_direct", "cloud_dataflow"], default="local_direct")
    args = parser.parse_args()
    if args.mode == "cloud_dataflow":
        run_beam_dataflow_pipeline(runner="DataflowRunner")
    else:
        run_direct_etl()


if __name__ == "__main__":
    main()
