import os

ROOT_WORKSPACE_DIR = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
ISOLATED_GCLOUD_DIR = os.path.join(ROOT_WORKSPACE_DIR, ".gcloud_isolated")
ISOLATED_ADC_FILE = os.path.join(ISOLATED_GCLOUD_DIR, "application_default_credentials.json")

# Strictly use workspace-isolated GCP credentials when present so global ~/.config/gcloud is untouched
if os.path.exists(ISOLATED_ADC_FILE) and not os.getenv("GOOGLE_APPLICATION_CREDENTIALS"):
    os.environ["GOOGLE_APPLICATION_CREDENTIALS"] = ISOLATED_ADC_FILE

# GCP Project & Account Configuration
GCP_PROJECT_ID = os.getenv("GCP_PROJECT_ID", "track-app-516315")
GCP_REGION = os.getenv("GCP_REGION", "us-central1")
GCP_ACCOUNT = os.getenv("GCP_ACCOUNT", "bhattronak14@gmail.com")

# GCS Buckets (Ingestion + Class-wise Retrain)
GCS_RAW_FRAMES_BUCKET = os.getenv("GCS_RAW_FRAMES_BUCKET", f"{GCP_PROJECT_ID}-plant-frames")
GCS_RETRAIN_BUCKET = os.getenv("GCS_RETRAIN_BUCKET", f"{GCP_PROJECT_ID}-retrain-dataset")
GCS_DATAFLOW_TEMP_BUCKET = os.getenv("GCS_DATAFLOW_TEMP_BUCKET", f"{GCP_PROJECT_ID}-dataflow-temp")

# BigQuery Datalake
BQ_DATASET = os.getenv("BQ_DATASET", "mot_datalake")
BQ_TABLE = os.getenv("BQ_TABLE", "tracking_events")

# Artifact Registry
ARTIFACT_REGISTRY_REPO = os.getenv("ARTIFACT_REGISTRY_REPO", "mot-platform")
ARTIFACT_IMAGE_NAME = os.getenv("ARTIFACT_IMAGE_NAME", "mot-tracker-service")

# Redis (MUST)
REDIS_HOST = os.getenv("REDIS_HOST", "127.0.0.1")
REDIS_PORT = int(os.getenv("REDIS_PORT", "6379"))
REDIS_DB = int(os.getenv("REDIS_DB", "0"))

# Plant Edge Local Disk + SQLite Buffer
DATA_DIR = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "edge_data"))
LOCAL_FRAMES_DIR = os.path.join(DATA_DIR, "frames")
SQLITE_DB_PATH = os.path.join(DATA_DIR, "plant_buffer.db")

# Optional Components (per architecture config)
ENABLE_PUBSUB = os.getenv("ENABLE_PUBSUB", "false").lower() == "true"
ENABLE_TRITON = os.getenv("ENABLE_TRITON", "false").lower() == "true"
TRITON_URL = os.getenv("TRITON_URL", "localhost:8001")
