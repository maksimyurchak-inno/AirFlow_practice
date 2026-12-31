# Centralizes paths, connection IDs, and shared pipeline settings.
from datetime import timedelta
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parent.parent
DATA_DIR = PROJECT_ROOT / "data"
INCOMING_DIR = DATA_DIR / "incoming"
STAGING_DIR = DATA_DIR / "staging"
PROCESSED_FILE = DATA_DIR / "processed" / "tiktok_google_play_reviews_processed.csv"

REVIEWS_FILE = "tiktok_google_play_reviews.csv"
FS_CONN_ID = "fs_incoming"
MONGO_CONN_ID = "mongo_default"
MONGO_COLLECTION = "reviews"
MONGO_BATCH_SIZE = 5000

SORT_COLUMNS = ("created_date", "at")
STAGING_RETENTION_DAYS = 7
MONGO_RETENTION_DAYS = 30

DEFAULT_ARGS = {
    "retries": 2,
    "retry_delay": timedelta(seconds=30),
    "retry_exponential_backoff": True,
    "max_retry_delay": timedelta(minutes=10),
    "execution_timeout": timedelta(minutes=30),
}
