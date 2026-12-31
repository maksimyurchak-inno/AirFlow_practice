# Declares the processed-reviews asset that schedules the MongoDB loader.
from airflow.sdk import Asset

from pipeline_config.settings import PROCESSED_FILE

PROCESSED_REVIEWS_ASSET = Asset(
    name="processed_tiktok_reviews",
    uri=PROCESSED_FILE.as_uri(),
)
