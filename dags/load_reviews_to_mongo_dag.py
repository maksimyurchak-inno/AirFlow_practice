# Loads processed reviews into MongoDB when the published Airflow asset changes.
import sys
from datetime import datetime, timezone
from pathlib import Path

_PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(_PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(_PROJECT_ROOT))

from airflow.sdk import dag, task

from include.etl import load_csv_to_mongo
from pipeline_config.assets import PROCESSED_REVIEWS_ASSET
from pipeline_config.settings import DEFAULT_ARGS, PROCESSED_FILE


@dag(
    dag_id="load_reviews_to_mongo_dag",
    schedule=[PROCESSED_REVIEWS_ASSET],
    start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
)
def load_reviews_to_mongo_dag():
    @task
    def load_to_mongodb() -> None:
        load_csv_to_mongo(str(PROCESSED_FILE))

    load_to_mongodb()


load_reviews_to_mongo_dag()
