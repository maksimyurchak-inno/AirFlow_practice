# Schedules cleanup of expired staging files and old MongoDB documents.
import sys
from datetime import datetime, timezone
from pathlib import Path

_PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(_PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(_PROJECT_ROOT))

from airflow.sdk import dag, task

from include.etl import purge_old_mongo_docs, purge_old_staging
from pipeline_config.settings import (
    DEFAULT_ARGS,
    MONGO_RETENTION_DAYS,
    STAGING_DIR,
    STAGING_RETENTION_DAYS,
)


@dag(
    dag_id="cleanup_retention_dag",
    schedule="@daily",
    start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
)
def cleanup_retention_dag():
    @task
    def purge_staging() -> None:
        purge_old_staging(STAGING_DIR, STAGING_RETENTION_DAYS)

    @task
    def purge_mongo() -> None:
        purge_old_mongo_docs(MONGO_RETENTION_DAYS)

    purge_staging()
    purge_mongo()


cleanup_retention_dag()
