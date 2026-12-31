# Watches for the incoming reviews CSV, transforms it, and publishes the result.
import logging
import shutil
import sys
from datetime import datetime, timezone
from pathlib import Path

_PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(_PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(_PROJECT_ROOT))

from airflow.providers.standard.hooks.filesystem import FSHook
from airflow.providers.standard.sensors.filesystem import FileSensor
from airflow.sdk import TaskGroup, TriggerRule, dag, get_current_context, task

from pipeline_config.assets import PROCESSED_REVIEWS_ASSET
from pipeline_config.settings import (
    DEFAULT_ARGS,
    FS_CONN_ID,
    PROCESSED_FILE,
    REVIEWS_FILE,
    STAGING_DIR,
)
from include.etl import (
    clean_content,
    is_file_empty,
    replace_nulls,
    sort_by_created_date,
    staging_path,
)

logger = logging.getLogger(__name__)


def _incoming_path() -> Path:
    return Path(FSHook(FS_CONN_ID).get_path()) / REVIEWS_FILE


@dag(
    dag_id="process_reviews_dag",
    schedule=None,
    start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
)
def process_reviews_dag():
    wait_for_file = FileSensor(
        task_id="wait_for_reviews_file",
        fs_conn_id=FS_CONN_ID,
        filepath=REVIEWS_FILE,
        mode="reschedule",
        poke_interval=15,
        timeout=300,
    )

    @task.branch
    def check_file_empty() -> str:
        empty = is_file_empty(_incoming_path())
        logger.info("check_file_empty file=%s empty=%s", REVIEWS_FILE, empty)
        return "log_empty_file" if empty else "transform_reviews.replace_nulls"

    @task.bash
    def log_empty_file() -> str:
        return f'echo "$(date -u +%FT%TZ) WARNING: {REVIEWS_FILE} is empty"'

    log_empty = log_empty_file()

    with TaskGroup("transform_reviews") as transform_group:
        @task(task_id="replace_nulls")
        def replace_nulls_task() -> str:
            run_id = get_current_context()["run_id"]
            return replace_nulls(str(_incoming_path()), staging_path(STAGING_DIR, run_id, "01_nulls.csv"))

        @task(task_id="sort_by_created_date")
        def sort_task(src: str) -> str:
            run_id = get_current_context()["run_id"]
            return sort_by_created_date(src, staging_path(STAGING_DIR, run_id, "02_sorted.csv"))

        @task(task_id="clean_content")
        def clean_task(src: str) -> str:
            run_id = get_current_context()["run_id"]
            return clean_content(src, staging_path(STAGING_DIR, run_id, "03_cleaned.csv"))

        cleaned = clean_task(sort_task(replace_nulls_task()))

    @task(outlets=[PROCESSED_REVIEWS_ASSET])
    def publish_processed_file(src: str) -> None:
        PROCESSED_FILE.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(src, PROCESSED_FILE)
        logger.info("publish_processed_file uri=%s", PROCESSED_REVIEWS_ASSET.uri)

    @task(trigger_rule=TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS)
    def complete_run() -> None:
        logger.info("complete_run run_id=%s", get_current_context()["run_id"])

    branch = check_file_empty()
    published = publish_processed_file(cleaned)
    wait_for_file >> branch >> [log_empty, transform_group]
    [log_empty, published] >> complete_run()


process_reviews_dag()
