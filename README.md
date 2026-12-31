# Airflow Google Play Reviews Pipeline

This project uses Apache Airflow to process a Google Play reviews CSV and load
the cleaned reviews into MongoDB. The input data and Airflow runtime files are
not included in this repository.

## Workflow

![Process reviews DAG graph](process_reviews_dag-graph.png)
![DAG status screenshot](DAG_screenshot.png)

1. `process_reviews_dag` waits for
   `data/incoming/tiktok_google_play_reviews.csv` using the `fs_incoming`
   Airflow connection.
2. Empty input is logged and skipped. For non-empty input, the DAG replaces
   missing and textual null values, sorts by `created_date` (or `at` as a
   fallback), and cleans the `content` field. Intermediate files are isolated
   under `data/staging/<Airflow-run-id>/`.
3. The final CSV is published to
   `data/processed/tiktok_google_play_reviews_processed.csv` as an Airflow
   asset.
4. `load_reviews_to_mongo_dag` runs when that asset is updated. It upserts
   reviews by `reviewId` into the MongoDB `reviews` collection, in batches of
   5,000.
5. `cleanup_retention_dag` runs daily, removing staging runs older than 7 days
   and MongoDB documents older than 30 days.

Shared paths, connection IDs, retry options, and retention periods are defined
in `pipeline_config/settings.py`.

## Project files

- `dags/` — the processing, MongoDB loading, and retention DAGs.
- `include/etl.py` — CSV transformations and MongoDB/staging cleanup logic.
- `pipeline_config/` — shared settings and the processed-reviews asset.
- `scripts/setup_connections.sh` — creates the `fs_incoming` and
  `mongo_default` Airflow connections.
- `requirements.txt` — pinned Python dependencies.

## Local setup

Use Python 3.12, a compatible Airflow installation, and a running MongoDB
instance. From the project root in Linux or WSL:

```bash
python3.12 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-3.4.0/constraints-3.12.txt"
bash scripts/setup_connections.sh
```

The setup script defaults to MongoDB at `127.0.0.1:27017` and database
`airflow_reviews`. Set `MONGO_HOST`, `MONGO_PORT`, or `MONGO_DB` before running
it to use different values. Place the input CSV at the path above, then start
Airflow using your local Airflow deployment configuration and trigger
`process_reviews_dag`.

Airflow's local database, configuration, logs, virtual environment, and input
or generated CSV files are intentionally excluded from Git.
