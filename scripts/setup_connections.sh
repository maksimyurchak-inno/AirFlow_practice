#!/usr/bin/env bash
# Creates the incoming-filesystem and MongoDB connections in Airflow.
set -euo pipefail

PROJECT_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
export AIRFLOW_HOME="${AIRFLOW_HOME:-$PROJECT_ROOT}"
AIRFLOW="$PROJECT_ROOT/.venv/bin/airflow"

"$AIRFLOW" connections delete fs_incoming >/dev/null 2>&1 || true
"$AIRFLOW" connections add fs_incoming \
    --conn-type fs \
    --conn-extra "{\"path\": \"${PROJECT_ROOT}/data/incoming\"}"

"$AIRFLOW" connections delete mongo_default >/dev/null 2>&1 || true
"$AIRFLOW" connections add mongo_default \
    --conn-type mongo \
    --conn-host "${MONGO_HOST:-127.0.0.1}" \
    --conn-port "${MONGO_PORT:-27017}" \
    --conn-schema "${MONGO_DB:-airflow_reviews}"
