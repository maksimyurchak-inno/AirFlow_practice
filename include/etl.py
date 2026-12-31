# Provides CSV transformations, MongoDB loading, and retention-cleanup helpers.
import csv
import logging
import re
import shutil
import unicodedata
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pandas as pd
from airflow.providers.mongo.hooks.mongo import MongoHook
from pymongo import UpdateOne

from pipeline_config.settings import (
    MONGO_BATCH_SIZE,
    MONGO_COLLECTION,
    MONGO_CONN_ID,
    SORT_COLUMNS,
)

logger = logging.getLogger(__name__)
_NULL_RE = re.compile(r"^\s*null\s*$", re.IGNORECASE)
_SPACE_RE = re.compile(r"\s+")
_EXCLUDED_MARKS = frozenset({"\ufe0e", "\ufe0f", "\u20e3"})


def is_file_empty(path: Path) -> bool:
    if not path.exists() or path.stat().st_size == 0:
        return True
    with path.open("r", encoding="utf-8-sig", newline="") as f:
        reader = csv.reader(f)
        header = next(reader, None)
        return not header or all(not c.strip() for c in header) or next(reader, None) is None


def staging_path(base_dir: Path, run_id: str, filename: str) -> Path:
    safe_id = re.sub(r"[^A-Za-z0-9._-]+", "_", run_id).strip("_")
    out = base_dir / safe_id / filename
    out.parent.mkdir(parents=True, exist_ok=True)
    return out


def replace_nulls(src: str, dst: Path) -> str:
    df = pd.read_csv(src, encoding="utf-8-sig")
    for col in df.columns:
        if df[col].isna().any():
            df[col] = df[col].fillna("-")
        if pd.api.types.is_string_dtype(df[col]) or df[col].dtype == object:
            mask = df[col].map(lambda v: isinstance(v, str) and bool(_NULL_RE.match(v)))
            if mask.any():
                df.loc[mask, col] = "-"
    df.to_csv(dst, index=False, encoding="utf-8")
    logger.info("replace_nulls rows=%d dst=%s", len(df), dst)
    return str(dst)


def sort_by_created_date(src: str, dst: Path) -> str:
    df = pd.read_csv(src, encoding="utf-8", keep_default_na=False)
    col = next((c for c in SORT_COLUMNS if c in df.columns), None)
    if col is None:
        raise KeyError(f"None of {SORT_COLUMNS} found in {list(df.columns)}")
    parsed = pd.to_datetime(df[col], errors="coerce")
    df = df.iloc[parsed.argsort(kind="mergesort")].reset_index(drop=True)
    df.to_csv(dst, index=False, encoding="utf-8")
    logger.info("sort_by_created_date col=%s rows=%d dst=%s", col, len(df), dst)
    return str(dst)


def _clean_text(value: object) -> str:
    chars = []
    for ch in str(value):
        if ch in _EXCLUDED_MARKS:
            continue
        if ch.isspace():
            chars.append(" ")
        elif unicodedata.category(ch)[0] in ("L", "M", "N", "P"):
            chars.append(ch)
    cleaned = _SPACE_RE.sub(" ", "".join(chars)).strip()
    return cleaned or "-"


def clean_content(src: str, dst: Path) -> str:
    df = pd.read_csv(src, encoding="utf-8", keep_default_na=False)
    df["content"] = df["content"].map(_clean_text)
    df.to_csv(dst, index=False, encoding="utf-8")
    logger.info("clean_content rows=%d dst=%s", len(df), dst)
    return str(dst)


def load_csv_to_mongo(csv_path: str) -> None:
    hook = MongoHook(mongo_conn_id=MONGO_CONN_ID)
    col = hook.get_collection(MONGO_COLLECTION)
    review_id_index = next(
        (
            index
            for index in col.index_information().values()
            if index.get("key") == [("reviewId", 1)]
        ),
        None,
    )
    if review_id_index is None:
        col.create_index("reviewId", unique=True)
    elif not review_id_index.get("unique", False):
        raise ValueError("MongoDB reviewId index must be unique")
    loaded_at = datetime.now(timezone.utc)
    total = 0
    for chunk in pd.read_csv(csv_path, encoding="utf-8", keep_default_na=False, chunksize=MONGO_BATCH_SIZE):
        ops = [
            UpdateOne({"reviewId": row["reviewId"]}, {"$set": {**row, "loaded_at": loaded_at}}, upsert=True)
            for row in chunk.to_dict(orient="records")
        ]
        col.bulk_write(ops, ordered=False)
        total += len(ops)
    logger.info("load_csv_to_mongo collection=%s rows=%d", MONGO_COLLECTION, total)


def purge_old_staging(staging_dir: Path, retention_days: int) -> None:
    if not staging_dir.exists():
        return
    cutoff = (datetime.now(timezone.utc) - timedelta(days=retention_days)).timestamp()
    removed = 0
    for entry in staging_dir.iterdir():
        if entry.is_dir() and entry.stat().st_mtime < cutoff:
            shutil.rmtree(entry)
            removed += 1
    logger.info("purge_old_staging removed=%d retention_days=%d", removed, retention_days)


def purge_old_mongo_docs(retention_days: int) -> None:
    cutoff = datetime.now(timezone.utc) - timedelta(days=retention_days)
    col = MongoHook(mongo_conn_id=MONGO_CONN_ID).get_collection(MONGO_COLLECTION)
    deleted = col.delete_many({"loaded_at": {"$lt": cutoff}}).deleted_count
    logger.info("purge_old_mongo_docs deleted=%d retention_days=%d", deleted, retention_days)
