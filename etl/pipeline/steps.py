"""
Pipeline steps for an orchestrator (Airflow).

main.py runs the whole pipeline in one process. Airflow runs each step as a
separate task, in separate processes, so steps can't share Python objects.
Instead they pass small values between them (run id, file path, row counts),
and the API payload itself goes to a JSON file that later steps read back.
That's the standard Airflow pattern: pass references, not data.
"""
import json
import logging
from datetime import datetime
from pathlib import Path

from pipeline.config import settings
from pipeline.db import get_connection
from pipeline.extract import _save_raw, extract
from pipeline.housekeeping import cleanup_raw_files
from pipeline.load import finish_run, load_raw, load_staging, start_run, upsert_clean
from pipeline.transform import transform

logger = logging.getLogger(__name__)


class DataQualityError(Exception):
    """Raised when a batch is too broken to load into clean."""


def start() -> int:
    """Register the run in ops.pipeline_runs. Fails fast if Postgres is down."""
    with get_connection(autocommit=True) as conn:
        run_id = start_run(conn, settings.usgs_feed_url)
    logger.info("Started pipeline run %s", run_id)
    return run_id


def extract_to_file(pipeline_run_id: int) -> dict:
    """Call the API and save the response to a file. Returns where it went."""
    result = extract()
    raw_file = result.raw_file
    if raw_file is None:  # SAVE_RAW_FILES=false: Airflow still needs the file
        raw_file = _save_raw(result.payload, result.extracted_at, settings.raw_data_dir)
    return {
        "run_id": pipeline_run_id,
        "raw_file": str(raw_file),
        "source_url": result.source_url,
        "extracted_at": result.extracted_at.isoformat(),
        "rows_extracted": len(result.payload["features"]),
    }


def _read_features(info: dict) -> list:
    payload = json.loads(Path(info["raw_file"]).read_text(encoding="utf-8"))
    return payload["features"]


def load_raw_from_file(info: dict) -> int:
    """Store every event version in raw. Returns how many were new."""
    features = _read_features(info)
    with get_connection() as conn:
        return load_raw(
            conn,
            features,
            info["source_url"],
            datetime.fromisoformat(info["extracted_at"]),
            info["run_id"],
        )


def transform_and_load_clean(info: dict) -> dict:
    """Clean the batch, check quality, then staging + clean in one transaction."""
    features = _read_features(info)
    transformed = transform(features)

    if features:
        reject_ratio = transformed.rejected_total / len(features)
        if reject_ratio > settings.max_reject_ratio:
            raise DataQualityError(
                f"{reject_ratio:.0%} of rows rejected "
                f"(limit {settings.max_reject_ratio:.0%}); clean table not touched"
            )

    with get_connection() as conn:
        load_staging(conn, transformed.rows, info["run_id"])
        inserted, updated = upsert_clean(conn)

    return {
        "rows_rejected": transformed.rejected_total,
        "inserted": inserted,
        "updated": updated,
    }


def finish(run_id: int, status: str, stats: dict, error: str = None) -> None:
    """Mark the run as success/failed in ops.pipeline_runs."""
    with get_connection(autocommit=True) as conn:
        finish_run(conn, run_id, status, error_message=error, **stats)
    logger.info("Run %s marked %s: %s", run_id, status, stats)


def housekeeping() -> int:
    return cleanup_raw_files(settings.raw_data_dir, settings.raw_retention_days)