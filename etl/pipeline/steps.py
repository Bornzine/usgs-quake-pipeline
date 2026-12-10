"""
Pipeline steps for Airflow tasks (ELT: Python extracts + loads raw, dbt transforms).

Each Airflow task runs in its own process, so steps pass small values between
them (run id, file path, row counts) and the API payload goes to a JSON file.
"""
import json
import logging
from datetime import datetime
from pathlib import Path

from pipeline.config import settings
from pipeline.db import get_connection
from pipeline.extract import _save_raw, extract
from pipeline.housekeeping import cleanup_raw_files
from pipeline.load import finish_run, load_raw, start_run

logger = logging.getLogger(__name__)


def start() -> int:
    """Register the run in ops.pipeline_runs (fails fast if Postgres is down)."""
    with get_connection(autocommit=True) as conn:
        return start_run(conn, settings.usgs_feed_url)


def extract_to_file(pipeline_run_id: int) -> dict:
    """Call the API, save the response to a file, and return where it went."""
    result = extract()
    raw_file = result.raw_file or _save_raw(result.payload, result.extracted_at, settings.raw_data_dir)
    return {
        "run_id": pipeline_run_id,
        "raw_file": str(raw_file),
        "source_url": result.source_url,
        "extracted_at": result.extracted_at.isoformat(),
        "rows_extracted": len(result.payload["features"]),
    }


def load_raw_from_file(info: dict) -> int:
    """Store every event version in raw. Returns how many were new."""
    features = json.loads(Path(info["raw_file"]).read_text(encoding="utf-8"))["features"]
    with get_connection() as conn:
        return load_raw(conn, features, info["source_url"],
                        datetime.fromisoformat(info["extracted_at"]), info["run_id"])


def dbt_stats(run_id: int) -> dict:
    """Row counts for this run, read from the tables dbt built."""
    with get_connection() as conn:
        rejected = conn.execute(
            "SELECT count(*) FROM analytics.stg_usgs_events WHERE run_id = %s AND NOT is_valid",
            (run_id,)).fetchone()[0]
        upserted = conn.execute(
            "SELECT count(*) FROM analytics.fct_earthquakes WHERE dbt_updated_at >= "
            "(SELECT started_at FROM ops.pipeline_runs WHERE run_id = %s)",
            (run_id,)).fetchone()[0]
    return {"rows_rejected": rejected, "rows_upserted": upserted}


def finish(run_id: int, status: str, stats: dict, error: str = None) -> None:
    """Mark the run success/failed in ops.pipeline_runs."""
    with get_connection(autocommit=True) as conn:
        finish_run(conn, run_id, status, error_message=error, **stats)
    logger.info("Run %s marked %s: %s", run_id, status, stats)


def housekeeping() -> int:
    return cleanup_raw_files(settings.raw_data_dir, settings.raw_retention_days)