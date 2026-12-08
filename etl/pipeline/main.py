"""
Pipeline entry point. Run with:  python -m pipeline.main

Flow:
  1. Log the run as 'running' in ops.pipeline_runs
  2. EXTRACT  -> pull the USGS feed
  3. RAW      -> store every event version as received (own transaction)
  4. TRANSFORM-> clean, type, dedupe; stop if too many rows are rejected
  5. STAGING + CLEAN -> one transaction: all-or-nothing
  6. Mark the run 'success' or 'failed' with row counts / error message

Exit codes: 0 = success, 1 = failure (cron, Docker and Airflow all read this).
"""
import logging
import sys

import psycopg

from pipeline.config import settings
from pipeline.db import get_connection
from pipeline.extract import ExtractError, extract
from pipeline.load import finish_run, load_raw, load_staging, start_run, upsert_clean
from pipeline.logging_setup import setup_logging
from pipeline.transform import transform

logger = logging.getLogger("pipeline")


class DataQualityError(Exception):
    """Raised when a batch is too broken to load into clean."""


def _record_finish(run_id: int, status: str, stats: dict, error: str = None) -> None:
    """Update the run log. Never let a logging failure hide the real error."""
    try:
        with get_connection(autocommit=True) as conn:
            finish_run(conn, run_id, status, error_message=error, **stats)
    except Exception:
        logger.exception("Could not update ops.pipeline_runs for run %s", run_id)


def run() -> int:
    setup_logging(settings.log_level)
    logger.info("Pipeline run started")

    # 1. Register the run. If Postgres is down, stop before calling the API.
    try:
        with get_connection(autocommit=True) as conn:
            run_id = start_run(conn, settings.usgs_feed_url)
    except psycopg.Error as exc:
        logger.error("Cannot connect to Postgres, aborting run: %s", exc)
        return 1
    logger.info("Run id: %s", run_id)

    stats = {}
    try:
        # 2. Extract
        result = extract()
        features = result.payload["features"]
        stats["rows_extracted"] = len(features)

        # 3. Raw: saved in its own transaction, so we keep a record of what
        #    arrived even if a later step fails.
        with get_connection() as conn:
            stats["rows_raw_new"] = load_raw(
                conn, features, result.source_url, result.extracted_at, run_id
            )

        # 4. Transform + quality gate
        transformed = transform(features)
        stats["rows_rejected"] = transformed.rejected_total
        if features:
            reject_ratio = transformed.rejected_total / len(features)
            if reject_ratio > settings.max_reject_ratio:
                raise DataQualityError(
                    f"{reject_ratio:.0%} of rows rejected "
                    f"(limit {settings.max_reject_ratio:.0%}); clean table not touched"
                )

        # 5. Staging + clean: one transaction. If anything fails, both roll back
        #    and the clean table is left exactly as it was.
        with get_connection() as conn:
            load_staging(conn, transformed.rows, run_id)
            inserted, updated = upsert_clean(conn)
        stats["rows_upserted"] = inserted + updated

    except (ExtractError, DataQualityError) as exc:
        logger.error("Run %s failed: %s", run_id, exc)
        _record_finish(run_id, "failed", stats, str(exc))
        return 1
    except Exception as exc:
        logger.exception("Run %s failed with an unexpected error", run_id)
        _record_finish(run_id, "failed", stats, f"{type(exc).__name__}: {exc}")
        return 1

    _record_finish(run_id, "success", stats)
    logger.info("Run %s finished OK: %s", run_id, stats)
    return 0


if __name__ == "__main__":
    sys.exit(run())