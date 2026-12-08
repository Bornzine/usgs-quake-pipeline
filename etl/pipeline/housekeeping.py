"""
Housekeeping: delete raw JSON files older than RAW_RETENTION_DAYS.

Every event version is already stored permanently in Postgres (raw.usgs_events),
so these files are only a short-term debugging copy. Without cleanup, a run
every 15 minutes would fill the disk with ~1 GB of files a month.
"""
import logging
import time
from pathlib import Path

logger = logging.getLogger(__name__)


def cleanup_raw_files(raw_dir: Path, retention_days: int) -> int:
    """Delete usgs_*.json files older than retention_days. Returns how many."""
    if retention_days <= 0 or not raw_dir.exists():
        return 0

    cutoff = time.time() - retention_days * 86_400
    deleted = 0
    for path in raw_dir.glob("usgs_*.json"):
        try:
            if path.stat().st_mtime < cutoff:
                path.unlink()
                deleted += 1
        except OSError as exc:
            # One stubborn file shouldn't stop the pipeline
            logger.warning("Could not delete %s: %s", path, exc)

    if deleted:
        logger.info("Housekeeping: deleted %d raw files older than %d days",
                    deleted, retention_days)
    return deleted