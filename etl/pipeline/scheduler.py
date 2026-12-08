"""
Simple scheduler: runs the pipeline every SCHEDULE_INTERVAL_MINUTES, forever.
Start with:  python -m pipeline.scheduler

  - Runs line up with the clock (every 15 min -> :00, :15, :30, :45).
  - Runs never overlap: the next one is only planned after the current one ends.
    If a run takes longer than the interval, the missed slot is skipped.
  - One failed run doesn't stop the scheduler; it just tries again next slot.
  - On `docker compose stop`, it finishes the current run, then exits cleanly.

This is the "simple" version. Phase 5 replaces it with Airflow.
"""
import logging
import signal
import sys
import time
from datetime import datetime, timezone

from pipeline.config import settings
from pipeline.housekeeping import cleanup_raw_files
from pipeline.logging_setup import setup_logging
from pipeline.main import run

logger = logging.getLogger("pipeline.scheduler")

_stop_requested = False


def _request_stop(signum, frame) -> None:
    """Docker sends SIGTERM on `docker compose stop`. Finish up, then exit."""
    global _stop_requested
    _stop_requested = True
    logger.info("Stop requested (signal %s); exiting after the current step", signum)


def next_run_epoch(now: float, interval_seconds: int) -> float:
    """The next clock-aligned slot strictly after `now`."""
    return (int(now) // interval_seconds + 1) * interval_seconds


def run_once() -> None:
    try:
        exit_code = run()
        if exit_code != 0:
            logger.warning("Run finished with exit code %s; will retry next slot", exit_code)
    except Exception:
        # main.run() already handles its own errors; this is a last safety net
        logger.exception("Run crashed; will retry next slot")

    try:
        cleanup_raw_files(settings.raw_data_dir, settings.raw_retention_days)
    except Exception:
        logger.exception("Housekeeping failed (pipeline data is unaffected)")


def main() -> int:
    setup_logging(settings.log_level)
    signal.signal(signal.SIGTERM, _request_stop)
    signal.signal(signal.SIGINT, _request_stop)

    interval = settings.schedule_interval_minutes * 60
    logger.info("Scheduler started: every %d min, run_on_start=%s, keep raw files %d days",
                settings.schedule_interval_minutes, settings.run_on_start,
                settings.raw_retention_days)

    if settings.run_on_start:
        run_once()

    while not _stop_requested:
        target = next_run_epoch(time.time(), interval)
        logger.info("Next run at %s UTC",
                    datetime.fromtimestamp(target, tz=timezone.utc).strftime("%Y-%m-%d %H:%M:%S"))

        # Sleep in 1-second steps so a stop request is noticed quickly
        while not _stop_requested and time.time() < target:
            time.sleep(1)

        if not _stop_requested:
            run_once()

    logger.info("Scheduler stopped")
    return 0


if __name__ == "__main__":
    sys.exit(main())