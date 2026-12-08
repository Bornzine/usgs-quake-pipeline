"""
Pipeline entry point. Run with:  python -m pipeline.main

Exit codes matter: 0 = success, 1 = failure. Cron, Docker and Airflow all
use the exit code to decide whether a run failed.
"""
import logging
import sys
from collections import Counter

from pipeline.config import settings
from pipeline.extract import ExtractError, extract
from pipeline.logging_setup import setup_logging

logger = logging.getLogger("pipeline")


def profile_features(features: list) -> None:
    """Quick data-quality preview. This tells us what Phase 3 has to clean."""
    props = [f.get("properties") or {} for f in features]

    null_mag = sum(1 for p in props if p.get("mag") is None)
    event_types = Counter(p.get("type") for p in props)
    statuses = Counter(p.get("status") for p in props)
    mag_types = Counter(p.get("magType") for p in props)

    logger.info("Null magnitudes: %d of %d", null_mag, len(props))
    logger.info("Event types: %s", dict(event_types))
    logger.info("Review status: %s", dict(statuses))
    logger.info("Magnitude types: %s", dict(mag_types.most_common(8)))

    if features:
        first = features[0]
        logger.info(
            "Sample event: id=%s | %s",
            first.get("id"),
            (first.get("properties") or {}).get("title"),
        )


def run() -> int:
    setup_logging(settings.log_level)
    logger.info("Pipeline run started")

    try:
        result = extract()
        profile_features(result.payload["features"])
    except ExtractError as exc:
        logger.error("Extract failed, nothing will be loaded: %s", exc)
        return 1
    except Exception:
        # Anything we didn't plan for: log the full traceback, exit non-zero
        logger.exception("Unexpected error, run aborted")
        return 1

    logger.info("Pipeline run finished OK")
    return 0


if __name__ == "__main__":
    sys.exit(run())