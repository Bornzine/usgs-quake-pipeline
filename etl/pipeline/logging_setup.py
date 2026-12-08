"""
Logging goes to stdout. Docker captures stdout, so `docker compose logs etl`
(and later Airflow's task logs) will show everything without extra setup.
"""
import logging
import sys

LOG_FORMAT = "%(asctime)s | %(levelname)-8s | %(name)s | %(message)s"


def setup_logging(level: str = "INFO") -> None:
    logging.basicConfig(
        level=level,
        format=LOG_FORMAT,
        datefmt="%Y-%m-%d %H:%M:%S",
        stream=sys.stdout,
        force=True,  # replace any handlers set up earlier
    )
    # requests/urllib3 are noisy at DEBUG; keep them quieter
    logging.getLogger("urllib3").setLevel(logging.WARNING)