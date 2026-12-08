"""
Central place for settings. Everything comes from environment variables
(loaded from .env by docker compose), so nothing sensitive lives in code.
"""
import os
from dataclasses import dataclass, field
from pathlib import Path

DEFAULT_FEED_URL = (
    "https://earthquake.usgs.gov/earthquakes/feed/v1.0/summary/all_day.geojson"
)

VALID_LOG_LEVELS = ("DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL")


def _get_str(name: str, default: str) -> str:
    """Read an env var. A missing OR blank value (e.g. `FOO=`) uses the default."""
    value = os.getenv(name)
    if value is None or value.strip() == "":
        return default
    return value.strip()


def _require(name: str) -> str:
    """Read an env var that has no safe default (like a password)."""
    value = _get_str(name, "")
    if not value:
        raise ValueError(f"{name} is required but missing or blank in .env")
    return value


def _get_int(name: str, default: int) -> int:
    raw = _get_str(name, str(default))
    try:
        return int(raw)
    except ValueError:
        raise ValueError(f"{name} must be a whole number, got {raw!r}") from None


def _get_float(name: str, default: float) -> float:
    raw = _get_str(name, str(default))
    try:
        return float(raw)
    except ValueError:
        raise ValueError(f"{name} must be a number, got {raw!r}") from None


def _get_bool(name: str, default: bool) -> bool:
    raw = _get_str(name, str(default))
    return raw.lower() in ("1", "true", "yes", "y")


def _get_log_level(name: str, default: str) -> str:
    level = _get_str(name, default).upper()
    if level not in VALID_LOG_LEVELS:
        raise ValueError(f"{name} must be one of {VALID_LOG_LEVELS}, got {level!r}")
    return level


@dataclass(frozen=True)
class Settings:
    # Extract
    usgs_feed_url: str
    http_timeout_seconds: int
    http_max_retries: int
    save_raw_files: bool
    raw_data_dir: Path
    # Data quality
    max_reject_ratio: float
    # Scheduling / housekeeping
    schedule_interval_minutes: int
    run_on_start: bool
    raw_retention_days: int
    # Logging
    log_level: str
    # Postgres
    postgres_host: str
    postgres_port: int
    postgres_db: str
    postgres_user: str
    # repr=False keeps the password out of logs if settings are ever printed
    postgres_password: str = field(repr=False)


def load_settings() -> Settings:
    # Junk values (e.g. HTTP_TIMEOUT_SECONDS=abc) raise a clear error on purpose.
    # Bad config should fail loudly at startup, not halfway through a run.
    max_reject_ratio = _get_float("MAX_REJECT_RATIO", 0.2)
    if not 0 <= max_reject_ratio <= 1:
        raise ValueError(f"MAX_REJECT_RATIO must be between 0 and 1, got {max_reject_ratio}")

    return Settings(
        usgs_feed_url=_get_str("USGS_FEED_URL", DEFAULT_FEED_URL),
        http_timeout_seconds=_get_int("HTTP_TIMEOUT_SECONDS", 30),
        http_max_retries=_get_int("HTTP_MAX_RETRIES", 3),
        save_raw_files=_get_bool("SAVE_RAW_FILES", True),
        raw_data_dir=Path(_get_str("RAW_DATA_DIR", "/app/data/raw")),
        max_reject_ratio=max_reject_ratio,
        schedule_interval_minutes=max(1, _get_int("SCHEDULE_INTERVAL_MINUTES", 15)),
        run_on_start=_get_bool("RUN_ON_START", True),
        raw_retention_days=max(0, _get_int("RAW_RETENTION_DAYS", 3)),
        log_level=_get_log_level("LOG_LEVEL", "INFO"),
        postgres_host=_get_str("POSTGRES_HOST", "postgres"),
        postgres_port=_get_int("POSTGRES_PORT", 5432),
        postgres_db=_require("POSTGRES_DB"),
        postgres_user=_require("POSTGRES_USER"),
        postgres_password=_require("POSTGRES_PASSWORD"),
    )


settings = load_settings()