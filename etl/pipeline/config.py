"""
Central place for settings. Everything comes from environment variables
(loaded from .env by docker compose), so nothing sensitive lives in code.
"""
import os
from dataclasses import dataclass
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


def _get_int(name: str, default: int) -> int:
    raw = _get_str(name, str(default))
    try:
        return int(raw)
    except ValueError:
        raise ValueError(f"{name} must be a whole number, got {raw!r}") from None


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
    usgs_feed_url: str
    http_timeout_seconds: int
    http_max_retries: int
    save_raw_files: bool
    raw_data_dir: Path
    log_level: str


def load_settings() -> Settings:
    # Junk values (e.g. HTTP_TIMEOUT_SECONDS=abc) raise a clear error on purpose.
    # Bad config should fail loudly at startup, not halfway through a run.
    return Settings(
        usgs_feed_url=_get_str("USGS_FEED_URL", DEFAULT_FEED_URL),
        http_timeout_seconds=_get_int("HTTP_TIMEOUT_SECONDS", 30),
        http_max_retries=_get_int("HTTP_MAX_RETRIES", 3),
        save_raw_files=_get_bool("SAVE_RAW_FILES", True),
        raw_data_dir=Path(_get_str("RAW_DATA_DIR", "/app/data/raw")),
        log_level=_get_log_level("LOG_LEVEL", "INFO"),
    )


settings = load_settings()