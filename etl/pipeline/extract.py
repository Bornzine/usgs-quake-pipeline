"""
EXTRACT step: pull the USGS earthquake GeoJSON feed.

Design goals:
  - Retry temporary failures (timeouts, 429, 5xx) with backoff.
  - Fail fast on permanent failures (404, bad JSON, wrong shape).
  - Never hand bad data to the next step: if anything is off, raise ExtractError.
"""
import json
import logging
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Optional

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

from pipeline.config import settings

logger = logging.getLogger(__name__)


class ExtractError(Exception):
    """Raised when the API call fails or returns something we can't trust."""


@dataclass
class ExtractResult:
    payload: dict
    extracted_at: datetime
    source_url: str
    raw_file: Optional[Path]


def _build_session(max_retries: int) -> requests.Session:
    """A requests Session that automatically retries temporary failures."""
    retry = Retry(
        total=max_retries,
        backoff_factor=2,  # waits ~2s, 4s, 8s between attempts
        status_forcelist=(429, 500, 502, 503, 504),
        allowed_methods=("GET",),
    )
    session = requests.Session()
    session.mount("https://", HTTPAdapter(max_retries=retry))
    session.headers.update({"User-Agent": "usgs-quake-pipeline/1.0 (portfolio project)"})
    return session


def _validate(payload: dict) -> None:
    """Basic shape checks so garbage never reaches transform/load."""
    if not isinstance(payload, dict):
        raise ExtractError(f"Expected a JSON object, got {type(payload).__name__}")
    if payload.get("type") != "FeatureCollection":
        raise ExtractError(f"Unexpected GeoJSON type: {payload.get('type')!r}")
    if not isinstance(payload.get("features"), list):
        raise ExtractError("'features' is missing or not a list")

    bad = sum(1 for f in payload["features"] if not isinstance(f, dict))
    if bad:
        raise ExtractError(f"{bad} feature(s) are not JSON objects")

    metadata = payload.get("metadata") or {}
    expected = metadata.get("count")
    actual = len(payload["features"])
    if expected is not None and expected != actual:
        # Not fatal, but worth knowing about
        logger.warning("metadata.count=%s but got %s features", expected, actual)


def _save_raw(payload: dict, extracted_at: datetime, raw_dir: Path) -> Path:
    """Write the untouched API response to disk (handy for debugging/replays)."""
    raw_dir.mkdir(parents=True, exist_ok=True)
    path = raw_dir / f"usgs_{extracted_at:%Y%m%dT%H%M%SZ}.json"
    path.write_text(json.dumps(payload), encoding="utf-8")
    return path


def extract(url: Optional[str] = None) -> ExtractResult:
    url = url or settings.usgs_feed_url
    session = _build_session(settings.http_max_retries)
    logger.info("Requesting %s", url)

    try:
        response = session.get(url, timeout=settings.http_timeout_seconds)
        response.raise_for_status()  # turns 4xx/5xx into an exception
        payload = response.json()
    except requests.exceptions.RequestException as exc:
        # Covers timeouts, DNS errors, connection errors, HTTP errors,
        # retries exhausted, and invalid JSON.
        raise ExtractError(f"API request failed: {exc}") from exc
    finally:
        session.close()

    _validate(payload)
    extracted_at = datetime.now(timezone.utc)

    raw_file = None
    if settings.save_raw_files:
        raw_file = _save_raw(payload, extracted_at, settings.raw_data_dir)
        logger.info("Saved raw response to %s", raw_file)

    logger.info("Extracted %d features", len(payload["features"]))
    return ExtractResult(
        payload=payload,
        extracted_at=extracted_at,
        source_url=url,
        raw_file=raw_file,
    )