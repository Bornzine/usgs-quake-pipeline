"""
TRANSFORM step: turn raw GeoJSON features into clean, typed rows.

Rules:
  - Required fields (id, time, latitude, longitude) missing or invalid
    -> the whole row is REJECTED and the reason is counted.
  - Optional fields (magnitude, depth, felt, ...) invalid
    -> that field is set to NULL, the row is kept, and it's counted as "nulled".
  - Text is trimmed and lowercased where it's a code (mag_type, network...).
  - Epoch-millisecond timestamps become timezone-aware UTC datetimes.
  - Duplicate event IDs within one batch -> keep the most recently updated one.
"""
import logging
import math
from collections import Counter
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Optional

logger = logging.getLogger(__name__)

# Column order for staging/clean. load.py uses this same list.
COLUMNS = (
    "event_id",
    "event_time",
    "source_updated_at",
    "magnitude",
    "mag_type",
    "place",
    "latitude",
    "longitude",
    "depth_km",
    "event_type",
    "review_status",
    "tsunami_flag",
    "significance",
    "felt_reports",
    "alert_level",
    "network",
    "detail_url",
)


class RowRejected(Exception):
    """Raised inside clean_feature when a row can't be saved."""


@dataclass
class TransformResult:
    rows: list = field(default_factory=list)           # list of dicts, keys = COLUMNS
    rejected: Counter = field(default_factory=Counter)  # reason -> count
    nulled: Counter = field(default_factory=Counter)    # field -> count
    duplicates_dropped: int = 0

    @property
    def rejected_total(self) -> int:
        return sum(self.rejected.values())


# ---------------------------------------------------------------------------
# Small type-conversion helpers. Each returns None instead of crashing.
# ---------------------------------------------------------------------------
def to_float(value: Any) -> Optional[float]:
    if value is None or isinstance(value, bool):
        return None
    try:
        number = float(value)  # also handles numeric strings like "4.5"
    except (TypeError, ValueError):
        return None
    if math.isnan(number) or math.isinf(number):
        return None
    return number


def to_int(value: Any) -> Optional[int]:
    number = to_float(value)
    return int(number) if number is not None else None


def to_text(value: Any, lower: bool = False) -> Optional[str]:
    if value is None:
        return None
    text = str(value).strip()
    if not text:
        return None
    return text.lower() if lower else text


def epoch_ms_to_utc(value: Any) -> Optional[datetime]:
    millis = to_float(value)
    if millis is None:
        return None
    try:
        return datetime.fromtimestamp(millis / 1000, tz=timezone.utc)
    except (OverflowError, OSError, ValueError):
        return None


# ---------------------------------------------------------------------------
# Cleaning one feature
# ---------------------------------------------------------------------------
def _optional_in_range(value, low, high, field_name, nulled: Counter):
    """Keep a number only if it's inside [low, high]; otherwise NULL it."""
    if value is None:
        return None
    if low <= value <= high:
        return value
    nulled[field_name] += 1
    return None


def clean_feature(feature: dict, nulled: Counter) -> dict:
    props = feature.get("properties") or {}
    geometry = feature.get("geometry") or {}
    coords = geometry.get("coordinates") or []

    # --- Required fields -------------------------------------------------
    event_id = to_text(feature.get("id"))
    if event_id is None:
        raise RowRejected("missing id")

    event_time = epoch_ms_to_utc(props.get("time"))
    if event_time is None:
        raise RowRejected("missing/invalid time")

    if not isinstance(coords, list) or len(coords) < 2:
        raise RowRejected("missing coordinates")
    longitude = to_float(coords[0])
    latitude = to_float(coords[1])
    if latitude is None or longitude is None:
        raise RowRejected("non-numeric coordinates")
    if not (-90 <= latitude <= 90) or not (-180 <= longitude <= 180):
        raise RowRejected("coordinates out of range")

    # --- Optional fields -------------------------------------------------
    # If "updated" is missing, fall back to the event time.
    updated_at = epoch_ms_to_utc(props.get("updated")) or event_time

    magnitude = to_float(props.get("mag"))
    magnitude = _optional_in_range(magnitude, -2, 10, "magnitude", nulled)
    if magnitude is not None:
        magnitude = round(magnitude, 2)

    depth = to_float(coords[2]) if len(coords) > 2 else None
    depth = _optional_in_range(depth, -10, 1000, "depth_km", nulled)
    if depth is not None:
        depth = round(depth, 3)

    significance = to_int(props.get("sig"))
    significance = _optional_in_range(significance, 0, 10_000, "significance", nulled)

    felt = to_int(props.get("felt"))
    felt = _optional_in_range(felt, 0, 10_000_000, "felt_reports", nulled)

    return {
        "event_id": event_id,
        "event_time": event_time,
        "source_updated_at": updated_at,
        "magnitude": magnitude,
        "mag_type": to_text(props.get("magType"), lower=True),
        "place": to_text(props.get("place")),
        "latitude": round(latitude, 6),
        "longitude": round(longitude, 6),
        "depth_km": depth,
        "event_type": to_text(props.get("type"), lower=True) or "unknown",
        "review_status": to_text(props.get("status"), lower=True),
        "tsunami_flag": to_int(props.get("tsunami")) == 1,
        "significance": significance,
        "felt_reports": felt,
        "alert_level": to_text(props.get("alert"), lower=True),
        "network": to_text(props.get("net"), lower=True),
        "detail_url": to_text(props.get("url")),
    }


# ---------------------------------------------------------------------------
# Cleaning the whole batch
# ---------------------------------------------------------------------------
def transform(features: list) -> TransformResult:
    result = TransformResult()
    latest_by_id: dict = {}

    for feature in features:
        try:
            row = clean_feature(feature, result.nulled)
        except RowRejected as exc:
            result.rejected[str(exc)] += 1
            continue

        # Deduplicate within the batch: keep the most recently updated version
        existing = latest_by_id.get(row["event_id"])
        if existing is not None:
            result.duplicates_dropped += 1
            if row["source_updated_at"] <= existing["source_updated_at"]:
                continue
        latest_by_id[row["event_id"]] = row

    result.rows = list(latest_by_id.values())

    logger.info(
        "Transform: %d in -> %d clean rows, %d rejected, %d in-batch duplicates dropped",
        len(features), len(result.rows), result.rejected_total, result.duplicates_dropped,
    )
    if result.rejected:
        logger.warning("Rejected rows by reason: %s", dict(result.rejected))
    if result.nulled:
        logger.info("Out-of-range values set to NULL: %s", dict(result.nulled))
    return result