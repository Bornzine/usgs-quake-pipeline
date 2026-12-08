"""
LOAD step: write to Postgres.

  ops.pipeline_runs  -> start_run() / finish_run()  (one row per run)
  raw.usgs_events    -> load_raw()     append-only, duplicates ignored
  staging.earthquakes-> load_staging() emptied and bulk-loaded with COPY
  clean.earthquakes  -> upsert_clean() insert new, update revised, skip unchanged

Why this is idempotent (safe to re-run):
  - raw has UNIQUE (event_id, source_updated) + ON CONFLICT DO NOTHING
  - clean has PRIMARY KEY (event_id) + ON CONFLICT DO UPDATE ... WHERE newer
So running the same data twice changes nothing the second time.
"""
import json
import logging
from typing import Optional

import psycopg

from pipeline.transform import COLUMNS, to_int, to_text

logger = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# Run log
# ---------------------------------------------------------------------------
def start_run(conn: psycopg.Connection, source_url: str) -> int:
    row = conn.execute(
        "INSERT INTO ops.pipeline_runs (source_url) VALUES (%s) RETURNING run_id",
        (source_url,),
    ).fetchone()
    return row[0]


def finish_run(
    conn: psycopg.Connection,
    run_id: int,
    status: str,
    rows_extracted: Optional[int] = None,
    rows_raw_new: Optional[int] = None,
    rows_rejected: Optional[int] = None,
    rows_upserted: Optional[int] = None,
    error_message: Optional[str] = None,
) -> None:
    conn.execute(
        """
        UPDATE ops.pipeline_runs
           SET finished_at    = now(),
               status         = %s,
               rows_extracted = %s,
               rows_raw_new   = %s,
               rows_rejected  = %s,
               rows_upserted  = %s,
               error_message  = %s
         WHERE run_id = %s
        """,
        (status, rows_extracted, rows_raw_new, rows_rejected, rows_upserted,
         error_message, run_id),
    )


# ---------------------------------------------------------------------------
# Raw
# ---------------------------------------------------------------------------
def load_raw(conn, features: list, source_url: str, extracted_at, run_id: int) -> int:
    """Store every feature exactly as received. Returns how many were NEW."""
    records = []
    for feature in features:
        event_id = to_text(feature.get("id"))
        if event_id is None:
            continue  # can't key it; transform will count it as rejected
        props = feature.get("properties") or {}
        source_updated = to_int(props.get("updated")) or to_int(props.get("time")) or 0
        records.append(
            (event_id, source_updated, json.dumps(feature), source_url, run_id, extracted_at)
        )

    if not records:
        return 0

    with conn.cursor() as cur:
        cur.executemany(
            """
            INSERT INTO raw.usgs_events
                (event_id, source_updated, payload, source_url, run_id, extracted_at)
            VALUES (%s, %s, %s::jsonb, %s, %s, %s)
            ON CONFLICT ON CONSTRAINT uq_raw_event_version DO NOTHING
            """,
            records,
        )
        new_rows = cur.rowcount
    logger.info("Raw: %d new event versions stored (%d already existed)",
                new_rows, len(records) - new_rows)
    return new_rows


# ---------------------------------------------------------------------------
# Staging
# ---------------------------------------------------------------------------
def load_staging(conn, rows: list, run_id: int) -> int:
    """Empty staging, then bulk-load this batch with COPY (fastest way into Postgres)."""
    columns = COLUMNS + ("run_id",)
    with conn.cursor() as cur:
        cur.execute("TRUNCATE staging.earthquakes")
        with cur.copy(
            f"COPY staging.earthquakes ({', '.join(columns)}) FROM STDIN"
        ) as copy:
            for row in rows:
                copy.write_row([row[c] for c in COLUMNS] + [run_id])
    logger.info("Staging: %d rows loaded", len(rows))
    return len(rows)


# ---------------------------------------------------------------------------
# Clean
# ---------------------------------------------------------------------------
_UPSERT_SQL = f"""
INSERT INTO clean.earthquakes ({', '.join(COLUMNS)}, last_run_id)
SELECT {', '.join(COLUMNS)}, run_id
  FROM staging.earthquakes
ON CONFLICT (event_id) DO UPDATE
   SET {', '.join(f'{c} = EXCLUDED.{c}' for c in COLUMNS if c != 'event_id')},
       last_loaded_at = now(),
       last_run_id    = EXCLUDED.last_run_id
 WHERE clean.earthquakes.source_updated_at < EXCLUDED.source_updated_at
RETURNING (xmax = 0) AS inserted
"""
# The WHERE clause means: only overwrite a row if USGS sent a NEWER version.
# `xmax = 0` is a Postgres trick: it's true for freshly inserted rows and
# false for updated ones, so we can count new vs. revised events.


def upsert_clean(conn) -> tuple:
    """Merge staging into clean. Returns (inserted, updated)."""
    with conn.cursor() as cur:
        cur.execute(_UPSERT_SQL)
        results = cur.fetchall()
        staged = conn.execute("SELECT count(*) FROM staging.earthquakes").fetchone()[0]

    inserted = sum(1 for (was_insert,) in results if was_insert)
    updated = len(results) - inserted
    unchanged = staged - inserted - updated
    logger.info("Clean: %d new, %d updated (revised by USGS), %d unchanged",
                inserted, updated, unchanged)
    return inserted, updated