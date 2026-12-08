-- Runs ONCE, the first time the Postgres data volume is created.
-- Runs against the POSTGRES_DB database (quakes).
--
-- Layers:
--   ops      -> pipeline run log (did each run succeed? how many rows?)
--   raw      -> every distinct version of every event, exactly as the API sent it
--   staging  -> the current batch after cleaning and type-fixing (rebuilt each run)
--   clean    -> one row per event, latest version; what dashboards read

CREATE SCHEMA IF NOT EXISTS ops;
CREATE SCHEMA IF NOT EXISTS raw;
CREATE SCHEMA IF NOT EXISTS staging;
CREATE SCHEMA IF NOT EXISTS clean;

-- ---------------------------------------------------------------------------
-- OPS: one row per pipeline run
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS ops.pipeline_runs (
    run_id          BIGSERIAL   PRIMARY KEY,
    started_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    finished_at     TIMESTAMPTZ,
    status          TEXT        NOT NULL DEFAULT 'running'
                    CHECK (status IN ('running', 'success', 'failed')),
    source_url      TEXT,
    rows_extracted  INTEGER,
    rows_raw_new    INTEGER,
    rows_rejected   INTEGER,
    rows_upserted   INTEGER,
    error_message   TEXT
);

-- ---------------------------------------------------------------------------
-- RAW: append-only history. The UNIQUE constraint is what makes raw loads
-- idempotent: the same version of an event can only be stored once, but a
-- revised version (new `updated` value) gets its own row.
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS raw.usgs_events (
    raw_id          BIGSERIAL   PRIMARY KEY,
    event_id        TEXT        NOT NULL,
    source_updated  BIGINT      NOT NULL,   -- USGS "updated" field, epoch milliseconds
    payload         JSONB       NOT NULL,   -- the untouched GeoJSON feature
    source_url      TEXT        NOT NULL,
    run_id          BIGINT      REFERENCES ops.pipeline_runs (run_id),
    extracted_at    TIMESTAMPTZ NOT NULL,
    loaded_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT uq_raw_event_version UNIQUE (event_id, source_updated)
);

CREATE INDEX IF NOT EXISTS ix_raw_usgs_events_extracted_at
    ON raw.usgs_events (extracted_at);

-- ---------------------------------------------------------------------------
-- STAGING: typed, cleaned rows from the current run only.
-- Emptied and refilled every run. The primary key guarantees the batch has
-- no duplicate events before it touches the clean table.
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS staging.earthquakes (
    event_id           TEXT         PRIMARY KEY,
    event_time         TIMESTAMPTZ  NOT NULL,
    source_updated_at  TIMESTAMPTZ  NOT NULL,
    magnitude          NUMERIC(4,2),
    mag_type           TEXT,
    place              TEXT,
    latitude           NUMERIC(9,6) NOT NULL,
    longitude          NUMERIC(9,6) NOT NULL,
    depth_km           NUMERIC(7,3),
    event_type         TEXT         NOT NULL,
    review_status      TEXT,
    tsunami_flag       BOOLEAN      NOT NULL DEFAULT FALSE,
    significance       INTEGER,
    felt_reports       INTEGER,
    alert_level        TEXT,
    network            TEXT,
    detail_url         TEXT,
    run_id             BIGINT
);

-- ---------------------------------------------------------------------------
-- CLEAN: one row per event (latest version). Loaded with an upsert:
-- new events are inserted, revised events are updated, unchanged events are
-- left alone. CHECK constraints are a last line of defense against bad data.
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS clean.earthquakes (
    event_id           TEXT         PRIMARY KEY,
    event_time         TIMESTAMPTZ  NOT NULL,
    source_updated_at  TIMESTAMPTZ  NOT NULL,
    magnitude          NUMERIC(4,2),
    mag_type           TEXT,
    place              TEXT,
    latitude           NUMERIC(9,6) NOT NULL,
    longitude          NUMERIC(9,6) NOT NULL,
    depth_km           NUMERIC(7,3),
    event_type         TEXT         NOT NULL,
    is_earthquake      BOOLEAN      GENERATED ALWAYS AS (event_type = 'earthquake') STORED,
    review_status      TEXT,
    tsunami_flag       BOOLEAN      NOT NULL DEFAULT FALSE,
    significance       INTEGER,
    felt_reports       INTEGER,
    alert_level        TEXT,
    network            TEXT,
    detail_url         TEXT,
    first_loaded_at    TIMESTAMPTZ  NOT NULL DEFAULT now(),
    last_loaded_at     TIMESTAMPTZ  NOT NULL DEFAULT now(),
    last_run_id        BIGINT       REFERENCES ops.pipeline_runs (run_id),

    CONSTRAINT ck_latitude   CHECK (latitude  BETWEEN -90  AND 90),
    CONSTRAINT ck_longitude  CHECK (longitude BETWEEN -180 AND 180),
    CONSTRAINT ck_magnitude  CHECK (magnitude IS NULL OR magnitude BETWEEN -2 AND 10),
    CONSTRAINT ck_depth      CHECK (depth_km  IS NULL OR depth_km  BETWEEN -10 AND 1000)
);

CREATE INDEX IF NOT EXISTS ix_clean_earthquakes_event_time
    ON clean.earthquakes (event_time DESC);
CREATE INDEX IF NOT EXISTS ix_clean_earthquakes_magnitude
    ON clean.earthquakes (magnitude);