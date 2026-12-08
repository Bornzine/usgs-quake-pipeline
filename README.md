# USGS Earthquake Data Pipeline

An automated ETL pipeline that pulls live earthquake data from the USGS API every 15 minutes, cleans and validates it, loads it into PostgreSQL without creating duplicates, and serves it to a Metabase dashboard. Everything runs in Docker with one command.

![Dashboard](docs/images/dashboard.png)

## Architecture

```mermaid
flowchart LR
    A["USGS Earthquake API<br/>(GeoJSON feed)"] -->|every 15 min| B["Python ETL<br/>extract"]
    B --> C[("raw.usgs_events<br/>every version, JSONB")]
    B --> D["transform<br/>clean / type / dedupe"]
    D -->|quality gate| E[("staging.earthquakes<br/>current batch")]
    E -->|upsert| F[("clean.earthquakes<br/>one row per event")]
    B -.->|run log| G[("ops.pipeline_runs")]
    F --> H["Metabase dashboard"]
    G --> H
```

| Layer | Table | What it holds |
|---|---|---|
| `raw` | `usgs_events` | Every version of every event exactly as the API sent it (JSONB). Append-only, never edited. |
| `staging` | `earthquakes` | The current batch after cleaning and type fixes. Rebuilt every run. |
| `clean` | `earthquakes` | One row per earthquake, latest version. This is what the dashboard reads. |
| `ops` | `pipeline_runs` | One row per run: status, row counts, errors. |

## Tech stack

- **Python 3.12**: extract, transform, load (`requests`, `psycopg 3`)
- **PostgreSQL 17**: layered schema with constraints, JSONB, upserts, `COPY` bulk loading
- **Docker Compose**: Postgres, Metabase, the ETL job, and the scheduler as one stack
- **Metabase**: dashboard with KPIs, map, trends, and pipeline health
- **SQL**: schema design, data quality constraints, dashboard queries

## Features

- **Idempotent loads.** Re-running the pipeline never creates duplicates. `raw` has a unique key on `(event_id, updated)`, and `clean` uses `INSERT ... ON CONFLICT DO UPDATE` that only overwrites when USGS sends a newer version.
- **Handles late updates.** USGS revises events after first publishing them (magnitude corrections, `automatic` → `reviewed`). Revised events get updated in place, and every version is kept in `raw` for auditing.
- **Data cleaning.** Fixes types (epoch-ms → UTC timestamps, numeric strings → numbers), normalizes text, NULLs out impossible values, and drops in-batch duplicates. Rows missing required fields are rejected and counted by reason.
- **Quality gate.** If more than 20% of a batch is rejected, the run fails and the clean table isn't touched.
- **Error handling.** API calls retry on timeouts, 429s, and 5xx errors with backoff. Permanent failures (404, bad JSON, wrong shape) fail fast. A failed run never leaves half-loaded data, because staging and clean load in one transaction.
- **Run logging.** Every run is recorded in `ops.pipeline_runs` with status, row counts, and error messages, and the dashboard shows how long it's been since the last successful run.
- **Scheduling.** A scheduler container runs the pipeline every 15 minutes, aligned to the clock, with no overlapping runs and a clean shutdown.
- **Housekeeping.** Raw JSON files older than 3 days are deleted automatically, since everything is already stored in Postgres.
- **No hardcoded credentials.** All config comes from environment variables in `.env`, which is gitignored.

## How I tested it

| Scenario | Result |
|---|---|
| Run the same data twice | 2nd run: 0 new, 0 updated, all unchanged (no duplicates) |
| USGS revises an event | Row updated in place, old version kept in `raw` |
| 80% of a batch is invalid | Run fails at the quality gate, clean table untouched, failure logged |
| API returns 404 or invalid JSON | Clean error, exit code 1, nothing loaded |
| Database is down | Run stops before calling the API, exit code 1 |
| Stop the scheduler mid-run | Finishes the current run, then exits cleanly |

## Quick start

**Requirements:** Docker Desktop

```bash
git clone https://github.com/Bornzine/usgs-quake-pipeline.git
cd usgs-quake-pipeline

# Create your .env and set a password (letters and numbers only)
cp .env.example .env          # Windows PowerShell: Copy-Item .env.example .env

# Start Postgres, Metabase, and the scheduler
docker compose up -d postgres metabase scheduler
```

- The schemas and tables are created automatically on first startup (`sql/init/`).
- The scheduler runs the pipeline right away, then every 15 minutes.
- Open Metabase at **http://localhost:3000**, finish the setup wizard, and add a PostgreSQL database with host `postgres`, port `5432`, database `quakes`, and the user/password from your `.env`.
- The dashboard queries are in [`metabase/dashboard_queries.sql`](metabase/dashboard_queries.sql).

**Useful commands**

```bash
docker compose run --rm etl              # run the pipeline once by hand
docker compose logs -f scheduler         # watch scheduled runs live
docker compose exec postgres psql -U quake_admin -d quakes   # open a SQL shell
```

## Project structure

```
usgs-quake-pipeline/
├── docker-compose.yml          # Postgres, Metabase, ETL, scheduler
├── .env.example                # config template (copy to .env)
├── etl/
│   ├── Dockerfile
│   ├── requirements.txt
│   └── pipeline/
│       ├── config.py           # settings from environment variables
│       ├── extract.py          # API call, retries, validation
│       ├── transform.py        # cleaning, typing, dedup
│       ├── load.py             # raw / staging / clean loads, run log
│       ├── db.py               # Postgres connections
│       ├── main.py             # runs one pipeline cycle
│       ├── scheduler.py        # runs main.py every 15 minutes
│       └── housekeeping.py     # deletes old raw files
├── sql/init/                   # schema created on first startup
├── metabase/
│   └── dashboard_queries.sql   # SQL behind each dashboard card
└── docs/images/                # screenshots
```

## Configuration

All settings live in `.env` (see `.env.example`).

| Variable | Default | What it does |
|---|---|---|
| `USGS_FEED_URL` | past-day feed | Which USGS feed to pull |
| `HTTP_TIMEOUT_SECONDS` | `30` | API timeout |
| `HTTP_MAX_RETRIES` | `3` | Retries for timeouts, 429, 5xx |
| `MAX_REJECT_RATIO` | `0.2` | Quality gate: fail the run above this reject rate |
| `SAVE_RAW_FILES` | `true` | Keep a local copy of each API response |
| `LOG_LEVEL` | `INFO` | Logging detail |
| `POSTGRES_*` | | Database connection (password required) |

## What I learned

- **Idempotency is a design decision, not a feature you add later.** The unique keys and the `ON CONFLICT ... WHERE newer` upsert are what make it safe to re-run anything at any time.
- **Keep raw data untouched.** Storing every API response in `raw` means if my cleaning logic has a bug, I can fix it and reprocess without re-pulling anything.
- **APIs don't always fail the way you expect.** USGS returned a success status with a non-JSON body for a bad URL. Validating the response shape caught it, where only checking the status code wouldn't have.
- **Clocks matter.** My PC's time zone was set wrong, which made Docker's clock 3 hours fast and quietly shifted every "last 24 hours" query. I found it because the pipeline's run times didn't match the newest event times.
- **Database IDs aren't gapless.** After an unclean shutdown, Postgres skipped ahead in its ID sequence. Nothing was wrong, but it's a good reminder not to rely on IDs being consecutive.
- **Docker practicalities:** containers find each other by service name (not `localhost`), images are snapshots so you rebuild after code changes, and volumes are what keep data alive between restarts.

## Roadmap

- [ ] Orchestrate with **Apache Airflow** (DAG with task-level retries and a UI)
- [ ] Move the staging → clean layer to **dbt** models with data tests
- [ ] Backfill older data through the USGS query API
- [ ] Normalize region names (`CA` vs `California`)
- [ ] Unit tests for the transform logic with `pytest`

## Data source

Earthquake data from the [U.S. Geological Survey Earthquake Hazards Program](https://earthquake.usgs.gov/earthquakes/feed/v1.0/geojson.php) (public domain).