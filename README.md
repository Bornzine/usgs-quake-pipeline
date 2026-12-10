# USGS Earthquake Data Pipeline

An ELT pipeline that pulls live earthquake data from the USGS API every 15 minutes, loads it raw into PostgreSQL, and transforms it with **dbt** into tested, deduplicated tables that feed a Metabase dashboard. **Apache Airflow** orchestrates it, and everything runs in Docker.

![Dashboard](docs/images/dashboard.png)

## Architecture

```mermaid
flowchart LR
    AF["Apache Airflow<br/>every 15 min"] -.->|orchestrates| P
    A["USGS API<br/>(GeoJSON)"] --> P["Python<br/>extract + load"]
    P --> R[("raw.usgs_events<br/>every version, JSONB")]
    R --> S["dbt: stg_usgs_events<br/>typed, cleaned, flagged"]
    S -->|"quality gate<br/>(19 tests)"| F[("dbt: fct_earthquakes<br/>1 row per quake, incremental")]
    F --> D[("dbt: agg_daily_earthquakes")]
    P -.->|run log| O[("ops.pipeline_runs")]
    F --> M["Metabase dashboard"]
    O --> M
```

| Layer | Object | Built by | What it holds |
|---|---|---|---|
| `raw` | `usgs_events` | Python | Every version of every event exactly as the API sent it (JSONB). Append-only. |
| `analytics` | `stg_usgs_events` | dbt (view) | Typed and cleaned; unusable rows kept but flagged with a reason |
| `analytics` | `fct_earthquakes` | dbt (incremental) | One row per earthquake, latest version. What the dashboard reads. |
| `analytics` | `agg_daily_earthquakes` | dbt (table) | Daily counts and magnitudes |
| `ops` | `pipeline_runs` | Python | One row per run: status, row counts, errors |

## Airflow DAG

![Airflow DAG](docs/images/airflow_dag.png)

`start_run → extract → load_raw → dbt_build → finish_success → housekeeping`, with `mark_failed` running only if something fails.

| Task | What it does | Retries |
|---|---|---|
| `start_run` | Logs the run; fails fast if Postgres is down | 1 |
| `extract` | Calls the USGS API, saves the response to a file | 3 (API hiccups are temporary) |
| `load_raw` | Stores every event version in `raw` | 1 |
| `dbt_build` | `dbt source freshness` then `dbt build` (models + tests in dependency order) | 0 (failed tests won't fix themselves) |
| `finish_success` / `mark_failed` | Records the outcome and row counts in `ops.pipeline_runs` | 1 / 0 |
| `housekeeping` | Deletes raw JSON files older than 3 days | 1 |

## dbt

- **Staging (`stg_usgs_events`):** parses the JSON with safe casts (bad values become NULL instead of crashing), converts epoch-ms to timestamps, NULLs physically impossible values, and flags rows missing a time or location with a `reject_reason`.
- **Fact (`fct_earthquakes`):** incremental, so each run only processes event versions that arrived since the last run. Keeps the latest version per event (`row_number()`), never goes back to an older one, and adds a normalized `region` using a seed (`"CA"` → `"California"`).
- **Tests (19):** unique and not-null keys, value ranges via a custom reusable `in_range` test, no future-dated events, accepted review statuses, and a **reject-rate quality gate**: if more than 20% of a load is unusable, dbt skips the fact table, so the dashboard never sees a bad batch.
- **Freshness:** warns if no new raw data arrives for 30 minutes, errors after 2 hours.

## Tech stack

- **Python 3.12**: extract and load (`requests`, `psycopg 3`), retries, validation, run logging
- **Apache Airflow 3.4**: orchestration, per-task retries, failure handling, run history UI
- **dbt 1.12 (dbt-postgres)**: SQL transformations, incremental models, data tests, seeds, freshness
- **PostgreSQL 17**: JSONB raw layer, constraints, `COPY` bulk loading
- **Docker Compose**: Postgres, Metabase, and Airflow (with dbt in its own virtualenv) as one stack
- **Metabase**: dashboard with KPIs, map, trends, and pipeline health

## How I tested it

| Scenario | Result |
|---|---|
| Same data loaded twice | 0 rows changed the second time (no duplicates) |
| USGS revises an event | dbt processes only the changed rows (`INSERT 0 3`); row updated in place, old version kept in `raw` |
| 80% of a batch is invalid | Reject-rate test fails, dbt skips the fact table, `mark_failed` logs it, the Airflow run shows red, dashboard untouched |
| Fresh install (empty `raw`) | dbt build passes |
| API 404 / invalid JSON, database down | Clean failure, nothing loaded |
| **dbt vs. the original Python pipeline, on ~1,000 real events** | Every row matched, except 4 depths off by 0.001: a floating-point rounding bug in the Python version (`6.4075` stored as `6.40749…` rounds down). dbt's exact-decimal result is the correct one. |

## Quick start

**Requirements:** Docker Desktop (at least 4 GB of memory for Docker)

```bash
git clone https://github.com/Bornzine/usgs-quake-pipeline.git
cd usgs-quake-pipeline
cp .env.example .env          # Windows PowerShell: Copy-Item .env.example .env
                              # then set the passwords and AIRFLOW_JWT_SECRET (letters and numbers)
docker compose up -d --build  # Postgres, Metabase, Airflow (+ dbt)
```

- Schemas and the Airflow and Metabase databases are created on first startup (`sql/init/`).
- **Airflow:** http://localhost:8080, log in with `AIRFLOW_ADMIN_USER` / `AIRFLOW_ADMIN_PASSWORD`, unpause `usgs_quake_pipeline`.
- **Metabase:** http://localhost:3000, add a PostgreSQL database (host `postgres`, port `5432`, database `quakes`, schemas `analytics` and `ops`). Card queries are in [`metabase/dashboard_queries.sql`](metabase/dashboard_queries.sql).

```bash
docker compose exec airflow-scheduler bash -c '"$DBT_BIN" build'   # run dbt by hand
docker compose exec postgres psql -U quake_admin -d quakes           # SQL shell
docker compose run --rm etl                                          # original all-Python ETL, no Airflow/dbt
```

## Project structure

```
usgs-quake-pipeline/
├── docker-compose.yml
├── .env.example
├── airflow/
│   ├── Dockerfile                  # official Airflow image + dbt
│   └── dags/usgs_quake_pipeline.py # task order, schedule, retries
├── dbt/
│   ├── models/staging/             # stg_usgs_events
│   ├── models/marts/               # fct_earthquakes, agg_daily_earthquakes
│   ├── tests/                      # quality gate, no-future-events, custom in_range test
│   ├── seeds/region_aliases.csv
│   └── macros/                     # safe_numeric, epoch_ms
├── etl/pipeline/                   # Python: extract, load, run logging (+ original ETL path)
├── sql/init/                       # raw/ops schemas, Airflow + Metabase databases
├── metabase/dashboard_queries.sql
└── docs/images/
```

## What I learned

- **ETL vs. ELT.** I built this first as all-Python ETL, then moved the transform into dbt. Loading raw first meant dbt could rebuild the full history the moment it was added.
- **Validate a rewrite against the original.** Comparing dbt to my Python pipeline row by row on real data caught a floating-point rounding bug I'd never have noticed otherwise.
- **Idempotency is a design decision.** Unique keys, the "only replace with a newer version" rule, and incremental models make every step safe to re-run.
- **In Airflow, pass references, not data.** Tasks run in separate processes, so they hand each other a file path and row counts, not the payload.
- **Container users matter.** My first Airflow run failed with `PermissionError` because a root container had created the data folder that Airflow's non-root user needed. The task log pointed straight at it.
- **Read the framework's rules.** `run_id` is reserved in Airflow; testing the DAG locally caught it before it ever reached Docker.
- **Clocks matter.** A wrong time zone made Docker's clock 3 hours fast and quietly shifted every "last 24 hours" query.

## Roadmap

- [x] Orchestrate with Apache Airflow
- [x] Move the transform layer to dbt, with data tests
- [ ] Backfill older data through the USGS query API
- [ ] `pytest` unit tests for the Python extract/load code
- [ ] dbt docs site with the lineage graph

## Data source

Earthquake data from the [U.S. Geological Survey Earthquake Hazards Program](https://earthquake.usgs.gov/earthquakes/feed/v1.0/geojson.php) (public domain).