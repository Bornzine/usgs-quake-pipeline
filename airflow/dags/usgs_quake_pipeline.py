"""
### USGS earthquake pipeline

Pulls the USGS "past day" earthquake feed every 15 minutes, stores every
event version in `raw`, cleans the batch, and upserts it into `clean`.

**Tasks**
1. `start_run`: log the run in `ops.pipeline_runs` (fails fast if Postgres is down)
2. `extract`: call the USGS API, save the response to a JSON file
3. `load_raw`: store every event version in `raw.usgs_events`
4. `load_clean`: clean + quality gate, then staging + clean in one transaction
5. `finish_success`: mark the run `success` with row counts
6. `housekeeping`: delete raw JSON files older than the retention period
7. `mark_failed`: runs only if something failed; marks the run `failed`

The actual logic lives in `etl/pipeline/` and is shared with the non-Airflow
version (`python -m pipeline.main`). This file only defines order and retries.
"""
from datetime import timedelta

import pendulum
from airflow.sdk import dag, get_current_context, task

# Import pipeline code INSIDE each task, not up here. The DAG file is re-parsed
# every few seconds, so it should stay fast and not need a database connection.

default_args = {
    "owner": "jasper",
    "retries": 1,
    "retry_delay": timedelta(minutes=1),
}


@dag(
    dag_id="usgs_quake_pipeline",
    schedule="*/15 * * * *",           # every 15 minutes
    start_date=pendulum.datetime(2026, 12, 1, tz="UTC"),
    catchup=False,                      # don't backfill missed intervals
    max_active_runs=1,                  # never two runs at once
    default_args=default_args,
    tags=["usgs", "etl"],
    doc_md=__doc__,
)
def usgs_quake_pipeline():

    @task
    def start_run() -> int:
        from pipeline import steps
        return steps.start()

    # Note: the parameter can't be called `run_id`; Airflow reserves that name
    # for its own run ID and passes it to every task automatically.
    @task(retries=3, retry_delay=timedelta(minutes=2))  # API hiccups: retry this step only
    def extract(pipeline_run_id: int) -> dict:
        from pipeline import steps
        return steps.extract_to_file(pipeline_run_id)

    @task
    def load_raw(info: dict) -> int:
        from pipeline import steps
        return steps.load_raw_from_file(info)

    @task(retries=0)  # bad data won't fix itself on retry
    def load_clean(info: dict) -> dict:
        from pipeline import steps
        return steps.transform_and_load_clean(info)

    @task
    def finish_success(info: dict, rows_raw_new: int, clean: dict) -> None:
        from pipeline import steps
        steps.finish(
            info["run_id"],
            "success",
            {
                "rows_extracted": info["rows_extracted"],
                "rows_raw_new": rows_raw_new,
                "rows_rejected": clean["rows_rejected"],
                "rows_upserted": clean["inserted"] + clean["updated"],
            },
        )

    @task
    def housekeeping() -> int:
        from pipeline import steps
        return steps.housekeeping()

    @task(trigger_rule="one_failed", retries=0)
    def mark_failed() -> None:
        """Runs only when an upstream task failed. Records it in ops.pipeline_runs."""
        from pipeline import steps
        context = get_current_context()
        pipeline_run_id = context["ti"].xcom_pull(task_ids="start_run")
        if pipeline_run_id is None:
            raise RuntimeError("start_run never succeeded (is Postgres down?)")
        steps.finish(
            pipeline_run_id, "failed", {},
            error=f"Airflow run {context['run_id']} failed; see task logs in the Airflow UI",
        )
        # Fail on purpose so the whole Airflow run shows as failed (red)
        raise RuntimeError(f"Pipeline run {pipeline_run_id} failed; marked in ops.pipeline_runs")

    pipeline_run_id = start_run()
    info = extract(pipeline_run_id)
    rows_raw_new = load_raw(info)
    clean = load_clean(info)
    rows_raw_new >> clean               # raw is stored before clean is touched
    done = finish_success(info, rows_raw_new, clean)
    done >> housekeeping()

    [pipeline_run_id, info, rows_raw_new, clean] >> mark_failed()


usgs_quake_pipeline()