"""USGS earthquake pipeline (ELT): Python extracts + loads raw data, dbt transforms + tests it.

start_run -> extract -> load_raw -> dbt_build -> finish_success -> housekeeping
mark_failed runs only if something fails and records it in ops.pipeline_runs.
"""
from datetime import timedelta

import pendulum
from airflow.sdk import dag, get_current_context, task

# Pipeline code is imported inside each task: this file is re-parsed every few
# seconds, so it must stay fast and not need a database connection.


@dag(
    schedule="*/15 * * * *",
    start_date=pendulum.datetime(2026, 12, 1, tz="UTC"),
    catchup=False,           # don't backfill missed intervals
    max_active_runs=1,       # never two runs at once
    default_args={"owner": "jasper", "retries": 1, "retry_delay": timedelta(minutes=1)},
    tags=["usgs", "elt", "dbt"],
    doc_md=__doc__,
)
def usgs_quake_pipeline():

    @task
    def start_run() -> int:
        from pipeline import steps
        return steps.start()

    # Not named `run_id`: Airflow reserves that name for its own run ID.
    @task(retries=3, retry_delay=timedelta(minutes=2))   # API hiccups are temporary
    def extract(pipeline_run_id: int) -> dict:
        from pipeline import steps
        return steps.extract_to_file(pipeline_run_id)

    @task
    def load_raw(info: dict) -> int:
        from pipeline import steps
        return steps.load_raw_from_file(info)

    @task.bash(retries=0)   # a failed data test won't fix itself on retry
    def dbt_build() -> str:
        return '"$DBT_BIN" source freshness && "$DBT_BIN" build'

    @task
    def finish_success(info: dict, rows_raw_new: int) -> None:
        from pipeline import steps
        stats = steps.dbt_stats(info["run_id"])
        steps.finish(info["run_id"], "success",
                     {"rows_extracted": info["rows_extracted"], "rows_raw_new": rows_raw_new, **stats})

    @task
    def housekeeping() -> int:
        from pipeline import steps
        return steps.housekeeping()

    @task(trigger_rule="one_failed", retries=0)
    def mark_failed() -> None:
        from pipeline import steps
        ctx = get_current_context()
        pipeline_run_id = ctx["ti"].xcom_pull(task_ids="start_run")
        if pipeline_run_id is None:
            raise RuntimeError("start_run never succeeded (is Postgres down?)")
        steps.finish(pipeline_run_id, "failed", {},
                     error=f"Airflow run {ctx['run_id']} failed; see task logs in the Airflow UI")
        raise RuntimeError(f"Pipeline run {pipeline_run_id} failed")   # make the Airflow run show red

    pipeline_run_id = start_run()
    info = extract(pipeline_run_id)
    rows_raw_new = load_raw(info)
    dbt = dbt_build()
    rows_raw_new >> dbt >> finish_success(info, rows_raw_new) >> housekeeping()
    [pipeline_run_id, info, rows_raw_new, dbt] >> mark_failed()


usgs_quake_pipeline()