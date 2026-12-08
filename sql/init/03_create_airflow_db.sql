-- Runs ONCE, the first time the Postgres data volume is created.
-- Airflow keeps its own bookkeeping (DAG runs, task states, users) in this
-- separate database, apart from the pipeline's data.
CREATE DATABASE airflow;