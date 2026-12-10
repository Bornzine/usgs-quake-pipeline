# Official Airflow image + dbt in its own virtualenv (so their dependencies can't clash)
FROM apache/airflow:3.4.0
RUN python -m venv /opt/airflow/dbt_venv \
 && /opt/airflow/dbt_venv/bin/pip install --no-cache-dir "dbt-core==1.12.8" "dbt-postgres==1.11.0"
ENV DBT_BIN=/opt/airflow/dbt_venv/bin/dbt