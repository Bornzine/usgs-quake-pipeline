-- Runs ONCE, the first time the Postgres data volume is created.
-- Metabase stores its own settings (users, questions, dashboards) in this
-- separate database, so they survive container restarts and stay apart
-- from the pipeline's data.
CREATE DATABASE metabase_app;