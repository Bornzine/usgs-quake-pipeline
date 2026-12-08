USGS API → Python (extract + clean) → Postgres (raw → staging → clean) → Metabase dashboard
                    ↑
         runs automatically every 15 min (cron, then Airflow)
