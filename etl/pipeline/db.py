"""
Database connection helper. Every part of the pipeline gets its Postgres
connection from here, so connection settings live in one place.
"""
import psycopg

from pipeline.config import settings


def get_connection(autocommit: bool = False) -> psycopg.Connection:
    """
    Open a new Postgres connection.

    autocommit=False (default): changes are only saved when the transaction
    commits. Used for data loads, so a failure halfway rolls everything back.

    autocommit=True: every statement is saved immediately. Used for the run
    log, so a failed run is still recorded even when its data load rolls back.
    """
    return psycopg.connect(
        host=settings.postgres_host,
        port=settings.postgres_port,
        dbname=settings.postgres_db,
        user=settings.postgres_user,
        password=settings.postgres_password,
        connect_timeout=10,
        application_name="usgs-quake-etl",
        autocommit=autocommit,
    )