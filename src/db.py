"""Database connections, table fetching, and ETL-health logging.

Report-agnostic. SQL templates live in ``src/queries.py`` (shared base) and in
each report's own ``queries.py`` (report-specific additions).
"""

import pandas as pd
import pyodbc

from src.queries import BASE_TEMPLATES


def get_pyodbc_connection(conn_cfg):
    """Open a pyodbc connection from a connection-config dict.

    Expects keys: driver, server, database, trusted_connection.
    """
    return pyodbc.connect(
        driver=conn_cfg["driver"],
        server=conn_cfg["server"],
        database=conn_cfg["database"],
        trusted_connection=conn_cfg["trusted_connection"],
    )


def get_engine(conn_cfg):
    """Return a SQLAlchemy engine from a connection-config dict.

    Expects keys: driver, server, database, trusted_connection. Used by reports
    that upsert into their own helper tables.
    """
    from sqlalchemy import create_engine

    driver = conn_cfg["driver"].strip("{}").replace(" ", "+")
    url = (
        f"mssql+pyodbc://{conn_cfg['server']}/{conn_cfg['database']}"
        f"?driver={driver}&trusted_connection={conn_cfg['trusted_connection']}"
    )
    return create_engine(url, fast_executemany=True)


def get_connection(config):
    """Open a pyodbc connection to the main source database (config['database'])."""
    return get_pyodbc_connection(config["database"])


def _build_location_filter(locations):
    escaped_locations = [location.replace("'", "''") for location in locations]
    return ", ".join(f"'{location}'" for location in escaped_locations)


def fetch_tables(conn, locations, templates=BASE_TEMPLATES):
    """Execute every SQL template and return a dict of DataFrames keyed by name.

    ``templates`` defaults to the shared ``BASE_TEMPLATES``; a report passes its
    own dict (base + extras) to fetch additional tables in one call.
    """
    if isinstance(locations, str):
        locations = [locations]

    location_filter = _build_location_filter(locations)
    results = {}
    for name, template in templates.items():
        sql = template.format(location_filter=location_filter)
        results[name] = pd.read_sql_query(sql, conn)

    # The inventory read is a staging table (infor.item_location_stg) that is
    # reloaded with each snapshot. Fail the run rather than report every
    # item as Not Matched if it comes back empty (mid-reload or a failed load).
    if "inventory" in results and results["inventory"].empty:
        raise RuntimeError(
            "The inventory read (PLMPreprocessorShared.infor.item_location_stg) "
            f"returned no active rows for {', '.join(locations)}; the staging "
            "table may be mid-reload or its last load failed."
        )
    return results


# ── ETL Health tracking ──────────────────────────────────────


def insert_etl_health(
    config,
    *,
    source_file_path,
    last_run_time,
    task_status,
    row_count,
    duration,
    package_path,
    log_file_path,
    error_message,
):
    """Insert a row into [<schema>].[<table>] on the ETL-health server.

    Uses a *separate* connection from the main source-data database.
    """
    etl = config["etl_health"]
    conn = pyodbc.connect(
        driver=etl["driver"],
        server=etl["server"],
        database=etl["database"],
        trusted_connection=etl["trusted_connection"],
    )
    sql = (
        f"INSERT INTO [{etl['schema']}].[{etl['table']}] "
        "([ProcessName], [ProcessID], [SourceFilePath], [LastRunTime], "
        "[TargetTableName], [TaskStatus], [RowCount], [Duration], [PackagePath], "
        "[LogFilePath], [STGTableName], [ProcessFrequency], [Error]) "
        "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)"
    )
    params = (
        etl["process_name"],
        etl["process_id"],
        source_file_path or "",
        last_run_time,
        "Not Applicable",
        task_status,
        row_count,
        duration,
        package_path,
        log_file_path or "",
        "Not Applicable",
        etl["process_frequency"],
        error_message,
    )
    try:
        cursor = conn.cursor()
        cursor.execute(sql, params)
        conn.commit()
        print(f"ETL Health logged — {task_status}")
    finally:
        conn.close()


def last_etl_success_since(config, since):
    """Return the latest SUCCESS ``LastRunTime`` of this process at/after *since*.

    Returns None when there is none. *since* is a naive local datetime, matching
    how ``insert_etl_health`` writes ``LastRunTime``. Lets a once-a-day feed that
    is scheduled more often skip the rest of the day once it has loaded.
    """
    etl = config["etl_health"]
    conn = get_pyodbc_connection(etl)
    sql = (
        f"SELECT MAX([LastRunTime]) FROM [{etl['schema']}].[{etl['table']}] "
        "WHERE [ProcessID] = ? AND [TaskStatus] = 'SUCCESS' AND [LastRunTime] >= ?"
    )
    try:
        return conn.cursor().execute(sql, etl["process_id"], since).fetchone()[0]
    finally:
        conn.close()
