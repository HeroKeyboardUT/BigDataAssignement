"""The staging contract: the tables every engine must produce, with the exact columns and types.

Everything after the contract (clean, load, quality, DSS, API, web) reads only these tables, so the
duckdb engine and the spark engine are interchangeable. The column types are not written down twice:
they are read from the DuckDB DDL (raw tables) and from running the DuckDB aggregation SQL on empty
staging tables (aggregate tables), so the contract cannot drift from the duckdb engine.
"""
from __future__ import annotations

from functools import lru_cache

import duckdb

from hcdw.config import SQL_DIR, get_settings
from hcdw.db import run_sql_file, sql_files

# Raw staging tables read after the contract (by clean, load, quality, API).
RAW_TABLES = ("application", "application_dates", "bureau")
# Every staging table filled from source files (RAW_TABLES and the history tables the aggregates read).
SOURCE_TABLES = (
    "application",
    "bureau",
    "bureau_balance",
    "previous_application",
    "installments_payments",
    "pos_cash_balance",
    "credit_card_balance",
    "application_dates",
)
# Lineage columns closing every SOURCE_TABLES table (01_staging.sql): where a row came from, not data.
LINEAGE_COLUMNS = ("_batch_id", "_source")
# Aggregate tables built by src/sql/transform/1*.sql.
AGG_TABLES = (
    "agg_bureau_balance",
    "agg_bureau",
    "agg_previous",
    "agg_installments",
    "agg_pos",
    "agg_cc",
    "agg_credit_profile",
    "application_calendar",
)
CONTRACT_TABLES = RAW_TABLES + AGG_TABLES


@lru_cache(maxsize=1)
def _schema() -> dict[str, tuple[tuple[str, str], ...]]:
    con = duckdb.connect()
    try:
        run_sql_file(con, SQL_DIR / "ddl" / "00_schemas.sql")
        run_sql_file(con, SQL_DIR / "ddl" / "01_staging.sql")
        params = get_settings().sql_params
        for path in sql_files("transform", prefix="1"):
            run_sql_file(con, path, params)
        rows = con.execute(
            """
            SELECT table_name, column_name, data_type FROM information_schema.columns
            WHERE table_schema = 'staging' ORDER BY table_name, ordinal_position
            """
        ).fetchall()
    finally:
        con.close()
    out: dict[str, list[tuple[str, str]]] = {}
    for table, col, dtype in rows:
        out.setdefault(table, []).append((col, dtype))
    return {t: tuple(cols) for t, cols in out.items()}


def staging_columns(table: str) -> tuple[tuple[str, str], ...]:
    """(column, DuckDB type) of every column of a staging table, lineage included, in declaration order."""
    schema = _schema()
    if table not in schema:
        raise KeyError(f"staging.{table} is not declared")
    return schema[table]


def columns(table: str) -> tuple[tuple[str, str], ...]:
    """(column, DuckDB type) of the data columns of a staging table, in declaration order: for a source
    table, every column but the lineage columns (those are set by the engine, never read from a file)."""
    cols = staging_columns(table)
    if table in SOURCE_TABLES:
        return tuple(c for c in cols if c[0] not in LINEAGE_COLUMNS)
    return cols


# Key that places a row of a staging table with its customer: bureau_balance and its aggregate have
# no SK_ID_CURR and follow their bureau credit; every other table carries SK_ID_CURR.
BUREAU_KEYED = ("bureau_balance", "agg_bureau_balance")


def key_of(table: str) -> str:
    return "sk_id_bureau" if table in BUREAU_KEYED else "sk_id_curr"
