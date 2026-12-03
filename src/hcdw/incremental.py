"""Incremental mode: the parts both engines share.

An incremental run adds one batch to what the published warehouse already holds, instead of building
from every batch again:

1. affected customers: every SK_ID_CURR in the batch; bureau_balance rows reach theirs through the
   bureau (SK_ID_BUREAU). Their SK_ID_BUREAUs are the affected keys of agg_bureau_balance.
2. the engine adds the batch to its state (storage warehouse: the staging tables of the published
   warehouse; storage lake, engine spark or duckdb: the lake) and recomputes the aggregates of the affected keys only,
   merged by key (`hcdw.contract.key_of`). Every aggregate is per customer (or per bureau credit), so this
   gives the very rows a backfill would.
3. clean and load run in full on the resulting contract.
4. the stored assessments of every other application are carried over from the published
   warehouse, and only the affected applications are graded again - unless the batch moved
   something every grade depends on (the income cap, the historical loans), then all are.
"""
from __future__ import annotations

from pathlib import Path

import duckdb
import pandas as pd

from hcdw.contract import AGG_TABLES, key_of
from hcdw.db import sql_literal_path
from hcdw.etl.aggregate import aggregate_queries
from hcdw.etl.extract import reader_sql
from hcdw.rules import native_kind, quote, typed_sql
from hcdw.source_files import Located

AFFECTED_TABLES = {"sk_id_curr": "_affected_customers", "sk_id_bureau": "_affected_bureaus"}


def affected(new_files: list[Located], live_dw: Path, rules: str = "v1") -> tuple[list[int], list[int]]:
    """(customers, bureau credits) whose aggregates the batch can change.

    Bureau credits come from the published warehouse's staging.bureau (part of the contract of both
    engines) plus the batch's own bureau rows. rules: the keys are read with the casts of that rule set."""
    con = duckdb.connect()
    try:
        con.execute(f"ATTACH {sql_literal_path(live_dw)} AS live (READ_ONLY)")
        customers, bureaus, bureau_rows = [], [], []
        for f in new_files:
            src = reader_sql(f.path)
            types = {r[0].lower(): (r[0], r[1]) for r in con.execute(f"DESCRIBE SELECT * FROM {src}").fetchall()}
            cols = {c: name for c, (name, _) in types.items()}
            key = {c: _key_sql(name, file_type, rules) for c, (name, file_type) in types.items()}.get
            if "sk_id_curr" in cols:
                customers.append(f"SELECT {key('sk_id_curr')} AS k FROM {src}")
            if f.table == "bureau" and "sk_id_bureau" in cols:
                bureau_rows.append(f"SELECT {key('sk_id_curr')} AS sk_id_curr, {key('sk_id_bureau')} AS sk_id_bureau "
                                   f"FROM {src}")
            if f.table == "bureau_balance":
                bureaus.append(f"SELECT {key('sk_id_bureau')} AS k FROM {src}")
            elif "sk_id_curr" not in cols:
                raise ValueError(f"{f.source}: rows without SK_ID_CURR cannot be placed by an incremental run")
        bureau = " UNION ALL ".join(["SELECT sk_id_curr, sk_id_bureau FROM live.staging.bureau", *bureau_rows])
        con.execute(f"CREATE TEMP TABLE b AS {bureau}")
        con.execute("CREATE TEMP TABLE c (k BIGINT)")
        for q in customers:
            con.execute(f"INSERT INTO c {q}")
        for q in bureaus:  # bureau_balance -> its customer through the bureau
            con.execute(f"INSERT INTO c SELECT b.sk_id_curr FROM ({q}) x JOIN b ON b.sk_id_bureau = x.k")
        cust = [r[0] for r in con.execute("SELECT DISTINCT k FROM c WHERE k IS NOT NULL ORDER BY k").fetchall()]
        con.execute("CREATE TEMP TABLE bb (k BIGINT)")
        for q in bureaus:
            con.execute(f"INSERT INTO bb {q}")
        con.execute("INSERT INTO bb SELECT sk_id_bureau FROM b WHERE sk_id_curr IN (SELECT k FROM c)")
        bur = [r[0] for r in con.execute("SELECT DISTINCT k FROM bb WHERE k IS NOT NULL ORDER BY k").fetchall()]
    finally:
        con.close()
    return cust, bur


def _key_sql(column: str, file_type: str, rules: str) -> str:
    """A key column of a delivered file as BIGINT, cast the way the rule set casts it."""
    if rules == "v2":
        return typed_sql(quote(column, "duckdb"), native_kind(file_type), "BIGINT", "duckdb")
    return f'TRY_CAST("{column}" AS BIGINT)'


def register_affected(con: duckdb.DuckDBPyConnection, customers: list[int], bureaus: list[int]) -> None:
    """Temp tables _affected_customers(sk_id_curr) and _affected_bureaus(sk_id_bureau) on `con`."""
    for (key, table), ids in zip(AFFECTED_TABLES.items(), (customers, bureaus)):
        con.register("_ids_df", pd.DataFrame({key: pd.Series(ids, dtype="int64")}))
        try:
            con.execute(f"CREATE OR REPLACE TEMP TABLE {table} AS SELECT * FROM _ids_df")
        finally:
            con.unregister("_ids_df")


def aggregate_affected(con: duckdb.DuckDBPyConnection, raw: dict[str, str]) -> list[str]:
    """DuckDB: the aggregates of the affected keys (after register_affected), as temp tables g_<aggregate>.

    raw: staging table -> the relation holding its rows (staging.<table>, or the lake's silver). Runs the
    aggregate queries of src/sql/transform/1*.sql over views of those rows restricted to the affected keys
    (s_<raw>) and over the subset results built so far (g_<aggregate>). Returns the aggregate tables in
    build order."""
    for table, relation in raw.items():
        key = key_of(table)
        con.execute(f"CREATE OR REPLACE TEMP VIEW s_{table} AS SELECT * FROM {relation} "
                    f"WHERE {key} IN (SELECT {key} FROM {AFFECTED_TABLES[key]})")
    built = []
    for table, query in aggregate_queries("duckdb"):
        con.execute(f"CREATE OR REPLACE TEMP TABLE g_{table} AS {query}")
        built.append(table)
    return built


def merge_aggregates_duckdb(con: duckdb.DuckDBPyConnection) -> dict[str, int]:
    """Engine duckdb, storage warehouse: recompute the aggregates of the affected keys from staging and
    merge them in by key (aggregate_affected)."""
    raw = {r[0] for r in con.execute("SELECT table_name FROM duckdb_tables() WHERE schema_name = 'staging'").fetchall()}
    # quarantined rows are not customer data
    tables = aggregate_affected(con, {t: f"staging.{t}" for t in sorted(raw - set(AGG_TABLES) - {"quarantine"})})
    counts = {}
    for table in tables:
        key = key_of(table)
        con.execute(f"DELETE FROM staging.{table} WHERE {key} IN (SELECT {key} FROM {AFFECTED_TABLES[key]})")
        con.execute(f"INSERT INTO staging.{table} BY NAME SELECT * FROM g_{table}")
        counts[table] = con.execute(f"SELECT COUNT(*) FROM staging.{table}").fetchone()[0]
    return counts


def carry_assessments(con: duckdb.DuckDBPyConnection, live_dw: Path) -> int:
    """Copy the stored assessments and rule hits of every unaffected application from the published
    warehouse into the one being built (after load). Returns the assessments copied."""
    from dss.score import ASSESSMENT_COLUMNS, HIT_COLUMNS

    con.execute(f"ATTACH {sql_literal_path(live_dw)} AS live_dw (READ_ONLY)")
    try:
        keep = "WHERE application_id NOT IN (SELECT sk_id_curr FROM _affected_customers)"
        for table, cols in (("fact_risk_assessment", ASSESSMENT_COLUMNS), ("fact_rule_hit", HIT_COLUMNS)):
            names = ", ".join(cols)
            con.execute(f"INSERT INTO dw.{table} ({names}) SELECT {names} FROM live_dw.dw.{table} {keep}")
        return con.execute("SELECT COUNT(*) FROM dw.fact_risk_assessment").fetchone()[0]
    finally:
        con.execute("DETACH live_dw")


def live_income_cap(live_dw: Path) -> float | None:
    from dss.policy import income_cap

    con = duckdb.connect(str(live_dw), read_only=True)
    try:
        return income_cap(con)
    finally:
        con.close()
