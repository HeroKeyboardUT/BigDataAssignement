"""Aggregate: collapse the 1..N child tables to one credit profile per applicant, and place each
application on the calendar (SQL in DuckDB).

src/sql/transform/1*.sql is the only definition of the aggregates. `aggregate` runs the files as they
are; `aggregate_queries` turns them into plain queries over s_<table> (raw staging tables) and
g_<table> (aggregates built earlier), which the spark engine's gold layer and the incremental
mode (aggregates of a subset of customers) run over views of their own. The files are written in
the SQL DuckDB and Spark SQL share; the one dialect difference (days between two dates) arrives
through the {{application_offset_sql}} / {{outcome_offset_sql}} placeholders.
"""
from __future__ import annotations

import re

from hcdw.config import Settings, days_since_anchor_sql, get_settings
from hcdw.contract import AGG_TABLES
from hcdw.db import render_sql, run_sql_file, sql_files

_COMMENT = re.compile(r"--[^\n]*")
_CREATE = re.compile(r"CREATE\s+OR\s+REPLACE\s+TABLE\s+staging\.(\w+)\s+AS\s+(.*)", re.S | re.I)
_REF = re.compile(r"\bstaging\.(\w+)\b")


def aggregate(con, settings: Settings | None = None) -> dict[str, int]:
    params = (settings or get_settings()).sql_params
    for path in sql_files("transform", prefix="1"):
        run_sql_file(con, path, params)
    return {t: con.execute(f"SELECT COUNT(*) FROM staging.{t}").fetchone()[0] for t in AGG_TABLES}


def aggregate_queries(dialect: str = "duckdb") -> list[tuple[str, str]]:
    """(table, query) of every aggregate table in build order, reading s_<raw> and g_<aggregate>."""
    settings = get_settings()
    anchor = settings.anchor_date
    params = {
        **settings.sql_params,
        "application_offset_sql": days_since_anchor_sql("s.application_date", anchor, dialect),
        "outcome_offset_sql": days_since_anchor_sql("s.outcome_date", anchor, dialect),
    }
    out = []
    for path in sql_files("transform", prefix="1"):
        text = _COMMENT.sub("", render_sql(path.read_text(encoding="utf-8"), params))
        for stmt in filter(None, (s.strip() for s in text.split(";"))):
            m = _CREATE.match(stmt)
            if m is None:
                raise ValueError(f"{path.name}: aggregate files may hold only "
                                 f"'CREATE OR REPLACE TABLE staging.<table> AS <query>' statements")
            table, body = m.groups()
            out.append((table, _REF.sub(lambda r: ("g_" if r.group(1) in AGG_TABLES else "s_") + r.group(1), body)))
    if [t for t, _ in out] != list(AGG_TABLES):
        raise ValueError(f"src/sql/transform/1*.sql builds {[t for t, _ in out]}, the contract expects {AGG_TABLES}")
    return out
