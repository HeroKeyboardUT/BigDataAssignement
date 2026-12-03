"""`hcdw parity`: two warehouses built from the same data must hold the same data, whichever engine
(duckdb, spark), data rules or mode (backfill, incremental) built them.

Compares every table of `staging` and of `dw`:
- staging.quarantine only when both warehouses were built with the shared rules (meta.build_info.rules v2):
  rules v1 never quarantines.
- Rows are matched on their row key (KEYS; dw: the primary key, or the business key of a dimension whose
  primary key is a surrogate). A table without a key, or whose key repeats in either warehouse (the
  history tables, the quarantine), is compared as a multiset of whole rows.
- dw surrogate keys (SURROGATE_KEYS) are numbers the load assigns; they are left out, and a foreign key to
  one is replaced by the business key of the row it points to.
- _batch_id (lineage) is compared as the rank of the batch, not its id: each landing area names its own
  batches. scored_at and built_at (when, not what) are ignored.
- Every column must be equal, except DOUBLE columns of matched rows, which may differ by a relative 1e-9
  (both engines sum floating-point numbers in a different order, which moves the last bits).

compare_lakes does the same for two lakes (pipeline.storage lake, hcdw.lake), layer by layer: every folder of
bronze, silver, quarantine and gold that holds Parquet files (a table without a row in a layer has no
partition there), columns matched by name, _batch_id as the batch rank (bronze, silver, quarantine: the
partition folder), _ingested_at (when, not what) ignored, gold in the contract types. It reads every
partition present, committed or not; the commit log (_commits.json) is not compared.
"""
from __future__ import annotations

import json
import shutil
from pathlib import Path

import duckdb

from hcdw.contract import AGG_TABLES, key_of
from hcdw.db import sql_literal_path
from hcdw.lake import LAYERS, PARTITIONED, contract_select, has_parquet, has_partitions, read_partitioned

REL_TOL = 1e-9
# Row key of the staging tables that have one; any other staging table is compared row by row as a multiset.
KEYS = {"application": ["sk_id_curr"], "application_dates": ["sk_id_curr"], "application_clean": ["sk_id_curr"],
        "bureau": ["sk_id_bureau"], "previous_application": ["sk_id_prev"],
        **{t: [key_of(t)] for t in AGG_TABLES}}
# dw dimensions whose primary key is a surrogate number (src/sql/transform/2x_*.sql, ROW_NUMBER); their
# business key is their UNIQUE constraint (02_dimensions.sql). dim_time's date_key is the date (yyyymmdd).
SURROGATE_KEYS = {"dim_customer": "customer_key", "dim_credit_history": "credit_history_key",
                  "dim_contract": "contract_key", "dim_region": "region_key",
                  "dim_bureau_category": "bureau_category_key"}
IGNORED = {"scored_at", "built_at"}  # when an assessment / a build was made, not what it says
FLOATS = ("DOUBLE", "FLOAT", "REAL")


def _q(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def _tables(con, db: str, schema: str) -> set[str]:
    return {r[0] for r in con.execute("SELECT table_name FROM duckdb_tables() WHERE database_name = ? AND schema_name = ?",
                                      [db, schema]).fetchall()}


def _rules(con, db: str) -> str | None:
    """The data rules the warehouse was built with (meta.build_info), None when it does not say."""
    if "build_info" not in _tables(con, db, "meta"):
        return None
    row = con.execute(f"SELECT rules FROM {db}.meta.build_info").fetchone()
    return row[0] if row else None


def _constraints(con, db: str, table: str, kind: str) -> list[tuple[list[str], str | None, list[str]]]:
    return [(list(cols), ref, list(ref_cols or [])) for cols, ref, ref_cols in con.execute(
        "SELECT constraint_column_names, referenced_table, referenced_column_names FROM duckdb_constraints() "
        "WHERE database_name = ? AND schema_name = 'dw' AND table_name = ? AND constraint_type = ? "
        "ORDER BY constraint_index", [db, table, kind]).fetchall()]


def _business_key(con, db: str, dim: str) -> list[str]:
    return _constraints(con, db, dim, "UNIQUE")[0][0]


def _staging_view(con, db: str, table: str) -> str:
    """staging.<table> of `db`, with _batch_id replaced by the rank of the batch among the table's batches."""
    view = f"_{db}_staging_{table}"
    cols = [r[0] for r in con.execute(f"DESCRIBE {db}.staging.{_q(table)}").fetchall()]
    rank = ("" if "_batch_id" not in cols else
            " REPLACE (CASE WHEN _batch_id IS NOT NULL THEN DENSE_RANK() OVER "
            "(PARTITION BY _batch_id IS NULL ORDER BY _batch_id) END AS _batch_id)")
    con.execute(f"CREATE OR REPLACE TEMP VIEW {view} AS SELECT *{rank} FROM {db}.staging.{_q(table)}")
    return view


def _dw_view(con, db: str, table: str) -> tuple[str, list[str] | None]:
    """dw.<table> of `db` without surrogate keys (a foreign key to one becomes the business key of its row,
    as <column>__<key column>), and the key to match its rows on (None: no key)."""
    view = f"_{db}_dw_{table}"
    drop, joins, extra = [], [], []
    if table in SURROGATE_KEYS:
        drop.append(SURROGATE_KEYS[table])
    for i, (cols, ref, ref_cols) in enumerate(_constraints(con, db, table, "FOREIGN KEY")):
        if ref in SURROGATE_KEYS and cols and ref_cols == [SURROGATE_KEYS[ref]] and ref != table:
            (col,) = cols
            drop.append(col)
            joins.append(f"LEFT JOIN {db}.dw.{ref} AS d{i} ON t.{col} = d{i}.{ref_cols[0]}")
            extra += [f"d{i}.{k} AS {col}__{k}" for k in _business_key(con, db, ref)]
    select = ", ".join([f"t.*{' EXCLUDE (' + ', '.join(drop) + ')' if drop else ''}", *extra])
    con.execute(f"CREATE OR REPLACE TEMP VIEW {view} AS SELECT {select} FROM {db}.dw.{table} AS t {' '.join(joins)}")
    if table in SURROGATE_KEYS:
        return view, _business_key(con, db, table)
    pk = _constraints(con, db, table, "PRIMARY KEY")
    return view, (pk[0][0] if pk else None)


def _unique(con, rel: str, keys: list[str]) -> bool:
    cols = ", ".join(keys)
    return con.execute(f"SELECT COUNT(*) = COUNT(DISTINCT ({cols})) FROM {rel}").fetchone()[0]


def _compare(con, label: str, rel_a: str, rel_b: str, keys: list[str] | None) -> dict:
    left = con.execute(f"DESCRIBE SELECT * FROM {rel_a}").fetchall()
    right = con.execute(f"DESCRIBE SELECT * FROM {rel_b}").fetchall()
    left, right = [(r[0], r[1]) for r in left], [(r[0], r[1]) for r in right]
    if left != right:
        return {"table": label, "passed": False, "detail": f"columns differ: {left} vs {right}"}
    n_a = con.execute(f"SELECT COUNT(*) FROM {rel_a}").fetchone()[0]
    n_b = con.execute(f"SELECT COUNT(*) FROM {rel_b}").fetchone()[0]
    compared = [(c, t) for c, t in left if c not in IGNORED]
    if keys and _unique(con, rel_a, keys) and _unique(con, rel_b, keys):
        on = " AND ".join(f"x.{k} IS NOT DISTINCT FROM y.{k}" for k in keys)
        unmatched = sum(con.execute(f"SELECT COUNT(*) FROM {p} x ANTI JOIN {q} y ON {on}").fetchone()[0]
                        for p, q in ((rel_a, rel_b), (rel_b, rel_a)))
        diffs = {}
        for col, dtype in compared:
            if col in keys:
                continue
            c = _q(col)
            if dtype in FLOATS:
                # COALESCE: with one side NULL the tolerance test is NULL, which would hide the difference.
                same = (f"x.{c} IS NOT DISTINCT FROM y.{c} OR COALESCE(ABS(x.{c} - y.{c}) "
                        f"<= {REL_TOL} * GREATEST(ABS(x.{c}), ABS(y.{c}), 1), FALSE)")
            else:
                same = f"x.{c} IS NOT DISTINCT FROM y.{c}"
            n = con.execute(f"SELECT COUNT(*) FROM {rel_a} x JOIN {rel_b} y ON {on} WHERE NOT ({same})").fetchone()[0]
            if n:
                diffs[col] = int(n)
        passed = n_a == n_b and unmatched == 0 and not diffs
        matched = ", ".join(keys)
        detail = "identical" if passed else f"rows {n_a} vs {n_b}, unmatched keys {unmatched}, differing columns {diffs}"
    else:  # no row key: the same rows, each as many times
        cols = ", ".join(_q(c) for c, _ in compared)
        only = [con.execute(f"SELECT COUNT(*) FROM (SELECT {cols} FROM {p} EXCEPT ALL SELECT {cols} FROM {q})").fetchone()[0]
                for p, q in ((rel_a, rel_b), (rel_b, rel_a))]
        passed = n_a == n_b and not any(only)
        matched = "whole rows"
        detail = "identical" if passed else f"rows {n_a} vs {n_b}, {only[0]} rows only in a, {only[1]} rows only in b"
    return {"table": label, "passed": passed, "rows": int(n_a), "matched_on": matched, "detail": detail}


def compare_warehouses(path_a: Path, path_b: Path) -> dict:
    """Compare warehouse files a and b (see the module doc). Returns {passed, checks: [...]}."""
    con = duckdb.connect()
    try:
        con.execute(f"ATTACH {sql_literal_path(path_a)} AS a (READ_ONLY)")
        con.execute(f"ATTACH {sql_literal_path(path_b)} AS b (READ_ONLY)")
        checks = []
        both_v2 = _rules(con, "a") == _rules(con, "b") == "v2"
        for schema in ("staging", "dw"):
            found = {db: _tables(con, db, schema) for db in ("a", "b")}
            for table in sorted(found["a"] | found["b"]):
                label = f"{schema}.{table}"
                if schema == "staging" and table == "quarantine" and not both_v2:
                    continue  # rules v1 never quarantines
                if not all(table in t for t in found.values()):
                    checks.append({"table": label, "passed": False, "detail": "missing in one warehouse"})
                elif schema == "staging":
                    checks.append(_compare(con, label, _staging_view(con, "a", table), _staging_view(con, "b", table),
                                           KEYS.get(table)))
                else:
                    (view_a, keys), (view_b, _) = _dw_view(con, "a", table), _dw_view(con, "b", table)
                    checks.append(_compare(con, label, view_a, view_b, keys))
        scored = [con.execute(f"SELECT COUNT(*) FROM {db}.dw.fact_risk_assessment").fetchone()[0]
                  if "fact_risk_assessment" in _tables(con, db, "dw") else 0 for db in ("a", "b")]
        if any(scored) and not all(scored):  # said plainly: the row comparison alone reads like a data difference
            checks.append({"table": "dw.fact_risk_assessment", "passed": False,
                           "detail": f"scored in one warehouse only ({scored[0]} vs {scored[1]} rows)"})
    finally:
        con.close()
    return {"passed": all(c["passed"] for c in checks), "checks": checks}


def _lake_view(con, lake: Path, layer: str, name: str, tag: str) -> str:
    """One folder of a lake as a view: columns in name order, _batch_id as the batch rank, without _ingested_at;
    gold in the contract types."""
    folder = Path(lake) / layer / name
    if layer in PARTITIONED:  # every batch; the batch is the partition folder
        rel = read_partitioned(folder)
    else:
        rel = f"read_parquet({sql_literal_path(folder / '*.parquet')}, union_by_name = true)"
    if layer == "gold":
        rel = f"(SELECT {contract_select(name)} FROM {rel})"
    cols = sorted(r[0] for r in con.execute(f"DESCRIBE SELECT * FROM {rel}").fetchall() if r[0] != "_ingested_at")
    select = [("CASE WHEN _batch_id IS NOT NULL THEN DENSE_RANK() OVER (PARTITION BY _batch_id IS NULL "
               "ORDER BY _batch_id) END AS _batch_id") if c == "_batch_id" else _q(c) for c in cols]
    view = f"_{tag}_{layer}_{name}"
    con.execute(f"CREATE OR REPLACE TEMP VIEW {view} AS SELECT {', '.join(select)} FROM {rel}")
    return view


def compare_lakes(lake_a: Path, lake_b: Path) -> dict:
    """Compare two lakes folder by folder, every layer (see the module doc). Returns {passed, checks: [...]}."""
    con = duckdb.connect()
    try:
        checks = []
        for layer in LAYERS:
            holds = has_partitions if layer in PARTITIONED else has_parquet
            found = [{p.name for p in (Path(lake) / layer).iterdir() if p.is_dir() and holds(p)}
                     if (Path(lake) / layer).is_dir() else set() for lake in (lake_a, lake_b)]
            for name in sorted(found[0] | found[1]):
                label = f"{layer}/{name}"
                if not all(name in f for f in found):
                    checks.append({"table": label, "passed": False, "detail": "missing in one lake"})
                    continue
                keys = None if layer in ("bronze", "quarantine") else [key_of(name)] if layer == "gold" else KEYS.get(name)
                checks.append(_compare(con, label, _lake_view(con, lake_a, layer, name, "a"),
                                       _lake_view(con, lake_b, layer, name, "b"), keys))
    finally:
        con.close()
    return {"passed": bool(checks) and all(c["passed"] for c in checks), "checks": checks}


def split_new_customers(src_dirs: list[Path], out: Path, share: float) -> tuple[Path, Path]:
    """Split Kaggle-named sources into base/ (everything else) and new/ (a hash sample of `share` of the
    new applications, with all their history), as two deliveries a source system could make."""
    from hcdw.bench import customer_subset, kaggle_files
    from hcdw.etl.extract import reader_sql

    base, new = Path(out) / "base", Path(out) / "new"
    done = Path(out) / ".done"
    key = json.dumps({"sources": [str(Path(d).resolve()) for d in src_dirs], "share": share})
    if done.exists() and done.read_text() == key:
        return base, new
    shutil.rmtree(base, ignore_errors=True)
    shutil.rmtree(new, ignore_errors=True)
    files = kaggle_files(src_dirs)
    con = duckdb.connect()
    con.execute("SET preserve_insertion_order = false")
    try:
        con.execute(f"CREATE TEMP TABLE new_ids AS SELECT CAST(SK_ID_CURR AS BIGINT) AS k "
                    f"FROM {reader_sql(files['application_test'])} "
                    f"WHERE hash(CAST(SK_ID_CURR AS BIGINT)) % 10000 < {int(round(share * 10_000))}")
        is_new = "CAST(SK_ID_CURR AS BIGINT) IN (SELECT k FROM new_ids)"
        customer_subset(con, files, f"NOT ({is_new})", base)
        customer_subset(con, files, is_new, new)
    finally:
        con.close()
    done.write_text(key)
    return base, new


def incremental_parity(src_dirs: list[Path], work: Path, engine: str, share: float = 0.1,
                       model_dir: Path | None = None) -> dict:
    """Deliver the same two batches (base, then new customers) through the worker twice: once with
    backfill runs, once with the second run incremental; the two warehouses must be the same."""
    import shutil

    from hcdw import landing
    from hcdw.config import get_settings
    from hcdw.source_files import find_sources
    from hcdw.worker import process_next

    work = Path(work)
    base, new = split_new_customers(src_dirs, work / "split", share)
    catalog = get_settings().sources
    runs, dws = {}, {}
    for mode in ("backfill", "incremental"):
        d = work / mode
        shutil.rmtree(d, ignore_errors=True)
        paths = {"landing_dir": d / "landing", "ops_dir": d / "ops", "dw_path": d / "hc.duckdb",
                 "lake_dir": d / "lake", "model_dir": model_dir}
        d.mkdir(parents=True)
        for folder, run_mode in ((base, "backfill"), (new, mode)):
            landing.land([(f.source, f.path) for f in find_sources([folder], catalog)], paths["landing_dir"])
            run = process_next(engine, mode=run_mode, **paths)
            if run["status"] != "published" or run["mode"] != run_mode:
                raise RuntimeError(f"{mode} run of {folder.name}: {run['status']} as {run['mode']} ({run.get('reason')})")
        runs[mode] = {k: run.get(k) for k in ("mode", "duration_sec", "affected", "stages")}
        runs[mode]["scoring"] = {k: (run.get("scoring") or {}).get(k) for k in ("scope", "scope_reason", "n_scored")}
        dws[mode] = paths["dw_path"]
    result = compare_warehouses(dws["backfill"], dws["incremental"])
    return {**result, "engine": engine, "runs": runs}
