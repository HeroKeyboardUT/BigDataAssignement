"""Parity matrix: engine x rules on the clean fixture and on a dirty second batch.

Every build delivers the clean fixture through the ingest door as batch 1 and the synthetic dirty batch
(hcdw.fixture.make_dirty_batch) as batch 2, and runs the worker after each, scoring with a model trained on
the fixture. A cell compares two builds after the same batch with hcdw.parity.compare_warehouses (every staging
table, the quarantine when both run the shared rules, and every dw table). Engine spark has one rule set (the
shared rules, `v2`) and always builds in the lake; `duckdb-v1` is the default duckdb build, `duckdb-v2` engine
duckdb with pipeline.rules v2 (the same rules as spark), `duckdb-v2-lake` that with pipeline.storage lake (the
same lake as spark, compared layer by layer with hcdw.parity.compare_lakes). The second batch is processed in
backfill mode, and, for the lake builds, in incremental mode as well.
"""
from __future__ import annotations

import shutil

import duckdb
import pandas as pd
import pytest

from hcdw import landing
from hcdw.config import get_settings
from hcdw.contract import AGG_TABLES, SOURCE_TABLES
from hcdw.etl.load import DW_TABLES
from hcdw.fixture import DIRTY_ID_START, make_dirty_batch
from hcdw.lake import committed, read_partitioned
from hcdw.ops import contract_hash
from hcdw.parity import compare_lakes, compare_warehouses
from hcdw.worker import process_next
from tests.test_engines import needs_spark
from tests.test_ingest import _full_delivery

pytest.importorskip("lightgbm")

BUILDS = {"duckdb-v1": ("duckdb", "v1", "warehouse"), "duckdb-v2": ("duckdb", "v2", "warehouse"),
          "duckdb-v2-lake": ("duckdb", "v2", "lake"), "spark": ("spark", "v2", "lake")}
DSS = {"dw.fact_risk_assessment", "dw.fact_rule_hit"}
# every table a cell must compare: all of staging (the quarantine only when both builds run the shared rules)
# and all of dw
COMPARED = ({f"staging.{t}" for t in (*SOURCE_TABLES, *AGG_TABLES, "application_clean")}
            | {f"dw.{t}" for t in DW_TABLES})

DIRTY_V1 = pytest.mark.xfail(strict=True, reason=(
    "rules v1: engine duckdb refuses the whole dirty batch (DuckDB 2.0 pushes TRY_CAST into the CSV reader, "
    "which raises a ConversionException on SK_ID_CURR 'NaN'; without that row the empty key fails cleaning), so "
    "its warehouse keeps batch 1 only; engine spark (the shared rules) quarantines missing_key / "
    "target_not_allowed / target_required / duplicate_application_id / duplicate_row / duplicate_bureau_id "
    "rows and publishes the rest. On rows both accept the casts differ too: v1 reads '0x1F' as 31 and '1_000' "
    "as 1000, the shared rules make them NULL"))
EXPECTED_QUARANTINE = {  # the dirty batch under the shared rules (see hcdw.fixture.make_dirty_batch)
    "application": {"missing_key": 2, "target_not_allowed": 1, "target_required": 1, "duplicate_application_id": 1},
    "application_dates": {"missing_key": 1, "duplicate_application_id": 1},
    "bureau": {"missing_key": 1, "duplicate_bureau_id": 1},
    "installments_payments": {"duplicate_row": 2},
}


def _failed(result: dict) -> list[dict]:
    return [c for c in result["checks"] if not c["passed"]]


@pytest.fixture(scope="module")
def model_dir(built, tmp_path_factory):
    from dss.train import train

    d = tmp_path_factory.mktemp("matrix_models")
    con = duckdb.connect(str(built[0]), read_only=True)
    try:
        train(con, model_dir=d)
    finally:
        con.close()
    return d


@pytest.fixture(scope="module")
def dirty_files(fixture_dir, tmp_path_factory):
    return make_dirty_batch(tmp_path_factory.mktemp("dirty"), seed=13, base_dir=fixture_dir)


@pytest.fixture(scope="module")
def builds(fixture_dir, dirty_files, model_dir, tmp_path_factory):
    """build(name, mode) -> {"clean": warehouse after batch 1, "dirty": after batch 2 (processed in `mode`),
    "clean_lake" / "lake": the lake after batch 1 / 2, "runs": run logs}; each build runs once per module, and
    only when a cell asks for it."""
    done: dict[tuple[str, str], dict] = {}

    def build(name: str, mode: str = "backfill") -> dict:
        if (name, mode) in done:
            return done[name, mode]
        engine, rules, storage = BUILDS[name]
        work = tmp_path_factory.mktemp(f"{name}-{mode}")
        paths = {"landing_dir": work / "landing", "ops_dir": work / "ops", "dw_path": work / "hc.duckdb",
                 "lake_dir": work / "lake", "model_dir": model_dir}
        with pytest.MonkeyPatch.context() as mp:
            mp.setenv("HCDW_RULES", rules)
            mp.setenv("HCDW_STORAGE", storage)
            landing.land(_full_delivery(fixture_dir), paths["landing_dir"])
            clean = process_next(engine, mode="backfill", **paths)
            assert clean["status"] == "published", clean.get("reason")
            shutil.copyfile(paths["dw_path"], work / "clean.duckdb")
            if storage == "lake":
                shutil.copytree(paths["lake_dir"], work / "clean_lake")
            landing.land(dirty_files, paths["landing_dir"])
            dirty = process_next(engine, mode=mode, **paths)
            assert dirty["mode"] == mode, dirty.get("mode_note")
        done[name, mode] = {"clean": work / "clean.duckdb", "dirty": paths["dw_path"], "clean_lake": work / "clean_lake",
                            "lake": paths["lake_dir"], "runs": {"clean": clean, "dirty": dirty}}
        return done[name, mode]

    return build


# ---- the dirty batch ----------------------------------------------------------------------------
def test_dirty_batch_holds_every_case(dirty_files, fixture_dir):
    files = {s: pd.read_csv(p, dtype=str, keep_default_na=False) for s, p in dirty_files}
    assert set(files) == {"application", "application_history", "application_dates", "bureau",
                          "installments_payments"}
    app, hist, dates = files["application"], files["application_history"], files["application_dates"]
    base_test = pd.read_csv(fixture_dir / "application_test.csv", dtype=str, keep_default_na=False)

    assert (app["SK_ID_CURR"] == "").sum() == 1                                     # missing key
    assert (app["SK_ID_CURR"] == "NaN").sum() == 1 and (dates["SK_ID_CURR"] == "NaN").sum() == 1
    assert (app["TARGET"] == "1").sum() == 1                                        # TARGET on a new application
    assert (hist["TARGET"] == "").sum() == 1                                        # historical loan without TARGET
    repeated = app[app["SK_ID_CURR"].isin(base_test["SK_ID_CURR"])]                 # repeated application
    assert len(repeated) == 1 and repeated["SK_ID_CURR"].iloc[0] in set(dates["SK_ID_CURR"])
    typed = app[app["SK_ID_CURR"] == str(DIRTY_ID_START)].iloc[0]
    assert (typed["CNT_CHILDREN"], typed["HOUR_APPR_PROCESS_START"], typed["AMT_GOODS_PRICE"]) == (
        "3000000000", "0x1F", "1_000")
    assert dates.loc[dates["SK_ID_CURR"] == str(DIRTY_ID_START), "APPLICATION_DATE"].str.match(
        r"^ \d{4}-\d{2}-\d{2} $").all()

    base_inst = pd.read_csv(fixture_dir / "installments_payments.csv", dtype=str, keep_default_na=False)
    inst = files["installments_payments"]
    assert inst.duplicated().sum() == 1                                             # twice in this batch
    assert len(inst.merge(base_inst)) == 1                                          # again from batch 1

    bureau = files["bureau"]
    base_bureau = pd.read_csv(fixture_dir / "bureau.csv", dtype=str, keep_default_na=False)
    assert (bureau["SK_ID_BUREAU"] == "").sum() == 1
    again = bureau.merge(base_bureau, on="SK_ID_BUREAU", suffixes=("", "_base"))   # R4: duplicate_bureau_id
    assert len(again) == 1 and again["AMT_CREDIT_SUM"].iloc[0] != again["AMT_CREDIT_SUM_base"].iloc[0]
    assert again["SK_ID_CURR"].iloc[0] == str(DIRTY_ID_START)


def test_dirty_batch_passes_the_door(dirty_files, tmp_path):
    m = landing.land(dirty_files, tmp_path / "landing")
    assert m["status"] == "received" and {f["source"] for f in m["files"]} == {s for s, _ in dirty_files}


def test_duckdb_v1_refuses_the_dirty_batch(builds):
    b = builds("duckdb-v1")
    assert b["runs"]["dirty"]["status"] == "rejected"
    assert compare_warehouses(b["clean"], b["dirty"])["passed"]  # the live warehouse stays at batch 1


@pytest.mark.parametrize("name", [pytest.param("spark", marks=needs_spark), "duckdb-v2", "duckdb-v2-lake"])
def test_the_shared_rules_quarantine_the_dirty_rows(builds, name):
    run = builds(name)["runs"]["dirty"]
    assert run["status"] == "published", run.get("reason")
    assert run["rules"] == "v2"
    assert {table: v["reasons"] for table, v in run["quarantine"].items()} == EXPECTED_QUARANTINE
    sample = run["quarantine"]["bureau"]["sample"]  # the delivered values, as columns
    assert {r["_reason"] for r in sample} == {"missing_key", "duplicate_bureau_id"}
    assert all(r["_source_file"] == "bureau.csv" and "amt_credit_sum" in r for r in sample)


def test_the_shared_rules_cast_the_dirty_numbers_to_null(builds):
    con = duckdb.connect(str(builds("duckdb-v2")["dirty"]), read_only=True)
    try:
        assert con.execute("SELECT cnt_children, hour_appr_process_start, amt_goods_price FROM staging.application "
                           "WHERE sk_id_curr = ?", [DIRTY_ID_START]).fetchone() == (None, None, None)
        assert con.execute("SELECT application_date FROM staging.application_dates WHERE sk_id_curr = ?",
                           [DIRTY_ID_START]).fetchone()[0].count(" ") == 0  # trimmed ISO text
    finally:
        con.close()


@needs_spark
def test_v2_engines_quarantine_the_same_rows(builds):
    """Not only the counts: the very rows, with the delivered text, in the one quarantine schema (the batch
    ids differ: each build lands its own batches)."""
    cols = "_table, _reason, _source, _source_file, _row"
    con = duckdb.connect(str(builds("duckdb-v2")["dirty"]), read_only=True)
    try:
        duck = con.execute(f"SELECT {cols} FROM staging.quarantine ORDER BY ALL").fetchall()
        lake = read_partitioned(builds("spark")["lake"] / "quarantine", every_table=True)
        spark = con.execute(f"SELECT {cols} FROM {lake} ORDER BY ALL").fetchall()
    finally:
        con.close()
    assert duck == spark and len(duck) == sum(sum(r.values()) for r in EXPECTED_QUARANTINE.values())


# ---- the matrix ---------------------------------------------------------------------------------
CELLS = [
    pytest.param("clean", "duckdb-v1", "spark", marks=needs_spark, id="clean:duckdb-v1=spark"),
    pytest.param("clean", "duckdb-v2", "spark", marks=needs_spark, id="clean:duckdb-v2=spark"),
    pytest.param("clean", "duckdb-v1", "duckdb-v2", id="clean:duckdb-v1=duckdb-v2"),
    pytest.param("dirty", "duckdb-v1", "spark", marks=[DIRTY_V1, needs_spark], id="dirty:duckdb-v1=spark"),
    pytest.param("dirty", "duckdb-v2", "spark", marks=needs_spark, id="dirty:duckdb-v2=spark"),
    pytest.param("clean", "duckdb-v2-lake", "spark", marks=needs_spark, id="clean:duckdb-v2-lake=spark"),
    pytest.param("dirty", "duckdb-v2-lake", "spark", marks=needs_spark, id="dirty:duckdb-v2-lake=spark"),
    pytest.param("clean", "duckdb-v2-lake", "duckdb-v2", id="clean:duckdb-v2-lake=duckdb-v2"),
    pytest.param("dirty", "duckdb-v2-lake", "duckdb-v2", id="dirty:duckdb-v2-lake=duckdb-v2"),
    # the dirty batch added incrementally to the lake: by engine duckdb, by engine spark, and = backfill
    pytest.param("dirty", "duckdb-v2-lake/incremental", "spark/incremental", marks=needs_spark,
                 id="dirty-incremental:duckdb-v2-lake=spark"),
    pytest.param("dirty", "duckdb-v2-lake/incremental", "duckdb-v2-lake", id="dirty:duckdb-v2-lake:incremental=backfill"),
]


def _build(builds, cell: str) -> dict:
    """A cell's side, `<build>` or `<build>/<mode of batch 2>`."""
    name, _, mode = cell.partition("/")
    return builds(name, mode or "backfill")


@pytest.mark.parametrize("data, left, right", CELLS)
def test_parity_matrix(builds, data, left, right):
    result = compare_warehouses(_build(builds, left)[data], _build(builds, right)[data])
    assert result["passed"], _failed(result)
    checks = {c["table"]: c for c in result["checks"]}
    both_v2 = BUILDS[left.split("/")[0]][1] == BUILDS[right.split("/")[0]][1] == "v2"
    assert set(checks) == COMPARED | ({"staging.quarantine"} if both_v2 else set())
    assert all(checks[t]["rows"] for t in DSS)  # both builds were scored and compared
    assert all(checks[f"staging.{t}"]["rows"] for t in SOURCE_TABLES)  # history tables too, on both sides
    if data == "dirty" and both_v2:
        assert checks["staging.quarantine"]["rows"] == sum(sum(r.values()) for r in EXPECTED_QUARANTINE.values())


# ---- the lake is the same whichever engine wrote it -----------------------------------------------
LAKE_CELLS = [
    pytest.param("clean_lake", "duckdb-v2-lake", "spark", marks=needs_spark, id="clean:duckdb-v2-lake=spark"),
    pytest.param("lake", "duckdb-v2-lake", "spark", marks=needs_spark, id="dirty:duckdb-v2-lake=spark"),
    pytest.param("lake", "duckdb-v2-lake/incremental", "spark/incremental", marks=needs_spark,
                 id="dirty-incremental:duckdb-v2-lake=spark"),
    pytest.param("lake", "duckdb-v2-lake/incremental", "duckdb-v2-lake", id="dirty:duckdb-v2-lake:incremental=backfill"),
]


@pytest.mark.parametrize("data, left, right", LAKE_CELLS)
def test_lakes_match_layer_by_layer(builds, data, left, right):
    """bronze (each delivery, as delivered), silver, quarantine and gold hold the same rows (batches by rank,
    _ingested_at ignored, gold in the contract types), with the same column types."""
    result = compare_lakes(_build(builds, left)[data], _build(builds, right)[data])
    assert result["passed"], _failed(result)
    checks = {c["table"]: c for c in result["checks"]}
    assert {t for t in checks if t.startswith("bronze/")} == {f"bronze/{s}" for s in get_settings().sources}
    assert {f"silver/{t}" for t in SOURCE_TABLES} | {f"gold/{t}" for t in AGG_TABLES} <= set(checks)
    assert all(checks[f"silver/{t}"]["rows"] for t in SOURCE_TABLES)
    if data == "lake":  # both batches are in bronze and silver, each in its own partition; dirty rows in quarantine
        con = duckdb.connect()
        try:
            parts = {layer: con.execute(f"SELECT COUNT(DISTINCT _batch_id) FROM {read_partitioned(lake / layer, True)}")
                     .fetchone()[0] for lake in [_build(builds, left)["lake"]] for layer in ("bronze", "silver")}
            dirty = con.execute(f"SELECT COUNT(DISTINCT _batch_id) FROM "
                                f"{read_partitioned(_build(builds, left)['lake'] / 'quarantine', True)}").fetchone()[0]
        finally:
            con.close()
        assert parts == {"bronze": 2, "silver": 2} and dirty == 1
        assert sum(checks[f"quarantine/{t}"]["rows"] for t in EXPECTED_QUARANTINE) == sum(
            sum(r.values()) for r in EXPECTED_QUARANTINE.values())


@pytest.mark.parametrize("name", [pytest.param("spark", marks=needs_spark), "duckdb-v2-lake"])
def test_a_lake_run_records_the_lake(builds, name):
    """storage lake: the lake's committed batches are the published batches the worker's state records,
    whichever engine wrote it."""
    import json

    b = builds(name)
    state = json.loads((b["lake"].parent / "ops" / "state.json").read_text())
    assert state["storage"] == "lake" and state["lake"] == str(b["lake"])
    assert committed(b["lake"]) == state["batches"] == [b["runs"][k]["batch_id"] for k in ("clean", "dirty")]
    assert b["runs"]["dirty"]["storage"] == "lake"
    assert b["runs"]["dirty"]["counts"]["lake"]["bronze"]


# ---- the published warehouse is the same whichever engine built it --------------------------------
@pytest.mark.parametrize("name", [pytest.param("spark", marks=needs_spark), "duckdb-v1", "duckdb-v2",
                                  "duckdb-v2-lake"])
def test_every_build_records_how_it_was_built(builds, name):
    engine, rules, storage = BUILDS[name]
    b = builds(name)
    batches = [b["runs"]["clean"]["batch_id"], b["runs"]["dirty"]["batch_id"]]
    con = duckdb.connect(str(b["dirty"] if b["runs"]["dirty"]["status"] == "published" else b["clean"]),
                         read_only=True)
    try:
        info = con.execute("SELECT engine, mode, rules, storage, contract_hash, batches, built_at "
                           "FROM meta.build_info").fetchall()
    finally:
        con.close()
    assert len(info) == 1
    held = batches if b["runs"]["dirty"]["status"] == "published" else batches[:1]  # v1 refused batch 2
    assert info[0][:6] == (engine, "backfill", rules, storage, contract_hash(engine, rules), held)
    assert info[0][6] is not None


def test_engines_share_a_contract_hash_only_with_the_same_rules():
    assert contract_hash("spark") == contract_hash("duckdb", "v2") != contract_hash("duckdb", "v1")


@pytest.mark.parametrize("name", [pytest.param("spark", marks=needs_spark), "duckdb-v1", "duckdb-v2",
                                  "duckdb-v2-lake"])
def test_every_staging_row_carries_its_lineage(builds, name):
    """_batch_id / _source close every source table, filled by every engine and rule set."""
    b = builds(name)
    batches = {b["runs"][k]["batch_id"] for k in ("clean", "dirty") if b["runs"][k]["status"] == "published"}
    con = duckdb.connect(str(b["dirty"]), read_only=True)
    try:
        for table in SOURCE_TABLES:
            cols = [r[0] for r in con.execute(f"DESCRIBE staging.{table}").fetchall()]
            assert cols[-2:] == ["_batch_id", "_source"], table
            rows = con.execute(f"SELECT _batch_id, _source, COUNT(*) FROM staging.{table} GROUP BY ALL").fetchall()
            assert rows and {r[0] for r in rows} <= batches, table  # the history tables are filled too
            assert all(r[1] for r in rows), table
        sources = dict(con.execute("SELECT _source, COUNT(*) FROM staging.application GROUP BY 1").fetchall())
        assert set(sources) == {"application", "application_history"}
        if b["runs"]["dirty"]["status"] == "published":  # A came in batch 2
            assert con.execute("SELECT _batch_id FROM staging.application WHERE sk_id_curr = ?",
                               [DIRTY_ID_START]).fetchone()[0] == b["runs"]["dirty"]["batch_id"]
    finally:
        con.close()


@needs_spark
def test_spark_warehouse_holds_the_quarantine_of_the_lake(builds):
    con = duckdb.connect(str(builds("spark")["dirty"]), read_only=True)
    try:
        got = con.execute("SELECT _table, _reason, COUNT(*) FROM staging.quarantine GROUP BY ALL").fetchall()
    finally:
        con.close()
    assert {(t, r): n for t, r, n in got} == {(t, r): n for t, q in EXPECTED_QUARANTINE.items() for r, n in q.items()}


# ---- the comparison itself ----------------------------------------------------------------------
def test_parity_spots_a_number_that_became_null(built, tmp_path):
    copy = tmp_path / "copy.duckdb"
    shutil.copyfile(built[0], copy)
    con = duckdb.connect(str(copy))
    con.execute("UPDATE staging.application SET amt_goods_price = NULL "
                "WHERE sk_id_curr = (SELECT MIN(sk_id_curr) FROM staging.application WHERE amt_goods_price IS NOT NULL)")
    con.close()
    bad = _failed(compare_warehouses(built[0], copy))
    assert [c["table"] for c in bad] == ["staging.application"] and "amt_goods_price" in bad[0]["detail"]


def _edit(src, dst, *sql):
    shutil.copyfile(src, dst)
    con = duckdb.connect(str(dst))
    try:
        for q in sql:
            con.execute(q)
    finally:
        con.close()
    return dst


def test_parity_compares_batches_by_rank_not_by_id(built, tmp_path):
    renamed = _edit(built[0], tmp_path / "renamed.duckdb", "UPDATE staging.bureau SET _batch_id = 'b-other-landing'")
    assert compare_warehouses(built[0], renamed)["passed"]  # each landing area names its own batches
    moved = _edit(renamed, tmp_path / "moved.duckdb",
                  "UPDATE staging.bureau SET _batch_id = 'a-earlier' WHERE sk_id_bureau = (SELECT MIN(sk_id_bureau) "
                  "FROM staging.bureau)")
    bad = _failed(compare_warehouses(built[0], moved))
    assert [c["table"] for c in bad] == ["staging.bureau"] and "_batch_id" in bad[0]["detail"]


def test_parity_compares_rows_of_a_repeated_key_as_whole_rows(built, tmp_path):
    """Two credits with one SK_ID_BUREAU in both warehouses: matched on the key they would pair across."""
    twice = ("INSERT INTO staging.bureau SELECT * REPLACE (amt_credit_sum + 1 AS amt_credit_sum) FROM staging.bureau "
             "WHERE sk_id_bureau = (SELECT MIN(sk_id_bureau) FROM staging.bureau)")
    a = _edit(built[0], tmp_path / "a.duckdb", twice)
    b = _edit(built[0], tmp_path / "b.duckdb", twice)
    check = {c["table"]: c for c in compare_warehouses(a, b)["checks"]}["staging.bureau"]
    assert check["passed"] and check["matched_on"] == "whole rows"
    c = _edit(built[0], tmp_path / "c.duckdb", twice.replace("+ 1", "+ 2"))
    check = {c["table"]: c for c in compare_warehouses(a, c)["checks"]}["staging.bureau"]
    assert not check["passed"] and "1 rows only in a" in check["detail"]


def _star(path, contracts: list[tuple[int, str]], facts: list[tuple[int, int]]):
    """A two-table dw: dim_contract (surrogate contract_key) and a fact pointing at it."""
    con = duckdb.connect(str(path))
    try:
        con.execute("CREATE SCHEMA dw")
        con.execute("CREATE TABLE dw.dim_contract (contract_key INTEGER PRIMARY KEY, contract_type VARCHAR UNIQUE)")
        con.execute("CREATE TABLE dw.fact_loan_application (application_id BIGINT PRIMARY KEY, "
                    "contract_key INTEGER REFERENCES dw.dim_contract (contract_key), amt_credit DOUBLE)")
        con.execute("CREATE TABLE dw.fact_risk_assessment (application_id BIGINT PRIMARY KEY)")
        con.executemany("INSERT INTO dw.dim_contract VALUES (?, ?)", contracts)
        con.executemany("INSERT INTO dw.fact_loan_application VALUES (?, ?, 1000.0)", facts)
    finally:
        con.close()
    return path


def test_parity_ignores_surrogate_keys_and_follows_them_to_the_business_key(tmp_path):
    a = _star(tmp_path / "a.duckdb", [(1, "Cash loans"), (2, "Revolving loans")], [(10, 1), (11, 2)])
    swapped = _star(tmp_path / "b.duckdb", [(2, "Cash loans"), (1, "Revolving loans")], [(10, 2), (11, 1)])
    result = compare_warehouses(a, swapped)
    assert result["passed"], _failed(result)
    wrong = _star(tmp_path / "c.duckdb", [(1, "Cash loans"), (2, "Revolving loans")], [(10, 2), (11, 1)])
    bad = _failed(compare_warehouses(a, wrong))
    assert [c["table"] for c in bad] == ["dw.fact_loan_application"]
    assert "contract_key__contract_type" in bad[0]["detail"]
