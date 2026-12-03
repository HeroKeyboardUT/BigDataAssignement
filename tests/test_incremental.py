"""Incremental mode: the same batches give the same warehouse as backfill, on both engines."""
from __future__ import annotations

import os
import shutil

import duckdb
import pandas as pd
import pytest

from hcdw import landing, ops
from hcdw import lake as layout
from hcdw.config import get_settings
from hcdw.parity import compare_lakes, compare_warehouses, incremental_parity, split_new_customers
from hcdw.source_files import find_sources
from hcdw.worker import process_next
from tests.test_engines import needs_spark
from tests.test_ingest import _full_delivery, _new_application

pytest.importorskip("lightgbm")


@pytest.fixture(scope="module")
def model_dir(built, tmp_path_factory):
    from dss.train import train

    d = tmp_path_factory.mktemp("inc_models")
    con = duckdb.connect(str(built[0]), read_only=True)
    try:
        train(con, model_dir=d)
    finally:
        con.close()
    return d


@pytest.fixture
def cap_basis(monkeypatch):
    def set_basis(basis: str) -> None:
        monkeypatch.setitem(get_settings().raw["cleaning"], "income_cap_basis", basis)
    return set_basis


def _failed(result: dict) -> list[dict]:
    return [c for c in result["checks"] if not c["passed"]]


def test_split_keeps_every_row_once(fixture_dir, tmp_path):
    base, new = split_new_customers([fixture_dir], tmp_path, 0.5)
    for name in ("application_test", "bureau", "bureau_balance", "installments_payments"):
        n = sum(len(pd.read_csv(d / f"{name}.csv")) for d in (base, new))
        assert n == len(pd.read_csv(fixture_dir / f"{name}.csv")), name
    assert not (new / "application_train.csv").exists() or len(pd.read_csv(new / "application_train.csv")) == 0
    assert len(pd.read_csv(new / "application_test.csv")) > 0


@pytest.mark.parametrize("basis, scope", [("all", "all"), ("train", "affected")])
def test_duckdb_incremental_equals_backfill(fixture_dir, tmp_path, model_dir, cap_basis, basis, scope):
    cap_basis(basis)
    result = incremental_parity([fixture_dir], tmp_path, "duckdb", share=0.5, model_dir=model_dir)
    assert result["passed"], _failed(result)
    assert {c["table"] for c in result["checks"]} >= {"dw.fact_risk_assessment", "dw.fact_rule_hit"}
    inc = result["runs"]["incremental"]
    assert inc["mode"] == "incremental" and inc["affected"]["customers"] > 0
    assert inc["scoring"]["scope"] == scope
    if scope == "affected":  # only the new customers were graded again
        assert inc["scoring"]["n_scored"] == inc["affected"]["customers"]


def test_duckdb_v2_incremental_equals_backfill(fixture_dir, tmp_path, model_dir, cap_basis, monkeypatch):
    monkeypatch.setenv("HCDW_RULES", "v2")
    cap_basis("train")
    result = incremental_parity([fixture_dir], tmp_path, "duckdb", share=0.5, model_dir=model_dir)
    assert result["passed"], _failed(result)
    assert result["runs"]["incremental"]["mode"] == "incremental"


def test_duckdb_lake_incremental_equals_backfill(fixture_dir, tmp_path, model_dir, cap_basis, monkeypatch):
    """storage lake: engine duckdb adds the batch to the lake (bronze partition, silver, gold of the affected
    keys) instead of to the staging tables of the warehouse."""
    monkeypatch.setenv("HCDW_RULES", "v2")
    monkeypatch.setenv("HCDW_STORAGE", "lake")
    cap_basis("train")
    result = incremental_parity([fixture_dir], tmp_path, "duckdb", share=0.5, model_dir=model_dir)
    assert result["passed"], _failed(result)
    inc = result["runs"]["incremental"]
    assert inc["mode"] == "incremental" and inc["scoring"]["scope"] == "affected"
    stages = [s["name"] for s in inc["stages"]]
    assert {"lake_bronze", "lake_silver", "lake_gold", "contract"} <= set(stages) and "copy" not in stages


@needs_spark
def test_spark_incremental_equals_backfill(fixture_dir, tmp_path, model_dir, cap_basis):
    cap_basis("train")
    result = incremental_parity([fixture_dir], tmp_path, "spark", share=0.5, model_dir=model_dir)
    assert result["passed"], _failed(result)
    assert result["runs"]["incremental"]["scoring"]["scope"] == "affected"
    stages = [s["name"] for s in result["runs"]["incremental"]["stages"]]
    assert "lake_gold" in stages and "affected" in stages


# ---- when incremental falls back to backfill ---------------------------------------------------------
@pytest.fixture
def area(tmp_path):
    d = {"landing_dir": tmp_path / "landing", "ops_dir": tmp_path / "ops", "dw_path": tmp_path / "hc.duckdb",
         "lake_dir": tmp_path / "lake", "model_dir": tmp_path / "no_models"}
    return d


def _deliver_all(fixture_dir, area):
    landing.land([(f.source, f.path) for f in find_sources([fixture_dir], get_settings().sources)], area["landing_dir"])


def test_incremental_falls_back_to_backfill_when_it_cannot_build_on_the_warehouse(fixture_dir, area, tmp_path):
    _deliver_all(fixture_dir, area)
    first = process_next("duckdb", mode="incremental", **area)
    assert first["mode"] == "backfill" and "no batch has been published" in first["mode_note"]

    landing.land(_new_application(fixture_dir, tmp_path / "a", 991001), area["landing_dir"])
    assert process_next("duckdb", mode="incremental", **area)["mode"] == "incremental"

    if _spark():  # the warehouse was built by engine duckdb in the file: spark has no lake to add to, and back
        landing.land(_new_application(fixture_dir, tmp_path / "b", 991002), area["landing_dir"])
        run = process_next("spark", mode="incremental", **area)
        assert run["mode"] == "backfill" and "storage warehouse" in run["mode_note"]
        landing.land(_new_application(fixture_dir, tmp_path / "b2", 991004), area["landing_dir"])
        run = process_next("duckdb", mode="incremental", **area)
        assert run["mode"] == "backfill" and "engine spark" in run["mode_note"]

    shutil.copy(area["dw_path"], tmp_path / "copy.duckdb")
    os.replace(tmp_path / "copy.duckdb", area["dw_path"])  # as `hcdw etl` would replace it
    landing.land(_new_application(fixture_dir, tmp_path / "c", 991003), area["landing_dir"])
    run = process_next("duckdb", mode="incremental", **area)
    assert run["mode"] == "backfill" and "replaced outside the worker" in run["mode_note"]
    assert process_next("duckdb", mode="incremental", **area) is None


def _spark() -> bool:
    return not needs_spark.args[0]


def test_rejected_incremental_batch_keeps_the_state(fixture_dir, area, tmp_path):
    _deliver_all(fixture_dir, area)
    process_next("duckdb", **area)
    existing = int(pd.read_csv(fixture_dir / "application_test.csv")["SK_ID_CURR"].iloc[0])
    landing.land(_new_application(fixture_dir, tmp_path / "dup", existing), area["landing_dir"])
    run = process_next("duckdb", mode="incremental", **area)
    assert run["mode"] == "incremental" and run["status"] == "rejected"
    landing.land(_new_application(fixture_dir, tmp_path / "ok", 991010), area["landing_dir"])
    run = process_next("duckdb", mode="incremental", **area)
    assert run["mode"] == "incremental" and run["status"] == "published"  # still builds on the warehouse
    con = duckdb.connect(str(area["dw_path"]), read_only=True)
    try:
        assert con.execute("SELECT COUNT(*) FROM dw.fact_loan_application WHERE application_id IN (?, ?)",
                           [existing, 991010]).fetchone()[0] == 2
    finally:
        con.close()


@needs_spark
def test_spark_incremental_quarantines_a_duplicate(fixture_dir, area, tmp_path):
    _deliver_all(fixture_dir, area)
    assert process_next("spark", **area)["status"] == "published"
    existing = int(pd.read_csv(fixture_dir / "application_test.csv")["SK_ID_CURR"].iloc[0])
    landing.land(_new_application(fixture_dir, tmp_path / "dup", existing), area["landing_dir"])
    run = process_next("spark", mode="incremental", **area)
    assert run["mode"] == "incremental" and run["status"] == "published", run.get("reason")
    assert run["quarantine"]["application"]["reasons"] == {"duplicate_application_id": 1}
    state = ops.read_json(area["ops_dir"] / "state.json")
    assert state["engine"] == "spark" and layout.committed(area["lake_dir"]) == state["batches"]


def test_duckdb_v2_incremental_quarantines_a_duplicate(fixture_dir, area, tmp_path, monkeypatch):
    """rules v2: engine duckdb checks the new batch against the staging rows it already holds, and
    quarantines the repeat instead of refusing the batch; changing the rules forces a backfill."""
    monkeypatch.setenv("HCDW_RULES", "v2")
    _deliver_all(fixture_dir, area)
    assert process_next("duckdb", **area)["status"] == "published"
    existing = int(pd.read_csv(fixture_dir / "application_test.csv")["SK_ID_CURR"].iloc[0])
    landing.land(_new_application(fixture_dir, tmp_path / "dup", existing), area["landing_dir"])
    run = process_next("duckdb", mode="incremental", **area)
    assert run["mode"] == "incremental" and run["status"] == "published", run.get("reason")
    assert run["rules"] == "v2"
    assert {t: q["reasons"] for t, q in run["quarantine"].items()} == {
        "application": {"duplicate_application_id": 1}, "application_dates": {"duplicate_application_id": 1}}
    con = duckdb.connect(str(area["dw_path"]), read_only=True)
    try:
        assert con.execute("SELECT COUNT(*) FROM dw.fact_loan_application WHERE application_id = ?",
                           [existing]).fetchone()[0] == 1
        assert con.execute("SELECT COUNT(*) FROM staging.quarantine").fetchone()[0] == 2
    finally:
        con.close()
    monkeypatch.setenv("HCDW_RULES", "v1")
    landing.land(_new_application(fixture_dir, tmp_path / "ok", 991070), area["landing_dir"])
    run = process_next("duckdb", mode="incremental", **area)
    assert run["mode"] == "backfill" and "rules" in run["mode_note"] and run["status"] == "published"


@pytest.mark.parametrize("engine, storage", [pytest.param("spark", "lake", marks=needs_spark),
                                             ("duckdb", "warehouse"), ("duckdb", "lake")])
def test_build_info_follows_the_batches(fixture_dir, area, tmp_path, monkeypatch, engine, storage):
    """meta.build_info of an incremental build adds the new batch to those of the published warehouse; the
    new rows carry that batch as their lineage."""
    if storage == "lake":
        monkeypatch.setenv("HCDW_RULES", "v2")
    monkeypatch.setenv("HCDW_STORAGE", storage)
    _deliver_all(fixture_dir, area)
    first = process_next(engine, **area)
    landing.land(_new_application(fixture_dir, tmp_path / "new", 991080), area["landing_dir"])
    second = process_next(engine, mode="incremental", **area)
    assert second["mode"] == "incremental" and second["status"] == "published", second.get("reason")
    con = duckdb.connect(str(area["dw_path"]), read_only=True)
    try:
        info = con.execute("SELECT engine, mode, rules, storage, batches FROM meta.build_info").fetchall()
        lineage = con.execute("SELECT _batch_id, _source FROM staging.application WHERE sk_id_curr = 991080").fetchall()
    finally:
        con.close()
    assert info == [(engine, "incremental", get_settings().rules if engine == "duckdb" else "v2", storage,
                     [first["batch_id"], second["batch_id"]])]
    assert lineage == [(second["batch_id"], "application")]


def _bad_dates(fixture_dir, out, app_id):
    """A new application whose dates row is not ISO: the shared rules read the date as NULL and the quality
    gate refuses the whole batch."""
    files = _new_application(fixture_dir, out, app_id)
    dates = pd.read_csv(files[1][1]).assign(APPLICATION_DATE="2017/06/25")
    dates.to_csv(files[1][1], index=False)
    return files


def test_lake_rejected_run_is_rolled_back(fixture_dir, area, tmp_path, monkeypatch):
    """storage lake: a rejected incremental run removes exactly its batch from the lake (bronze, silver,
    quarantine partitions; gold back to the committed tables), so the next run is still incremental."""
    monkeypatch.setenv("HCDW_RULES", "v2")
    monkeypatch.setenv("HCDW_STORAGE", "lake")
    _deliver_all(fixture_dir, area)
    first = process_next("duckdb", mode="incremental", **area)
    landing.land(_new_application(fixture_dir, tmp_path / "ok", 991091), area["landing_dir"])
    second = process_next("duckdb", mode="incremental", **area)
    assert (first["status"], second["status"], second["mode"]) == ("published", "published", "incremental")
    state = ops.read_json(area["ops_dir"] / "state.json")
    assert (state["engine"], state["storage"], state["lake"]) == ("duckdb", "lake", str(area["lake_dir"]))
    assert layout.committed(area["lake_dir"]) == [first["batch_id"], second["batch_id"]]
    shutil.copytree(area["lake_dir"], tmp_path / "committed")

    landing.land(_bad_dates(fixture_dir, tmp_path / "bad", 991092), area["landing_dir"])
    run = process_next("duckdb", mode="incremental", **area)
    assert run["mode"] == "incremental" and run["status"] == "rejected" and run["storage"] == "lake"
    assert not list(area["lake_dir"].glob(f"*/*/_batch_id={run['batch_id']}"))
    assert not (area["lake_dir"] / layout.GOLD_PREV).exists()
    result = compare_lakes(tmp_path / "committed", area["lake_dir"])
    assert result["passed"], _failed(result)
    assert layout.committed(area["lake_dir"]) == [first["batch_id"], second["batch_id"]]

    landing.land(_new_application(fixture_dir, tmp_path / "ok2", 991093), area["landing_dir"])
    run = process_next("duckdb", mode="incremental", **area)
    assert run["mode"] == "incremental" and run["status"] == "published", run.get("mode_note")
    con = duckdb.connect()
    try:  # the lake holds the published batches only
        ids = con.execute(f"SELECT DISTINCT sk_id_curr FROM {layout.read_partitioned(area['lake_dir'] / 'silver' / 'application')} "
                          "WHERE sk_id_curr > 991000 ORDER BY 1").fetchall()
    finally:
        con.close()
    assert [r[0] for r in ids] == [991091, 991093]


def _backfill(deliveries, work, model_dir):
    """The warehouse and lake engine duckdb builds from all deliveries at once (each one batch, in order)."""
    from hcdw.etl.pipeline import run as run_pipeline

    batches = [landing.land(files, work / "landing") for files in deliveries]
    run_pipeline(None, work / "hc.duckdb", engine="duckdb", lake_dir=work / "lake", score=True, model_dir=model_dir,
                 files=landing.batch_files(batches, work / "landing"), rules="v2", storage="lake",
                 published={b["batch_id"] for b in batches[:-1]})
    return work / "hc.duckdb", work / "lake"


def _same(dw_a, dw_b, lake_a, lake_b) -> None:
    result = compare_warehouses(dw_a, dw_b)
    assert result["passed"], _failed(result)
    result = compare_lakes(lake_a, lake_b)
    assert result["passed"], _failed(result)


@needs_spark
@pytest.mark.parametrize("second", ["new_application", "dirty"])
def test_switching_engine_on_the_lake_stays_incremental(fixture_dir, area, tmp_path, model_dir, cap_basis,
                                                        monkeypatch, second):
    """storage lake: spark builds batch 1, duckdb adds batch 2, spark adds batch 3 to the same lake; every run
    after the first is incremental, and the result is the backfill of the three batches."""
    from hcdw.fixture import make_dirty_batch

    monkeypatch.setenv("HCDW_RULES", "v2")
    monkeypatch.setenv("HCDW_STORAGE", "lake")
    cap_basis("train")
    area = {**area, "model_dir": model_dir}
    deliveries = [_full_delivery(fixture_dir),
                  (_new_application(fixture_dir, tmp_path / "second", 991201) if second == "new_application"
                   else make_dirty_batch(tmp_path / "dirty", seed=13, base_dir=fixture_dir)),
                  _new_application(fixture_dir, tmp_path / "third", 991202)]
    runs = []
    for engine, files in zip(("spark", "duckdb", "spark"), deliveries):
        landing.land(files, area["landing_dir"])
        runs.append(process_next(engine, mode="incremental", **area))
    assert [(r["engine"], r["mode"], r["status"]) for r in runs] == [
        ("spark", "backfill", "published"), ("duckdb", "incremental", "published"),
        ("spark", "incremental", "published")], [r.get("mode_note") or r.get("reason") for r in runs]
    assert layout.committed(area["lake_dir"]) == [r["batch_id"] for r in runs]
    dw, lake = _backfill(deliveries, tmp_path / "backfill", model_dir)
    _same(dw, area["dw_path"], lake, area["lake_dir"])


class _Died(BaseException):
    """The worker process stopped here: not an error it could catch and record."""


@pytest.mark.parametrize("where", ["load_contract", "commit"])
def test_the_lake_recovers_from_a_worker_that_died(fixture_dir, area, tmp_path, monkeypatch, where):
    """The worker dies after writing the batch into the lake (load_contract: before publishing; commit: after
    publishing, before committing). The next run takes the batch again and leaves the lake and the warehouse
    as a backfill would; the run after that is incremental."""
    monkeypatch.setenv("HCDW_RULES", "v2")
    monkeypatch.setenv("HCDW_STORAGE", "lake")
    deliveries = [_full_delivery(fixture_dir), _new_application(fixture_dir, tmp_path / "a", 991301),
                  _new_application(fixture_dir, tmp_path / "b", 991302)]
    landing.land(deliveries[0], area["landing_dir"])
    assert process_next("duckdb", mode="incremental", **area)["status"] == "published"
    batch = landing.land(deliveries[1], area["landing_dir"])["batch_id"]

    def die(*args, **kwargs):
        raise _Died

    with monkeypatch.context() as mp:
        mp.setattr(f"hcdw.lake.{where}", die)
        with pytest.raises(_Died):
            process_next("duckdb", mode="incremental", **area)
    assert list(area["lake_dir"].glob(f"silver/application/_batch_id={batch}"))  # written, not committed
    assert batch not in layout.committed(area["lake_dir"])
    if where == "load_contract":
        assert (area["lake_dir"] / layout.GOLD_PREV).is_dir()

    run = process_next("duckdb", mode="incremental", **area)
    assert run["batch_id"] == batch and run["status"] == "published", run.get("reason")
    if where == "load_contract":  # nothing was published: the uncommitted batch is rolled back, then added
        assert run["mode"] == "incremental" and run["lake_recovered"] == [batch]
    else:  # the warehouse holds a batch the landing area does not count as published
        assert run["mode"] == "backfill" and "published batches" in run["mode_note"]
    landing.land(deliveries[2], area["landing_dir"])
    run = process_next("duckdb", mode="incremental", **area)
    assert run["mode"] == "incremental" and run["status"] == "published", run.get("mode_note")
    assert len(layout.committed(area["lake_dir"])) == 3
    dw, lake = _backfill(deliveries, tmp_path / "backfill", area["model_dir"])
    _same(dw, area["dw_path"], lake, area["lake_dir"])


def test_a_lake_build_outside_the_worker_forces_a_backfill(fixture_dir, area, tmp_path, monkeypatch):
    """`hcdw etl --storage lake` on the worker's lake commits its own batch (`backfill`): the lake no longer
    holds the published batches, so the worker rebuilds it."""
    from typer.testing import CliRunner

    from hcdw.cli import app
    from hcdw.config import get_settings as gs

    monkeypatch.setenv("HCDW_RULES", "v2")
    monkeypatch.setenv("HCDW_STORAGE", "lake")
    _deliver_all(fixture_dir, area)
    assert process_next("duckdb", mode="incremental", **area)["status"] == "published"
    for name, key in (("DW_PATH", "dw_path"), ("LAKE_DIR", "lake_dir"), ("OPS_DIR", "ops_dir")):
        monkeypatch.setenv(name, str(tmp_path / "etl.duckdb" if key == "dw_path" else area[key]))
    gs.cache_clear()
    try:
        result = CliRunner().invoke(app, ["etl", "--source", str(fixture_dir), "--engine", "duckdb"])
    finally:
        for name in ("DW_PATH", "LAKE_DIR", "OPS_DIR"):
            monkeypatch.delenv(name)
        gs.cache_clear()
    assert result.exit_code == 0, result.output
    assert layout.committed(area["lake_dir"]) == ["backfill"]
    landing.land(_new_application(fixture_dir, tmp_path / "a", 991401), area["landing_dir"])
    run = process_next("duckdb", mode="incremental", **area)
    assert run["mode"] == "backfill" and "committed batches" in run["mode_note"] and run["status"] == "published"
    landing.land(_new_application(fixture_dir, tmp_path / "b", 991402), area["landing_dir"])
    assert process_next("duckdb", mode="incremental", **area)["mode"] == "incremental"


def test_changing_storage_forces_a_backfill(fixture_dir, area, tmp_path, monkeypatch):
    """The staging tables of the warehouse and the lake are two states: switching builds the new one from
    every batch once."""
    monkeypatch.setenv("HCDW_RULES", "v2")
    monkeypatch.setenv("HCDW_STORAGE", "warehouse")
    _deliver_all(fixture_dir, area)
    process_next("duckdb", **area)
    monkeypatch.setenv("HCDW_STORAGE", "lake")
    landing.land(_new_application(fixture_dir, tmp_path / "a", 991093), area["landing_dir"])
    run = process_next("duckdb", mode="incremental", **area)
    assert run["mode"] == "backfill" and "storage warehouse" in run["mode_note"] and run["status"] == "published"
    landing.land(_new_application(fixture_dir, tmp_path / "b", 991094), area["landing_dir"])
    assert process_next("duckdb", mode="incremental", **area)["mode"] == "incremental"
    monkeypatch.setenv("HCDW_STORAGE", "warehouse")
    landing.land(_new_application(fixture_dir, tmp_path / "c", 991095), area["landing_dir"])
    run = process_next("duckdb", mode="incremental", **area)
    assert run["mode"] == "backfill" and "storage lake" in run["mode_note"]


def test_duckdb_backfill_keeps_the_decision_on_a_batch_spark_published(fixture_dir, area, tmp_path):
    """Engine spark published a batch repeating an application (it quarantined the repeat). Switching
    back to engine duckdb must still rebuild: the first delivery stands. A NEW repeat is still refused."""
    _deliver_all(fixture_dir, area)
    process_next("duckdb", **area)
    test_app = pd.read_csv(fixture_dir / "application_test.csv").iloc[0]
    existing = int(test_app["SK_ID_CURR"])
    files = _new_application(fixture_dir, tmp_path / "dup", existing)
    pd.read_json(files[0][1], lines=True).assign(AMT_CREDIT=1.0).to_json(files[0][1], orient="records", lines=True)
    dup = landing.land(files, area["landing_dir"])
    landing.set_status(dup["batch_id"], "published", area["landing_dir"])  # as engine spark left it

    landing.land(_new_application(fixture_dir, tmp_path / "ok", 991020), area["landing_dir"])
    run = process_next("duckdb", **area)
    assert run["status"] == "published", run.get("reason")
    con = duckdb.connect(str(area["dw_path"]), read_only=True)
    try:
        assert con.execute("SELECT COUNT(*), MAX(amt_credit) FROM dw.fact_loan_application WHERE application_id = ?",
                           [existing]).fetchone() == (1, test_app["AMT_CREDIT"])  # the first delivery
    finally:
        con.close()

    landing.land(_new_application(fixture_dir, tmp_path / "dup2", existing), area["landing_dir"])
    assert process_next("duckdb", **area)["status"] == "rejected"


def _bureau_for_train_customers(fixture_dir, out, n=5):
    """New active, overdue bureau credits for existing historical-loan customers (history only)."""
    train = pd.read_csv(fixture_dir / "application_train.csv")
    ids = train.loc[train["TARGET"] == 1, "SK_ID_CURR"].head(n).tolist()
    bureau = pd.read_csv(fixture_dir / "bureau.csv").head(n).copy()
    bureau["SK_ID_CURR"] = ids
    bureau["SK_ID_BUREAU"] = range(990_000_000, 990_000_000 + n)
    bureau["CREDIT_ACTIVE"], bureau["CREDIT_DAY_OVERDUE"], bureau["AMT_CREDIT_SUM_OVERDUE"] = "Active", 45, 1000.0
    out.mkdir(parents=True, exist_ok=True)
    bureau.to_csv(out / "bureau.csv", index=False)
    return [("bureau", out / "bureau.csv")]


def test_history_of_historical_loans_regrades_everyone(fixture_dir, tmp_path, model_dir, cap_basis):
    """New history rows for historical-loan customers move the segment / rule rates of every
    application: the incremental run must grade all of them, like a backfill."""
    from hcdw.parity import compare_warehouses

    cap_basis("train")
    dws = {}
    for mode in ("backfill", "incremental"):
        a = {"landing_dir": tmp_path / mode / "landing", "ops_dir": tmp_path / mode / "ops",
             "dw_path": tmp_path / mode / "hc.duckdb", "lake_dir": tmp_path / mode / "lake", "model_dir": model_dir}
        _deliver_all(fixture_dir, a)
        process_next("duckdb", **a)
        landing.land(_bureau_for_train_customers(fixture_dir, tmp_path / mode / "in"), a["landing_dir"])
        run = process_next("duckdb", mode=mode, **a)
        assert run["status"] == "published" and run["mode"] == mode, run.get("reason")
        if mode == "incremental":
            assert run["scoring"]["scope"] == "all" and "historical loans" in run["scoring"]["scope_reason"]
        dws[mode] = a["dw_path"]
    result = compare_warehouses(dws["backfill"], dws["incremental"])
    assert result["passed"], _failed(result)


def test_changed_dss_settings_force_a_backfill(fixture_dir, area, tmp_path, monkeypatch):
    _deliver_all(fixture_dir, area)
    process_next("duckdb", **area)
    dss = get_settings().raw["dss"]
    monkeypatch.setitem(dss, "segment_min_n", int(dss["segment_min_n"]) + 1)
    landing.land(_new_application(fixture_dir, tmp_path / "a", 991030), area["landing_dir"])
    run = process_next("duckdb", mode="incremental", **area)
    assert run["mode"] == "backfill" and "settings" in run["mode_note"]


def test_rejected_run_keeps_the_stages_that_ran(fixture_dir, area, tmp_path):
    _deliver_all(fixture_dir, area)
    process_next("duckdb", **area)
    existing = int(pd.read_csv(fixture_dir / "application_test.csv")["SK_ID_CURR"].iloc[0])
    landing.land(_new_application(fixture_dir, tmp_path / "dup", existing), area["landing_dir"])
    run = process_next("duckdb", **area)
    stages = [s["name"] for s in run["stages"]]
    assert run["status"] == "rejected" and "extract" in stages and "load" not in stages  # stopped at load


def test_duckdb_keeps_spark_target_decisions_on_published_batches(fixture_dir, area, tmp_path):
    _deliver_all(fixture_dir, area)
    process_next("duckdb", **area)
    files = _new_application(fixture_dir, tmp_path / "t", 991040)
    pd.read_json(files[0][1], lines=True).assign(TARGET=1).to_json(files[0][1], orient="records", lines=True)
    # a new application carrying TARGET, without its dates row: engine spark quarantines the application
    # and publishes the batch (with the dates row its quality gate would refuse the batch instead)
    bad = landing.land(files[:1], area["landing_dir"])
    landing.set_status(bad["batch_id"], "published", area["landing_dir"])
    landing.land(_new_application(fixture_dir, tmp_path / "ok", 991041), area["landing_dir"])
    run = process_next("duckdb", **area)
    assert run["status"] == "published", run.get("reason")
    con = duckdb.connect(str(area["dw_path"]), read_only=True)
    try:
        assert con.execute("SELECT COUNT(*) FROM dw.fact_loan_application WHERE application_id = 991040").fetchone()[0] == 0
    finally:
        con.close()


@needs_spark
def test_spark_a_refused_delivery_does_not_block_a_corrected_one(fixture_dir, area, tmp_path):
    _deliver_all(fixture_dir, area)
    process_next("spark", **area)
    files = _new_application(fixture_dir, tmp_path / "t", 991050)
    pd.read_json(files[0][1], lines=True).assign(TARGET=1).to_json(files[0][1], orient="records", lines=True)
    landing.land(files, area["landing_dir"])  # quarantined: target_not_allowed
    assert process_next("spark", **area)["quarantine"]["application"]["reasons"] == {"target_not_allowed": 1}
    landing.land(_new_application(fixture_dir, tmp_path / "ok", 991050), area["landing_dir"])  # corrected
    run = process_next("spark", **area)  # backfill: every batch again
    assert run["status"] == "published" and "application" not in run.get("quarantine", {}), run.get("quarantine")
    con = duckdb.connect(str(area["dw_path"]), read_only=True)
    try:
        assert con.execute("SELECT COUNT(*) FROM dw.fact_loan_application WHERE application_id = 991050").fetchone()[0] == 1
    finally:
        con.close()


def test_changed_sql_forces_a_backfill(fixture_dir, area, tmp_path, monkeypatch):
    import hcdw.config as config

    _deliver_all(fixture_dir, area)
    process_next("duckdb", **area)
    sql = tmp_path / "sql"
    shutil.copytree(config.SQL_DIR, sql)
    (sql / "transform" / "10_agg_credit_profile.sql").write_text(
        (sql / "transform" / "10_agg_credit_profile.sql").read_text() + "\n-- edited\n")
    monkeypatch.setattr(config, "SQL_DIR", sql)
    landing.land(_new_application(fixture_dir, tmp_path / "a", 991060), area["landing_dir"])
    run = process_next("duckdb", mode="incremental", **area)
    assert run["mode"] == "backfill" and "SQL" in run["mode_note"]


def test_v1_keeps_a_published_duplicate_bureau_decision(fixture_dir, area, tmp_path):
    """A batch published under the shared rules may hold a bureau row whose SK_ID_BUREAU was already
    delivered (quarantined: duplicate_bureau_id). Rebuilding with rules v1 must keep that decision."""
    _deliver_all(fixture_dir, area)
    process_next("duckdb", **area)
    bureau = pd.read_csv(fixture_dir / "bureau.csv").head(1).assign(AMT_CREDIT_SUM=1.0)  # same id, other content
    (tmp_path / "b").mkdir()
    bureau.to_csv(tmp_path / "b" / "bureau.csv", index=False)
    dup = landing.land([("bureau", tmp_path / "b" / "bureau.csv")], area["landing_dir"])
    landing.set_status(dup["batch_id"], "published", area["landing_dir"])
    landing.land(_new_application(fixture_dir, tmp_path / "ok", 991070), area["landing_dir"])
    run = process_next("duckdb", **area)
    assert run["status"] == "published", run.get("reason")
