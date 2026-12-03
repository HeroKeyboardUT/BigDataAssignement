"""Ingest door (landing area, POST /api/ingest), worker runs and the API reopening a published warehouse."""
from __future__ import annotations

import json
import os
import shutil
from pathlib import Path

import duckdb
import pandas as pd
import pytest
from fastapi.testclient import TestClient

from hcdw import landing, ops
from hcdw.api.app import create_app
from hcdw.config import get_settings
from hcdw.source_files import find_sources
from hcdw.worker import process_next
from tests.test_engines import needs_spark

NEW_ID = 990001


def _full_delivery(fixture_dir: Path) -> list[tuple[str, Path]]:
    return [(f.source, f.path) for f in find_sources([fixture_dir], get_settings().sources)]


def _new_application(fixture_dir: Path, out: Path, app_id: int = NEW_ID) -> list[tuple[str, Path]]:
    """One new application (JSON Lines, no TARGET) and its dates row, made from a fixture test row."""
    out.mkdir(parents=True, exist_ok=True)
    app = pd.read_csv(fixture_dir / "application_test.csv").head(1).assign(SK_ID_CURR=app_id)
    app.to_json(out / "new_app.jsonl", orient="records", lines=True)
    dates = pd.read_csv(fixture_dir / "application_dates.csv")
    test_ids = set(pd.read_csv(fixture_dir / "application_test.csv")["SK_ID_CURR"])
    dates[dates["SK_ID_CURR"].isin(test_ids)].head(1).assign(SK_ID_CURR=app_id).to_csv(out / "new_dates.csv", index=False)
    return [("application", out / "new_app.jsonl"), ("application_dates", out / "new_dates.csv")]


@pytest.fixture
def area(tmp_path):
    """Isolated landing area, ops folder, warehouse path, lake and an empty model folder."""
    d = {k: tmp_path / k for k in ("landing", "ops", "lake", "models")}
    d["models"].mkdir()
    d["dw"] = tmp_path / "wh" / "hc.duckdb"
    d["dw"].parent.mkdir()
    return d


def _process(area, engine="duckdb", model_dir=None):
    return process_next(engine, landing_dir=area["landing"], ops_dir=area["ops"], dw_path=area["dw"],
                        lake_dir=area["lake"], model_dir=model_dir or area["models"])


# ---- the door --------------------------------------------------------------------------------------
def test_land_stores_a_batch_named_by_source(fixture_dir, area):
    m = landing.land(_full_delivery(fixture_dir), area["landing"])
    assert landing.BATCH_ID_RE.match(m["batch_id"]) and m["status"] == "received"
    files = {f["source"]: f for f in m["files"]}
    assert files["application_history"]["file"] == "application_history.csv"
    assert files["application_history"]["delivered_as"] == "application_train.csv"
    assert files["bureau"]["rows"] == len(pd.read_csv(fixture_dir / "bureau.csv"))
    assert (area["landing"] / m["batch_id"] / "bureau_balance.csv").exists()
    assert [b["batch_id"] for b in landing.list_batches(area["landing"])] == [m["batch_id"]]


def test_batches_received_in_the_same_second_keep_their_order(fixture_dir, area, tmp_path):
    ids = [landing.land(_new_application(fixture_dir, tmp_path / str(i), NEW_ID + i), area["landing"])["batch_id"]
           for i in range(5)]
    assert [b["batch_id"] for b in landing.list_batches(area["landing"])] == ids


@pytest.mark.parametrize("make, message", [
    (lambda d: ("loans", d / "x.csv"), "Unknown source"),
    (lambda d: ("bureau", d / "bureau.xlsx"), "Unsupported source file type"),
    (lambda d: ("bureau", d / "no_key.csv"), "required column(s) missing: SK_ID_BUREAU"),
    (lambda d: ("bureau", d / "empty.csv"), "has no rows"),
])
def test_land_refuses_and_keeps_nothing(area, tmp_path, make, message):
    d = tmp_path / "in"
    d.mkdir()
    (d / "x.csv").write_text("SK_ID_CURR\n1\n")
    (d / "bureau.xlsx").write_text("?")
    (d / "no_key.csv").write_text("SK_ID_CURR,CREDIT_ACTIVE\n1,Active\n")
    (d / "empty.csv").write_text("SK_ID_CURR,SK_ID_BUREAU\n")
    with pytest.raises(landing.IngestError, match=message.replace("(", r"\(").replace(")", r"\)")):
        landing.land([("application", d / "x.csv"), make(d)], area["landing"])
    assert landing.list_batches(area["landing"]) == []
    assert not [p for p in area["landing"].glob("*") if p.name != ".uploads"]


# ---- the worker ------------------------------------------------------------------------------------
def test_worker_publishes_then_adds_a_new_application(fixture_dir, area, tmp_path):
    first = landing.land(_full_delivery(fixture_dir), area["landing"])
    run = _process(area)
    assert run["status"] == "published", run["reason"]
    assert landing.read_manifest(first["batch_id"], area["landing"])["status"] == "published"
    assert [s["name"] for s in run["stages"]][:2] == ["extract", "clean"]
    assert run["scoring"] == {"scored": False, "reason": run["scoring"]["reason"]}  # no model in the folder
    assert run["samples"]["delivered"]["bureau.csv"] and run["samples"]["warehouse"]["application"]
    assert ops.read_run(run["run_id"], area["ops"])["batch_id"] == first["batch_id"]

    second = landing.land(_new_application(fixture_dir, tmp_path / "new"), area["landing"], origin="api")
    run2 = _process(area)
    assert run2["status"] == "published", run2["reason"]
    assert run2["batches"] == [first["batch_id"], second["batch_id"]]
    assert [r["application_id"] for r in run2["samples"]["warehouse"]["application"]] == [NEW_ID]
    con = duckdb.connect(str(area["dw"]), read_only=True)
    try:
        assert con.execute("SELECT is_train FROM mart.v_application_wide WHERE application_id = ?",
                           [NEW_ID]).fetchone() == (False,)
    finally:
        con.close()
    assert _process(area) is None  # nothing left
    assert [r["run_id"] for r in ops.list_runs(area["ops"])] == [run2["run_id"], run["run_id"]]


def test_worker_rejects_a_duplicate_and_keeps_the_live_warehouse(fixture_dir, area, tmp_path):
    landing.land(_full_delivery(fixture_dir), area["landing"])
    assert _process(area)["status"] == "published"
    live = area["dw"].stat()
    existing = int(pd.read_csv(fixture_dir / "application_test.csv")["SK_ID_CURR"].iloc[0])
    dup = landing.land(_new_application(fixture_dir, tmp_path / "dup", app_id=existing), area["landing"])
    run = _process(area)
    assert run["status"] == "rejected" and "duplicate key" in run["reason"]  # v1: the primary key refuses it
    assert "warehouse" not in run["samples"]
    assert area["dw"].stat().st_ino == live.st_ino  # not replaced
    assert landing.read_manifest(dup["batch_id"], area["landing"])["status"] == "rejected"

    later = landing.land(_new_application(fixture_dir, tmp_path / "ok"), area["landing"])
    run2 = _process(area)
    assert run2["status"] == "published" and dup["batch_id"] not in run2["batches"]
    assert later["batch_id"] in run2["batches"]


def test_worker_rejects_a_first_batch_without_history(fixture_dir, area, tmp_path):
    m = landing.land(_new_application(fixture_dir, tmp_path / "new"), area["landing"])
    run = _process(area)
    assert run["status"] == "rejected" and "application_history" in run["reason"]
    assert landing.read_manifest(m["batch_id"], area["landing"])["status"] == "rejected"
    assert not area["dw"].exists()


def test_worker_retries_a_batch_left_processing(fixture_dir, area):
    m = landing.land(_full_delivery(fixture_dir), area["landing"])
    landing.set_status(m["batch_id"], "processing", area["landing"])  # as if a worker was killed
    assert _process(area)["status"] == "published"
    history = [h["status"] for h in landing.read_manifest(m["batch_id"], area["landing"])["history"]]
    assert history == ["received", "processing", "received", "processing", "published"]


def test_pipeline_lock_is_exclusive(area):
    with ops.pipeline_lock(area["ops"]):
        with pytest.raises(ops.PipelineBusyError):
            with ops.pipeline_lock(area["ops"], wait=False):
                pass


def test_worker_scores_new_applications_with_the_trained_model(fixture_dir, area, built, tmp_path):
    pytest.importorskip("lightgbm")
    from dss.train import train

    con = duckdb.connect(str(built[0]), read_only=True)
    try:
        train(con, model_dir=area["models"])
    finally:
        con.close()
    landing.land(_full_delivery(fixture_dir), area["landing"])
    landing.land(_new_application(fixture_dir, tmp_path / "new"), area["landing"])
    assert _process(area)["scoring"]["scored"]
    run = _process(area)
    assert run["status"] == "published" and run["scoring"]["n_scored"] == run["counts"]["cleaned_applications"]
    [assessment] = run["samples"]["warehouse"]["assessment"]
    assert assessment["application_id"] == NEW_ID and assessment["pd_source"] == "model"
    assert assessment["decision"] in ("approve", "review", "reject")


@needs_spark
def test_spark_worker_quarantines_the_duplicate_and_publishes(fixture_dir, area, tmp_path):
    landing.land(_full_delivery(fixture_dir), area["landing"])
    assert _process(area, "spark")["status"] == "published"
    existing = int(pd.read_csv(fixture_dir / "application_test.csv")["SK_ID_CURR"].iloc[0])
    dup = landing.land(_new_application(fixture_dir, tmp_path / "dup", app_id=existing), area["landing"])
    run = _process(area, "spark")
    assert run["status"] == "published", run["reason"]
    assert run["quarantine"]["application"]["reasons"] == {"duplicate_application_id": 1}
    assert run["quarantine"]["application_dates"]["reasons"] == {"duplicate_application_id": 1}
    assert run["quarantine"]["application"]["sample"][0]["_source_file"] == "application.jsonl"
    assert landing.read_manifest(dup["batch_id"], area["landing"])["status"] == "published"


# ---- API -------------------------------------------------------------------------------------------
@pytest.fixture
def client(built, area):
    with TestClient(create_app(dw_path=built[0], landing_dir=area["landing"], ops_dir=area["ops"])) as c:
        yield c


def test_api_publishes_the_source_contract(client):
    sources = {s["source"]: s for s in client.get("/api/ingest/sources").json()}
    assert set(sources) == set(get_settings().sources)
    app = sources["application"]
    assert app["target"] == "not allowed" and sources["application_history"]["target"] == "required"
    assert app["keys"] == ["SK_ID_CURR"] and ".jsonl" in app["accepted_extensions"]
    assert {"name": "AMT_INCOME_TOTAL", "type": "DOUBLE"} in app["columns"]
    assert "IS_TRAIN" not in {c["name"] for c in app["columns"]}
    assert sources["bureau_balance"]["target"] is None


def test_api_ingest_receives_a_batch(client, fixture_dir, area, tmp_path):
    files = _new_application(fixture_dir, tmp_path / "new")
    with open(files[0][1], "rb") as a, open(files[1][1], "rb") as d:
        r = client.post("/api/ingest", files=[("application", ("my app.jsonl", a)), ("application_dates", ("d.csv", d))])
    assert r.status_code == 202, r.text
    m = r.json()
    assert m["origin"] == "api" and [f["file"] for f in m["files"]] == ["application.jsonl", "application_dates.csv"]
    assert m["files"][0]["delivered_as"] == "my app.jsonl"
    assert client.get(f"/api/ingest/{m['batch_id']}").json()["status"] == "received"
    assert [b["batch_id"] for b in client.get("/api/ingest").json()] == [m["batch_id"]]
    assert client.get("/api/pipeline/status").json()["batches"]["received"] == 1
    assert not list((area["landing"] / ".uploads").glob("*"))  # temporary upload folder cleaned


@pytest.mark.parametrize("files, status, detail", [
    ([("loans", ("x.csv", b"SK_ID_CURR\n1\n"))], 422, "Unknown source"),
    ([("bureau", ("b.txt", b"x"))], 422, "Unsupported"),
    ([("bureau", ("b.csv", b"SK_ID_CURR\n1\n"))], 422, "SK_ID_BUREAU"),
])
def test_api_ingest_refuses_bad_deliveries(client, area, files, status, detail):
    r = client.post("/api/ingest", files=files)
    assert r.status_code == status and detail in r.json()["detail"]
    assert client.get("/api/ingest").json() == []


def test_api_ingest_needs_files_named_by_source(client):
    assert client.post("/api/ingest", data={"application": "1"}).status_code == 400
    assert client.post("/api/ingest", data={}).status_code == 422


def test_api_ingest_refuses_oversized_uploads(client, monkeypatch):
    s = get_settings()
    monkeypatch.setitem(s.raw, "ingest", {"max_upload_mb": 0})
    r = client.post("/api/ingest", files=[("bureau", ("b.csv", b"SK_ID_CURR,SK_ID_BUREAU\n1,2\n"))])
    assert r.status_code == 413


def test_api_pipeline_runs(client, fixture_dir, area):
    assert client.get("/api/pipeline/runs").json() == []
    landing.land(_full_delivery(fixture_dir), area["landing"])
    run = _process(area)
    [summary] = client.get("/api/pipeline/runs").json()
    assert summary["run_id"] == run["run_id"] and summary["status"] == "published"
    full = client.get(f"/api/pipeline/runs/{run['run_id']}").json()
    assert full["quality"]["passed"] and full["samples"]["delivered"]
    json.dumps(full, allow_nan=False)  # browsers reject NaN
    assert client.get("/api/pipeline/runs/r20990101T000000Z-abcdef").status_code == 404
    assert client.get("/api/pipeline/runs/..%2Fworker").status_code == 404
    assert client.get("/api/ingest/b-nope").status_code == 404


def test_api_pipeline_status_reads_the_worker_heartbeat(client, area):
    assert client.get("/api/pipeline/status").json()["worker"] == {"alive": False}
    ops.heartbeat(area["ops"], state="idle", engine="spark", mode="incremental", poll_seconds=5)
    status = client.get("/api/pipeline/status").json()
    assert status["worker"]["alive"] and status["worker"]["pid"] == os.getpid()
    # what the running worker does, not only what the settings say
    assert status["engine"] == "spark" and status["mode"] == "incremental"
    assert status["configured"] == {"engine": "duckdb", "mode": "backfill", "income_cap_basis": "all"}


# ---- reopening a published warehouse ----------------------------------------------------------------
def _n_applications(client) -> int:
    return client.get("/api/kpis").json()["n_applications"]


@pytest.mark.parametrize("reload", [True, False])
def test_api_reopens_the_warehouse_on_publish_when_configured(built, tmp_path, reload):
    dw = tmp_path / "hc.duckdb"
    shutil.copy(built[0], dw)
    with TestClient(create_app(dw_path=dw, reload_on_publish=reload)) as c:
        before = _n_applications(c)
        new = tmp_path / "new.duckdb"
        shutil.copy(built[0], new)
        con = duckdb.connect(str(new))
        con.execute("DELETE FROM dw.fact_loan_application WHERE application_id IN "
                    "(SELECT application_id FROM dw.fact_loan_application LIMIT 3)")
        con.close()
        os.replace(new, dw)  # what the pipeline does when it publishes
        assert _n_applications(c) == (before - 3 if reload else before)


def test_hcdw_score_refuses_while_another_pipeline_holds_the_lock(tmp_path, monkeypatch):
    from typer.testing import CliRunner

    from hcdw.cli import app

    monkeypatch.setenv("OPS_DIR", str(tmp_path / "ops"))
    with ops.pipeline_lock(tmp_path / "ops"):
        result = CliRunner().invoke(app, ["score"])
    assert result.exit_code == 1 and "Another pipeline run" in result.output


# ---- robustness ------------------------------------------------------------------------------------
def test_a_failing_post_build_step_still_records_the_run(fixture_dir, area, monkeypatch):
    import hcdw.worker as worker

    def broken(*_args, **_kwargs):
        raise RuntimeError("cannot read the delivered file")

    monkeypatch.setattr(worker, "_delivered", broken)  # e.g. a corrupt Parquet page the door could not see
    m = landing.land(_full_delivery(fixture_dir), area["landing"])
    run = _process(area)
    assert run["status"] == "published" and run["samples"]["delivered"] == {}
    assert landing.read_manifest(m["batch_id"], area["landing"])["status"] == "published"
    assert ops.read_run(run["run_id"], area["ops"]) is not None


def test_a_machine_failure_is_retried_then_given_up(fixture_dir, area, monkeypatch):
    import duckdb as ddb

    import hcdw.worker as worker

    def disk_trouble(*_args, **_kwargs):
        raise ddb.IOException("No space left on device")

    monkeypatch.setattr(worker, "run_pipeline", disk_trouble)
    m = landing.land(_full_delivery(fixture_dir), area["landing"])
    statuses = [_process(area)["status"] for _ in range(worker.MAX_ATTEMPTS)]
    assert statuses == ["failed"] * (worker.MAX_ATTEMPTS - 1) + ["rejected"]
    manifest = landing.read_manifest(m["batch_id"], area["landing"])
    assert manifest["status"] == "rejected" and manifest["reason"].startswith(f"gave up after {worker.MAX_ATTEMPTS}")


def test_an_unreadable_manifest_is_skipped(fixture_dir, area):
    m = landing.land(_full_delivery(fixture_dir), area["landing"])
    (area["landing"] / m["batch_id"] / "manifest.json").write_text("{not json")
    assert landing.list_batches(area["landing"]) == []
    assert _process(area) is None


def test_a_second_worker_does_not_start(area):
    from hcdw.worker import serve

    ops.write_json(area["ops"] / "worker.json", {"pid": os.getppid(), "state": "idle", "poll_seconds": 5,
                                                 "last_seen": ops.utc_now()})
    with pytest.raises(RuntimeError, match="Another `hcdw worker` is running"):
        serve("duckdb", once=True, landing_dir=area["landing"], ops_dir=area["ops"], dw_path=area["dw"])


def test_api_ingest_needs_a_declared_size_and_the_same_origin(client):
    def chunks():
        yield b"--x\r\n"

    r = client.post("/api/ingest", content=chunks(), headers={"content-type": "multipart/form-data; boundary=x"})
    assert r.status_code == 411
    r = client.post("/api/ingest", files=[("bureau", ("b.csv", b"SK_ID_CURR,SK_ID_BUREAU\n1,2\n"))],
                    headers={"origin": "http://evil.example"})
    assert r.status_code == 403


def test_an_engine_internal_error_is_retried(fixture_dir, area, monkeypatch):
    import duckdb as ddb

    import hcdw.worker as worker

    def engine_bug(*_args, **_kwargs):
        raise ddb.InternalException("INTERNAL Error: dict-surviving cache")

    monkeypatch.setattr(worker, "run_pipeline", engine_bug)
    landing.land(_full_delivery(fixture_dir), area["landing"])
    assert _process(area)["status"] == "failed"  # back to received, tried again later
