"""Source Simulator (tools/source_simulator): its generators, and its saved test cases end to end -
delivered through POST /api/ingest, built by the worker, read back from GET /api/assessment/{id}."""
from __future__ import annotations

import sys
from pathlib import Path

import duckdb
import pandas as pd
import pytest
from fastapi.testclient import TestClient

from hcdw import landing
from hcdw.api.app import create_app
from hcdw.config import ROOT, get_settings
from hcdw.source_files import find_sources
from hcdw.worker import process_next

pytest.importorskip("lightgbm")
sys.path.insert(0, str(ROOT / "tools" / "source_simulator"))
import sim_core as sc  # noqa: E402

CASES = sorted((ROOT / "tools" / "source_simulator" / "cases").glob("*.json"))


# ---- generators ------------------------------------------------------------------------------------
def test_expected_outcome_of_combined_types():
    assert sc.expected(["often_late", "severe_overdue"]) == {
        "rule_hits": ["BR-RF-02", "BR-RF-03"], "credit_history_status": "Clean history"}
    assert sc.expected(["no_bureau", "many_refused"])["credit_history_status"] == "No bureau"
    with pytest.raises(ValueError, match="cannot be combined"):
        sc.expected(["no_bureau", "bureau_overdue"])
    with pytest.raises(ValueError, match="Unknown"):
        sc.expected(["nope"])


def test_history_keys_are_consistent():
    h = sc.generate_history(930000001, ["many_refused", "often_late"], n_loans=4, seed=1)
    prev = h["previous_application"]
    assert (prev["NAME_CONTRACT_STATUS"] == "Approved").mean() < 0.5
    approved = set(prev.loc[prev["NAME_CONTRACT_STATUS"] == "Approved", "SK_ID_PREV"])
    assert set(h["installments_payments"]["SK_ID_PREV"]) <= approved
    inst = h["installments_payments"]
    assert 0.2 < (inst["DAYS_ENTRY_PAYMENT"] > inst["DAYS_INSTALMENT"]).mean() <= 0.5
    assert set(h["bureau_balance"]["SK_ID_BUREAU"]) == set(h["bureau"]["SK_ID_BUREAU"])
    assert (h["bureau"]["SK_ID_CURR"] == 930000001).all()
    assert sc.generate_history(930000002, ["no_bureau"])["bureau"].empty


def test_write_files_in_the_chosen_formats(tmp_path):
    case = sc.make_case("x", ["no_bureau"], 930000003, 3, "2018-05-17")
    files = dict(case.files(tmp_path))
    assert "bureau" not in files  # nothing to deliver
    assert files["application"].suffix == ".jsonl" and files["previous_application"].suffix == ".parquet"
    assert pd.read_json(files["application"], lines=True)["SK_ID_CURR"].tolist() == [930000003]
    assert "TARGET" not in pd.read_json(files["application"], lines=True).columns
    again = sc.Case.from_json(case.to_json())
    assert again.app_id == case.app_id and again.expected == case.expected
    assert again.history["previous_application"].shape == case.history["previous_application"].shape


# ---- saved cases, end to end -------------------------------------------------------------------------
@pytest.fixture(scope="module")
def warehouse(fixture_dir, built, tmp_path_factory):
    """A published warehouse of the fixture history, its model, and an API that reopens it on publish."""
    from dss.train import train

    root = tmp_path_factory.mktemp("simulator")
    paths = {"landing_dir": root / "landing", "ops_dir": root / "ops", "dw_path": root / "hc.duckdb",
             "lake_dir": root / "lake", "model_dir": root / "models"}
    con = duckdb.connect(str(built[0]), read_only=True)
    try:
        train(con, model_dir=paths["model_dir"])
    finally:
        con.close()
    landing.land([(f.source, f.path) for f in find_sources([fixture_dir], get_settings().sources)], paths["landing_dir"])
    assert process_next("duckdb", **paths)["status"] == "published"
    app = create_app(dw_path=paths["dw_path"], model_dir=paths["model_dir"], landing_dir=paths["landing_dir"],
                     ops_dir=paths["ops_dir"], reload_on_publish=True)
    with TestClient(app) as client:
        yield paths, client


def test_there_are_cases_for_every_history_type():
    types = {t for p in CASES for t in sc.Case.from_json(p.read_text()).history_types}
    assert len(CASES) >= 3 and types == set(sc.HISTORY_TYPES)


@pytest.mark.parametrize("path", CASES, ids=[p.stem for p in CASES])
def test_saved_case_passes_end_to_end(warehouse, path, tmp_path):
    paths, client = warehouse
    case = sc.Case.from_json(path.read_text())
    sim = sc.SimClient(client)
    batch = sim.ingest(case.files(tmp_path))
    run = process_next("duckdb", mode="incremental", **paths)
    assert run["batch_id"] == batch["batch_id"] and run["status"] == "published", run.get("reason")
    assert sim.batch(batch["batch_id"])["status"] == "published"
    assessment = sim.assessment(case.app_id)
    assert assessment is not None and assessment["pd_source"] == "model"
    result = sc.compare(case.expected, assessment)
    assert result["passed"], result["checks"]


def test_streamlit_app_sends_a_batch_and_shows_the_verdict(warehouse, monkeypatch):
    """The app itself, headless: send the default scenario, let the worker run, read PASS."""
    from unittest import mock

    from streamlit.testing.v1 import AppTest

    paths, client = warehouse
    monkeypatch.chdir(ROOT / "tools" / "source_simulator")
    with mock.patch("httpx.Client", lambda base_url=None, timeout=None: client):
        at = AppTest.from_file(str(ROOT / "tools" / "source_simulator" / "app.py"), default_timeout=120).run()
        assert not at.exception, at.exception
        next(b for b in at.button if b.label.startswith("Send batch")).click().run()
        assert not at.exception, at.exception
        assert any("Waiting for the worker" in s.label for s in at.status)
        assert process_next("duckdb", mode="incremental", **paths)["status"] == "published"
        at.run()
        at.run()  # the panel notices the published batch and renders the final state
        assert not at.exception, at.exception
        assert any("PASS" in s.value for s in at.success), [s.value for s in at.success] + [e.value for e in at.error]
        assert {m.label for m in at.metric} >= {"Grade", "Decision", "PD", "Credit up to"}
