"""`hcdw worker`: turns received batches into a published warehouse, one batch at a time.

For the oldest received batch the worker builds the warehouse with the configured engine and mode:
backfill from every published batch plus that one, or incremental (that batch added to what the
published warehouse holds; a backfill instead whenever ops.incremental_blocker says it cannot). It scores every application with the trained model, runs
the data-quality checks and publishes the result. If a check fails, or the batch cannot be built,
the batch is rejected and the live warehouse stays as it was. One run, one log in <ops_dir>/runs/.

With storage lake the run writes the batch's partitions into the lake (hcdw.lake). After publishing, the
worker records the state and commits the batch (a backfill: every batch it holds); a rejected or failed run
rolls the batch back, so the lake stays at the committed batches and the next run can still be incremental,
whichever engine runs it. Before an incremental lake run the worker rolls back whatever a run that died
left uncommitted (hcdw.lake.recover).

A failure of the machine rather than of the data (no Java for the spark engine, the warehouse file
held by another process, out of memory or disk, a dead Spark JVM) puts the batch back to `received`,
so it is tried again on the next poll - at most MAX_ATTEMPTS times, then it is rejected, so one batch
cannot hold the queue forever. Whatever happens after the build (samples, run log), the run log and
the batch status are always written.
"""
from __future__ import annotations

import json
import logging
import os
import time
from pathlib import Path

import duckdb

from hcdw import landing, ops
from hcdw import lake as layout
from hcdw.config import effective_rules, effective_storage, get_settings, validate_engine, validate_mode
from hcdw.db import sql_literal_path
from hcdw.etl.extract import header_map, reader_sql
from hcdw.rules import cast_sql
from hcdw.etl.pipeline import DataQualityError, WarehouseLockedError
from hcdw.etl.pipeline import run as run_pipeline
from hcdw.spark.session import SparkUnavailableError

log = logging.getLogger(__name__)

MAX_ATTEMPTS = 3


def _retryable(exc: BaseException) -> bool:
    """A failure of the machine, not of the batch: retry it later instead of rejecting the data."""
    try:
        from py4j.protocol import Py4JError  # a dead or failing Spark JVM
    except ImportError:  # engine spark not installed
        Py4JError = ()  # noqa: N806
    # duckdb.InternalException: an engine bug, not the batch's fault (seen once in DuckDB 2.0.0, gone on rerun)
    if isinstance(exc, (SparkUnavailableError, WarehouseLockedError, MemoryError, duckdb.IOException,
                        duckdb.OutOfMemoryException, duckdb.InternalException)) or (Py4JError and isinstance(exc, Py4JError)):
        return True
    # disk full, connection refused, permission problems - but a missing source file is about the data
    return isinstance(exc, OSError) and not isinstance(exc, FileNotFoundError)


def _safe(what: str, fn, default):
    """Run a post-build step; a failure is logged and never stops the run from being recorded."""
    try:
        return fn()
    except Exception:  # noqa: BLE001
        log.exception("run log: %s failed", what)
        return default
SCORING_KEYS = ("scored", "reason", "scope", "scope_reason", "carried", "n_scored", "n_train", "n_test", "n_rule_hits", "test_approval_rate",
                "approval_rate", "referral_rate", "reject_rate", "mean_pd_test")


def _rows(con: duckdb.DuckDBPyConnection, sql: str, params: list | None = None) -> list[dict]:
    cur = con.execute(sql, params or [])
    names = [d[0] for d in cur.description]
    return [dict(zip(names, r)) for r in cur.fetchall()]


def _delivered(manifest: dict, landing_dir: Path, n: int) -> tuple[dict[str, list[dict]], list[int]]:
    """First n rows of every file of the batch, and the application ids it delivers (first n)."""
    con = duckdb.connect()
    samples, app_ids = {}, []
    try:
        for f in manifest["files"]:
            path = landing_dir / manifest["batch_id"] / f["file"]
            samples[f["file"]] = _rows(con, f"SELECT * FROM {reader_sql(path)} LIMIT {int(n)}")
            if f["table"] == "application" and len(app_ids) < n:
                cols = header_map(con, path)
                # cast as text through the shared rules: a plain TRY_CAST is pushed into the CSV reader,
                # which raises on a value such as 'NaN' instead of giving NULL
                key = cast_sql(f'CAST("{cols["sk_id_curr"]}" AS VARCHAR)', "BIGINT", "duckdb")
                ids = con.execute(f"SELECT {key} FROM {reader_sql(path)} LIMIT {int(n - len(app_ids))}").fetchall()
                app_ids += [int(r[0]) for r in ids if r[0] is not None]
    finally:
        con.close()
    return samples, app_ids


def _in_warehouse(dw_path: Path, app_ids: list[int]) -> dict[str, list[dict]]:
    """The batch's applications as the published warehouse holds them: wide row, assessment, rule hits."""
    if not app_ids:
        return {}
    con = duckdb.connect(str(dw_path), read_only=True)
    try:
        ids = ", ".join(str(int(i)) for i in app_ids)
        return {
            "application": _rows(con, f"SELECT * FROM mart.v_application_wide WHERE application_id IN ({ids}) "
                                      "ORDER BY application_id"),
            "assessment": _rows(con, f"SELECT * FROM dw.fact_risk_assessment WHERE application_id IN ({ids}) "
                                     "ORDER BY application_id"),
            "rule_hits": _rows(con, f"SELECT * FROM dw.fact_rule_hit WHERE application_id IN ({ids}) "
                                    "ORDER BY application_id, rule_code"),
        }
    finally:
        con.close()


def _quarantined(relation: str, batch_id: str, n: int, attach: Path | None = None) -> dict[str, dict]:
    """Rows of this batch that the shared rules (hcdw.rules) refused, per table: counts by reason, samples.

    relation: the quarantine rows (columns hcdw.rules.QUARANTINE_COLUMNS); attach: a warehouse file
    attached read-only as `published` first. A sample row shows the delivered values (_row) as columns."""
    out: dict[str, dict] = {}
    con = duckdb.connect()
    try:
        if attach is not None:
            con.execute(f"ATTACH {sql_literal_path(attach)} AS published (READ_ONLY)")
        counts = con.execute(f"SELECT _table, _reason, COUNT(*) FROM {relation} WHERE _batch_id = ? "
                             "GROUP BY 1, 2 ORDER BY 1, 2", [batch_id]).fetchall()
        for table, reason, count in counts:
            out.setdefault(table, {"reasons": {}, "sample": []})["reasons"][reason] = count
        for table, q in out.items():
            rows = _rows(con, f"SELECT _reason, _source, _source_file, _row FROM {relation} "
                              f"WHERE _batch_id = ? AND _table = ? ORDER BY _source_file, _row LIMIT {int(n)}",
                         [batch_id, table])
            q["sample"] = [{"_reason": r["_reason"], **json.loads(r["_row"] or "{}"),
                            "_source": r["_source"], "_source_file": r["_source_file"]} for r in rows]
    finally:
        con.close()
    return out


def _lake_quarantine(lake_dir: Path) -> str | None:
    """The quarantine rows of the lake (storage lake, either engine) as a DuckDB relation; None when it holds none."""
    folder = Path(lake_dir) / "quarantine"
    return layout.read_partitioned(folder, every_table=True) if layout.has_partitions(folder, every_table=True) else None


def _from_report(report: dict) -> dict:
    """The parts of a pipeline report a run log shows."""
    lake = report.get("lake") or {}
    return {
        **({"affected": report["affected"]} if "affected" in report else {}),
        "stages": [{"name": k, "sec": v} for k, v in report["timings_sec"].items()],
        "counts": {
            "extracted": report.get("extracted_rows"),
            "lake": {k: lake[k] for k in ("bronze", "silver", "gold") if k in lake} or None,
            "contract": report.get("aggregated_rows"),
            "cleaned_applications": report.get("cleaned_applications"),
            "loaded": report.get("loaded_rows"),
        },
        "scoring": {k: v for k, v in (report.get("scoring") or {}).items() if k in SCORING_KEYS} or None,
        "quality": report["data_quality"],
    }


def process_next(engine: str | None = None, *, mode: str | None = None, landing_dir: Path | None = None,
                 ops_dir: Path | None = None, dw_path: Path | None = None, lake_dir: Path | None = None,
                 model_dir: Path | None = None) -> dict | None:
    """Process the oldest received batch; returns its run log, or None when nothing is waiting."""
    s = get_settings()
    engine = validate_engine(engine or s.engine)
    mode = validate_mode(mode or s.mode)
    rules = effective_rules(engine)
    storage = effective_storage(engine, rules=rules)
    landing_dir = Path(landing_dir or s.landing_dir)
    dw_path = Path(dw_path or s.dw_path)
    lake_dir = Path(lake_dir or s.lake_dir)
    n = int(s.worker["sample_rows"])
    with ops.pipeline_lock(ops_dir):
        batches = landing.list_batches(landing_dir)
        for b in batches:  # holding the lock, nobody else is processing: a leftover of a killed worker
            if b["status"] == "processing":
                b.update(landing.set_status(b["batch_id"], "received", landing_dir,
                                            reason="worker stopped while processing; retried"))
        pending = [b for b in batches if b["status"] == "received"]
        if not pending:
            return None
        batch = pending[0]
        batch_id = batch["batch_id"]
        run_id = ops.stamp_id("r")
        started = ops.utc_now()
        t0 = time.perf_counter()
        ops.heartbeat(ops_dir, state="processing", batch_id=batch_id, run_id=run_id, engine=engine, mode=mode,
                      storage=storage, income_cap_basis=s.income_cap_basis, poll_seconds=s.worker["poll_seconds"])
        landing.set_status(batch_id, "processing", landing_dir, run_id=run_id, reason=None)
        published = [b for b in batches if b["status"] == "published"]
        included = published + [batch]
        run_mode, note = "backfill", None
        if mode == "incremental":
            blocker = ops.incremental_blocker(ops_dir, engine=engine, published=[b["batch_id"] for b in published],
                                              dw_path=dw_path, lake_dir=lake_dir, model_dir=model_dir, storage=storage)
            run_mode, note = ("incremental", None) if blocker is None else ("backfill", f"backfill instead of incremental: {blocker}")
        run: dict = {"run_id": run_id, "batch_id": batch_id, "batches": [b["batch_id"] for b in included],
                     "engine": engine, "mode": run_mode, "rules": rules, "storage": storage,
                     **({"mode_note": note} if note else {}),
                     "started_at": started, "delivered": {f["file"]: f["rows"] for f in batch["files"]}}
        log.info("run %s: batch %s with %d earlier batch(es), engine %s, storage %s, %s%s", run_id, batch_id,
                 len(included) - 1, engine, storage, run_mode, f" ({note})" if note else "")

        report, status, reason = None, "published", None
        try:
            if storage == "lake" and run_mode == "incremental":  # a backfill rewrites the lake anyway
                if stray := layout.recover(lake_dir):
                    run["lake_recovered"] = stray
                    log.warning("run %s: rolled back uncommitted batch(es) %s left in the lake", run_id, stray)
            if run_mode == "incremental":
                report = run_pipeline(None, dw_path, engine=engine, lake_dir=lake_dir, score=True, model_dir=model_dir,
                                      new_files=landing.batch_files([batch], landing_dir), live_dw=dw_path,
                                      rules=rules, storage=storage)
            else:
                report = run_pipeline(None, dw_path, engine=engine, lake_dir=lake_dir,
                                      files=landing.batch_files(included, landing_dir), score=True, model_dir=model_dir,
                                      published={b["batch_id"] for b in published}, rules=rules, storage=storage)
        except DataQualityError as exc:
            report, status = exc.report, "rejected"
            failed = [c for c in exc.report["data_quality"]["checks"] if not c["passed"]]
            reason = "data-quality check(s) failed: " + "; ".join(f"{c['name']} ({c['detail']})" for c in failed)
        except Exception as exc:  # noqa: BLE001 - every failure is classified and recorded
            log.exception("run %s failed", run_id)
            reason = f"{type(exc).__name__}: {exc}"
            if getattr(exc, "timings", None):  # the stages that ran before it failed
                run["stages"] = [{"name": k, "sec": v} for k, v in exc.timings.items()]
            attempts = int(batch.get("attempts") or 0) + 1
            if _retryable(exc) and attempts < MAX_ATTEMPTS:
                status = "failed"
            else:
                status = "rejected"  # the batch cannot be built (e.g. no historical applications yet)
                if _retryable(exc):
                    reason = f"gave up after {attempts} attempts: {reason}"
            if engine == "spark":  # the session may be dead: the next run starts a fresh one
                from hcdw.spark.session import stop_spark

                _safe("stopping spark", stop_spark, None)

        if status == "published":
            _safe("recording the published state", lambda: ops.write_state(
                ops_dir, engine=engine, batches=run["batches"], dw_path=dw_path, lake_dir=lake_dir,
                model_dir=model_dir, storage=storage), None)
            if storage == "lake":  # a backfill rewrote the lake: it holds every batch of the run
                held = run["batches"] if run_mode == "backfill" else [batch_id]
                _safe("committing the lake", lambda: layout.commit(lake_dir, *held), None)
        if report is not None:
            run.update(_from_report(report))
        samples, app_ids = _safe("reading the delivered rows", lambda: _delivered(batch, landing_dir, n), ({}, []))
        run["samples"] = {"delivered": samples}
        if storage == "lake" and report is not None and (lake_q := _lake_quarantine(lake_dir)) is not None:
            run["quarantine"] = _safe("reading the quarantine", lambda: _quarantined(lake_q, batch_id, n), {})
        elif storage == "warehouse" and rules == "v2" and status == "published":  # a rejected build is discarded
            run["quarantine"] = _safe("reading the quarantine", lambda: _quarantined(
                "published.staging.quarantine", batch_id, n, attach=dw_path), {})
        if storage == "lake" and status != "published":  # after the quarantine of the run was read
            _safe("rolling back the lake", lambda: layout.rollback(lake_dir, batch_id), None)
        if status == "published":
            run["samples"]["warehouse"] = _safe("reading the warehouse", lambda: _in_warehouse(dw_path, app_ids), {})
        run.update(status=status, reason=reason, finished_at=ops.utc_now(),
                   duration_sec=round(time.perf_counter() - t0, 2))
        _safe("writing the run log", lambda: ops.write_run(run, ops_dir), None)
        extra = {"attempts": int(batch.get("attempts") or 0) + 1} if status == "failed" else {}
        landing.set_status(batch_id, "received" if status == "failed" else status, landing_dir,
                           run_id=run_id, reason=reason, **extra)
        log.info("run %s: batch %s %s%s", run_id, batch_id, status, f" ({reason})" if reason else "")
        return run


def serve(engine: str | None = None, poll_seconds: float | None = None, once: bool = False,
          mode: str | None = None, **paths) -> None:
    """Poll the landing area and process batches until stopped (Ctrl+C); once: drain what waits, then stop."""
    s = get_settings()
    poll = float(poll_seconds or s.worker["poll_seconds"])
    engine = validate_engine(engine or s.engine)
    mode = validate_mode(mode or s.mode)
    storage = effective_storage(engine)  # a combination the pipeline cannot build stops the worker here, not per run
    other = ops.worker_status(paths.get("ops_dir"))
    if other.get("alive") and other.get("pid") != os.getpid() and other.get("state") != "stopped":
        raise RuntimeError(f"Another `hcdw worker` is running (pid {other['pid']}); stop it first")
    landing.remove_stale(paths.get("landing_dir"))
    beat = {"engine": engine, "mode": mode, "storage": storage, "income_cap_basis": s.income_cap_basis, "poll_seconds": poll}
    log.info("worker started: engine %s, storage %s, mode %s, polling %s every %.0fs", engine, storage, mode,
             paths.get("landing_dir") or s.landing_dir, poll)
    try:
        while True:
            ops.heartbeat(paths.get("ops_dir"), state="idle", **beat)
            try:
                run = process_next(engine, mode=mode, **paths)
            except Exception:  # noqa: BLE001 - one broken run must not stop the worker
                log.exception("worker: the run could not be completed; trying again in %.0fs", poll)
                run = {"status": "failed"}
            if run is not None and run["status"] != "failed":
                continue  # more may be waiting
            if once:
                return
            time.sleep(poll)
    except KeyboardInterrupt:
        log.info("worker stopped")
    finally:
        ops.heartbeat(paths.get("ops_dir"), state="stopped", **beat)
