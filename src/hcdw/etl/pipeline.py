"""End-to-end ETL: extract -> clean -> aggregate -> load -> quality. Always builds the LOCAL file;
use `hcdw push` (or `hcdw etl --push`) to publish it to MotherDuck.

Two engines build the staging contract (hcdw.contract): `duckdb` (the default) and `spark`. Where it is
built is pipeline.storage: `warehouse` (engine duckdb only, the default: extract + aggregate inside the
warehouse file) or `lake` (source files -> bronze -> silver -> gold Parquet lake of hcdw.lake, written by
either engine, then loaded into DuckDB; engine spark always builds there). clean, load and quality run the
same way after either. pipeline.rules picks the data rules of engine duckdb: v1 (TRY_CAST, the default) or
v2, the shared rules (hcdw.rules) engine spark always runs and the lake needs. Every build records how it
was made in meta.build_info (engine, mode, rules, storage, contract hash, batches), and every staging row of
a source file carries its lineage (_batch_id, _source).

The warehouse is built in a side file (<dw>.building) and swapped in only after every step has
succeeded and every data-quality check has passed, so a failed, interrupted or failing-DQ run never
replaces the live warehouse. dq_report.json is written either way (`published` says which).
"""
from __future__ import annotations

import logging
import math
import os
import shutil
from datetime import datetime
from pathlib import Path

from hcdw.config import SQL_DIR, effective_rules, effective_storage, get_settings, validate_engine
from hcdw.contract import AGG_TABLES, SOURCE_TABLES
from hcdw.db import get_conn, run_sql_file, sql_literal_path
from hcdw.etl.aggregate import aggregate
from hcdw.etl.clean import clean
from hcdw.etl.extract import append_files, extract_files, extract_files_v2, silver_files
from hcdw.etl.load import load
from hcdw.etl.quality import run_checks
from hcdw.incremental import (affected, carry_assessments, live_income_cap, merge_aggregates_duckdb,
                               register_affected)
from hcdw.source_files import Located, locate, require_history
from hcdw.timing import step as _step

log = logging.getLogger(__name__)


class WarehouseLockedError(RuntimeError):
    """The finished warehouse could not replace the old file (another process has it open)."""


class DataQualityError(RuntimeError):
    """Data-quality checks failed: the new build was discarded and the live warehouse kept.

    `report` is the run report (also written to dq_report.json) with the failing checks."""

    def __init__(self, report: dict, report_path: Path):
        self.report = report
        failed = [c for c in report["data_quality"]["checks"] if not c["passed"]]
        lines = "\n".join(f"  {c['name']}: {c['detail']}" for c in failed)
        super().__init__(f"{len(failed)} data-quality check(s) failed; the warehouse was not replaced "
                         f"(old {Path(report['dw_path']).name} kept). Report: {report_path}\n{lines}")


def _remove(*paths: Path) -> None:
    for p in paths:
        p.unlink(missing_ok=True)




def run(source_dir: Path | None, dw_path: Path | None = None, extra_source_dirs: list[Path] | tuple[Path, ...] = (),
        engine: str | None = None, lake_dir: Path | None = None, files: list[Located] | None = None,
        score: bool = False, model_dir: Path | None = None, new_files: list[Located] | None = None,
        live_dw: Path | None = None, published: set[str] = frozenset(), rules: str | None = None,
        storage: str | None = None) -> dict:
    """Build the warehouse from source_dir; optional sources may also live in extra_source_dirs.

    engine: `duckdb` or `spark` (default: pipeline.engine in settings). lake_dir: the data lake of storage
    lake (default: paths.lake_dir). files: build from exactly these files instead of a folder
    (the batches of the landing area; source_dir is then ignored). score: grade every application
    with the model in model_dir (default models/) before the quality checks; without a model the
    warehouse is published unscored and the report says why.

    new_files + live_dw: incremental run (hcdw.incremental) - add this one batch to what the published
    warehouse live_dw holds (storage warehouse: its staging tables; storage lake: the lake) instead of
    building from every batch. published: ids of the batches among `files` that were published
    before (see hcdw.etl.extract.extract_files). rules: `v1` or `v2` (default: pipeline.rules); engine
    spark always runs v2 (hcdw.rules), which quarantines refused rows instead of failing the build.
    storage: `warehouse` or `lake` (default: pipeline.storage; see hcdw.config.effective_storage)."""
    settings = get_settings()
    engine = validate_engine(engine or settings.engine)
    rules = effective_rules(engine, rules)
    storage = effective_storage(engine, storage, rules)
    dw_path = Path(dw_path or settings.dw_path)
    lake_report = None
    quarantined = None
    incremental = new_files is not None
    if incremental:
        if live_dw is None or not Path(live_dw).exists():
            raise FileNotFoundError(f"An incremental run needs the published warehouse: {live_dw} not found")
        files, where = new_files, "the batch"
    elif files is None:  # fail before touching any file when the sources are missing
        if source_dir is None or not Path(source_dir).is_dir():
            raise FileNotFoundError(f"Source folder not found: {source_dir}")
        files = locate([Path(source_dir), *map(Path, extra_source_dirs)], settings.sources)
        where = str(source_dir)
    else:
        require_history(files, settings.sources)
        where = "the batches"
    if engine == "spark":  # fail before touching any file when Java or PySpark is missing
        from hcdw.spark.session import ensure_available

        ensure_available()
    building = dw_path.with_name(dw_path.name + ".building")
    _remove(building, Path(f"{building}.wal"))
    timings: dict[str, float] = {}
    lake_timings: dict[str, float] = {}
    if incremental and storage == "warehouse":
        with _step("copy", timings):  # the published warehouse holds the staging tables engine duckdb adds to
            shutil.copyfile(live_dw, building)
    con = get_conn("local", path=building)
    # Row order of staging tables does not matter; dropping the guarantee saves memory on 27M-row files.
    con.execute("SET preserve_insertion_order = false")
    try:
        affected_keys = None
        if incremental:
            with _step("affected", timings):
                affected_keys = affected(new_files, live_dw, rules)
                register_affected(con, *affected_keys)
        if storage == "warehouse" and incremental:
            with _step("extract", timings):
                if rules == "v2":
                    extracted, quarantined = silver_files(con, new_files, prior=True)
                else:
                    extracted = append_files(con, new_files)
            with _step("aggregate", timings):
                aggregated = merge_aggregates_duckdb(con)
            with _step("clean", timings):
                cleaned = clean(con, settings)
        elif storage == "warehouse":
            with _step("extract", timings):
                if rules == "v2":
                    extracted, quarantined = extract_files_v2(con, files, where)
                else:
                    extracted = extract_files(con, files, where, published)
            with _step("clean", timings):
                cleaned = clean(con, settings)
            with _step("aggregate", timings):
                aggregated = aggregate(con, settings)
        else:  # storage lake: either engine writes the lake, then the contract is loaded from it
            from hcdw.lake import load_contract

            # the batch's partitions count only once committed (hcdw.lake.commit: the worker, `hcdw etl`);
            # a backfill empties the commit log first
            lake_dir = Path(lake_dir or settings.lake_dir)
            with _step("lake", timings):
                if engine == "spark":
                    from hcdw.spark.engine import build_lake, build_lake_incremental

                    lake_report = (build_lake_incremental(new_files, lake_dir, *affected_keys, lake_timings)
                                   if incremental else build_lake(files, lake_dir, lake_timings))
                else:
                    from hcdw.etl.duckdb_lake import build_lake, build_lake_incremental

                    lake_report = (build_lake_incremental(con, new_files, lake_dir, lake_timings) if incremental
                                   else build_lake(con, files, lake_dir, lake_timings))
            timings.update({f"lake_{k}": v for k, v in lake_timings.items()})
            quarantined = lake_report["quarantine"]
            with _step("contract", timings):
                contract = load_contract(con, lake_dir)
            extracted = {t: contract[t] for t in SOURCE_TABLES}
            aggregated = {t: contract[t] for t in AGG_TABLES}
            with _step("clean", timings):
                cleaned = clean(con, settings)
        with _step("load", timings):
            loaded = load(con, settings)
        scoring = None
        if score:
            with _step("score", timings):
                scoring = _score(con, model_dir, settings,
                                 (live_dw, affected_keys[0], new_files) if incremental else None)
        with _step("quality", timings):
            dq = run_checks(con, settings)
        built_at = datetime.now().replace(microsecond=0)
        batches = _batches(con, files, new_files, live_dw)
        _write_build_info(con, engine=engine, mode="incremental" if incremental else "backfill", rules=rules,
                          storage=storage, batches=batches, built_at=built_at)
        con.execute("CHECKPOINT")
    except BaseException as exc:
        con.close()
        _remove(building, Path(f"{building}.wal"))
        # the steps that finished before the failure, for the run log (where did it stop?)
        exc.timings = {**timings, **{f"lake_{k}": v for k, v in lake_timings.items()}}
        raise
    con.close()

    report = {
        "run_at": built_at.isoformat(timespec="seconds"),
        "engine": engine,
        "mode": "incremental" if incremental else "backfill",
        "rules": rules,
        "storage": storage,
        **({"affected": {"customers": len(affected_keys[0]), "bureau_credits": len(affected_keys[1])}}
           if incremental else {}),
        "source_dir": str(source_dir) if source_dir is not None else where,
        "dw_path": str(dw_path),
        "timings_sec": timings,
        "extracted_rows": extracted,
        "cleaned_applications": cleaned,
        "aggregated_rows": aggregated,
        **({"lake": lake_report} if lake_report is not None else {}),
        **({"quarantine": quarantined} if quarantined is not None else {}),
        "loaded_rows": loaded,
        **({"scoring": scoring} if scoring is not None else {}),
        "data_quality": dq,
        "published": bool(dq["passed"]),
    }
    report_path = dw_path.parent / settings.dq_report.name
    if not dq["passed"]:
        # Quality gate: keep the report as evidence, discard the build, leave the live warehouse alone.
        _remove(building, Path(f"{building}.wal"))
        _write_report(report, report_path)
        raise DataQualityError(report, report_path)

    try:
        _remove(Path(f"{dw_path}.wal"))  # a stale WAL must never be replayed onto the new file
        os.replace(building, dw_path)
    except PermissionError as exc:
        raise WarehouseLockedError(
            f"{dw_path.name} is open in another process (dashboard?). Close it and run the ETL again; "
            f"the old warehouse is unchanged."
        ) from exc
    _write_report(report, report_path)
    return report


def _batches(con, files: list[Located], new_files: list[Located] | None, live_dw: Path | None) -> list[str]:
    """The landing batches the warehouse being built holds, in arrival order (files read from a source folder
    count as one batch, rules.BACKFILL_BATCH, the value of their _batch_id). Incremental: the batches of the
    published warehouse (its meta.build_info) and the new one."""
    from hcdw.rules import BACKFILL_BATCH

    ids = sorted({f.batch_id or BACKFILL_BATCH for f in (new_files if new_files is not None else files)})
    if new_files is None:
        return ids
    con.execute(f"ATTACH {sql_literal_path(live_dw)} AS _live (READ_ONLY)")
    try:
        known = con.execute("SELECT COUNT(*) FROM duckdb_tables() WHERE database_name = '_live' "
                            "AND schema_name = 'meta' AND table_name = 'build_info'").fetchone()[0]
        before = list(con.execute("SELECT batches FROM _live.meta.build_info").fetchone()[0]) if known else []
    finally:
        con.execute("DETACH _live")
    return before + [b for b in ids if b not in before]


def _write_build_info(con, *, engine: str, mode: str, rules: str, storage: str, batches: list[str],
                      built_at: datetime) -> None:
    """(Re)write meta.build_info (src/sql/ddl/05_meta.sql), the one row saying how this warehouse was built."""
    from hcdw.ops import contract_hash

    run_sql_file(con, SQL_DIR / "ddl" / "00_schemas.sql")
    run_sql_file(con, SQL_DIR / "ddl" / "05_meta.sql")
    con.execute("INSERT INTO meta.build_info VALUES (?, ?, ?, ?, ?, ?, ?)",
                [engine, mode, rules, storage, contract_hash(engine, rules), batches, built_at])


def _score(con, model_dir: Path | None, settings, incremental: tuple | None = None) -> dict:
    """Grade the applications of the warehouse being built with the trained model (no retraining).

    incremental = (live_dw, affected customers, new files): keep the published assessments of every
    other application and grade only the affected ones - unless the batch changed what every grade
    depends on (new historical loans, a moved income cap): then every application is graded."""
    from dss.policy import income_cap
    from dss.score import score_applications
    from dss.train import MODEL_DIR

    model = Path(model_dir or MODEL_DIR) / "model.pkl"
    if not model.exists():
        log.warning("no trained model at %s: the warehouse is published unscored", model)
        return {"scored": False, "reason": f"no trained model at {model} (run `hcdw train`)"}
    reason = None
    if incremental is not None:
        live_dw, customers, new_files = incremental
        if any(f.table == "application" and f.is_train for f in new_files):
            reason = "the batch adds historical loans"
        elif _touches_history(con):
            # segment and rule default rates come from the historical loans: they may have moved for everyone
            reason = "the batch changes the history of historical loans"
        elif not _same_cap(income_cap(con), live_income_cap(live_dw)):
            reason = "the batch moved the income cap (cleaning.income_cap_basis: all)"
        elif (carried := carry_assessments(con, live_dw)) == 0:
            reason = "the published warehouse has no stored assessments"
        else:
            summary = score_applications(con, model_dir, settings, application_ids=customers)
            return {"scored": True, "scope": "affected", "carried": carried, **summary}
        log.info("grading every application: %s", reason)
    return {"scored": True, "scope": "all", **({"scope_reason": reason} if reason else {}),
            **score_applications(con, model_dir, settings)}


def _touches_history(con) -> bool:
    """Is any affected customer a historical loan (whose rows feed the segment and rule rates)?"""
    return con.execute("SELECT COUNT(*) FROM staging.application WHERE is_train AND sk_id_curr IN "
                       "(SELECT sk_id_curr FROM _affected_customers)").fetchone()[0] > 0


def _same_cap(a: float | None, b: float | None) -> bool:
    """The cap is read back as MAX(amt_credit / credit_to_income), which can be off by a rounding unit."""
    return a == b or (a is not None and b is not None and math.isclose(a, b, rel_tol=1e-12))


def _write_report(report: dict, path: Path) -> None:
    from hcdw.ops import write_json

    write_json(path, report)  # atomic: a reader never sees half a report
    log.info("report written to %s", path)
