"""`hcdw bench`: measure the two engines on the same data, honestly.

The measured unit is a *variant*: engine x rules x storage, named `<engine>-<rules>-<storage>`
(duckdb-v1-warehouse, duckdb-v2-warehouse, duckdb-v2-lake, spark-v2-lake; engine spark always runs
rules v2 in the lake). duckdb-v2-lake and spark-v2-lake do the same work (same rules, same lake
layers), so they differ only in the execution engine: that is the like-for-like comparison. A bare
engine name stands for that engine with the configured pipeline.rules / pipeline.storage.

B1  backfill time and peak memory per variant, at several data sizes:
    fractions of the real data (customers sampled by a hash of SK_ID_CURR, with all their history)
    and multiples of it (copies whose keys are shifted to a new range, so no key repeats).
    Every input is CSV, so every variant reads the very same files.
B2  storage: size and full-read time of every source as CSV vs Parquet.
B3  latency: delivery-to-publish seconds per variant x mode x batch size, through the worker.

Each B1 run is a separate process (fresh JVM for spark) with a timeout; peak memory is the largest
summed RSS of the run's process tree, sampled every 0.5 s. Results go to <bench_dir>/results/
(or the folder given as results_dir / `hcdw bench --out`).
"""
from __future__ import annotations

import argparse
import csv
import json
import logging
import os
import platform
import shutil
import statistics
import subprocess
import sys
import tempfile
import threading
import time
from pathlib import Path

import duckdb

from hcdw.db import sql_literal_path
from hcdw.etl.extract import reader_sql
from hcdw.source_files import find_in_dirs

log = logging.getLogger(__name__)

KAGGLE_FILES = ("application_train", "application_test", "bureau", "bureau_balance", "previous_application",
                "installments_payments", "POS_CASH_balance", "credit_card_balance", "application_dates")
KEY_COLUMNS = ("SK_ID_CURR", "SK_ID_BUREAU", "SK_ID_PREV")
KEY_OFFSET = 100_000_000  # larger than any Kaggle id, so shifted copies never collide
ENGINES = ("duckdb", "spark")


# ---- variants -----------------------------------------------------------------------------------
def variant_name(engine: str, rules: str, storage: str) -> str:
    return f"{engine}-{rules}-{storage}"


def parse_variant(name: str) -> dict:
    """{variant, engine, rules, storage} of `<engine>-<rules>-<storage>` or of a bare engine name (that
    engine with the configured rules and storage). A combination the pipeline refuses is a ValueError."""
    from hcdw.config import effective_rules, effective_storage, validate_engine, validate_rules, validate_storage

    parts = str(name).strip().lower().split("-")
    if len(parts) == 1:
        engine = validate_engine(parts[0])
        rules = effective_rules(engine)
        storage = effective_storage(engine, rules=rules)
    elif len(parts) == 3:
        engine, rules, storage = validate_engine(parts[0]), validate_rules(parts[1]), validate_storage(parts[2])
        if effective_rules(engine, rules) != rules:
            raise ValueError(f"variant {name!r}: engine {engine} always runs rules v2")
        effective_storage(engine, storage, rules)  # raises for spark + warehouse and duckdb + v1 + lake
    else:
        raise ValueError(f"variant must be <engine>-<rules>-<storage> (e.g. duckdb-v2-lake) or an engine, got {name!r}")
    return {"variant": variant_name(engine, rules, storage), "engine": engine, "rules": rules, "storage": storage}


def parse_variants(names: str | list[str]) -> list[dict]:
    """parse_variant of each name of a comma list (or list), duplicates dropped in order."""
    items = names.split(",") if isinstance(names, str) else list(names)
    out: dict[str, dict] = {}
    for n in items:
        if str(n).strip():
            v = parse_variant(n)
            out.setdefault(v["variant"], v)
    if not out:
        raise ValueError("no variant given")
    return list(out.values())


def scale_label(scale: float) -> str:
    return f"{int(round(scale * 100))}pct" if scale <= 1 else f"{scale:g}x"


# ---- inputs -------------------------------------------------------------------------------------
def make_inputs(src_dirs: list[Path], root: Path, scale: float) -> list[Path]:
    """Folders holding the Kaggle-named CSVs at `scale` (1 = the real folders, untouched)."""
    if scale == 1:
        return [Path(d) for d in src_dirs]
    out = Path(root) / f"input_{scale_label(scale)}"
    key = json.dumps([str(Path(d).resolve()) for d in src_dirs])  # inputs of another source are rebuilt
    if (out / ".done").exists() and (out / ".done").read_text() == key:
        return [out]
    shutil.rmtree(out, ignore_errors=True)
    out.mkdir(parents=True)
    con = duckdb.connect()
    con.execute("SET preserve_insertion_order = false")
    try:
        files = kaggle_files(src_dirs)
        cols = {stem: [r[0] for r in con.execute(f"DESCRIBE SELECT * FROM {reader_sql(p)}").fetchall()]
                for stem, p in files.items()}
        if scale < 1:
            threshold = int(round(scale * 10_000))
            customer_subset(con, files, f"hash(CAST(SK_ID_CURR AS BIGINT)) % 10000 < {threshold}", out)
        else:
            copies = int(scale)
            if copies != scale:
                raise ValueError(f"multiples must be whole numbers, got {scale}")
            for stem, path in files.items():
                parts = []
                for i in range(copies):
                    shifted = [k for k in KEY_COLUMNS if k in cols[stem]]
                    repl = ", ".join(f"CAST(CAST({k} AS BIGINT) + {i * KEY_OFFSET} AS VARCHAR) AS {k}" for k in shifted)
                    parts.append(f"SELECT * {'REPLACE (' + repl + ')' if repl else ''} FROM {reader_sql(path)}")
                _copy(con, " UNION ALL ".join(parts), out / f"{stem}.csv")
    finally:
        con.close()
    (out / ".done").write_text(key)
    return [out]


def kaggle_files(src_dirs: list[Path]) -> dict[str, Path]:
    """Kaggle-named source files found in src_dirs, by stem."""
    return {stem: path for stem in KAGGLE_FILES if (path := find_in_dirs(src_dirs, stem)) is not None}


def customer_subset(con, files: dict[str, Path], keep: str, out: Path) -> None:
    """Write to `out` (as Kaggle-named CSVs) the rows of the customers for which the SQL condition `keep`
    on SK_ID_CURR holds, with all their history; bureau_balance follows its bureau credit. A file that
    would hold no row is not written (a source system delivers nothing rather than an empty file)."""
    out.mkdir(parents=True, exist_ok=True)
    con.execute(f"CREATE OR REPLACE TEMP TABLE kept_bureau AS SELECT DISTINCT SK_ID_BUREAU FROM "
                f"{reader_sql(files['bureau'])} WHERE {keep}")
    for stem, path in files.items():
        where = "SK_ID_BUREAU IN (SELECT SK_ID_BUREAU FROM kept_bureau)" if stem == "bureau_balance" else keep
        if _copy(con, f"SELECT * FROM {reader_sql(path)} WHERE {where}", out / f"{stem}.csv") == 0:
            (out / f"{stem}.csv").unlink()


def _copy(con, select: str, dest: Path) -> int:
    """COPY the query to a CSV file; returns the rows written."""
    return con.execute(f"COPY ({select}) TO {sql_literal_path(dest)} (FORMAT CSV, HEADER)").fetchone()[0]


# ---- one measured run ---------------------------------------------------------------------------
def _tree_rss_kb(root_pid: int) -> int | None:
    """Summed RSS (KB) of root_pid and its descendants; None when `ps` cannot be run (e.g. a sandbox)."""
    try:
        out = subprocess.run(["ps", "-A", "-o", "pid=,ppid=,rss="], capture_output=True, text=True, check=True).stdout
    except (OSError, subprocess.CalledProcessError):
        return None
    rows = [tuple(int(x) for x in line.split()) for line in out.splitlines() if line.strip()]
    children: dict[int, list[int]] = {}
    rss = {}
    for pid, ppid, kb in rows:
        children.setdefault(ppid, []).append(pid)
        rss[pid] = kb
    total, stack = 0, [root_pid]
    while stack:
        pid = stack.pop()
        total += rss.get(pid, 0)
        stack.extend(children.get(pid, []))
    return total


def run_one(variant: str | dict, source_dirs: list[Path], workdir: Path, timeout_s: int) -> dict:
    """Build a warehouse with `variant` (a name, an engine or a parse_variant dict) in a child process;
    returns the variant, status, wall time, peak memory and timings."""
    v = parse_variant(variant) if isinstance(variant, str) else variant
    workdir.mkdir(parents=True, exist_ok=True)
    cmd = [sys.executable, "-m", "hcdw.bench", "--engine", v["engine"], "--rules", v["rules"],
           "--storage", v["storage"], "--dw", str(workdir / "bench.duckdb"),
           "--lake", str(workdir / "lake"), "--source", str(source_dirs[0]),
           *[a for d in source_dirs[1:] for a in ("--extra", str(d))]]
    peak: list[int | None] = [None]  # stays None if no sample succeeded: reported as "not measured", never 0
    t0 = time.perf_counter()
    proc = subprocess.Popen(cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
    stop = threading.Event()

    def sample():
        while not stop.wait(0.5):
            kb = _tree_rss_kb(proc.pid)
            if kb is not None:
                peak[0] = max(peak[0] or 0, kb)

    sampler = threading.Thread(target=sample, daemon=True)
    sampler.start()
    try:
        out, err = proc.communicate(timeout=timeout_s)
        status = "ok" if proc.returncode == 0 else "failed"
    except subprocess.TimeoutExpired:
        proc.kill()
        out, err = proc.communicate()
        status = "timeout"
    finally:
        stop.set()
        sampler.join()
    wall = round(time.perf_counter() - t0, 2)
    result = {**v, "status": status, "wall_sec": wall, "peak_rss_mb": None if peak[0] is None else round(peak[0] / 1024)}
    if status == "ok":
        result.update(json.loads(out.strip().splitlines()[-1]))
    else:
        result["error"] = (err or "").strip().splitlines()[-1:] or [status]
    shutil.rmtree(workdir, ignore_errors=True)  # warehouses and lakes of big runs fill the disk
    return result


# ---- B2 storage ---------------------------------------------------------------------------------
def storage(src_dirs: list[Path], out_dir: Path) -> list[dict]:
    """Size and full-read time of each source as Kaggle CSV and as Parquet (ZSTD, typed like staging)."""
    from hcdw.config import get_settings
    from hcdw.sources import typed_select, write_parquet

    out_dir.mkdir(parents=True, exist_ok=True)
    rows = []
    con = duckdb.connect()
    con.execute("SET preserve_insertion_order = false")
    try:
        for name, src in get_settings().sources.items():
            path = find_in_dirs(src_dirs, src["from"])
            if path is None:
                continue
            pq = out_dir / f"{name}.parquet"
            write_parquet(con, typed_select(con, path, src["table"]), pq)
            row = {"source": name, "file": path.name, "csv_mb": round(path.stat().st_size / 2**20, 1),
                   "parquet_mb": round(pq.stat().st_size / 2**20, 1)}
            for fmt, p in (("csv", path), ("parquet", pq)):
                t = time.perf_counter()
                # hash every column so every value is really read and decoded
                con.execute(f"SELECT SUM(hash(COLUMNS(*)) % 1000) FROM {reader_sql(p)}").fetchall()
                row[f"{fmt}_read_sec"] = round(time.perf_counter() - t, 2)
            rows.append(row)
    finally:
        con.close()
    return rows


# ---- orchestration ------------------------------------------------------------------------------
def environment() -> dict:
    import pandas

    info = {"platform": platform.platform(), "machine": platform.machine(), "cpu_count": os.cpu_count(),
            "python": platform.python_version(), "duckdb": duckdb.__version__, "pandas": pandas.__version__}
    try:
        info["ram_gb"] = round(os.sysconf("SC_PAGE_SIZE") * os.sysconf("SC_PHYS_PAGES") / 2**30, 1)
    except (ValueError, OSError, AttributeError):
        info["ram_gb"] = None
    try:
        import pyspark

        info["pyspark"] = pyspark.__version__
        from hcdw.spark.session import ensure_available

        java = ensure_available() / "bin" / "java"
        info["java"] = subprocess.run([str(java), "-version"], capture_output=True, text=True).stderr.strip().splitlines()[-1]
    except Exception as exc:  # noqa: BLE001 - environment info is best effort
        info["pyspark"] = f"unavailable: {exc}"
    from hcdw.config import get_settings

    info["spark_settings"] = get_settings().spark
    return info


def _write_csv(path: Path, rows: list[dict]) -> None:
    keys = list(dict.fromkeys(k for r in rows for k in r))
    with open(path, "w", newline="", encoding="utf-8") as fh:
        w = csv.DictWriter(fh, fieldnames=keys)
        w.writeheader()
        w.writerows(rows)


def run(src_dirs: list[Path], bench_dir: Path, scales: list[float], variants: list[str] | list[dict], repeats: int,
        timeout_s: int, with_storage: bool = True, results_dir: Path | None = None) -> dict:
    """B1 (and B2 when with_storage) for each variant (names, engines or parse_variant dicts) at each
    scale. bench_dir holds the generated inputs and the runs; results go to results_dir
    (default: <bench_dir>/results)."""
    variants = [v if isinstance(v, dict) else parse_variant(v) for v in variants]
    results = Path(results_dir) if results_dir else Path(bench_dir) / "results"
    results.mkdir(parents=True, exist_ok=True)
    Path(bench_dir).mkdir(parents=True, exist_ok=True)
    (results / "bench_env.json").write_text(json.dumps(environment(), indent=2), encoding="utf-8")
    if _tree_rss_kb(os.getpid()) is None:
        log.warning("`ps` cannot be run here (sandbox?): peak memory is not measured, peak_rss_mb stays empty")
    raw_rows: list[dict] = []
    for scale in scales:
        dirs = make_inputs(src_dirs, Path(bench_dir), scale)
        n_apps = _count_applications(dirs)
        for v in variants:
            name = v["variant"]
            for i in range(repeats):
                log.info("bench %s scale=%s run %d/%d", name, scale_label(scale), i + 1, repeats)
                r = run_one(v, dirs, Path(tempfile.mkdtemp(prefix="hcdw-bench-", dir=bench_dir)), timeout_s)
                r.update({"scale": scale_label(scale), "applications": n_apps, "repeat": i + 1})
                timings = r.pop("timings_sec", {})
                r.update({f"t_{k}": v for k, v in timings.items()})
                raw_rows.append(r)
                _write_csv(results / "bench_raw.csv", raw_rows)
                if r["status"] != "ok":
                    log.warning("bench %s scale=%s: %s %s", name, scale_label(scale), r["status"], r.get("error"))
                    break  # a timeout or crash repeats; record it once and move on
    summary = _summarise(raw_rows)
    _write_csv(results / "bench.csv", summary)
    out = {"runs": len(raw_rows), "summary": summary}
    if with_storage:
        st = storage(src_dirs, Path(bench_dir) / "storage")
        _write_csv(results / "storage.csv", st)
        shutil.rmtree(Path(bench_dir) / "storage", ignore_errors=True)
        out["storage"] = st
    return out


# ---- B3 latency ---------------------------------------------------------------------------------
LATENCY_SIZES = (1, 100, 10_000)
B3_FIRST_ID = 800_000_000  # far from the Kaggle ids and from the B1 copies


def synthetic_batch(n: int, first_id: int, out: Path, seed: int) -> list[tuple[str, Path]]:
    """n SYNTHETIC new applications (the fixture generator; no TARGET) and their dates rows, as the
    application source (JSON Lines) and the dates source (CSV) would deliver them."""
    import numpy as np
    import pandas as pd

    from hcdw.config import get_settings
    from hcdw.fixture import make_fixture

    fx = out / "fixture"
    make_fixture(fx, n_customers=max(n, 20), seed=seed)
    test_cols = pd.read_csv(fx / "application_test.csv", nrows=0).columns
    apps = pd.concat([pd.read_csv(fx / "application_train.csv")[test_cols], pd.read_csv(fx / "application_test.csv")])
    apps = apps.head(n).assign(SK_ID_CURR=np.arange(first_id, first_id + n))
    apps.to_json(out / "application.jsonl", orient="records", lines=True)
    anchor = pd.Timestamp(get_settings().anchor_date)
    days = np.random.default_rng(seed).integers(0, 360, n)
    pd.DataFrame({"SK_ID_CURR": apps["SK_ID_CURR"], "APPLICATION_DATE": (anchor - pd.to_timedelta(days, "D")).date,
                  "OUTCOME_DATE": None}).to_csv(out / "application_dates.csv", index=False)
    shutil.rmtree(fx)
    return [("application", out / "application.jsonl"), ("application_dates", out / "application_dates.csv")]


def latency(src_dirs: list[Path], bench_dir: Path, variants: list[str] | list[dict],
            sizes: tuple[int, ...] = LATENCY_SIZES, model_dir: Path | None = None,
            results_dir: Path | None = None) -> list[dict]:
    """B3: seconds from delivering a batch of new applications to the published warehouse, per variant
    (names, engines or parse_variant dicts), mode and batch size, through the real door and worker (in
    this process, like a running worker: the JVM of the spark engine starts once). Incremental runs are
    measured with both income cap bases: `all` (the default; the cap moves, so every application is
    graded again) and `train`. The worker reads rules and storage from HCDW_RULES / HCDW_STORAGE,
    which are set per variant and restored afterwards."""
    from hcdw import landing
    from hcdw.config import get_settings
    from hcdw.source_files import find_sources
    from hcdw.worker import process_next

    if os.getenv("HCDW_PROFILE"):  # the profile would override the cap basis this benchmark sets
        raise ValueError("unset HCDW_PROFILE before `hcdw bench --latency` (it measures both income cap bases)")
    settings = get_settings()
    cleaning = settings.raw["cleaning"]
    default_basis = cleaning.get("income_cap_basis", "all")
    rows: list[dict] = []
    variants = [v if isinstance(v, dict) else parse_variant(v) for v in variants]
    results = Path(results_dir) if results_dir else Path(bench_dir) / "results"
    results.mkdir(parents=True, exist_ok=True)
    next_id = B3_FIRST_ID
    saved_env = {k: os.environ.get(k) for k in ("HCDW_RULES", "HCDW_STORAGE")}
    try:
        for v in variants:
            engine = v["engine"]
            os.environ["HCDW_RULES"], os.environ["HCDW_STORAGE"] = v["rules"], v["storage"]
            area = Path(bench_dir) / "b3" / v["variant"]
            shutil.rmtree(area, ignore_errors=True)
            paths = {"landing_dir": area / "landing", "ops_dir": area / "ops", "dw_path": area / "hc.duckdb",
                     "lake_dir": area / "lake", "model_dir": model_dir}
            # "rebuild": an unmeasured backfill that publishes the warehouse under the cap basis to come
            # (the first one delivers the historical data).
            plan = [("all", "rebuild", 0), *[("all", "backfill", n) for n in sizes],
                    *[("all", "incremental", n) for n in sizes],
                    ("train", "rebuild", 1), *[("train", "incremental", n) for n in sizes]]
            for basis, mode, n in plan:
                cleaning["income_cap_basis"] = basis
                if mode == "rebuild":
                    if n == 0:
                        delivery = [(f.source, f.path) for f in find_sources(src_dirs, settings.sources)]
                    else:
                        delivery = synthetic_batch(n, next_id, area / f"in_{next_id}", seed=next_id % 9973)
                        next_id += n
                    landing.land(delivery, paths["landing_dir"])
                    run = process_next(engine, mode="backfill", **paths)
                    log.info("B3 %s rebuild (cap basis %s): %s in %.1fs", v["variant"], basis, run["status"], run["duration_sec"])
                    continue
                t0 = time.perf_counter()
                landing.land(synthetic_batch(n, next_id, area / f"in_{next_id}", seed=next_id % 9973), paths["landing_dir"])
                next_id += n
                t_land = time.perf_counter() - t0
                run = process_next(engine, mode=mode, **paths)
                total = time.perf_counter() - t0
                scoring = run.get("scoring") or {}
                rows.append({**v, "rules": run.get("rules", v["rules"]), "storage": run.get("storage", v["storage"]),
                             "mode": run["mode"], "income_cap_basis": basis, "batch_size": n,
                             "status": run["status"], "latency_sec": round(total, 2), "land_sec": round(t_land, 2),
                             "run_sec": run["duration_sec"], "graded": scoring.get("n_scored"),
                             "grading_scope": scoring.get("scope"),
                             **{f"t_{st['name']}": st["sec"] for st in run.get("stages", [])}})
                log.info("B3 %s %s (cap %s) batch %d: %s, %.1fs", v["variant"], run["mode"], basis, n, run["status"], total)
                _write_csv(results / "latency.csv", rows)
            if engine == "spark":
                from hcdw.spark.session import stop_spark

                stop_spark()
            shutil.rmtree(area, ignore_errors=True)
    finally:
        cleaning["income_cap_basis"] = default_basis
        for k, val in saved_env.items():
            if val is None:
                os.environ.pop(k, None)
            else:
                os.environ[k] = val
    return rows


def _count_applications(dirs: list[Path]) -> int:
    con = duckdb.connect()
    try:
        total = 0
        for stem in ("application_train", "application_test"):
            p = find_in_dirs(dirs, stem)
            if p is not None:
                total += con.execute(f"SELECT COUNT(*) FROM {reader_sql(p)}").fetchone()[0]
        return int(total)
    finally:
        con.close()


def _summarise(rows: list[dict]) -> list[dict]:
    """Median of the successful repeats per (scale, variant); failures reported as such. A row without a
    variant (an engine-only row) is grouped under its engine."""
    out = []
    groups: dict[tuple[str, str], list[dict]] = {}
    for r in rows:
        groups.setdefault((r["scale"], r.get("variant") or r["engine"]), []).append(r)
    for (scale, variant), rs in groups.items():
        ok = [r for r in rs if r["status"] == "ok"]
        first = rs[0]
        row = {"scale": scale, "variant": variant, "engine": first["engine"],
               **({k: first[k] for k in ("rules", "storage") if k in first}),
               "applications": first["applications"], "runs_ok": len(ok),
               "status": "ok" if ok else rs[-1]["status"]}
        if ok:
            for key in sorted({k for r in ok for k in r if k == "wall_sec" or k == "peak_rss_mb" or k.startswith("t_")}):
                vals = [r[key] for r in ok if isinstance(r.get(key), (int, float))]
                if vals:
                    row[key] = round(statistics.median(vals), 2)
        out.append(row)
    return out


# ---- child process entry point (python -m hcdw.bench) -------------------------------------------
def _worker(argv: list[str] | None = None) -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--engine", required=True, choices=ENGINES)
    p.add_argument("--rules", default=None)
    p.add_argument("--storage", default=None)
    p.add_argument("--dw", required=True)
    p.add_argument("--lake", required=True)
    p.add_argument("--source", required=True)
    p.add_argument("--extra", action="append", default=[])
    a = p.parse_args(argv)
    logging.basicConfig(level=logging.WARNING)
    from hcdw.etl.pipeline import run as etl

    report = etl(Path(a.source), dw_path=Path(a.dw), extra_source_dirs=[Path(x) for x in a.extra],
                 engine=a.engine, lake_dir=Path(a.lake), rules=a.rules, storage=a.storage)
    print(json.dumps({"timings_sec": report["timings_sec"],
                      "dq_passed": report["data_quality"]["passed"]}))


if __name__ == "__main__":
    _worker()
