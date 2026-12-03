"""Command line: `hcdw <command>` (or `python -m hcdw <command>`)."""
from __future__ import annotations

import json
import logging
import shutil
import subprocess
import sys
import zipfile
from pathlib import Path

import typer

from hcdw.config import SQL_DIR, get_settings

app = typer.Typer(add_completion=False, help="Home Credit DW: download, sample, ETL, quality, OLAP, push.")


@app.callback()
def _main(verbose: bool = typer.Option(False, "--verbose", "-v", help="Debug logging")) -> None:
    logging.basicConfig(
        level=logging.DEBUG if verbose else logging.INFO,
        format="%(asctime)s %(levelname)-7s %(message)s",
        datefmt="%H:%M:%S",
    )


def _set_profile(profile: str | None) -> None:
    """--profile: a preset of settings (hcdw.config.PROFILES), passed on through HCDW_PROFILE."""
    import os

    from hcdw.config import PROFILES

    if profile is None:
        return
    if profile.lower() not in PROFILES:
        typer.echo(f"--profile must be one of {', '.join(PROFILES)}", err=True)
        raise typer.Exit(1)
    os.environ["HCDW_PROFILE"] = profile.lower()


def _resolve_source(source: str) -> Path:
    s = get_settings()
    named = {"raw": s.raw_dir, "sample": s.sample_dir, "fixture": s.fixture_dir, "sources": s.sources_dir}
    return named.get(source, Path(source))


def _extra_dirs(source: str) -> list[Path]:
    # Sources from other systems kept outside data/raw (application_dates.csv) are read from their own
    # folder; the sample, the fixture and data/sources carry their own copy.
    return [get_settings().synthetic_dir] if source == "raw" else []


@app.command()
def download() -> None:
    """Download the Kaggle competition files into data/raw.

    Needs the competition rules accepted on kaggle.com and a Kaggle credential: KAGGLE_API_TOKEN
    (new KGAT_ tokens; may be set in .env) or ~/.kaggle/kaggle.json (legacy)."""
    s = get_settings()  # also loads .env, so KAGGLE_API_TOKEN there reaches the kaggle CLI
    # The venv's Scripts folder is not on PATH unless the venv is activated.
    kaggle = shutil.which("kaggle") or shutil.which("kaggle", path=str(Path(sys.executable).parent))
    if kaggle is None:
        typer.echo('kaggle CLI not found. Run: pip install -e ".[etl]"', err=True)
        raise typer.Exit(1)
    s.raw_dir.mkdir(parents=True, exist_ok=True)
    comp = s.raw["kaggle"]["competition"]
    subprocess.run([kaggle, "competitions", "download", "-c", comp, "-p", str(s.raw_dir)], check=True)
    for z in s.raw_dir.glob("*.zip"):
        with zipfile.ZipFile(z) as zf:
            zf.extractall(s.raw_dir)
        z.unlink()
    typer.echo(f"Files in {s.raw_dir}:")
    for p in sorted(s.raw_dir.glob("*.csv")):
        typer.echo(f"  {p.name:40s} {p.stat().st_size / 1e6:8.1f} MB")


@app.command()
def fixture(
    n: int = typer.Option(300, help="Number of synthetic applicants"),
    out: Path = typer.Option(None, help="Output folder (default data/fixture)"),
) -> None:
    """Generate a small synthetic dataset with the real Kaggle file/column names."""
    from hcdw.fixture import make_fixture

    out = out or get_settings().fixture_dir
    counts = make_fixture(out, n_customers=n)
    typer.echo(json.dumps(counts, indent=2))
    typer.echo(f"Written to {out}")


@app.command("synth-dates")
def synth_dates(
    source: str = typer.Option("raw", help="raw | sample | fixture | <folder with the application CSVs>"),
    out: Path = typer.Option(None, help="Output file (default <paths.synthetic_dir>/application_dates.csv)"),
) -> None:
    """Write the SIMULATED application_dates.csv source (application/outcome dates; see hcdw.synth)."""
    from datetime import date

    from hcdw.synth import make_application_dates

    s = get_settings()
    out = out or s.synthetic_dir / "application_dates.csv"
    try:
        counts = make_application_dates(_resolve_source(source), out, s.synthetic_dates,
                                        date.fromisoformat(s.anchor_date))
    except (FileNotFoundError, ValueError) as exc:
        typer.echo(str(exc), err=True)
        raise typer.Exit(1)
    typer.echo(json.dumps(counts, indent=2))
    typer.echo(f"Written to {out}")


@app.command()
def sample(
    n: int = typer.Option(None, help="Number of applicants (default from settings.yaml)"),
    compress: bool = typer.Option(True, help="Write .csv.gz instead of .csv"),
) -> None:
    """Build data/sample/ from data/raw/ (stratified by TARGET, children filtered to match)."""
    from hcdw.sample import build_sample

    s = get_settings()
    cfg = s.raw["sample"]
    counts = build_sample(s.raw_dir, s.sample_dir, n or int(cfg["n_customers"]),
                          float(cfg["test_share"]), int(cfg["seed"]), compress=compress,
                          extra_dirs=[s.synthetic_dir])
    typer.echo(json.dumps(counts, indent=2))


def _open_warehouse(read_only: bool, target: str | None = None):
    """Open the warehouse, turning 'file locked by another process' into a clear message + exit 1."""
    import duckdb

    from hcdw.db import get_conn

    try:
        return get_conn(target, read_only=read_only)
    except FileNotFoundError as exc:
        typer.echo(str(exc), err=True)
        raise typer.Exit(1)
    except duckdb.IOException as exc:
        if "lock" not in str(exc).lower():
            raise
        typer.echo(f"{get_settings().dw_path.name} is open in another process (`hcdw serve`, `hcdw ui` or a "
                   f"notebook?). Stop it and run the command again; nothing was changed.\n  ({exc})", err=True)
        raise typer.Exit(1)


def _print_checks(checks: list[dict]) -> None:
    for c in checks:
        typer.echo(f"  [{'PASS' if c['passed'] else 'FAIL'}] {c['name']}: {c['detail']}")


def _train() -> None:
    try:
        from dss.train import train as fit
    except ImportError:
        typer.echo('Model libraries missing. Run: pip install -e ".[ml]"', err=True)
        raise typer.Exit(1)
    con = _open_warehouse(read_only=True, target="local")
    try:
        m = fit(con)
    except ValueError as exc:
        typer.echo(str(exc), err=True)
        raise typer.Exit(1)
    finally:
        con.close()
    typer.echo(json.dumps({k: m[k] for k in ("auc_oof", "brier", "mean_pd_oof", "base_rate", "n_train")}, indent=2))
    typer.echo("Top features (mean |SHAP|): "
               + ", ".join(f"{g['feature']} {g['mean_abs_shap']:.3f}" for g in m["global_shap"][:5]))


def _score() -> None:
    try:
        from dss.score import score_all
    except ImportError:
        typer.echo('Model libraries missing. Run: pip install -e ".[ml]"', err=True)
        raise typer.Exit(1)
    # A writable connection would create an empty file, so check first.
    dw_path = get_settings().dw_path
    if not dw_path.exists():
        typer.echo(f"Warehouse not found at {dw_path}. Run `hcdw etl` first.", err=True)
        raise typer.Exit(1)
    con = _open_warehouse(read_only=False, target="local")
    try:
        summary = score_all(con)
    except (FileNotFoundError, RuntimeError, ValueError) as exc:  # no/stale model, failed write
        typer.echo(str(exc), err=True)
        raise typer.Exit(1)
    finally:
        con.close()
    checks = summary.pop("dq_checks")
    typer.echo(json.dumps(summary, indent=2))
    _print_checks([c for c in checks if c["name"].startswith(("dss:", "completeness:risk", "pk_unique:fact_r",
                                                                "fk:fact_r"))])
    if not summary["dq_passed"]:
        _print_checks([c for c in checks if not c["passed"]])
        typer.echo("Data quality checks failed after scoring.", err=True)
        raise typer.Exit(1)


@app.command()
def etl(
    source: str = typer.Option("raw", help="raw | sample | fixture | <folder with the CSVs>"),
    score: bool = typer.Option(False, "--score", help="Then train the model and score every application"),
    push: bool = typer.Option(False, help="Upload to MotherDuck after a successful run"),
    engine: str = typer.Option(None, help="duckdb | spark (default: pipeline.engine in configs/settings.yaml)"),
    storage: str = typer.Option(None, help="warehouse | lake: where the staging contract is built (default: "
                                           "pipeline.storage; engine spark always uses the lake, engine duckdb "
                                           "needs pipeline.rules v2 for it)"),
) -> None:
    """Run extract -> clean -> aggregate -> load -> quality into the local DuckDB file."""
    from hcdw.ops import PipelineBusyError, pipeline_lock

    try:
        with pipeline_lock(wait=False):  # `hcdw worker` builds the same file
            _etl(source, score, engine, storage)
    except PipelineBusyError as exc:
        typer.echo(str(exc), err=True)
        raise typer.Exit(1)
    if push:
        _push()


def _etl(source: str, score: bool, engine: str | None, storage: str | None = None) -> None:
    from hcdw.etl.pipeline import DataQualityError, WarehouseLockedError, run
    from hcdw.spark.session import SparkUnavailableError

    try:
        report = run(_resolve_source(source), extra_source_dirs=_extra_dirs(source), engine=engine, storage=storage)
    except DataQualityError as exc:  # the new build was discarded; the live warehouse is unchanged
        _print_checks(exc.report["data_quality"]["checks"])
        typer.echo(str(exc), err=True)
        raise typer.Exit(1)
    except (WarehouseLockedError, FileNotFoundError, SparkUnavailableError, ValueError) as exc:
        typer.echo(str(exc), err=True)
        raise typer.Exit(1)
    if report["storage"] == "lake":
        # the folder is one batch (`backfill`): committing it makes the lake say what it holds, and never
        # the published batches of the worker, whose next run therefore rebuilds the lake (backfill)
        from hcdw.lake import commit
        from hcdw.rules import BACKFILL_BATCH

        commit(get_settings().lake_dir, BACKFILL_BATCH)
    dq = report["data_quality"]
    typer.echo(json.dumps({"engine": report["engine"], "rules": report["rules"], "storage": report["storage"],
                           "timings_sec": report["timings_sec"],
                           "row_counts": dq["row_counts"]}, indent=2))
    if report.get("lake", {}).get("quarantine"):
        q = {t: r for t, r in report["lake"]["quarantine"].items() if r}
        typer.echo(f"quarantine: {json.dumps(q) if q else 'no rows refused'}")
    _print_checks(dq["checks"])
    if score:
        _train()
        _score()


@app.command()
def ingest(
    paths: list[Path] = typer.Argument(..., help="Files, or folders searched for every source of the catalog"),
    source: str = typer.Option(None, help="Source name of the file (needed when one file's name is not a source)"),
) -> None:
    """Deliver files as one batch to the landing area, as a source system would; `hcdw worker` takes it from there."""
    from hcdw.landing import IngestError, land
    from hcdw.source_files import find_sources, source_of

    catalog = get_settings().sources
    files = [p for p in paths if p.is_file()]
    dirs = [p for p in paths if p.is_dir()]
    missing = [p for p in paths if not p.exists()]
    if missing:
        typer.echo(f"Not found: {', '.join(map(str, missing))}", err=True)
        raise typer.Exit(1)
    if source and len(files) != 1:
        typer.echo("--source names the source of exactly one file", err=True)
        raise typer.Exit(1)
    deliveries = [(f.source, f.path) for f in find_sources(dirs, catalog)] if dirs else []
    for f in files:
        try:
            name = source or source_of(f, catalog)
        except ValueError as exc:
            typer.echo(str(exc), err=True)
            raise typer.Exit(1)
        if name is None:
            typer.echo(f"{f.name}: not a source name ({', '.join(catalog)}); use --source", err=True)
            raise typer.Exit(1)
        deliveries.append((name, f))
    try:
        manifest = land(deliveries, origin="cli")
    except IngestError as exc:
        typer.echo(f"Refused: {exc}", err=True)
        raise typer.Exit(1)
    for f in manifest["files"]:
        typer.echo(f"  {f['source']:24s} {f['file']:30s} {f['rows']:>11,d} rows")
    typer.echo(f"Batch {manifest['batch_id']} received. `hcdw worker` publishes or rejects it.")


@app.command()
def worker(
    engine: str = typer.Option(None, help="duckdb | spark (default: pipeline.engine in configs/settings.yaml)"),
    mode: str = typer.Option(None, help="backfill | incremental (default: pipeline.mode)"),
    profile: str = typer.Option(None, help="Preset: v2 = spark + incremental + income cap on historical loans"),
    once: bool = typer.Option(False, "--once", help="Process the batches waiting now, then stop"),
    poll: float = typer.Option(None, help="Seconds between looks at the landing area (default: worker.poll_seconds)"),
) -> None:
    """Build, score and publish the warehouse from received batches, one batch at a time (Ctrl+C stops)."""
    from hcdw.worker import serve as serve_worker

    _set_profile(profile)
    try:
        serve_worker(engine, poll, once, mode)
    except (ValueError, RuntimeError) as exc:
        typer.echo(str(exc), err=True)
        raise typer.Exit(1)


@app.command("make-sources")
def make_sources_cmd(
    source: str = typer.Option("raw", help="raw | sample | fixture | <folder with the Kaggle CSVs>"),
    out: Path = typer.Option(None, help="Output folder (default: paths.sources_dir)"),
) -> None:
    """Write the SIMULATED multi-format source systems (JSON, CSV, Parquet) from the Kaggle files."""
    from hcdw.sources import make_sources

    s = get_settings()
    out = out or s.sources_dir
    try:
        result = make_sources([_resolve_source(source), *_extra_dirs(source)], out, s.sources)
    except FileNotFoundError as exc:
        typer.echo(str(exc), err=True)
        raise typer.Exit(1)
    for name, r in result.items():
        typer.echo(f"  {r['file']:30s} {r['format']:8s} {r['rows']:>11,d} rows {r['bytes'] / 2**20:9.1f} MB")
    typer.echo(f"Wrote {len(result)} sources to {out}. Build from them: hcdw etl --source sources [--engine spark]")


@app.command()
def parity(
    source: str = typer.Option("fixture", help="raw | sample | fixture | sources | <folder>"),
    score: bool = typer.Option(False, "--score", help="Also score both warehouses (existing model) and compare"),
    incremental: bool = typer.Option(False, "--incremental",
                                     help="Compare backfill with incremental (one engine) instead of the two engines"),
    engine: str = typer.Option(None, help="With --incremental: duckdb | spark (default: pipeline.engine)"),
    share: float = typer.Option(0.1, help="With --incremental: share of the new applications sent as the second batch"),
) -> None:
    """Build the warehouse with both engines (or both modes) from the same data and check they hold the same data."""
    from hcdw.etl.pipeline import DataQualityError, run
    from hcdw.parity import compare_warehouses
    from hcdw.spark.session import SparkUnavailableError

    s = get_settings()
    work = s.bench_dir / "parity"
    work.mkdir(parents=True, exist_ok=True)
    if incremental:
        _parity_incremental(source, engine or s.engine, share, work)
        return
    paths = {}
    for engine in ("duckdb", "spark"):
        paths[engine] = work / f"{engine}.duckdb"
        try:
            report = run(_resolve_source(source), dw_path=paths[engine], extra_source_dirs=_extra_dirs(source),
                         engine=engine, lake_dir=work / "lake")
        except (DataQualityError, FileNotFoundError, SparkUnavailableError) as exc:
            typer.echo(str(exc), err=True)
            raise typer.Exit(1)
        typer.echo(f"{engine:7s} built in {sum(v for k, v in report['timings_sec'].items() if '_' not in k):.1f}s")
        if score:
            import duckdb

            from dss.score import score_all

            con = duckdb.connect(str(paths[engine]))
            try:
                score_all(con)
            finally:
                con.close()
    result = compare_warehouses(paths["duckdb"], paths["spark"])
    for c in result["checks"]:
        typer.echo(f"  [{'PASS' if c['passed'] else 'FAIL'}] {c['table']}: {c['detail']}")
    (work / "parity_report.json").write_text(json.dumps(result, indent=2), encoding="utf-8")
    if not result["passed"]:
        typer.echo("The engines disagree.", err=True)
        raise typer.Exit(1)
    typer.echo(f"Both engines produce the same data. Report: {work / 'parity_report.json'}")


def _parity_incremental(source: str, engine: str, share: float, work: Path) -> None:
    from hcdw.parity import incremental_parity
    from hcdw.spark.session import SparkUnavailableError

    try:
        result = incremental_parity([_resolve_source(source), *_extra_dirs(source)], work / f"incremental_{engine}",
                                    engine, share)
    except (RuntimeError, FileNotFoundError, SparkUnavailableError, ValueError) as exc:
        typer.echo(str(exc), err=True)
        raise typer.Exit(1)
    for mode, r in result["runs"].items():
        typer.echo(f"  {mode:11s} second batch built in {r['duration_sec']:.1f}s; graded {r['scoring']['n_scored']} "
                   f"({r['scoring']['scope']}{', ' + r['scoring']['scope_reason'] if r['scoring'].get('scope_reason') else ''})")
    for c in result["checks"]:
        typer.echo(f"  [{'PASS' if c['passed'] else 'FAIL'}] {c['table']}: {c['detail']}")
    path = work / f"parity_incremental_{engine}.json"
    path.write_text(json.dumps(result, indent=2, default=str), encoding="utf-8")
    if not result["passed"]:
        typer.echo("Incremental and backfill disagree.", err=True)
        raise typer.Exit(1)
    typer.echo(f"Incremental gives the same warehouse as backfill ({engine}). Report: {path}")


@app.command()
def bench(
    source: str = typer.Option("raw", help="raw | sample | fixture | <folder with the Kaggle CSVs>"),
    scales: str = typer.Option("0.25,0.5,1,2,4", help="Fractions (<1) and whole multiples (>1) of the data"),
    engines: str = typer.Option(None, help="Engines, each with the configured rules and storage "
                                           "(default: duckdb,spark); same as --variants with bare engine names"),
    variants: str = typer.Option(None, help="<engine>-<rules>-<storage> list, e.g. "
                                            "duckdb-v1-warehouse,duckdb-v2-lake,spark-v2-lake (instead of --engines)"),
    repeats: int = typer.Option(3, min=1),
    timeout: int = typer.Option(1800, help="Seconds before a run is stopped and reported as a timeout"),
    storage: bool = typer.Option(True, help="Also measure CSV vs Parquet size and read time"),
    latency: bool = typer.Option(False, "--latency",
                                 help="B3 instead: delivery-to-publish latency per variant x mode x batch size"),
    sizes: str = typer.Option("1,100,10000", help="With --latency: batch sizes (new applications)"),
    out: Path = typer.Option(None, help="Folder of the result CSVs (default: <paths.bench_dir>/results; "
                                        "inputs stay cached in paths.bench_dir, or BENCH_DIR)"),
) -> None:
    """Measure the variants (time, peak memory, failures) and CSV vs Parquet. Takes long on raw data."""
    from hcdw.bench import parse_variants
    from hcdw.bench import run as run_bench

    s = get_settings()
    results = out or s.bench_dir / "results"
    if engines and variants:
        typer.echo("Give --engines or --variants, not both.", err=True)
        raise typer.Exit(1)
    try:
        chosen = parse_variants(variants or engines or "duckdb,spark")
    except ValueError as exc:
        typer.echo(str(exc), err=True)
        raise typer.Exit(1)
    if latency:
        from hcdw.bench import latency as run_latency

        try:
            rows = run_latency([_resolve_source(source), *_extra_dirs(source)], s.bench_dir, chosen,
                               tuple(int(x) for x in sizes.split(",")), results_dir=results)
        except ValueError as exc:
            typer.echo(str(exc), err=True)
            raise typer.Exit(1)
        for r in rows:
            typer.echo(f"  {r['variant']:20s} {r['mode']:11s} cap {r['income_cap_basis']:5s} batch {r['batch_size']:>6d} "
                       f"{r['status']:9s} {r['latency_sec']:7.1f}s  graded {r['graded']} ({r['grading_scope']})")
        typer.echo(f"Results: {results / 'latency.csv'}")
        return
    run_out = run_bench([_resolve_source(source), *_extra_dirs(source)], s.bench_dir,
                        [float(x) for x in scales.split(",")], chosen, repeats, timeout, with_storage=storage,
                        results_dir=results)
    for r in run_out["summary"]:
        typer.echo(f"  {r['scale']:>6s} {r['variant']:20s} {r['status']:8s} "
                   f"wall {r.get('wall_sec', float('nan')):8.1f}s  peak {r.get('peak_rss_mb', float('nan')):7.0f} MB")
    typer.echo(f"Results: {results}")


@app.command()
def train() -> None:
    """Train the risk model (LightGBM 5-fold CV + isotonic calibration) into models/."""
    _train()


@app.command()
def score() -> None:
    """Score every application (PD, rules, A-E grades, policy) into dw.fact_risk_assessment."""
    from hcdw.ops import PipelineBusyError, pipeline_lock

    try:
        # writes hc.duckdb in place: a publish by `hcdw worker` meanwhile would swap the file under it
        with pipeline_lock(wait=False):
            _score()
    except PipelineBusyError as exc:
        typer.echo(str(exc), err=True)
        raise typer.Exit(1)


@app.command()
def dq() -> None:
    """Re-run the data-quality checks on the current warehouse."""
    from hcdw.etl.quality import run_checks

    settings = get_settings()
    con = _open_warehouse(read_only=settings.dw_target == "local")
    result = run_checks(con, settings)
    con.close()
    _print_checks(result["checks"])
    typer.echo(json.dumps(result["null_pct_fact_loan_application"], indent=2))
    if not result["passed"]:
        raise typer.Exit(1)


@app.command()
def olap(name: str = typer.Argument(None, help="File name (or prefix) in src/sql/olap; omit for all")) -> None:
    """Run the OLAP example queries (roll-up, cube, drill-down, slice/dice, pivot, ranking)."""
    from hcdw.db import get_conn

    files = sorted((SQL_DIR / "olap").glob("*.sql"))
    if name:
        files = [f for f in files if f.name.startswith(name)]
    con = get_conn(read_only=get_settings().dw_target == "local")
    for f in files:
        typer.echo(f"\n=== {f.name} ===")
        typer.echo(con.execute(f.read_text(encoding="utf-8")).df().to_string(index=False, max_rows=40))
    con.close()


def _push() -> None:
    from hcdw.db import push_to_motherduck

    db = push_to_motherduck()
    typer.echo(f"Uploaded to MotherDuck database '{db}'. Teammates: set DW_TARGET=motherduck.")


@app.command()
def push() -> None:
    """Upload data/warehouse/hc.duckdb to MotherDuck (replaces the shared database)."""
    _push()


@app.command()
def serve(
    host: str = typer.Option("127.0.0.1", help="Interface to bind"),
    port: int = typer.Option(8000, help="Port"),
    reload: bool = typer.Option(False, help="Auto-reload on code changes (development)"),
    reload_on_publish: bool = typer.Option(None, "--reload-on-publish/--no-reload-on-publish",
                                           help="Reopen the warehouse when a new one is published "
                                                "(default: api.reload_on_publish)"),
    profile: str = typer.Option(None, help="Preset: v2 also reopens the warehouse on publish"),
) -> None:
    """Start the web app: JSON API under /api and the built React dashboard at /."""
    import os

    import uvicorn

    _set_profile(profile)
    if reload_on_publish is not None:  # the app is imported by uvicorn, so pass it through the environment
        os.environ["HCDW_RELOAD_ON_PUBLISH"] = "true" if reload_on_publish else "false"

    typer.echo(f"Dashboard: http://{host}:{port}   API docs: http://{host}:{port}/docs")
    uvicorn.run("hcdw.api.app:app", host=host, port=port, reload=reload)


@app.command()
def ui() -> None:
    """Open the DuckDB web UI (SQL notebooks) on the local warehouse, read-only, at http://localhost:4213."""
    import time

    import duckdb

    from hcdw.db import sql_literal_path

    s = get_settings()
    if not s.dw_path.exists():
        typer.echo(f"{s.dw_path} not found. Build it first with `hcdw etl`.", err=True)
        raise typer.Exit(1)
    # The UI keeps its own state in a separate database it must write to, so the session itself is
    # writable (in-memory) and only the warehouse is attached read-only.
    con = duckdb.connect()
    con.execute(f"ATTACH {sql_literal_path(s.dw_path)} AS hc (READ_ONLY)")
    con.execute("USE hc")
    con.execute("CALL start_ui()")
    typer.echo("DuckDB UI: http://localhost:4213  (catalog 'hc', read-only). Ctrl+C to stop.")
    typer.echo("Stop it before running `hcdw etl`.")
    try:
        while True:
            time.sleep(3600)
    except KeyboardInterrupt:
        con.execute("CALL stop_ui_server()")
        con.close()


@app.command()
def info() -> None:
    """Show which warehouse is configured and its table sizes."""
    from hcdw.db import get_conn

    s = get_settings()
    typer.echo(f"DW_TARGET = {s.dw_target}")
    typer.echo(f"local file = {s.dw_path}" if s.dw_target == "local" else f"MotherDuck db = {s.md_database}")
    con = get_conn(read_only=s.dw_target == "local")
    rows = con.execute("""
        SELECT schema_name, table_name, estimated_size
        FROM duckdb_tables() WHERE schema_name IN ('staging', 'dw')
        ORDER BY schema_name, table_name""").fetchall()
    for schema, table, size in rows:
        typer.echo(f"  {schema}.{table:28s} ~{size:>12,} rows")
    con.close()


if __name__ == "__main__":
    sys.exit(app())
