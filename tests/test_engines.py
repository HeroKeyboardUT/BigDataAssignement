"""Multi-format sources, the staging contract, the spark engine, parity and the benchmark helpers."""
from __future__ import annotations

import json
import shutil

import duckdb
import pytest

from hcdw.bench import KEY_OFFSET, _summarise, make_inputs, parse_variant, parse_variants, run_one
from hcdw.bench import run as run_bench
from hcdw.config import effective_storage, get_settings, validate_engine, validate_sources, validate_storage
from hcdw.contract import AGG_TABLES, CONTRACT_TABLES, columns
from hcdw.etl.extract import find_source_file, reader_sql
from hcdw.etl.pipeline import run
from hcdw.parity import compare_warehouses
from hcdw.sources import make_sources
from hcdw.spark.session import SparkUnavailableError, ensure_available, find_java_home
from tests.conftest import N_CUSTOMERS


def _spark_ok() -> bool:
    try:
        ensure_available()
        return True
    except SparkUnavailableError:
        return False


needs_spark = pytest.mark.skipif(not _spark_ok(), reason="PySpark or Java 17 not available")


# ---- configuration ------------------------------------------------------------------------------
def test_engine_setting_is_validated():
    assert validate_engine(" Spark ") == "spark"
    with pytest.raises(ValueError, match="pipeline.engine"):
        validate_engine("hadoop")


def test_default_engine_is_duckdb(monkeypatch):
    monkeypatch.delenv("HCDW_ENGINE", raising=False)
    assert get_settings().engine == "duckdb"


def test_storage_setting_is_validated_and_defaults_to_the_warehouse(monkeypatch):
    for var in ("HCDW_STORAGE", "HCDW_PROFILE", "HCDW_RULES"):
        monkeypatch.delenv(var, raising=False)
    assert get_settings().storage == "warehouse"
    assert validate_storage(" Lake ") == "lake"
    with pytest.raises(ValueError, match="pipeline.storage"):
        validate_storage("hdfs")
    monkeypatch.setenv("HCDW_STORAGE", "bucket")
    with pytest.raises(ValueError, match="pipeline.storage"):
        get_settings().storage
    monkeypatch.delenv("HCDW_STORAGE")
    monkeypatch.setenv("HCDW_PROFILE", "v2")  # the preset builds in the lake
    assert get_settings().storage == "lake"


def test_spark_always_builds_in_the_lake(monkeypatch):
    monkeypatch.setenv("HCDW_STORAGE", "warehouse")  # the setting is engine duckdb's choice
    assert effective_storage("spark") == "lake"
    assert effective_storage("spark", "lake") == "lake"
    with pytest.raises(ValueError, match="engine spark always builds in the lake"):  # asked explicitly
        effective_storage("spark", "warehouse")


def test_duckdb_needs_the_shared_rules_for_the_lake(monkeypatch):
    monkeypatch.setenv("HCDW_RULES", "v1")
    assert effective_storage("duckdb", "warehouse") == "warehouse"
    with pytest.raises(ValueError, match="needs pipeline.rules v2"):
        effective_storage("duckdb", "lake")
    monkeypatch.setenv("HCDW_STORAGE", "lake")
    with pytest.raises(ValueError, match="needs pipeline.rules v2"):
        effective_storage("duckdb")
    assert effective_storage("duckdb", rules="v2") == "lake"
    monkeypatch.setenv("HCDW_RULES", "v2")
    assert effective_storage("duckdb") == "lake"


def test_pipeline_refuses_duckdb_lake_with_rules_v1_before_touching_a_file(fixture_dir, tmp_path):
    with pytest.raises(ValueError, match="needs pipeline.rules v2"):
        run(fixture_dir, dw_path=tmp_path / "x.duckdb", engine="duckdb", rules="v1", storage="lake",
            lake_dir=tmp_path / "lake")
    assert not (tmp_path / "lake").exists() and not list(tmp_path.iterdir())


def test_source_catalog_is_validated():
    good = get_settings().sources
    assert validate_sources(good) is good
    bad = {k: dict(v) for k, v in good.items()}
    bad["application"].pop("is_train")
    with pytest.raises(ValueError, match="is_train"):
        validate_sources(bad)
    bad = {k: dict(v) for k, v in good.items()}
    bad["bureau"]["format"] = "xml"
    with pytest.raises(ValueError, match="format"):
        validate_sources(bad)


def test_java_home_lookup(tmp_path):
    jdk = tmp_path / "jdk"
    (jdk / "bin").mkdir(parents=True)
    (jdk / "bin" / "java").write_text("")
    assert find_java_home(env={}, candidates=[str(tmp_path / "nope"), str(jdk)]) == jdk
    assert find_java_home(env={"JAVA_HOME": str(jdk)}, candidates=[]) == jdk
    with pytest.raises(SparkUnavailableError, match="Java 17 not found"):
        find_java_home(env={}, candidates=[str(tmp_path / "nope")])


# ---- contract and readers -----------------------------------------------------------------------
def test_contract_types_come_from_the_duckdb_engine():
    assert dict(columns("application"))["is_train"] == "BOOLEAN"
    assert dict(columns("agg_installments"))["late_payment_ratio"] == "DOUBLE"
    assert set(AGG_TABLES) <= set(CONTRACT_TABLES)


def test_every_source_table_closes_with_its_lineage():
    from hcdw.contract import LINEAGE_COLUMNS, SOURCE_TABLES, _schema, staging_columns

    assert set(_schema()) == {*SOURCE_TABLES, *AGG_TABLES, "quarantine"}  # every source table is listed
    for table in SOURCE_TABLES:
        assert tuple(c for c, _ in staging_columns(table)[-2:]) == LINEAGE_COLUMNS
        assert staging_columns(table)[:-2] == columns(table)  # never read from a file nor taken for data


def test_reader_by_extension(tmp_path):
    assert reader_sql(tmp_path / "a.csv").startswith("read_csv(")
    assert reader_sql(tmp_path / "a.csv.gz").startswith("read_csv(")
    assert reader_sql(tmp_path / "a.jsonl").startswith("read_json(")
    assert reader_sql(tmp_path / "a.parquet").startswith("read_parquet(")
    with pytest.raises(ValueError, match="Unsupported"):
        reader_sql(tmp_path / "a.xlsx")


def test_find_source_file_prefers_csv_and_ignores_case(tmp_path):
    (tmp_path / "Bureau.parquet").write_text("")
    assert find_source_file(tmp_path, "bureau").name == "Bureau.parquet"
    (tmp_path / "bureau.CSV").write_text("")
    assert find_source_file(tmp_path, "bureau").name == "bureau.CSV"
    assert find_source_file(tmp_path, "previous_application") is None


@pytest.fixture(scope="session")
def sources_dir(fixture_dir, tmp_path_factory):
    out = tmp_path_factory.mktemp("sources")
    make_sources([fixture_dir], out, get_settings().sources)
    return out


def test_make_sources_writes_each_system_in_its_format(sources_dir, fixture_dir):
    catalog = get_settings().sources
    con = duckdb.connect()
    for name, src in catalog.items():
        ext = {"csv": ".csv", "jsonl": ".jsonl", "parquet": ".parquet"}[src["format"]]
        out = sources_dir / f"{name}{ext}"
        assert out.exists(), out
        kaggle = find_source_file(fixture_dir, src["from"])
        assert (con.execute(f"SELECT COUNT(*) FROM {reader_sql(out)}").fetchone()[0]
                == con.execute(f"SELECT COUNT(*) FROM {reader_sql(kaggle)}").fetchone()[0])
    # new applications carry no outcome; the historical ones do
    cols = [r[0] for r in con.execute(f"DESCRIBE SELECT * FROM {reader_sql(sources_dir / 'application.jsonl')}").fetchall()]
    assert "TARGET" not in cols
    assert con.execute(f"SELECT COUNT(*) FROM {reader_sql(sources_dir / 'application_history.parquet')} "
                       "WHERE TARGET IS NULL").fetchone()[0] == 0


def test_duckdb_engine_reads_the_multi_format_sources(sources_dir, built, tmp_path):
    """Same rows, other formats -> the same warehouse as from the Kaggle CSVs."""
    dw = tmp_path / "from_sources.duckdb"
    report = run(sources_dir, dw_path=dw, engine="duckdb")
    assert report["data_quality"]["passed"]
    result = compare_warehouses(built[0], dw)
    assert result["passed"], [c for c in result["checks"] if not c["passed"]]


def test_missing_history_file_is_an_error(sources_dir, tmp_path):
    src = tmp_path / "src"
    shutil.copytree(sources_dir, src)
    (src / "application_history.parquet").unlink()
    with pytest.raises(FileNotFoundError, match="application_train"):
        run(src, dw_path=tmp_path / "x.duckdb", engine="duckdb")


# ---- parity -------------------------------------------------------------------------------------
def test_parity_spots_a_changed_value_and_tolerates_float_noise(built, tmp_path):
    copy = tmp_path / "copy.duckdb"
    shutil.copyfile(built[0], copy)
    con = duckdb.connect(str(copy))
    con.execute("UPDATE staging.agg_installments SET late_payment_ratio = late_payment_ratio * (1 + 1e-15)")
    con.close()
    assert compare_warehouses(built[0], copy)["passed"]

    con = duckdb.connect(str(copy))
    con.execute("UPDATE staging.agg_credit_profile SET credit_history_status = 'X' "
                "WHERE sk_id_curr = (SELECT MIN(sk_id_curr) FROM staging.agg_credit_profile)")
    con.close()
    result = compare_warehouses(built[0], copy)
    assert not result["passed"]
    bad = [c for c in result["checks"] if not c["passed"]]
    assert [c["table"] for c in bad] == ["staging.agg_credit_profile"]
    assert "credit_history_status" in bad[0]["detail"]


# ---- spark engine -------------------------------------------------------------------------------
@pytest.fixture(scope="session")
def spark_built(sources_dir, tmp_path_factory):
    base = tmp_path_factory.mktemp("spark")
    report = run(sources_dir, dw_path=base / "spark.duckdb", engine="spark", lake_dir=base / "lake")
    return base / "spark.duckdb", report, base / "lake"


@needs_spark
def test_spark_engine_builds_the_same_warehouse(spark_built, built):
    dw, report, lake = spark_built
    assert report["engine"] == "spark"
    assert report["data_quality"]["passed"]
    assert all(not q for q in report["lake"]["quarantine"].values())
    result = compare_warehouses(built[0], dw)
    assert result["passed"], [c for c in result["checks"] if not c["passed"]]
    for layer in ("bronze", "silver", "gold"):
        assert any((lake / layer).iterdir())


@needs_spark
def test_spark_engine_quarantines_bad_rows(sources_dir, tmp_path):
    src = tmp_path / "src"
    shutil.copytree(sources_dir, src)
    con = duckdb.connect()
    apps = src / "application.jsonl"
    rows = con.execute(f"SELECT * FROM {reader_sql(apps)}").df()
    first = rows.iloc[0].copy()
    extra = rows.iloc[:3].copy()
    extra["SK_ID_CURR"] = [None, int(first["SK_ID_CURR"]), 999_999_901]  # missing key, duplicate id, then TARGET
    extra["TARGET"] = [None, None, 1]
    con.register("extra", extra)
    con.register("rows", rows)
    con.execute(f"COPY (SELECT *, NULL::INTEGER AS TARGET FROM rows UNION ALL BY NAME SELECT * FROM extra) "
                f"TO '{apps}' (FORMAT JSON)")
    # a redelivered history row
    inst = src / "installments_payments.parquet"
    con.execute(f"COPY (SELECT * FROM read_parquet('{inst}') UNION ALL "
                f"(SELECT * FROM read_parquet('{inst}') LIMIT 1)) TO '{tmp_path / 'i.parquet'}' (FORMAT PARQUET)")
    shutil.move(tmp_path / "i.parquet", inst)
    con.close()

    report = run(src, dw_path=tmp_path / "q.duckdb", engine="spark", lake_dir=tmp_path / "lake")
    q = report["lake"]["quarantine"]
    assert q["application"] == {"missing_key": 1, "duplicate_application_id": 1, "target_not_allowed": 1}
    assert q["installments_payments"] == {"duplicate_row": 1}
    assert report["extracted_rows"]["application"] == N_CUSTOMERS
    assert report["data_quality"]["passed"]


@pytest.fixture(scope="session")
def duckdb_lake_built(sources_dir, tmp_path_factory):
    """Engine duckdb, storage lake, from the multi-format sources (CSV, JSON Lines, Parquet)."""
    base = tmp_path_factory.mktemp("duckdb_lake")
    report = run(sources_dir, dw_path=base / "duckdb_lake.duckdb", engine="duckdb", rules="v2", storage="lake",
                 lake_dir=base / "lake")
    return base / "duckdb_lake.duckdb", report, base / "lake"


def test_duckdb_engine_writes_the_lake(duckdb_lake_built, built):
    dw, report, lake = duckdb_lake_built
    assert (report["engine"], report["rules"], report["storage"]) == ("duckdb", "v2", "lake")
    assert report["data_quality"]["passed"] and all(not q for q in report["quarantine"].values())
    assert set(report["lake"]) == {"files", "bronze", "silver", "quarantine", "gold"}
    for layer in ("bronze", "silver", "quarantine", "gold"):
        assert any((lake / layer).iterdir())
    con = duckdb.connect(str(dw), read_only=True)
    try:
        assert con.execute("SELECT engine, rules, storage FROM meta.build_info").fetchone() == ("duckdb", "v2", "lake")
        # bronze keeps each delivery as delivered: a JSON Lines file with its own (JSON) types, a CSV as text
        types = dict(con.execute(f"SELECT column_name, column_type FROM (DESCRIBE SELECT * FROM read_parquet("
                                 f"'{lake}/bronze/application/*/*.parquet', hive_partitioning = false))").fetchall())
        csv = dict(con.execute(f"SELECT column_name, column_type FROM (DESCRIBE SELECT * FROM read_parquet("
                               f"'{lake}/bronze/bureau/*/*.parquet', hive_partitioning = false))").fetchall())
    finally:
        con.close()
    assert types["sk_id_curr"] == "BIGINT" and types["_format"] == "VARCHAR" and "_ingested_at" in types
    assert set(csv.values()) <= {"VARCHAR", "TIMESTAMP"}
    result = compare_warehouses(built[0], dw)  # the same warehouse as from the Kaggle CSVs (rules v1 = v2 when clean)
    assert result["passed"], [c for c in result["checks"] if not c["passed"]]


@needs_spark
def test_either_engine_writes_the_same_lake_from_every_format(duckdb_lake_built, spark_built):
    """The multi-format sources: bronze types, silver, quarantine and gold as engine spark writes them."""
    from hcdw.parity import compare_lakes

    result = compare_lakes(duckdb_lake_built[2], spark_built[2])
    assert result["passed"], [c for c in result["checks"] if not c["passed"]]
    result = compare_warehouses(duckdb_lake_built[0], spark_built[0])
    assert result["passed"], [c for c in result["checks"] if not c["passed"]]


def test_compare_lakes_spots_a_changed_row_a_type_and_a_missing_folder(duckdb_lake_built, tmp_path):
    from hcdw.parity import compare_lakes

    lake = duckdb_lake_built[2]
    copy = tmp_path / "lake"
    shutil.copytree(lake, copy)
    assert compare_lakes(lake, copy)["passed"]
    con = duckdb.connect()
    try:
        (silver,) = (copy / "silver" / "bureau").glob("_batch_id=*/*.parquet")
        con.execute(f"COPY (SELECT * REPLACE (amt_credit_sum + 1 AS amt_credit_sum) FROM read_parquet('{silver}', "
                    f"hive_partitioning = false)) "
                    f"TO '{tmp_path / 's.parquet'}' (FORMAT PARQUET)")
        shutil.move(tmp_path / "s.parquet", silver)
        (bronze,) = (copy / "bronze" / "bureau").glob("*/*.parquet")
        con.execute(f"COPY (SELECT * REPLACE (TRY_CAST(sk_id_curr AS BIGINT) AS sk_id_curr) FROM read_parquet("
                    f"'{bronze}', hive_partitioning = false)) TO '{tmp_path / 'b.parquet'}' (FORMAT PARQUET)")
        shutil.move(tmp_path / "b.parquet", bronze)
    finally:
        con.close()
    shutil.rmtree(copy / "gold" / "agg_pos")
    bad = {c["table"]: c["detail"] for c in compare_lakes(lake, copy)["checks"] if not c["passed"]}
    assert set(bad) == {"silver/bureau", "bronze/bureau", "gold/agg_pos"}
    assert "amt_credit_sum" in bad["silver/bureau"] and "columns differ" in bad["bronze/bureau"]
    assert bad["gold/agg_pos"] == "missing in one lake"


# ---- benchmark helpers --------------------------------------------------------------------------
def test_bench_inputs_sample_and_replicate(fixture_dir, tmp_path):
    con = duckdb.connect()
    n = lambda d, stem: con.execute(f"SELECT COUNT(*) FROM {reader_sql(find_source_file(d, stem))}").fetchone()[0]  # noqa: E731

    half = make_inputs([fixture_dir], tmp_path, 0.5)[0]
    apps = n(half, "application_train") + n(half, "application_test")
    assert 0 < apps < N_CUSTOMERS
    orphans = con.execute(
        f"SELECT COUNT(*) FROM {reader_sql(find_source_file(half, 'bureau_balance'))} bb "
        f"WHERE bb.SK_ID_BUREAU NOT IN (SELECT SK_ID_BUREAU FROM {reader_sql(find_source_file(half, 'bureau'))})"
    ).fetchone()[0]
    assert orphans == 0

    double = make_inputs([fixture_dir], tmp_path, 2)[0]
    assert n(double, "bureau_balance") == 2 * n(fixture_dir, "bureau_balance")
    ids = con.execute(f"SELECT CAST(SK_ID_CURR AS BIGINT) AS id FROM {reader_sql(find_source_file(double, 'application_train'))}").df()["id"]
    assert ids.is_unique and ids.max() > KEY_OFFSET
    assert make_inputs([fixture_dir], tmp_path, 1) == [fixture_dir]


def test_bench_run_one_reports_timings(fixture_dir, tmp_path):
    r = run_one("duckdb", [fixture_dir], tmp_path / "w", timeout_s=300)
    assert r["status"] == "ok", r
    assert r["dq_passed"] and r["wall_sec"] > 0 and "extract" in r["timings_sec"]
    assert not (tmp_path / "w").exists()


def test_bench_memory_not_measured_is_empty_not_zero(fixture_dir, tmp_path, monkeypatch):
    import hcdw.bench as bench

    monkeypatch.setattr(bench, "_tree_rss_kb", lambda pid: None)  # as when `ps` is not permitted
    r = run_one("duckdb", [fixture_dir], tmp_path / "w", timeout_s=300)
    assert r["status"] == "ok" and r["peak_rss_mb"] is None
    row = _summarise([{**r, "scale": "100pct", "applications": 1}])[0]
    assert "peak_rss_mb" not in row


def test_bench_variants_are_parsed_and_checked(monkeypatch):
    for k in ("HCDW_RULES", "HCDW_STORAGE", "HCDW_PROFILE"):
        monkeypatch.delenv(k, raising=False)
    assert parse_variant(" DuckDB-v2-Lake ") == {"variant": "duckdb-v2-lake", "engine": "duckdb", "rules": "v2",
                                                 "storage": "lake"}
    # a bare engine is that engine with the configured rules and storage (the old `--engines`)
    assert [v["variant"] for v in parse_variants("duckdb,spark")] == ["duckdb-v1-warehouse", "spark-v2-lake"]
    monkeypatch.setenv("HCDW_RULES", "v2")
    assert parse_variant("duckdb")["variant"] == "duckdb-v2-warehouse"
    assert [v["variant"] for v in parse_variants("spark-v2-lake, spark,,duckdb-v1-warehouse")] == [
        "spark-v2-lake", "duckdb-v1-warehouse"]
    for bad, match in (("spark-v1-lake", "always runs rules v2"), ("spark-v2-warehouse", "always builds in the lake"),
                       ("duckdb-v1-lake", "needs pipeline.rules v2"), ("duckdb-v2", "<engine>-<rules>-<storage>"),
                       ("flink-v2-lake", "pipeline.engine"), ("duckdb-v3-lake", "pipeline.rules"),
                       ("duckdb-v2-s3", "pipeline.storage")):
        with pytest.raises(ValueError, match=match):
            parse_variant(bad)
    with pytest.raises(ValueError, match="no variant"):
        parse_variants(" , ")


def test_bench_runs_each_variant_into_its_own_rows(fixture_dir, tmp_path):
    results = tmp_path / "res"
    out = run_bench([fixture_dir], tmp_path / "bench", [1], ["duckdb-v1-warehouse", "duckdb-v2-lake"], repeats=1,
                    timeout_s=300, with_storage=False, results_dir=results)
    rows = {r["variant"]: r for r in out["summary"]}
    assert set(rows) == {"duckdb-v1-warehouse", "duckdb-v2-lake"}
    assert all(r["status"] == "ok" and r["runs_ok"] == 1 and r["scale"] == "100pct" for r in rows.values()), rows
    assert (rows["duckdb-v2-lake"]["rules"], rows["duckdb-v2-lake"]["storage"]) == ("v2", "lake")
    assert "t_lake_bronze" in rows["duckdb-v2-lake"] and "t_extract" in rows["duckdb-v1-warehouse"]
    import csv

    with open(results / "bench.csv", newline="") as fh:
        header = next(csv.reader(fh))
    assert header[:5] == ["scale", "variant", "engine", "rules", "storage"]
    with open(results / "bench_raw.csv", newline="") as fh:
        raw = list(csv.DictReader(fh))
    assert {(r["variant"], r["rules"], r["storage"]) for r in raw} == {("duckdb-v1-warehouse", "v1", "warehouse"),
                                                                      ("duckdb-v2-lake", "v2", "lake")}
    assert not (tmp_path / "bench" / "results").exists()  # results_dir replaces <bench_dir>/results


def test_bench_latency_runs_the_worker_with_each_variant(fixture_dir, tmp_path, monkeypatch):
    import os

    import hcdw.worker
    from hcdw.bench import latency

    for k in ("HCDW_RULES", "HCDW_STORAGE", "HCDW_PROFILE"):
        monkeypatch.delenv(k, raising=False)
    seen = []

    def fake_process_next(engine, *, mode, **paths):  # the worker reads rules and storage from the env
        seen.append((engine, os.environ["HCDW_RULES"], os.environ["HCDW_STORAGE"]))
        return {"status": "published", "mode": mode, "duration_sec": 0.0, "rules": os.environ["HCDW_RULES"],
                "storage": os.environ["HCDW_STORAGE"], "stages": []}

    monkeypatch.setattr(hcdw.worker, "process_next", fake_process_next)
    rows = latency([fixture_dir], tmp_path, ["duckdb-v1-warehouse", "duckdb-v2-lake"], sizes=(1,),
                   results_dir=tmp_path / "res")
    assert set(seen) == {("duckdb", "v1", "warehouse"), ("duckdb", "v2", "lake")}
    assert {(r["variant"], r["rules"], r["storage"]) for r in rows} == {("duckdb-v1-warehouse", "v1", "warehouse"),
                                                                       ("duckdb-v2-lake", "v2", "lake")}
    assert "HCDW_RULES" not in os.environ and "HCDW_STORAGE" not in os.environ  # restored
    assert (tmp_path / "res" / "latency.csv").exists()


def test_bench_cli_refuses_engines_with_variants_and_bad_variants():
    from typer.testing import CliRunner

    from hcdw.cli import app

    r = CliRunner().invoke(app, ["bench", "--engines", "duckdb", "--variants", "duckdb-v2-lake"])
    assert r.exit_code == 1 and "not both" in r.output
    r = CliRunner().invoke(app, ["bench", "--variants", "spark-v2-warehouse"])
    assert r.exit_code == 1 and "lake" in r.output


def test_bench_summary_takes_the_median_and_keeps_failures():
    rows = [
        {"scale": "100pct", "engine": "duckdb", "applications": 10, "status": "ok", "wall_sec": w, "t_load": 1.0}
        for w in (3.0, 1.0, 2.0)
    ] + [{"scale": "4x", "engine": "spark", "applications": 40, "status": "timeout", "wall_sec": 9.0}]
    s = {(r["scale"], r["variant"]): r for r in _summarise(rows)}  # rows without a variant: by engine
    assert s[("100pct", "duckdb")]["wall_sec"] == 2.0 and s[("100pct", "duckdb")]["runs_ok"] == 3
    assert s[("4x", "spark")]["status"] == "timeout" and "wall_sec" not in s[("4x", "spark")]
    json.dumps(list(s.values()))
