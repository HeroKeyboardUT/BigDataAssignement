"""Spark engine: source files -> bronze -> silver (+ quarantine) -> gold in the lake (layout: hcdw.lake),
then hcdw.lake.load_contract loads the staging contract from it. Engine duckdb with storage lake writes
the very same lake (hcdw.etl.duckdb_lake).

Silver runs the shared rules of hcdw.rules (pipeline.rules v2, the rules engine duckdb runs with v2):
the casts, and row by row the refusals missing_key, target_not_allowed, target_required,
duplicate_application_id, duplicate_row and duplicate_bureau_id; the rest of the delivery goes on.
The SQL is generated once by hcdw.rules and run here with spark.sql over temp views. Silver and quarantine
are written with partitionBy("_batch_id"), one folder per batch (hcdw.lake).
"""
from __future__ import annotations

import logging
import shutil
import tempfile
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from pathlib import Path

from hcdw import lake as layout
from hcdw import rules
from hcdw.config import get_settings
from hcdw.contract import columns, key_of
from hcdw.source_files import Located, file_format
from hcdw.spark.gold import queries
from hcdw.timing import step

log = logging.getLogger(__name__)

# Staging tables whose silver runs at the same time (hcdw.spark.engine._silver).
TABLE_THREADS = 4
SPARK_TYPES = {"BIGINT": "bigint", "INTEGER": "int", "DOUBLE": "double", "VARCHAR": "string",
               "BOOLEAN": "boolean", "DATE": "date"}


def _read(spark, f: Located, batch_id: str):
    from pyspark.sql import functions as F

    fmt = file_format(f.path)
    if fmt == "csv":
        df = spark.read.option("header", True).csv(str(f.path))
    elif fmt in ("jsonl", "json"):
        df = spark.read.option("multiLine", fmt == "json").json(str(f.path))
    else:
        df = spark.read.parquet(str(f.path))
    # Keep the delivered types: turning a JSON/Parquet double into text would give "9.99999901E8",
    # which no longer reads as a key. Silver casts each delivery to the staging types.
    df = df.select([F.col(f"`{c}`").alias(c.lower()) for c in df.columns])
    return df.select(
        "*",
        F.lit(f.source).alias("_source"),
        F.lit(batch_id).alias("_batch_id"),
        F.lit(f.path.name).alias("_source_file"),
        F.lit(fmt).alias("_format"),
        F.current_timestamp().alias("_ingested_at"),
    )


def _bronze(spark, files: list[Located], lake: Path, batch_id: str) -> dict[str, int]:
    """Add the files to bronze, one partition per batch (a backfill has emptied bronze first). Each file
    is written on its own, so every delivery keeps its own column types. Returns rows written per source."""
    counts: dict[str, int] = {}
    for f in files:
        part = _read(spark, f, f.batch_id or batch_id)
        part.write.mode("append").partitionBy("_batch_id").parquet(str(layout.bronze_dir(lake, f.source)))
    for source in {f.source for f in files}:
        batches = {f.batch_id or batch_id for f in files if f.source == source}
        counts[source] = sum(spark.read.parquet(str(layout.batch_dir(lake, source, b))).count() for b in batches)
    return counts


def _bronze_view(spark, table: str, sources: dict[str, dict], lake: Path, batch_ids: set[str] | None) -> str | None:
    """Temp view of the bronze rows of `table` (hcdw.rules.bronze_sql: every value as text), one part per
    delivery so each is read with its own column types; None when no delivery holds the table.
    batch_ids: only these deliveries (incremental)."""
    parts = []
    for name, batch, batch_dir in layout.bronze_parts(lake, sources, batch_ids):
        df = spark.read.parquet(str(batch_dir))
        view = f"bronze_{table}_{len(parts)}"
        df.createOrReplaceTempView(view)
        parts.append(rules.bronze_sql(table, view, dict(df.dtypes), "spark", batch_id=batch, source=name))
    if not parts:
        return None
    spark.sql(" UNION ALL ".join(parts)).createOrReplaceTempView(f"bronze_{table}")
    return f"bronze_{table}"


@contextmanager
def _silver_table(spark, table: str, sources: dict[str, dict], lake: Path, batch_ids: set[str] | None = None,
                  prior: bool = False):
    """Yields (accepted, quarantined) DataFrames of one staging table under the shared rules (hcdw.rules), or
    (None, None) when no delivery holds it. prior: check the deliveries against the silver rows already
    accepted as well (incremental); those rank first and are not returned.

    The passes of rules.silver_relation are written to a temporary Parquet folder (under spark.local.dir,
    removed on exit) and both results are read from them: the rules run once for the two outputs, without
    holding 27M rows in memory, and the result is fixed before an incremental run appends to the very
    folders it was computed from."""
    bronze = _bronze_view(spark, table, sources, lake, batch_ids)
    if bronze is None:
        yield None, None
        return
    prior_view = None
    if prior and layout.has_partitions(layout.silver_dir(lake, table)):
        spark.read.parquet(str(layout.silver_dir(lake, table))).createOrReplaceTempView(f"silver_{table}")
        spark.sql(rules.prior_sql(table, "spark", f"silver_{table}", bronze)).createOrReplaceTempView(f"prior_{table}")
        prior_view = f"prior_{table}"
    root = Path(spark.conf.get("spark.local.dir", tempfile.gettempdir()))
    root.mkdir(parents=True, exist_ok=True)
    work = Path(tempfile.mkdtemp(prefix=f"silver-{table}-", dir=root))
    views = []

    def materialise(name: str, sql: str) -> str:
        spark.sql(sql).write.mode("overwrite").parquet(str(work / name))
        spark.read.parquet(str(work / name)).createOrReplaceTempView(f"{name}_{table}")
        views.append(f"{name}_{table}")
        return f"{name}_{table}"

    try:
        classified = rules.silver_relation(table, sources, "spark", bronze, prior_view, materialise,
                                           lambda view: spark.table(view).isEmpty())
        accepted, refused = rules.split_sql(table, classified)
        yield spark.sql(accepted), spark.sql(refused)
    finally:
        for view in views:
            spark.catalog.dropTempView(view)
        shutil.rmtree(work, ignore_errors=True)


def _reasons(rejected) -> dict[str, int]:
    return {r["_reason"]: int(r["count"]) for r in rejected.groupBy("_reason").count().orderBy("_reason").collect()}


def _silver(spark, catalog: dict[str, dict], lake: Path,
            batch_id: str | None = None) -> tuple[dict[str, int], dict[str, dict[str, int]]]:
    """Silver and quarantine of every staging table. batch_id None (backfill): from every bronze delivery,
    written over the folders; else only that batch, checked against itself and against the silver rows of
    the same keys, appended. Returns (rows accepted per table, rows quarantined per table and reason).

    The tables are independent, so TABLE_THREADS of them run at a time: one table's planning, code
    generation and few-task stages leave cores the others use."""
    def one(table: str, sources: dict[str, dict]):
        batch_ids, mode = (None, "overwrite") if batch_id is None else ({batch_id}, "append")
        with _silver_table(spark, table, sources, lake, batch_ids, prior=batch_id is not None) as (clean, rejected):
            if clean is None:
                return None
            _write(clean, layout.silver_dir(lake, table), mode)
            _write(rejected, layout.quarantine_dir(lake, table), mode)
            return clean.count(), _reasons(rejected)  # over the written classification, not bronze again

    tables = layout.by_table(catalog)
    if batch_id is not None:
        tables = {t: {n: s for n, s in sources.items() if layout.batch_dir(lake, n, batch_id).exists()}
                  for t, sources in tables.items()}
    def size(table: str) -> int:  # the largest tables start first, so no big one is left for the end
        return sum(f.stat().st_size for _, _, path in layout.bronze_parts(lake, tables[table]) for f in path.glob("*.parquet"))

    with ThreadPoolExecutor(TABLE_THREADS) as pool:
        futures = {t: pool.submit(one, t, tables[t]) for t in sorted((t for t in tables if tables[t]), key=size, reverse=True)}
        results = {t: futures[t].result() for t in tables if t in futures}  # in catalog order
    done = {t: r for t, r in results.items() if r is not None}
    return {t: r[0] for t, r in done.items()}, {t: r[1] for t, r in done.items()}


def _write(df, folder: Path, mode: str) -> None:
    """One partition per batch (_batch_id=<id>/, the batch id leaves the files); no partition for no rows."""
    df.write.mode(mode).partitionBy("_batch_id").parquet(str(folder))


def _gold(spark, lake: Path, silver_tables: set[str]) -> dict[str, int]:
    for table in silver_tables:
        path = layout.silver_dir(lake, table)
        if layout.has_partitions(path):
            spark.read.parquet(str(path)).createOrReplaceTempView(f"s_{table}")
        else:  # an optional source that was not delivered: an empty table with the staging columns
            schema = ", ".join(f"{c} {SPARK_TYPES[t]}" for c, t in columns(table) if c != "is_train")
            spark.createDataFrame([], schema).createOrReplaceTempView(f"s_{table}")
    counts = {}
    for table, query in queries():
        spark.sql(query).write.mode("overwrite").parquet(str(layout.gold_dir(lake, table)))
        gold = spark.read.parquet(str(layout.gold_dir(lake, table)))
        gold.createOrReplaceTempView(f"g_{table}")
        counts[table] = gold.count()
    return counts


def build_lake(files: list[Located], lake_dir: Path, timings: dict[str, float] | None = None,
               batch_id: str = rules.BACKFILL_BATCH) -> dict:
    """Backfill: rebuild bronze, silver, quarantine and gold from `files`. Returns counts per layer.

    Each file lands in bronze under its own batch (Located.batch_id); files without one use `batch_id`."""
    from hcdw.spark.session import get_spark

    timings = {} if timings is None else timings
    catalog = get_settings().sources
    lake = Path(lake_dir)
    layout.clear(lake)
    with step("spark_start", timings):
        spark = get_spark()
    with step("bronze", timings):
        bronze = _bronze(spark, files, lake, batch_id)
    with step("silver", timings):
        silver, quarantined = _silver(spark, catalog, lake)
    with step("gold", timings):
        gold = _gold(spark, lake, {src["table"] for src in catalog.values()})
    if any(quarantined.values()):
        log.warning("lake quarantine %s", {t: q for t, q in quarantined.items() if q})
    return {"files": sorted({f"{f.source}: {f.path.name}" for f in files}), "bronze": bronze, "silver": silver,
            "quarantine": quarantined, "gold": gold}


def _gold_increment(spark, lake: Path, catalog: dict[str, dict], customers: list[int], bureaus: list[int],
                    batch_id: str) -> dict[str, int]:
    """Recompute the aggregates of the affected keys from silver and merge them into gold by key; the committed
    gold is kept aside until the batch is committed (hcdw.lake.swap_gold)."""
    ids = {"sk_id_curr": spark.createDataFrame([(int(i),) for i in customers], "sk_id_curr bigint"),
           "sk_id_bureau": spark.createDataFrame([(int(i),) for i in bureaus], "sk_id_bureau bigint")}
    for table in {src["table"] for src in catalog.values()}:
        path = layout.silver_dir(lake, table)
        if layout.has_partitions(path):
            key = key_of(table)
            spark.read.parquet(str(path)).join(ids[key], key, "left_semi").createOrReplaceTempView(f"s_{table}")
        else:
            schema = ", ".join(f"{c} {SPARK_TYPES[t]}" for c, t in columns(table) if c != "is_train")
            spark.createDataFrame([], schema).createOrReplaceTempView(f"s_{table}")
    shutil.rmtree(lake / layout.GOLD_NEXT, ignore_errors=True)
    counts = {}
    for table, query in queries():
        key = key_of(table)
        subset = spark.sql(query).localCheckpoint()
        subset.createOrReplaceTempView(f"g_{table}")
        merged = spark.read.parquet(str(layout.gold_dir(lake, table))).join(ids[key], key, "left_anti").unionByName(subset)
        merged.write.mode("overwrite").parquet(str(layout.gold_next_dir(lake, table)))
        counts[table] = spark.read.parquet(str(layout.gold_next_dir(lake, table))).count()
    layout.swap_gold(lake, counts, batch_id)  # swap in only once every table is written
    return counts


def build_lake_incremental(new_files: list[Located], lake_dir: Path, customers: list[int], bureaus: list[int],
                           timings: dict[str, float] | None = None) -> dict:
    """Incremental: add one batch to the lake (bronze partition, silver rows, quarantine rows) and merge
    the recomputed aggregates of the affected keys into gold. Returns what the batch added per layer."""
    from hcdw.spark.session import get_spark

    timings = {} if timings is None else timings
    catalog = get_settings().sources
    lake = Path(lake_dir)
    batch_ids = {f.batch_id for f in new_files}
    if len(batch_ids) != 1 or None in batch_ids:
        raise ValueError("an incremental run adds exactly one batch")
    batch_id = batch_ids.pop()
    with step("spark_start", timings):
        spark = get_spark()
    with step("bronze", timings):
        bronze = _bronze(spark, new_files, lake, batch_id)
    with step("silver", timings):
        silver, quarantined = _silver(spark, catalog, lake, batch_id)
    with step("gold", timings):
        gold = _gold_increment(spark, lake, catalog, customers, bureaus, batch_id)
    if any(quarantined.values()):
        log.warning("lake quarantine (batch %s) %s", batch_id, {t: q for t, q in quarantined.items() if q})
    return {"files": sorted({f"{f.source}: {f.path.name}" for f in new_files}), "bronze": bronze,
            "silver": silver, "quarantine": quarantined, "gold": gold}

