"""Engine duckdb with `pipeline.storage: lake`: source files -> bronze -> silver (+ quarantine) -> gold in
the lake of hcdw.lake, the very layout and rows engine spark writes (hcdw.spark.engine); the pipeline then
loads the staging contract from it with hcdw.lake.load_contract, as after engine spark.

Every layer is a DuckDB query streamed as Arrow record batches into Parquet files written by pyarrow, one
file per batch, several encoded at a time (not DuckDB's own COPY: Spark 3.5's vectorized Parquet reader refuses the padded bit-packed runs DuckDB 2.0 writes
for definition levels and dictionary ids, and a lake both engines add to must be readable by both):
  bronze      each delivered file as it is (column names in lower case; CSV as text, a JSON value as the
              type Spark's JSON reader gives it: whole numbers BIGINT, other numbers DOUBLE, true/false
              BOOLEAN, anything else text), plus _source, _source_file, _format, _ingested_at
  silver      hcdw.rules over the bronze rows (rules.bronze_sql -> silver_relation -> split_sql); the refused
  quarantine  rows go to quarantine
  gold        hcdw.etl.aggregate.aggregate_queries("duckdb") over silver, in the contract types
Silver and quarantine are written one partition per batch (_batch_id=<id>/, the batch id in the folder name).
An incremental run adds one batch: its bronze partition, its silver and quarantine partitions (the rows
checked against the silver rows already accepted for the same keys), and the aggregates of the affected keys
(hcdw.incremental) merged into gold by key, swapped in only once every table is written; the batch becomes
part of the lake when the worker commits it (hcdw.lake.commit).
"""
from __future__ import annotations

import logging
import uuid
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq

from hcdw import lake as layout
from hcdw import rules
from hcdw.config import get_settings, sql_str
from hcdw.contract import columns, key_of
from hcdw.db import sql_literal_path
from hcdw.etl.aggregate import aggregate_queries
from hcdw.etl.extract import drop_silver_relation, reader_sql, reasons, silver_relation
from hcdw.incremental import AFFECTED_TABLES, aggregate_affected
from hcdw.source_files import Located, file_format
from hcdw.timing import step

log = logging.getLogger(__name__)

ROW_GROUP_ROWS = 1_000_000
WRITERS = 8  # Parquet files encoded at a time by _copy
# The bronze type of a JSON value, as Spark's JSON reader infers it (rules.native_kind of DuckDB's guess).
_JSON_TYPES = {"integer": "BIGINT", "float": "DOUBLE", "boolean": "BOOLEAN"}


def _copy(con: duckdb.DuckDBPyConnection, query: str, folder: Path) -> int:
    """Write the rows of `query` as new Parquet files in `folder` (see the module doc); returns the rows
    written. Each Arrow batch of the stream (ROW_GROUP_ROWS rows) is one file of one row group, encoded by
    WRITERS threads at a time (pyarrow encodes outside the GIL); the file names sort in stream order, so the
    folder reads back in the order of the query. No rows still give a file with the columns."""
    folder.mkdir(parents=True, exist_ok=True)
    stem = f"part-{uuid.uuid4().hex}"
    reader = con.sql(query).to_arrow_reader(ROW_GROUP_ROWS)  # streamed, without an extra copy of the rows

    def write(table: pa.Table, n: int) -> None:
        pq.write_table(table, folder / f"{stem}-{n:05d}.parquet", compression="snappy", row_group_size=ROW_GROUP_ROWS)

    rows, n, pending = 0, 0, []
    with ThreadPoolExecutor(WRITERS) as pool:
        for batch in reader:
            if len(pending) >= 2 * WRITERS:  # a bounded number of batches in memory
                pending.pop(0).result()
            pending.append(pool.submit(write, pa.Table.from_batches([batch]), n))
            rows += batch.num_rows
            n += 1
        if n == 0:
            pending.append(pool.submit(write, reader.schema.empty_table(), 0))
        for f in pending:
            f.result()
    return rows


def _copy_by_batch(con: duckdb.DuckDBPyConnection, query: str, folder: Path) -> int:
    """Write the rows of `query` (with a _batch_id column) into `folder`, one partition per batch, the batch id
    as the folder name and not as a column (the layout Spark's partitionBy writes; no partition for no rows).
    Returns the rows written."""
    folder.mkdir(parents=True, exist_ok=True)  # the table was delivered, as Spark leaves it even without rows
    batches = con.execute(f"SELECT DISTINCT _batch_id FROM ({query}) ORDER BY 1").fetchall()
    return sum(_copy(con, f"SELECT * EXCLUDE (_batch_id) FROM ({query}) WHERE _batch_id = {sql_str(b)}",
                     layout.partition_dir(folder, b)) for (b,) in batches)


def _types(con: duckdb.DuckDBPyConnection, relation: str) -> dict[str, str]:
    return {r[0]: r[1] for r in con.execute(f"DESCRIBE SELECT * FROM {relation}").fetchall()}


def _delivered(con: duckdb.DuckDBPyConnection, path: Path) -> str:
    """The reader of a delivered file giving the bronze types (see the module doc)."""
    fmt = file_format(path)
    src = reader_sql(path)
    if fmt not in ("jsonl", "json"):
        return src  # CSV: every value as text; Parquet: its own types
    types = {name: _JSON_TYPES.get(rules.native_kind(t), "VARCHAR") for name, t in _types(con, src).items()}
    spec = ", ".join(f"{sql_str(name)}: {sql_str(t)}" for name, t in types.items())
    return (f"read_json({sql_literal_path(path)}, format = {sql_str('newline_delimited' if fmt == 'jsonl' else 'auto')}, "
            f"columns = {{{spec}}})")


def _bronze(con: duckdb.DuckDBPyConnection, files: list[Located], lake: Path, batch_id: str) -> dict[str, int]:
    """Add the files to bronze, one partition per batch. Returns rows per source in the partitions written."""
    for f in files:
        src = _delivered(con, f.path)
        cols = [f"{rules.quote(name, 'duckdb')} AS {rules.quote(name.lower(), 'duckdb')}" for name in _types(con, src)]
        meta = [f"{sql_str(f.source)} AS _source", f"{sql_str(f.path.name)} AS _source_file",
                f"{sql_str(file_format(f.path))} AS _format", "CAST(current_timestamp AS TIMESTAMP) AS _ingested_at"]
        n = _copy(con, f"SELECT {', '.join(cols + meta)} FROM {src}",
                  layout.batch_dir(lake, f.source, f.batch_id or batch_id))
        log.info("bronze %-24s -> %-22s %10d rows", f.path.name, f.source, n)
    counts = {}
    for source in {f.source for f in files}:
        batches = {f.batch_id or batch_id for f in files if f.source == source}
        counts[source] = sum(con.execute(f"SELECT COUNT(*) FROM {_read_bronze(layout.batch_dir(lake, source, b))}")
                             .fetchone()[0] for b in batches)
    return counts


def _read_bronze(path: Path) -> str:
    # the partition folder is read on its own: _batch_id comes from its name, not from a column
    return f"read_parquet({layout.parquet_glob(path)}, hive_partitioning = false, union_by_name = true)"


def _silver(con: duckdb.DuckDBPyConnection, catalog: dict[str, dict], lake: Path,
            batch_id: str | None = None) -> tuple[dict[str, int], dict[str, dict[str, int]]]:
    """Silver and quarantine of every staging table under the shared rules. batch_id None (backfill):
    from every bronze delivery; else only that batch, checked against the silver rows already accepted for
    the same keys as well (those rank first and are not written again). Returns (rows accepted per table,
    rows quarantined per table and reason)."""
    added, quarantined = {}, {}
    batch_ids = None if batch_id is None else {batch_id}
    for table, sources in layout.by_table(catalog).items():
        if batch_id is not None:
            sources = {n: s for n, s in sources.items() if layout.batch_dir(lake, n, batch_id).exists()}
        parts = layout.bronze_parts(lake, sources, batch_ids)
        if not parts:
            continue
        selects = [rules.bronze_sql(table, rel, _types(con, rel), "duckdb", batch_id=batch, source=name)
                   for name, batch, path in parts for rel in [_read_bronze(path)]]
        con.execute(f"CREATE OR REPLACE TEMP VIEW _bronze AS {' UNION ALL '.join(selects)}")
        prior = None
        if batch_id is not None and layout.has_partitions(layout.silver_dir(lake, table)):
            silver = layout.read_partitioned(layout.silver_dir(lake, table))
            con.execute(f"CREATE OR REPLACE TEMP VIEW _prior AS {rules.prior_sql(table, 'duckdb', silver, '_bronze')}")
            prior = "_prior"
        # judged into temp tables (the new files are written into the folder prior rows are read from), then split
        classified = silver_relation(con, table, sources, "_bronze", prior)
        accepted, refused = rules.split_sql(table, classified)
        added[table] = _copy_by_batch(con, accepted, layout.silver_dir(lake, table))
        _copy_by_batch(con, refused, layout.quarantine_dir(lake, table))
        quarantined[table] = reasons(con, classified)
        drop_silver_relation(con)
        for obj in ("VIEW IF EXISTS _prior", "VIEW _bronze"):
            con.execute(f"DROP {obj}")
        log.info("silver %-24s %10d accepted, quarantined %s", table, added[table], quarantined[table] or "none")
    return added, quarantined


def _silver_relation(lake: Path, table: str) -> str:
    """The silver rows of a staging table; an optional source never delivered: no rows, staging columns."""
    if layout.has_partitions(layout.silver_dir(lake, table)):
        return layout.read_partitioned(layout.silver_dir(lake, table))
    return f"(SELECT {', '.join(f'CAST(NULL AS {t}) AS {c}' for c, t in columns(table))} WHERE FALSE)"


def _drop_aggregate_views(con: duckdb.DuckDBPyConnection, raw, aggregates) -> None:
    for table in raw:
        con.execute(f"DROP VIEW IF EXISTS s_{table}")
    for table in aggregates:
        con.execute(f"DROP TABLE IF EXISTS g_{table}")


def _gold(con: duckdb.DuckDBPyConnection, catalog: dict[str, dict], lake: Path) -> dict[str, int]:
    raw = sorted({src["table"] for src in catalog.values()})
    for table in raw:
        con.execute(f"CREATE OR REPLACE TEMP VIEW s_{table} AS SELECT * FROM {_silver_relation(lake, table)}")
    counts = {}
    for table, query in aggregate_queries("duckdb"):
        con.execute(f"CREATE OR REPLACE TEMP TABLE g_{table} AS {query}")
        counts[table] = _copy(con, f"SELECT {layout.contract_select(table)} FROM g_{table}", layout.gold_dir(lake, table))
    _drop_aggregate_views(con, raw, counts)
    return counts


def _gold_increment(con: duckdb.DuckDBPyConnection, catalog: dict[str, dict], lake: Path,
                    batch_id: str) -> dict[str, int]:
    """Recompute the aggregates of the affected keys (hcdw.incremental.register_affected) from silver and
    merge them into gold by key; the committed gold is kept aside until the batch is committed."""
    raw = sorted({src["table"] for src in catalog.values()})
    tables = aggregate_affected(con, {t: _silver_relation(lake, t) for t in raw})
    counts = {}
    for table in tables:
        key = key_of(table)
        cols = layout.contract_select(table)
        kept = (f"SELECT {cols} FROM read_parquet({layout.parquet_glob(layout.gold_dir(lake, table))}) AS g "
                f"WHERE NOT EXISTS (SELECT 1 FROM {AFFECTED_TABLES[key]} AS a WHERE a.{key} = g.{key})")
        counts[table] = _copy(con, f"{kept} UNION ALL SELECT {cols} FROM g_{table}", layout.gold_next_dir(lake, table))
    layout.swap_gold(lake, counts, batch_id)
    _drop_aggregate_views(con, raw, counts)
    return counts


def build_lake(con: duckdb.DuckDBPyConnection, files: list[Located], lake_dir: Path,
               timings: dict[str, float] | None = None, batch_id: str = rules.BACKFILL_BATCH) -> dict:
    """Backfill: rebuild bronze, silver, quarantine and gold from `files` with DuckDB (`con`). Returns counts
    per layer, as hcdw.spark.engine.build_lake does. Files without a batch (Located.batch_id) use `batch_id`."""
    timings = {} if timings is None else timings
    catalog = get_settings().sources
    lake = Path(lake_dir)
    layout.clear(lake)
    with step("bronze", timings):
        bronze = _bronze(con, files, lake, batch_id)
    with step("silver", timings):
        silver, quarantined = _silver(con, catalog, lake)
    with step("gold", timings):
        gold = _gold(con, catalog, lake)
    if any(quarantined.values()):
        log.warning("lake quarantine %s", {t: q for t, q in quarantined.items() if q})
    return {"files": sorted({f"{f.source}: {f.path.name}" for f in files}), "bronze": bronze, "silver": silver,
            "quarantine": quarantined, "gold": gold}


def build_lake_incremental(con: duckdb.DuckDBPyConnection, new_files: list[Located], lake_dir: Path,
                           timings: dict[str, float] | None = None) -> dict:
    """Incremental: add one batch to the lake (bronze partition, silver rows, quarantine rows) and merge the
    recomputed aggregates of the affected keys (registered on `con`) into gold. Returns what the batch added
    per layer, as hcdw.spark.engine.build_lake_incremental does."""
    timings = {} if timings is None else timings
    catalog = get_settings().sources
    lake = Path(lake_dir)
    batch_ids = {f.batch_id for f in new_files}
    if len(batch_ids) != 1 or None in batch_ids:
        raise ValueError("an incremental run adds exactly one batch")
    batch_id = batch_ids.pop()
    with step("bronze", timings):
        bronze = _bronze(con, new_files, lake, batch_id)
    with step("silver", timings):
        silver, quarantined = _silver(con, catalog, lake, batch_id)
    with step("gold", timings):
        gold = _gold_increment(con, catalog, lake, batch_id)
    if any(quarantined.values()):
        log.warning("lake quarantine (batch %s) %s", batch_id, {t: q for t, q in quarantined.items() if q})
    return {"files": sorted({f"{f.source}: {f.path.name}" for f in new_files}), "bronze": bronze,
            "silver": silver, "quarantine": quarantined, "gold": gold}
