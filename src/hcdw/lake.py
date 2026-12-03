"""The data lake (`pipeline.storage: lake`): one layout, written by either engine, the one way the staging
contract is loaded from it, and the commit log that says which batches it holds.

Layout under the lake folder (a backfill rewrites it, an incremental run adds one batch):
  bronze/<source>/_batch_id=<id>/      rows as delivered: the file's own column names (lower case) and types
                                       (CSV is text), plus _source, _source_file, _format, _ingested_at
  silver/<table>/_batch_id=<id>/       typed like src/sql/ddl/01_staging.sql, accepted by the shared rules
                                       (hcdw.rules), with the lineage column _source
  quarantine/<table>/_batch_id=<id>/   rows silver refused: _table, _reason, _source, _source_file, _row
  gold/<table>/                        the aggregate tables of the staging contract
  _commits.json                        the committed batches, in commit order
Every folder holds Parquet files. In the three partitioned layers the batch id is the folder name and not a
column of the files (Spark's partitionBy layout); readers take it from the folder (read_partitioned), so
_batch_id comes back as the last column. A table without any row in a layer has no partition there.

Commits. A run writes its batch's partitions straight into the lake, but they are part of it only once the
batch is committed (commit, called by the worker after it has published the warehouse built from them).
rollback removes exactly one uncommitted batch: its bronze, silver and quarantine partitions, and gold goes
back to the committed state. Gold is per customer, not per batch, so an incremental run keeps the committed
gold aside: swap_gold moves gold/<table> to gold_prev/<table> (with gold_prev/_batch.json naming the batch)
before the merged table takes its place; commit deletes gold_prev, rollback moves it back. A backfill first
empties the commit log (clear), so a lake being rebuilt holds no committed batch until the worker commits.

Crash safety. Every step leaves a state the next worker run handles:
  - died while writing (bronze, silver, gold_next, the swap): the batch is not committed. The worker's next
    incremental run calls recover first, which rolls back every partition of an uncommitted batch and puts
    gold_prev back, table by table (a table already moved back, or not yet moved, is left as it is).
  - died after publishing the warehouse but before commit, or after commit but before the batch was marked
    published: the committed batches, the published batches and ops/state.json no longer agree, so
    hcdw.ops.incremental_blocker asks for a backfill, which rewrites the lake.
  - died between writing _commits.json and deleting gold_prev: gold_prev names a committed batch, so recover
    and swap_gold delete it instead of restoring it.
_commits.json is written atomically (hcdw.ops.write_json): a reader sees the old or the new list, never half.

Engine spark writes the lake with hcdw.spark.engine, engine duckdb with hcdw.etl.duckdb_lake: the same rules
SQL (hcdw.rules), the same aggregate SQL (hcdw.etl.aggregate.aggregate_queries), so the same rows.
"""
from __future__ import annotations

import re
import shutil
from pathlib import Path

from hcdw import rules
from hcdw.config import SQL_DIR
from hcdw.contract import AGG_TABLES, SOURCE_TABLES, columns, staging_columns
from hcdw.db import run_sql_file, sql_literal_path

LAYERS = ("bronze", "silver", "quarantine", "gold")
PARTITIONED = ("bronze", "silver", "quarantine")  # one folder per batch: _batch_id=<id>
# bronze columns the engine adds to every delivered row (the batch id is the partition folder)
BRONZE_META = ("_source", "_source_file", "_format", "_ingested_at")
GOLD_NEXT = "gold_next"  # incremental: the merged gold tables, swapped in once all are written
GOLD_PREV = "gold_prev"  # incremental: the committed gold tables the swap replaced, until commit / rollback
COMMITS = "_commits.json"
_GOLD_PREV_OF = "_batch.json"  # in gold_prev: the batch whose run moved the committed gold there
# landing ids (b<stamp>-<hex>) and rules.BACKFILL_BATCH; a folder name and a glob, so nothing else
_BATCH_ID = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_-]*$")


def by_table(catalog: dict[str, dict]) -> dict[str, dict[str, dict]]:
    """The source catalog grouped by staging table: table -> {source name: settings}, in catalog order."""
    tables: dict[str, dict[str, dict]] = {}
    for name, src in catalog.items():
        tables.setdefault(src["table"], {})[name] = src
    return tables


def bronze_dir(lake: Path, source: str) -> Path:
    return Path(lake) / "bronze" / source


def _checked(batch_id: str) -> str:
    if not isinstance(batch_id, str) or not _BATCH_ID.match(batch_id):
        raise ValueError(f"not a batch id: {batch_id!r}")
    return batch_id


def partition_dir(folder: Path, batch_id: str) -> Path:
    """The partition of one batch in a partitioned folder (<layer>/<name>)."""
    return Path(folder) / f"_batch_id={_checked(batch_id)}"


def batch_dir(lake: Path, source: str, batch_id: str) -> Path:
    """The bronze partition of one delivery of `source`."""
    return partition_dir(bronze_dir(lake, source), batch_id)


def bronze_parts(lake: Path, sources, batch_ids: set[str] | None = None) -> list[tuple[str, str, Path]]:
    """(source, batch id, partition folder) of every bronze delivery of `sources`, in source order then
    batch order; batch_ids: only these deliveries."""
    parts = []
    for name in sources:
        for path in sorted(bronze_dir(lake, name).glob("_batch_id=*")):
            batch = path.name.split("=", 1)[1]
            if batch_ids is None or batch in batch_ids:
                parts.append((name, batch, path))
    return parts


def silver_dir(lake: Path, table: str) -> Path:
    return Path(lake) / "silver" / table


def quarantine_dir(lake: Path, table: str) -> Path:
    return Path(lake) / "quarantine" / table


def gold_dir(lake: Path, table: str) -> Path:
    return Path(lake) / "gold" / table


def gold_next_dir(lake: Path, table: str) -> Path:
    return Path(lake) / GOLD_NEXT / table


def has_parquet(path: Path) -> bool:
    return any(Path(path).glob("*.parquet"))


def _partition_files(every_table: bool) -> str:
    return ("*/" if every_table else "") + "_batch_id=*/*.parquet"


def has_partitions(folder: Path, every_table: bool = False) -> bool:
    """Does the partitioned folder <layer>/<name> (every_table: the whole layer <layer>) hold any Parquet file?"""
    return any(Path(folder).glob(_partition_files(every_table)))


def read_partitioned(folder: Path, every_table: bool = False) -> str:
    """DuckDB relation of every partition of <layer>/<name> (every_table: of every table of <layer>), with
    _batch_id taken from the folder name, as text, as the last column."""
    return (f"read_parquet({sql_literal_path(Path(folder) / _partition_files(every_table))}, "
            f"hive_partitioning = true, hive_types_autocast = false, union_by_name = true)")


def parquet_glob(path: Path) -> str:
    """SQL literal of the Parquet files of a lake folder (for DuckDB's read_parquet)."""
    return sql_literal_path(Path(path) / "*.parquet")


def clear(lake: Path) -> None:
    """Backfill: nothing of an earlier run may survive (e.g. a source no longer delivered). The commit log is
    emptied first: whatever happens next, no batch counts as committed until the worker commits again."""
    lake = Path(lake)
    lake.mkdir(parents=True, exist_ok=True)
    _write_commits(lake, [])
    for layer in (*LAYERS, GOLD_NEXT, GOLD_PREV):
        shutil.rmtree(lake / layer, ignore_errors=True)


def swap_gold(lake: Path, tables, batch_id: str) -> None:
    """Incremental run of `batch_id`: replace gold/<table> by gold_next/<table> for every table, once all are
    written, keeping the committed gold in gold_prev/<table> until commit or rollback (see the module doc)."""
    lake = Path(lake)
    prev = lake / GOLD_PREV
    _forget_committed_prev(lake)
    if not prev.is_dir():  # else: an earlier uncommitted run already holds the committed gold there
        from hcdw.ops import write_json

        write_json(prev / _GOLD_PREV_OF, {"batch_id": _checked(batch_id)})
    for table in tables:
        if (prev / table).exists() or not gold_dir(lake, table).exists():
            shutil.rmtree(gold_dir(lake, table), ignore_errors=True)
        else:
            gold_dir(lake, table).rename(prev / table)
        gold_next_dir(lake, table).rename(gold_dir(lake, table))
    shutil.rmtree(lake / GOLD_NEXT, ignore_errors=True)


# ---- commits ------------------------------------------------------------------------------------
def committed(lake: Path) -> list[str]:
    """The committed batches of the lake, in commit order; [] for a lake without a commit log."""
    from hcdw.ops import read_json

    data = read_json(Path(lake) / COMMITS)
    return list(data.get("batches") or []) if isinstance(data, dict) else []


def _write_commits(lake: Path, batches: list[str]) -> None:
    from hcdw.ops import utc_now, write_json

    write_json(Path(lake) / COMMITS, {"batches": batches, "updated_at": utc_now()})


def commit(lake: Path, *batch_ids: str) -> None:
    """Make the partitions of these batches part of the lake (the worker, once it has published the warehouse
    built from them): one atomic write of the commit log, then the gold the run replaced is dropped."""
    lake = Path(lake)
    done = committed(lake)
    _write_commits(lake, done + [b for b in dict.fromkeys(map(_checked, batch_ids)) if b not in done])
    shutil.rmtree(lake / GOLD_PREV, ignore_errors=True)


def _drop_partitions(lake: Path, batch_id: str) -> None:
    for layer in PARTITIONED:
        for path in (Path(lake) / layer).glob(f"*/_batch_id={_checked(batch_id)}"):
            shutil.rmtree(path)


def _forget_committed_prev(lake: Path) -> None:
    """gold_prev left by a run that was committed (a crash between the commit log and its deletion)."""
    from hcdw.ops import read_json

    prev = Path(lake) / GOLD_PREV
    if prev.is_dir() and (read_json(prev / _GOLD_PREV_OF) or {}).get("batch_id") in committed(lake):
        shutil.rmtree(prev)


def _restore_gold(lake: Path) -> None:
    """Put the committed gold back from gold_prev (table by table, so a second call finishes a first that
    died) and drop gold_next."""
    lake = Path(lake)
    _forget_committed_prev(lake)
    prev = lake / GOLD_PREV
    if prev.is_dir():
        for saved in sorted(p for p in prev.iterdir() if p.is_dir()):
            shutil.rmtree(gold_dir(lake, saved.name), ignore_errors=True)
            saved.rename(gold_dir(lake, saved.name))
        shutil.rmtree(prev)
    shutil.rmtree(lake / GOLD_NEXT, ignore_errors=True)


def rollback(lake: Path, batch_id: str) -> None:
    """Remove an uncommitted batch from the lake: its bronze, silver and quarantine partitions, and gold back
    to the committed state. A committed batch cannot be rolled back (ValueError)."""
    lake = Path(lake)
    if batch_id in committed(lake):
        raise ValueError(f"batch {batch_id} is committed in {lake}; only a backfill rewrites it")
    _drop_partitions(lake, batch_id)
    _restore_gold(lake)


def recover(lake: Path) -> list[str]:
    """Roll back whatever a run that died left behind (see the module doc): every partition of an
    uncommitted batch, and gold back to the committed state. Returns the batches rolled back."""
    lake = Path(lake)
    done = set(committed(lake))
    found = {p.name.split("=", 1)[1] for layer in PARTITIONED for p in (lake / layer).glob("*/_batch_id=*")}
    stray = sorted(found - done)
    for batch_id in stray:
        _drop_partitions(lake, batch_id)
    _restore_gold(lake)
    return stray


def contract_select(table: str) -> str:
    """The columns of staging.<table> cast to the exact contract types, in contract order."""
    return ", ".join(f"CAST({c} AS {t}) AS {c}" for c, t in columns(table))


def load_contract(con, lake_dir: Path) -> dict[str, int]:
    """Create the staging schema in DuckDB and fill it from the lake: every source table from silver (with
    its lineage), staging.quarantine from quarantine, the aggregate tables from gold. The warehouse then
    holds what an engine duckdb build with rules v2 and storage warehouse holds. Returns rows per table."""
    lake = Path(lake_dir)
    run_sql_file(con, SQL_DIR / "ddl" / "00_schemas.sql")
    run_sql_file(con, SQL_DIR / "ddl" / "01_staging.sql")
    counts = {}
    for table in SOURCE_TABLES:
        path = silver_dir(lake, table)
        if has_partitions(path):
            cols = staging_columns(table)
            con.execute(f"INSERT INTO staging.{table} ({', '.join(c for c, _ in cols)}) "
                        f"SELECT {', '.join(f'CAST({c} AS {t})' for c, t in cols)} FROM {read_partitioned(path)}")
        counts[table] = con.execute(f"SELECT COUNT(*) FROM staging.{table}").fetchone()[0]
    if has_partitions(lake / "quarantine", every_table=True):
        cols = ", ".join(rules.QUARANTINE_COLUMNS)
        con.execute(f"INSERT INTO staging.quarantine SELECT {cols} "
                    f"FROM {read_partitioned(lake / 'quarantine', every_table=True)}")
    counts["quarantine"] = con.execute("SELECT COUNT(*) FROM staging.quarantine").fetchone()[0]
    for table in AGG_TABLES:  # CTAS keeps the exact contract types (and column order) of the duckdb engine
        con.execute(f"CREATE OR REPLACE TABLE staging.{table} AS SELECT {contract_select(table)} "
                    f"FROM read_parquet({parquet_glob(gold_dir(lake, table))})")
        counts[table] = con.execute(f"SELECT COUNT(*) FROM staging.{table}").fetchone()[0]
    return counts
