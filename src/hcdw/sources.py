"""`hcdw make-sources`: simulate the source systems as files in several formats.

The Kaggle dataset is a set of CSV files. A lender receives the same data from different systems:
new applications as JSON from the app, bureau files as CSV, exports of the core system as Parquet.
This module writes one file per source of the `sources` catalog (configs/settings.yaml) in the
format of that system, keeping the original column names. Values of columns the warehouse knows
are cast to their staging types (Parquet/JSON are typed formats); other columns stay text.

The output is SIMULATED (same rows as the Kaggle files, other formats) and is labelled so in the docs.
"""
from __future__ import annotations

import logging
import shutil
from pathlib import Path

import duckdb

from hcdw.contract import columns
from hcdw.db import sql_literal_path
from hcdw.etl.extract import reader_sql
from hcdw.source_files import find_in_dirs

log = logging.getLogger(__name__)

EXT = {"csv": ".csv", "jsonl": ".jsonl", "parquet": ".parquet"}


def typed_select(con: duckdb.DuckDBPyConnection, path: Path, table: str) -> str:
    known = {c: t for c, t in columns(table) if c != "is_train"}
    cols = [r[0] for r in con.execute(f"DESCRIBE SELECT * FROM {reader_sql(path)}").fetchall()]
    exprs = [
        f'TRY_CAST("{c}" AS {known[c.lower()]}) AS "{c}"' if c.lower() in known else f'"{c}"'
        for c in cols
    ]
    return f"SELECT {', '.join(exprs)} FROM {reader_sql(path)}"


def write_parquet(con: duckdb.DuckDBPyConnection, select: str, dest: Path, batch_rows: int = 1_000_000) -> None:
    """Stream the rows of `select` into a ZSTD Parquet file written by pyarrow.

    pyarrow, not DuckDB's COPY, writes the file: Spark 3.5 (parquet-mr 1.13) refuses pages written by
    DuckDB 2.0 whose bit-packed runs are padded past the value count ("Invalid bit-packed run")."""
    import pyarrow.parquet as pq

    reader = con.sql(select).to_arrow_reader(batch_rows)
    with pq.ParquetWriter(str(dest), reader.schema, compression="zstd") as writer:
        for batch in reader:
            writer.write_batch(batch)


def make_sources(src_dirs: list[Path], out_dir: Path, catalog: dict[str, dict]) -> dict[str, dict]:
    """Write one file per catalog source into out_dir. Returns name -> {file, format, rows, bytes}.

    src_dirs are searched in order for the Kaggle file named in `from`. A missing optional source
    (no file anywhere) is skipped with a warning; a missing application source is an error.
    """
    out_dir = Path(out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect()
    con.execute("SET preserve_insertion_order = false")
    result: dict[str, dict] = {}
    try:
        for name, src in catalog.items():
            path = find_in_dirs(src_dirs, src["from"])
            if path is None:
                if src["table"] == "application":
                    raise FileNotFoundError(f"{src['from']} not found in {', '.join(map(str, src_dirs))}")
                log.warning("make-sources: %s not found, source %s skipped", src["from"], name)
                continue
            for old in out_dir.glob(f"{name}.*"):  # a source switched format: drop the old file
                old.unlink()
            fmt = src["format"]
            if fmt == "csv" and path.name.lower().endswith((".csv", ".csv.gz")):
                dest = out_dir / (name + (".csv.gz" if path.name.lower().endswith(".gz") else ".csv"))
                shutil.copyfile(path, dest)  # same format: the bytes are the delivery
            elif fmt == "parquet":
                dest = out_dir / (name + EXT[fmt])
                write_parquet(con, typed_select(con, path, src["table"]), dest)
            else:
                dest = out_dir / (name + EXT[fmt])
                option = {"csv": "FORMAT CSV, HEADER", "jsonl": "FORMAT JSON"}[fmt]
                con.execute(f"COPY ({typed_select(con, path, src['table'])}) TO {sql_literal_path(dest)} ({option})")
            rows = con.execute(f"SELECT COUNT(*) FROM {reader_sql(dest)}").fetchone()[0]
            result[name] = {"file": dest.name, "format": fmt, "rows": int(rows), "bytes": dest.stat().st_size}
            log.info("make-sources %-22s <- %-28s %-8s %10d rows", dest.name, path.name, fmt, rows)
    finally:
        con.close()
    return result
