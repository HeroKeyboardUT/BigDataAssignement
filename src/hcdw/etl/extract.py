"""Extract: source files -> staging.* tables.

Every staging table is declared in src/sql/ddl/01_staging.sql. For each declared column we look
for a file column of the same name (case-insensitive) and TRY_CAST it to the declared type; a
column missing from the file is loaded as NULL. CSV is read with all_varchar, which avoids
type-sniffing errors on the 27M-row files. Every row also gets its lineage: _batch_id (the landing
batch; 'backfill' for a source folder) and _source (the catalog source), as with rules v2 and engine spark.

That is pipeline.rules v1 (the default). With rules v2 (`extract_files_v2` / `silver_files`) the files are
read as bronze rows and go through the shared rules of hcdw.rules: accepted rows into staging.<table>,
refused rows into staging.quarantine.

Which files exist is decided by the `sources` catalog (configs/settings.yaml, see hcdw.source_files);
a file is read by its extension: .csv / .csv.gz (the Kaggle files), .jsonl / .ndjson / .json and
.parquet (the multi-format sources of `hcdw make-sources`).
"""
from __future__ import annotations

import logging
from pathlib import Path

import duckdb

from hcdw import rules
from hcdw.config import SQL_DIR, get_settings, sql_str
from hcdw.contract import LINEAGE_COLUMNS, columns, staging_columns
from hcdw.db import run_sql_file, sql_literal_path
from hcdw.source_files import Located, file_format, find_source_file, locate  # noqa: F401  (find_source_file re-exported)

log = logging.getLogger(__name__)

# What the warehouse falls back to when an optional source is missing (logged).
MISSING_EFFECT = {"application_dates": "every application sits on the snapshot date, without outcome date"}


def reader_sql(path: Path) -> str:
    """DuckDB table function that reads `path` according to its extension."""
    lit = sql_literal_path(path)
    return {
        "csv": f"read_csv({lit}, header = true, all_varchar = true)",
        "jsonl": f"read_json({lit}, format = 'newline_delimited')",
        "json": f"read_json({lit}, format = 'auto')",
        "parquet": f"read_parquet({lit})",
    }[file_format(path)]


def header_map(con: duckdb.DuckDBPyConnection, path: Path) -> dict[str, str]:
    """Column names of a file, lower-cased -> as written in the file."""
    rows = con.execute(f"DESCRIBE SELECT * FROM {reader_sql(path)}").fetchall()
    return {r[0].lower(): r[0] for r in rows}


def load_file(con: duckdb.DuckDBPyConnection, table: str, path: Path, is_train: bool | None = None,
              accepted_by: dict | None = None, lineage: dict[str, str] | None = None) -> int:
    """Append a file (or a Parquet glob) to staging.<table>. is_train: fixed value for application
    files; None takes the file's own is_train column (the silver layer of the spark engine).

    lineage: the values of the lineage columns (_batch_id, _source) for every row of the file; None takes
    the file's own lineage columns (silver).

    accepted_by: the catalog entry of the file's source when the file belongs to a batch that is
    already published. Its rows that the spark engine's silver refuses (a key column empty, TARGET
    against the source's rule, an application already delivered) are skipped, so a batch published
    by engine spark keeps the content it was published with."""
    header = header_map(con, path)
    exprs = []
    for col, dtype in columns(table):
        if col in header and (col != "is_train" or is_train is None):
            exprs.append(f'TRY_CAST("{header[col]}" AS {dtype}) AS {col}')
        elif col == "is_train":
            exprs.append(f"{'TRUE' if is_train else 'FALSE'} AS is_train")
        else:
            exprs.append(f"CAST(NULL AS {dtype}) AS {col}")
    for col, dtype in staging_columns(table):
        if col not in LINEAGE_COLUMNS:
            continue
        if lineage is not None:
            exprs.append(f"CAST({sql_str(lineage[col])} AS {dtype}) AS {col}")
        elif col in header:
            exprs.append(f'CAST("{header[col]}" AS {dtype}) AS {col}')
        else:
            exprs.append(f"CAST(NULL AS {dtype}) AS {col}")
    before = con.execute(f"SELECT COUNT(*) FROM staging.{table}").fetchone()[0]
    source = reader_sql(path)
    if accepted_by is not None:
        source = _accepted_rows(table, source, header, accepted_by)
    con.execute(f"INSERT INTO staging.{table} SELECT {', '.join(exprs)} FROM {source}")
    after = con.execute(f"SELECT COUNT(*) FROM staging.{table}").fetchone()[0]
    return after - before


def _accepted_rows(table: str, source: str, header: dict[str, str], src: dict) -> str:
    """The rows of a published delivery that the spark engine's silver accepted (see load_file)."""
    def col(name: str) -> str:
        return f'"{header[name]}"' if name in header else "NULL"
    keep = [f"TRY_CAST({col(k)} AS BIGINT) IS NOT NULL" for k in src["keys"]]
    if table == "application" and src.get("is_train") is not None:
        target = f"TRY_CAST({col('target')} AS INTEGER)"
        keep.append(f"{target} IS NOT NULL" if src["is_train"] else f"{target} IS NULL")
    sql = f"(SELECT * FROM {source} WHERE {' AND '.join(keep)}"
    # applications are immutable, and so is a bureau credit (duplicate_bureau_id): the first delivery stands
    first = "sk_id_curr" if table in APPLICATION_TABLES else "sk_id_bureau" if table == "bureau" else None
    if first:
        key = f"TRY_CAST({col(first)} AS BIGINT)"
        sql += (f" AND {key} NOT IN (SELECT {first} FROM staging.{table} WHERE {first} IS NOT NULL)"
                f" QUALIFY ROW_NUMBER() OVER (PARTITION BY {key}) = 1")
    return sql + ")"


def extract(con: duckdb.DuckDBPyConnection, source_dir: Path,
            extra_source_dirs: list[Path] | tuple[Path, ...] = ()) -> dict[str, int]:
    """(Re)create staging tables and load every source file. Returns rows loaded per file.

    A file is looked up in source_dir first, then in extra_source_dirs (sources that come from another
    system and are not stored next to the main extract)."""
    source_dir = Path(source_dir)
    if not source_dir.is_dir():
        raise FileNotFoundError(f"Source folder not found: {source_dir}")
    files = locate([source_dir, *map(Path, extra_source_dirs)], get_settings().sources)
    return extract_files(con, files, where=str(source_dir))


# Tables whose rows are keyed by the application itself (one row per SK_ID_CURR).
APPLICATION_TABLES = ("application", "application_dates")


def extract_files(con: duckdb.DuckDBPyConnection, files: list[Located], where: str = "the batches",
                  published: set[str] = frozenset()) -> dict[str, int]:
    """(Re)create staging tables and load the given files; a source may come in several files (one
    per batch). Returns rows loaded per source file name (summed over batches).

    published: batches already published. Their rows that the spark engine's silver refuses are
    skipped (see load_file): those batches were accepted, possibly by engine spark, which quarantined
    such rows, and that decision stands. Rows of any other batch load as they are, so a new batch
    repeating an application fails the build as always."""
    _create_staging(con, files, where)
    return append_files(con, files, published)


def _create_staging(con: duckdb.DuckDBPyConnection, files: list[Located], where: str) -> None:
    """(Re)create the staging tables; log every source without a file."""
    catalog = get_settings().sources
    run_sql_file(con, SQL_DIR / "ddl" / "00_schemas.sql")
    run_sql_file(con, SQL_DIR / "ddl" / "01_staging.sql")

    found = {f.source for f in files}
    for name, src in catalog.items():
        if name not in found and not (src["table"] == "application" and src.get("is_train")):
            log.warning("%s not found in %s - staging.%s gets no rows from it%s", src["from"], where,
                        src["table"], f"; {MISSING_EFFECT[name]}" if name in MISSING_EFFECT else "")


def extract_files_v2(con: duckdb.DuckDBPyConnection, files: list[Located],
                     where: str = "the batches") -> tuple[dict[str, int], dict[str, dict[str, int]]]:
    """rules v2: (re)create the staging tables and fill them from the files through the shared rules.
    Returns (rows accepted per staging table, rows quarantined per table and reason)."""
    _create_staging(con, files, where)
    return silver_files(con, files)


def silver_files(con: duckdb.DuckDBPyConnection, files: list[Located],
                 prior: bool = False) -> tuple[dict[str, int], dict[str, dict[str, int]]]:
    """rules v2: the files as bronze rows (one view per file, every value as text) -> hcdw.rules ->
    accepted rows appended to staging.<table>, refused rows to staging.quarantine.

    prior: the staging tables already hold accepted rows (an incremental run): the files are checked
    against those of the same keys as well, which rank first. Returns (rows accepted per table, rows
    quarantined per table and reason)."""
    catalog = get_settings().sources
    by_table: dict[str, list[Located]] = {}
    for f in files:
        by_table.setdefault(f.table, []).append(f)
    added: dict[str, int] = {}
    quarantined: dict[str, dict[str, int]] = {}
    for table, table_files in by_table.items():
        parts = []
        for f in table_files:
            src = reader_sql(f.path)
            types = {r[0]: r[1] for r in con.execute(f"DESCRIBE SELECT * FROM {src}").fetchall()}
            parts.append(rules.bronze_sql(table, src, types, "duckdb", batch_id=f.batch_id or rules.BACKFILL_BATCH,
                                          source=f.source, source_file=f.path.name))
        con.execute(f"CREATE OR REPLACE TEMP VIEW _bronze AS {' UNION ALL '.join(parts)}")
        prior_rel = None
        if prior:
            con.execute(f"CREATE OR REPLACE TEMP VIEW _prior AS "
                        f"{rules.prior_sql(table, 'duckdb', f'staging.{table}', '_bronze')}")
            prior_rel = "_prior"
        sources = {f.source: catalog[f.source] for f in table_files}
        classified = silver_relation(con, table, sources, "_bronze", prior_rel)
        accepted, refused = rules.split_sql(table, classified)
        added[table] = con.execute(f"INSERT INTO staging.{table} {accepted}").fetchone()[0]
        con.execute(f"INSERT INTO staging.quarantine {refused}")
        quarantined[table] = reasons(con, classified)
        drop_silver_relation(con)
        con.execute("DROP VIEW IF EXISTS _prior")
        con.execute("DROP VIEW _bronze")
        log.info("silver %-24s %10d accepted, quarantined %s", table, added[table], quarantined[table] or "none")
    return added, quarantined


_SILVER_PARTS = ("first", "keys", "second")


def silver_relation(con: duckdb.DuckDBPyConnection, table: str, sources: dict[str, dict], bronze: str,
                    prior: str | None) -> str:
    """rules.silver_relation with DuckDB: each pass is a temp table (_silver_<part>), judged once and then read
    by both results. Returns the relation to split; drop_silver_relation removes the tables."""
    def materialise(name: str, sql: str) -> str:
        con.execute(f"CREATE OR REPLACE TEMP TABLE _silver_{name} AS {sql}")
        return f"_silver_{name}"

    return rules.silver_relation(table, sources, "duckdb", bronze, prior, materialise,
                                 lambda rel: con.execute(f"SELECT COUNT(*) FROM {rel}").fetchone()[0] == 0)


def drop_silver_relation(con: duckdb.DuckDBPyConnection) -> None:
    for part in _SILVER_PARTS:
        con.execute(f"DROP TABLE IF EXISTS _silver_{part}")


def reasons(con: duckdb.DuckDBPyConnection, classified: str) -> dict[str, int]:
    """Rows quarantined per reason, of a relation silver_relation returned."""
    return dict(con.execute(f"SELECT _reason, COUNT(*) FROM {classified} WHERE _prior = 0 AND _reason IS NOT NULL "
                            f"GROUP BY 1 ORDER BY 1").fetchall())


def append_files(con: duckdb.DuckDBPyConnection, files: list[Located], published: set[str] = frozenset()) -> dict[str, int]:
    """Append the files to the existing staging tables. Returns rows loaded per source file name."""
    catalog = get_settings().sources
    counts: dict[str, int] = {}
    for f in files:
        n = load_file(con, f.table, f.path, is_train=f.is_train if f.table == "application" else None,
                      accepted_by=catalog.get(f.source) if f.batch_id in published else None,
                      lineage={"_batch_id": f.batch_id or rules.BACKFILL_BATCH, "_source": f.source})
        counts[f.stem] = counts.get(f.stem, 0) + n
        log.info("extract %-24s -> staging.%-22s %10d rows", f.path.name, f.table, n)
    return counts
