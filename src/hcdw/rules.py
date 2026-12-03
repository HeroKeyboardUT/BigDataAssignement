"""The shared data rules (`pipeline.rules: v2`): how a delivered value becomes a staging value, and which
rows the silver layer refuses. Engine spark always runs them; engine duckdb runs them with rules v2.

Everything here generates SQL, once, for both dialects (`duckdb` and `spark`), the way
hcdw.etl.aggregate does for the aggregates. The engines only read files and run the SQL.

Casts (`cast_sql`, from text):
  BIGINT / INTEGER  surrounding whitespace removed, then ^[+-]?[0-9]+([.][0-9]+)?$ only; a fraction is
                    rounded half away from zero ('2.5' -> 3, '-2.5' -> -3); outside the type's range -> NULL
                    ('3000000000' as INTEGER). '0x1F', '1_000', '1e3', 'NaN', 'inf' -> NULL.
  DOUBLE            decimal or scientific notation ('1e3' -> 1000); NaN, inf and overflow -> NULL.
  DATE              ISO YYYY-MM-DD only, and a real calendar day ('2017/06/25', '2017' -> NULL).
  VARCHAR           whitespace removed at both ends; empty -> NULL.
  Empty or whitespace-only text is NULL for every type. The application_dates dates are kept as ISO
  text in staging (TEXT_DATES): they are cast as DATE, then written back as YYYY-MM-DD.

A file that is not text (JSON numbers, Parquet) is first turned into the same text both dialects
agree on (`text_sql`): a number bound for an integer column is rounded first (same rule), an integral
number is written without a fraction or exponent.

Silver (`silver_sql`) refuses a row with one reason, checked in this order:
  missing_key               a column listed in the source's `keys` is NULL after the cast
  target_not_allowed        a new application (is_train: false source) carries TARGET
  target_required           a historical loan (is_train: true source) has no TARGET
  duplicate_application_id  application / application_dates: the SK_ID_CURR was already accepted
  duplicate_row             any other table: the same row (every column) was already accepted
  duplicate_bureau_id       bureau: the SK_ID_BUREAU was already accepted with other content
"Already accepted" means: by an earlier batch (the `prior` rows), or earlier in this load. Only rows
that passed the checks before are ranked, in this order: prior rows, then `_batch_id` (ids sort by
arrival), then `_source_file`, then the row's own values (so two rows of one file are ranked the same
way by both engines; neither reads a line number from every format). The engines reach the same decisions
in two passes (silver_relation), building _row only where a decision or a refused row needs it.

Accepted rows keep their lineage: _batch_id and _source close every row of staging.<table> / silver.
Quarantined rows share one schema (staging.quarantine, lake/quarantine/<table>/):
  _table, _reason, _batch_id, _source, _source_file, _row (the delivered values, as JSON text).
"""
from __future__ import annotations

from hcdw.config import sql_str
from hcdw.contract import columns, key_of, staging_columns

DIALECTS = ("duckdb", "spark")
REASONS = ("missing_key", "target_not_allowed", "target_required", "duplicate_application_id",
           "duplicate_row", "duplicate_bureau_id")
QUARANTINE_COLUMNS = ("_table", "_reason", "_batch_id", "_source", "_source_file", "_row")
# The batch id of files that came from a source folder rather than a landing batch.
BACKFILL_BATCH = "backfill"

# Tables whose rows are one per application: a repeat of the SK_ID_CURR is refused.
APPLICATION_TABLES = ("application", "application_dates")
# VARCHAR staging columns that hold an ISO date (quality.py and the calendar SQL parse them).
TEXT_DATES = {"application_dates": ("application_date", "outcome_date")}

# Whitespace trimmed from every value. Written out (no backslash escapes: Spark SQL string literals
# unescape them, DuckDB's do not), and including the line separators after which Java's `$` would
# still match, so both regex engines see the same trimmed text.
_WS = "[ \t\n\r\f\x0b\u0085  ]"
_INT_RE = "^[+-]?[0-9]+([.][0-9]+)?$"
# A whole number of at most 18 digits: always a BIGINT, read as one directly (the decimal path below gives
# the very same value, at many times the cost; nearly every delivered integer takes this path).
_WHOLE_RE = "^[+-]?[0-9]{1,18}$"
# Likewise a decimal without exponent and at most 300 integer digits: always a finite DOUBLE, parsed once.
_PLAIN_RE = "^[+-]?([0-9]{1,300}([.][0-9]*)?|[.][0-9]+)$"
_FLOAT_RE = "^[+-]?([0-9]+([.][0-9]*)?|[.][0-9]+)([eE][+-]?[0-9]+)?$"
# Years 0001-9999: the dialects write year 0 differently.
_DATE_RE = "^([1-9][0-9]{3}|0[1-9][0-9]{2}|00[1-9][0-9]|000[1-9])-[0-9]{2}-[0-9]{2}$"
_RANGES = {"INTEGER": ("-2147483648", "2147483647"),
           "BIGINT": ("-9223372036854775808", "9223372036854775807")}
_DOUBLE_MAX = "1.7976931348623157E308"


def _dialect(dialect: str) -> str:
    if dialect not in DIALECTS:
        raise ValueError(f"dialect must be one of {DIALECTS}, got {dialect!r}")
    return dialect


def _text(dialect: str) -> str:
    return "STRING" if dialect == "spark" else "VARCHAR"


def _matches(expr: str, pattern: str, dialect: str) -> str:
    if dialect == "spark":
        return f"({expr} RLIKE {sql_str(pattern)})"
    return f"regexp_matches({expr}, {sql_str(pattern)})"


def _trim(expr: str, dialect: str) -> str:
    # The same characters off both ends; each dialect with what it runs fastest (Spark: its native trim of
    # a character set; DuckDB: RE2, many times faster here than its trim(string, characters)).
    if dialect == "spark":
        return f"trim(BOTH {sql_str(_WS[1:-1])} FROM {expr})"
    return f"regexp_replace({expr}, {sql_str(f'^{_WS}+|{_WS}+$')}, '', 'g')"


def quote(name: str, dialect: str) -> str:
    """A column name as an identifier of the dialect."""
    if _dialect(dialect) == "spark":
        return "`" + name.replace("`", "``") + "`"
    return '"' + name.replace('"', '""') + '"'


def cast_sql(expr: str, dtype: str, dialect: str) -> str:
    """SQL turning the text `expr` into `dtype` (a staging type), NULL when the text is not a value of it.

    A value reaches a cast only after a regex has admitted its text, and the casts are TRY_CASTs of an
    expression (never of a bare column, which DuckDB 2.0 pushes into its CSV reader, where it raises)."""
    _dialect(dialect)
    dtype = dtype.upper()
    t = _trim(expr, dialect)
    if dtype in _RANGES:
        lo, hi = _RANGES[dtype]
        digits = f"regexp_extract({t}, '^[+-]?0*([0-9]+)', 1)"
        # Half away from zero, on the decimal text itself: the first fractional digit decides.
        up = f"CASE WHEN regexp_extract({t}, '[.]([0-9])', 1) >= '5' THEN 1 ELSE 0 END"
        sign = f"CASE WHEN {t} LIKE '-%' THEN -1 ELSE 1 END"
        n = f"((TRY_CAST({digits} AS DECIMAL(38, 0)) + {up}) * {sign})"
        whole = f"TRY_CAST({t} AS BIGINT)"
        if dtype != "BIGINT":
            whole = f"CASE WHEN {whole} BETWEEN {lo} AND {hi} THEN TRY_CAST({whole} AS {dtype}) END"
        return (f"(CASE WHEN {_matches(t, _WHOLE_RE, dialect)} THEN {whole} "
                f"WHEN {_matches(t, _INT_RE, dialect)} AND length({digits}) <= 19 THEN "
                f"CASE WHEN {n} BETWEEN {lo} AND {hi} THEN TRY_CAST({n} AS {dtype}) END END)")
    if dtype == "DOUBLE":
        return (f"(CASE WHEN {_matches(t, _PLAIN_RE, dialect)} THEN TRY_CAST({t} AS DOUBLE) "
                f"WHEN {_matches(t, _FLOAT_RE, dialect)} THEN CASE WHEN ABS(TRY_CAST({t} AS DOUBLE)) "
                f"<= {_DOUBLE_MAX} THEN TRY_CAST({t} AS DOUBLE) END END)")
    if dtype == "DATE":
        return f"(CASE WHEN {_matches(t, _DATE_RE, dialect)} THEN TRY_CAST({t} AS DATE) END)"
    if dtype == "VARCHAR":
        return f"NULLIF({t}, '')"
    if dtype == "BOOLEAN":
        return (f"(CASE WHEN lower({t}) IN ('true', '1') THEN TRUE "
                f"WHEN lower({t}) IN ('false', '0') THEN FALSE END)")
    raise ValueError(f"no cast rule for type {dtype}")


def native_kind(type_name: str) -> str:
    """text | integer | float | boolean | date: what a file column holds, from its DuckDB or Spark type."""
    t = str(type_name).strip().upper()
    if t in ("BIGINT", "INTEGER", "INT", "SMALLINT", "TINYINT", "HUGEINT", "UBIGINT", "UINTEGER",
             "USMALLINT", "UTINYINT", "UHUGEINT", "LONG", "SHORT", "BYTE"):
        return "integer"
    if t in ("DOUBLE", "FLOAT", "REAL") or t.startswith("DECIMAL"):
        return "float"
    if t == "BOOLEAN":
        return "boolean"
    if t == "DATE" or t.startswith("TIMESTAMP"):
        return "date"
    return "text"


def text_sql(expr: str, kind: str, dtype: str, dialect: str) -> str:
    """The text both dialects write for a file value of `kind` bound for a `dtype` column, so that
    cast_sql gives the same value from a JSON / Parquet file as from the same values in a CSV."""
    text = _text(_dialect(dialect))
    if kind == "text":
        return f"CAST({expr} AS {text})"
    if kind == "integer":
        return f"CAST({expr} AS {text})"
    if kind == "boolean":
        return f"(CASE WHEN {expr} THEN 'true' WHEN NOT {expr} THEN 'false' END)"
    if kind == "date":
        return f"CAST(CAST({expr} AS DATE) AS {text})"
    if kind != "float":
        raise ValueError(f"unknown value kind {kind!r}")
    x = f"CAST({expr} AS DOUBLE)"
    if dtype.upper() in _RANGES:  # rounded here (half away from zero in both), the range is checked by cast_sql
        return f"(CASE WHEN ABS({x}) < 9.2E18 THEN CAST(CAST(ROUND({x}) AS BIGINT) AS {text}) END)"
    # An integral number without '.0' or an exponent; any other is written as the dialect writes it:
    # both forms read back to the very same double (NaN and inf read back as NULL), but bound for a
    # VARCHAR column the text differs ('12345678.5' / '1.23456785E7').
    return (f"(CASE WHEN {x} = FLOOR({x}) AND ABS({x}) < 1E15 THEN CAST(CAST({x} AS BIGINT) AS {text}) "
            f"ELSE CAST({x} AS {text}) END)")


def typed_sql(expr: str, kind: str, dtype: str, dialect: str) -> str:
    """A file value of `kind` cast to `dtype` under the shared rules."""
    return cast_sql(text_sql(expr, kind, dtype, dialect), dtype, dialect)


def bronze_sql(table: str, relation: str, file_types: dict[str, str], dialect: str, *, batch_id: str,
               source: str, source_file: str | None = None) -> str:
    """SELECT of one delivered file as the bronze rows silver_sql reads: every column of staging.<table>
    as text under its own name (NULL when the file lacks it), plus _batch_id, _source, _source_file.

    file_types: column name as written in the file -> its DuckDB / Spark type (matched case-insensitively).
    source_file None: taken from the relation's own _source_file column (the spark lake's bronze)."""
    text = _text(_dialect(dialect))
    by_lower = {name.lower(): name for name in file_types}
    select = []
    for col, dtype in columns(table):
        if col == "is_train":  # set from the source catalog, never read from the file
            continue
        name = by_lower.get(col)
        select.append(f"CAST(NULL AS {text}) AS {col}" if name is None else
                      f"{text_sql(quote(name, dialect), native_kind(file_types[name]), dtype, dialect)} AS {col}")
    select += [f"{sql_str(batch_id)} AS _batch_id", f"{sql_str(source)} AS _source",
               f"{sql_str(source_file) if source_file is not None else '_source_file'} AS _source_file"]
    return f"SELECT {', '.join(select)} FROM {relation}"


def _typed_column(table: str, col: str, dtype: str, ref: str, dialect: str) -> str:
    if col in TEXT_DATES.get(table, ()):
        return f"CAST({cast_sql(ref, 'DATE', dialect)} AS {_text(dialect)})"
    return cast_sql(ref, dtype, dialect)


def _row_json(names: list[str], dialect: str) -> str:
    if dialect == "spark":
        pairs = ", ".join(f"{sql_str(c)}, b.{c}" for c in names)
        return f"to_json(named_struct({pairs}), map('ignoreNullFields', 'false'))"
    pairs = ", ".join(f"{sql_str(c)}, b.{c}" for c in names)
    return f"CAST(json_object({pairs}) AS VARCHAR)"


def dedup_steps(table: str) -> list[tuple[list[str], str]]:
    """(columns that identify a repeat, reason) in the order the duplicate checks run."""
    every = [c for c, _ in columns(table) if c != "is_train"]
    if table in APPLICATION_TABLES:
        return [(["sk_id_curr"], "duplicate_application_id")]
    if table == "bureau":
        return [(every, "duplicate_row"), (["sk_id_bureau"], "duplicate_bureau_id")]
    return [(every, "duplicate_row")]


def prior_key(table: str) -> str:
    """The column every duplicate check of the table partitions on: prior rows sharing it with the new
    rows are the only ones the checks can need."""
    if table == "bureau":
        return "sk_id_bureau"
    return "sk_id_curr" if table in APPLICATION_TABLES else key_of(table)


def prior_sql(table: str, dialect: str, accepted: str, bronze: str) -> str:
    """The rows of `accepted` (rows already accepted, typed like staging.<table>) that the bronze rows may
    repeat: those whose prior_key is among the bronze rows' keys."""
    key = prior_key(table)
    dtype = dict(columns(table))[key]
    return (f"SELECT * FROM {accepted} WHERE {key} IN "
            f"(SELECT {cast_sql(f'b.{key}', dtype, dialect)} FROM {bronze} AS b)")


CLASSIFIED_COLUMNS = ("_reason", "_batch_id", "_source", "_source_file", "_row", "_prior")


def classify_sql(table: str, sources: dict[str, dict], dialect: str, bronze: str, prior: str | None = None,
                 raw: bool = True) -> str:
    """Every row of `bronze` (see bronze_sql) cast and judged: the staging columns, _reason (NULL: accepted),
    _batch_id, _source, _source_file, _row (refused rows; NULL when accepted), _prior (1: a row of `prior`,
    judged with the new rows but never returned by split_sql) and _affected. prior: a relation of rows
    already accepted, typed like staging.<table>.

    raw False: the first pass of silver_relation, without the delivered text: _row stays NULL and two rows
    equal in everything but their delivered text are ranked arbitrarily. Every row whose decision may
    differ from the full rules (a refused row, or one of such a tie) has _affected; every other row is
    accepted, as the full rules accept it. raw True: the full rules (_affected is FALSE)."""
    _dialect(dialect)
    text = _text(dialect)
    cols = [(c, t) for c, t in columns(table) if c != "is_train"]
    names = [c for c, _ in cols]
    has_train = any(c == "is_train" for c, _ in columns(table))
    train = ""
    if has_train:
        whens = " ".join(f"WHEN {sql_str(n)} THEN {'TRUE' if s.get('is_train') else 'FALSE'}" for n, s in sources.items())
        train = f", CASE b._source {whens} END AS is_train" if whens else ", CAST(NULL AS BOOLEAN) AS is_train"
    typed = ", ".join(f"{_typed_column(table, c, t, f'b.{c}', dialect)} AS {c}" for c, t in cols)
    row = _row_json(names, dialect) if raw else f"CAST(NULL AS {text})"
    rows = f"SELECT {typed}{train}, b._batch_id, b._source, b._source_file, {row} AS _row, 0 AS _prior FROM {bronze} AS b"
    if prior is not None:
        rows += (f" UNION ALL SELECT {', '.join(f'p.{c}' for c in names)}{', p.is_train' if has_train else ''}, "
                 f"CAST(NULL AS {text}), CAST(NULL AS {text}), CAST(NULL AS {text}), CAST(NULL AS {text}), "
                 f"1 FROM {prior} AS p")

    checks = []
    missing = " OR ".join(f"(_source = {sql_str(n)} AND ({' OR '.join(f'{k} IS NULL' for k in s['keys'])}))"
                          for n, s in sources.items())
    if missing:
        checks.append(f"WHEN {missing} THEN 'missing_key'")
    if has_train:
        new = [sql_str(n) for n, s in sources.items() if s.get("is_train") is False]
        old = [sql_str(n) for n, s in sources.items() if s.get("is_train") is True]
        if new:
            checks.append(f"WHEN _source IN ({', '.join(new)}) AND target IS NOT NULL THEN 'target_not_allowed'")
        if old:
            checks.append(f"WHEN _source IN ({', '.join(old)}) AND target IS NULL THEN 'target_required'")
    stages = [f"s0 AS ({rows})",
              f"s1 AS (SELECT *, CASE WHEN _prior = 1 THEN NULL {' '.join(checks)} END AS _r1 FROM s0)"]
    ties = []
    for i, (keys, reason) in enumerate(dedup_steps(table), start=1):
        # The rank order of the module doc; the columns the partition is on are equal within it, so they are
        # left out of the ORDER BY (the same ranks, a smaller sort key).
        order = ["_prior DESC", "_batch_id ASC NULLS FIRST", "_source_file ASC NULLS FIRST",
                 *(f"{c} ASC NULLS FIRST" for c in names if c not in keys)]
        window = f"PARTITION BY (_r{i} IS NULL), {', '.join(keys)} ORDER BY {', '.join(order + (['_row ASC NULLS FIRST'] if raw else []))}"
        tie = "FALSE"
        if not raw:  # ranked first together with another row: only _row would have told them apart
            tie = (f"(_r{i} IS NULL AND RANK() OVER ({window}) = 1 AND COUNT(*) OVER ({window} "
                   f"RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) > 1)")
        stages.append(f"s{i + 1} AS (SELECT *, CASE WHEN _r{i} IS NULL AND ROW_NUMBER() OVER ({window}) > 1 "
                      f"THEN {sql_str(reason)} ELSE _r{i} END AS _r{i + 1}, {tie} AS _t{i} FROM s{i})")
        ties.append(f"_t{i}")
    last = len(stages) - 1
    # _row is kept for the refused rows only, the one place split_sql reads it: a far smaller materialisation
    out = ", ".join([*names, *(["is_train"] if has_train else []), f"_r{last} AS _reason", "_batch_id", "_source",
                     "_source_file", f"CASE WHEN _r{last} IS NOT NULL THEN _row END AS _row", "_prior",
                     f"({' OR '.join([f'_r{last} IS NOT NULL'] + ties)}) AS _affected" if not raw else "FALSE AS _affected"])
    return f"WITH {', '.join(stages)} SELECT {out} FROM s{last}"


def _same(a: str, b: str, dialect: str) -> str:
    """a equals b, NULL equal to NULL (a hash join in both dialects)."""
    return f"{a} <=> {b}" if dialect == "spark" else f"{a} IS NOT DISTINCT FROM {b}"


def affected_sql(table: str, classified: str) -> str:
    """The prior_key values of the delivered rows a first pass (classify_sql raw False) marked _affected."""
    key = prior_key(table)
    return f"SELECT DISTINCT {key} FROM {classified} WHERE _prior = 0 AND _affected"


def restrict_sql(table: str, relation: str, keys: str, dialect: str, typed: bool) -> str:
    """The rows of `relation` whose prior_key is among `keys` (affected_sql); typed False: bronze rows, the key
    still text (cast as classify_sql casts it), typed True: rows typed like staging.<table> (prior rows)."""
    key = prior_key(table)
    value = f"r.{key}" if typed else _typed_column(table, key, dict(columns(table))[key], f"r.{key}", dialect)
    return f"SELECT * FROM {relation} AS r WHERE EXISTS (SELECT 1 FROM {keys} AS k WHERE {_same(f'k.{key}', value, dialect)})"


def merge_sql(table: str, first: str, second: str, keys: str, dialect: str) -> str:
    """The first pass with the rows of the affected keys replaced by the second pass (the full rules over just
    those keys)."""
    key = prior_key(table)
    out = ", ".join([*(c for c, _ in columns(table)), *CLASSIFIED_COLUMNS])
    return (f"SELECT {out} FROM {first} AS c WHERE NOT EXISTS (SELECT 1 FROM {keys} AS k "
            f"WHERE {_same(f'k.{key}', f'c.{key}', dialect)}) UNION ALL SELECT {out} FROM {second}")


def silver_relation(table: str, sources: dict[str, dict], dialect: str, bronze: str, prior: str | None,
                    materialise, is_empty) -> str:
    """A relation holding what classify_sql gives (the full rules), for split_sql, computed in two passes so
    that the delivered text (_row) is built only where a decision needs it.

    The decision on a row depends only on the rows sharing its prior_key: the checks look at the row alone and
    every duplicate check partitions on a set of columns that holds prior_key. So the first pass judges every
    row without _row (classify_sql raw False); the second runs the full rules over the bronze rows (and prior
    rows) of just the prior_key values that hold an _affected row, whole groups, which decides them exactly
    as over everything; merge_sql puts the two together. A delivery without a refused row or a tie (the
    usual case) needs no second pass.

    materialise(name, sql) -> relation: the engine stores the result of `sql` (each is read more than once)
    and returns a relation reading it, kept until split_sql's queries have run; is_empty(relation) -> bool."""
    first = materialise("first", classify_sql(table, sources, dialect, bronze, prior, raw=False))
    keys = materialise("keys", affected_sql(table, first))
    if is_empty(keys):
        return first
    bronze_keys = f"({restrict_sql(table, bronze, keys, dialect, typed=False)})"
    prior_keys = None if prior is None else f"({restrict_sql(table, prior, keys, dialect, typed=True)})"
    second = materialise("second", classify_sql(table, sources, dialect, bronze_keys, prior_keys))
    return f"({merge_sql(table, first, second, keys, dialect)}) AS c"


def split_sql(table: str, classified: str) -> tuple[str, str]:
    """(accepted rows as staging.<table> holds them, lineage _batch_id / _source included, quarantined rows
    in the quarantine schema) of a relation holding classify_sql's result."""
    # the data columns, then the lineage columns that close staging.<table> (hcdw.contract.LINEAGE_COLUMNS)
    accepted = (f"SELECT {', '.join(c for c, _ in staging_columns(table))} FROM {classified} "
                f"WHERE _prior = 0 AND _reason IS NULL")
    quarantined = (f"SELECT {sql_str(table)} AS _table, _reason, _batch_id, _source, _source_file, _row "
                   f"FROM {classified} WHERE _prior = 0 AND _reason IS NOT NULL")
    return accepted, quarantined


def silver_sql(table: str, sources: dict[str, dict], dialect: str, bronze: str,
               prior: str | None = None) -> tuple[str, str]:
    """(accepted, quarantined) queries of staging.<table> from the bronze rows of its sources.

    sources: the catalog entries (name -> settings) of the sources feeding the table. bronze: a relation
    of bronze_sql rows. prior: rows already accepted (incremental), typed like staging.<table>; they rank
    before every bronze row and are never returned. The engines, which write both results, run split_sql over
    silver_relation instead: the same rows, without building _row for every row."""
    return split_sql(table, f"({classify_sql(table, sources, dialect, bronze, prior)}) AS c")
