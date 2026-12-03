"""The shared data rules (hcdw.rules, pipeline.rules v2): the same casts and the same silver decisions in
the DuckDB and the Spark dialect."""
from __future__ import annotations

import json
from datetime import date

import duckdb
import pandas as pd
import pytest

from hcdw import rules
from hcdw.config import PROFILES, effective_rules, get_settings, sql_str, validate_rules
from hcdw.etl.extract import reader_sql
from hcdw.source_files import file_format
from tests.test_engines import needs_spark

DIALECTS = ["duckdb", pytest.param("spark", marks=needs_spark)]


# ---- the switch ---------------------------------------------------------------------------------------
def test_rules_setting(monkeypatch):
    monkeypatch.delenv("HCDW_RULES", raising=False)
    monkeypatch.delenv("HCDW_PROFILE", raising=False)
    assert get_settings().rules == "v1"
    monkeypatch.setenv("HCDW_RULES", " V2 ")
    assert get_settings().rules == "v2"
    monkeypatch.setenv("HCDW_RULES", "v3")
    with pytest.raises(ValueError, match="pipeline.rules"):
        _ = get_settings().rules
    monkeypatch.delenv("HCDW_RULES")
    monkeypatch.setenv("HCDW_PROFILE", "v2")
    assert get_settings().rules == "v2" and PROFILES["v2"]["rules"] == "v2"
    assert effective_rules("spark", "v1") == "v2" and effective_rules("duckdb", "v1") == "v1"
    with pytest.raises(ValueError):
        validate_rules("")


# ---- R7 casts -----------------------------------------------------------------------------------------
# (text, type, value). Integers round half away from zero.
CASTS = [
    ("12", "INTEGER", 12), (" 7 ", "INTEGER", 7), ("\t7\n", "BIGINT", 7), ("1.0", "INTEGER", 1),
    ("2.5", "INTEGER", 3), ("-2.5", "INTEGER", -3), ("2.4999", "INTEGER", 2), ("+5", "INTEGER", 5),
    ("00012", "BIGINT", 12), ("0x1F", "INTEGER", None), ("1_000", "INTEGER", None), ("1e3", "INTEGER", None),
    (".5", "INTEGER", None), ("3000000000", "INTEGER", None), ("3000000000", "BIGINT", 3_000_000_000),
    ("2147483647", "INTEGER", 2147483647), ("-2147483649", "INTEGER", None),
    ("9223372036854775807", "BIGINT", 9223372036854775807), ("9223372036854775808", "BIGINT", None),
    ("NaN", "INTEGER", None), ("inf", "BIGINT", None),
    ("1e3", "DOUBLE", 1000.0), ("1.5e2", "DOUBLE", 150.0), (" 0.25 ", "DOUBLE", 0.25), ("1_000", "DOUBLE", None),
    ("0x1F", "DOUBLE", None), ("NaN", "DOUBLE", None), ("inf", "DOUBLE", None), ("-Infinity", "DOUBLE", None),
    ("1e999", "DOUBLE", None),
    ("2017-06-25", "DATE", date(2017, 6, 25)), (" 2017-06-25 ", "DATE", date(2017, 6, 25)),
    ("2017/06/25", "DATE", None), ("2017", "DATE", None), ("2017-02-30", "DATE", None), ("0000-01-01", "DATE", None),
    (" Cash loans ", "VARCHAR", "Cash loans"), ("0x1F", "VARCHAR", "0x1F"),
    ("TRUE", "BOOLEAN", True), ("0", "BOOLEAN", False), ("yes", "BOOLEAN", None),
] + [("", t, None) for t in ("INTEGER", "BIGINT", "DOUBLE", "DATE", "VARCHAR")] \
  + [("   ", t, None) for t in ("INTEGER", "BIGINT", "DOUBLE", "DATE", "VARCHAR")]


def _select(dialect: str, exprs: list[str]) -> tuple:
    sql = "SELECT " + ", ".join(f"{e} AS c{i}" for i, e in enumerate(exprs))
    if dialect == "spark":
        from hcdw.spark.session import get_spark

        return tuple(get_spark().sql(sql).collect()[0])
    return duckdb.connect().execute(sql).fetchone()


@pytest.fixture(scope="module")
def cast_results():
    cache: dict[str, tuple] = {}

    def results(dialect: str) -> tuple:
        if dialect not in cache:
            cache[dialect] = _select(dialect, [rules.cast_sql(sql_str(text), t, dialect) for text, t, _ in CASTS])
        return cache[dialect]
    return results


@pytest.mark.parametrize("dialect", DIALECTS)
@pytest.mark.parametrize("i", range(len(CASTS)), ids=[f"{t}:{text!r}" for text, t, _ in CASTS])
def test_cast_rule(cast_results, dialect, i):
    assert cast_results(dialect)[i] == CASTS[i][2]


@pytest.mark.parametrize("dialect", DIALECTS)
def test_numbers_of_a_typed_file_cast_like_their_text(dialect):
    """A JSON / Parquet number gives what the same number written in a CSV gives."""
    double = (lambda v: f"CAST({v} AS DOUBLE)")
    cases = [("100001.0", "BIGINT", 100001), ("2.5", "INTEGER", 3), ("-2.5", "INTEGER", -3),
             ("12345678.5", "INTEGER", 12345679), ("3000000000.0", "INTEGER", None), ("0.0001", "DOUBLE", 0.0001),
             ("1e20", "DOUBLE", 1e20), ("12345678.5", "DOUBLE", 12345678.5), ("'NaN'", "DOUBLE", None),
             ("'Infinity'", "INTEGER", None), ("100001.0", "VARCHAR", "100001")]
    got = _select(dialect, [rules.typed_sql(double(v), "float", t, dialect) for v, t, _ in cases])
    assert list(got) == [want for _, _, want in cases]
    ints = _select(dialect, [rules.typed_sql("CAST(3000000000 AS BIGINT)", "integer", "INTEGER", dialect),
                             rules.typed_sql("CAST(42 AS BIGINT)", "integer", "INTEGER", dialect),
                             rules.typed_sql("TRUE", "boolean", "BOOLEAN", dialect),
                             rules.typed_sql("DATE '2017-06-25'", "date", "DATE", dialect)])
    assert list(ints) == [None, 42, True, date(2017, 6, 25)]


def test_native_kinds():
    assert [rules.native_kind(t) for t in ("BIGINT", "int", "DOUBLE", "decimal(10,2)", "VARCHAR", "string",
                                           "boolean", "DATE", "TIMESTAMP WITH TIME ZONE", "NULL")] == [
        "integer", "integer", "float", "float", "text", "text", "boolean", "date", "date", "text"]


def test_unknown_type_or_dialect_is_an_error():
    with pytest.raises(ValueError):
        rules.cast_sql("x", "HUGEINT", "duckdb")
    with pytest.raises(ValueError):
        rules.cast_sql("x", "INTEGER", "postgres")


# ---- silver --------------------------------------------------------------------------------------------
APP_COLS = ["SK_ID_CURR", "TARGET", "NAME_CONTRACT_TYPE", "AMT_CREDIT", "CNT_CHILDREN"]
BUREAU_COLS = ["SK_ID_CURR", "SK_ID_BUREAU", "CREDIT_ACTIVE", "AMT_CREDIT_SUM"]
# batch -> source -> rows (as text; '' is an empty field)
BATCHES = {
    "b1": {
        "application": [["1", "", "Cash loans", "100.0", "0"],
                        ["", "", "Cash loans", "1.0", "0"],         # missing_key
                        ["NaN", "", "Cash loans", "1.0", "0"],      # missing_key
                        ["2", "1", "Cash loans", "1.0", "0"],       # target_not_allowed
                        ["3", "", "Cash loans", "20.0", "0"],       # the same id twice in one file:
                        ["3", "", "Cash loans", "10.0", "0"],       #   ranked by the row's values (10 first)
                        ["8", "1", "Cash loans", "1.0", "0"],       # target_not_allowed: claims no rank
                        ["9", "", " Revolving loans ", "2.5", "0x1F"]],
        "application_history": [["4", "", "Cash loans", "1.0", "0"],   # target_required
                                 ["5", "0", "Cash loans", "1.0", "1"]],
        "bureau": [["1", "10", "Active", "5.0"],
                   ["1", "10", "Active", "5.0"],       # duplicate_row
                   ["1", "10", "Closed", "6.0"],       # duplicate_bureau_id
                   ["1", "", "Active", "1.0"]],        # missing_key
    },
    "b2": {
        "application": [["1", "", "Cash loans", "999.0", "0"],     # duplicate_application_id: b1 stands
                        ["", "1", "Cash loans", "1.0", "0"],        # missing_key wins over the TARGET rule
                        ["8", "", "Cash loans", "1.0", "0"]],       # accepted: b1's 8 was refused
        "bureau": [["2", "10", "Active", "7.0"],       # duplicate_bureau_id against b1
                   ["1", "10", "Active", "5.0"],       # duplicate_row against b1
                   ["2", "11", "Active", "7.0"]],
    },
}
EXPECTED = {
    "application": {
        "accepted": {(1, None, False, "Cash loans", 100.0, 0), (3, None, False, "Cash loans", 10.0, 0),
                     (8, None, False, "Cash loans", 1.0, 0), (9, None, False, "Revolving loans", 2.5, None),
                     (5, 0, True, "Cash loans", 1.0, 1)},
        "reasons": {("b1", "missing_key"): 2, ("b1", "target_not_allowed"): 2,
                    ("b1", "duplicate_application_id"): 1, ("b1", "target_required"): 1,
                    ("b2", "duplicate_application_id"): 1, ("b2", "missing_key"): 1},
    },
    "bureau": {
        "accepted": {(1, 10, "Active", 5.0), (2, 11, "Active", 7.0)},
        "reasons": {("b1", "duplicate_row"): 1, ("b1", "duplicate_bureau_id"): 1, ("b1", "missing_key"): 1,
                    ("b2", "duplicate_bureau_id"): 1, ("b2", "duplicate_row"): 1},
    },
}
SHOWN = {"application": ["sk_id_curr", "target", "is_train", "name_contract_type", "amt_credit", "cnt_children"],
         "bureau": ["sk_id_curr", "sk_id_bureau", "credit_active", "amt_credit_sum"]}


def _write(tmp_path, batches: list[str], fmt: str = "csv") -> dict[str, list[tuple[str, str, object]]]:
    """table -> [(batch, source, path)] of the given batches, written in `fmt` (csv: every value as text)."""
    catalog = get_settings().sources
    out: dict[str, list] = {}
    for batch in batches:
        for source, rows in BATCHES[batch].items():
            df = pd.DataFrame(rows, columns=BUREAU_COLS if source == "bureau" else APP_COLS)
            path = tmp_path / batch / f"{source}.{fmt}"
            path.parent.mkdir(parents=True, exist_ok=True)
            if fmt == "csv":
                df.to_csv(path, index=False)
            else:  # typed: numbers as numbers (an empty field becomes null)
                df = df.replace({"": None})
                for c in df.columns:
                    if c not in ("NAME_CONTRACT_TYPE", "CREDIT_ACTIVE"):
                        df[c] = pd.to_numeric(df[c], errors="coerce")
                df.to_parquet(path, index=False)
            out.setdefault(catalog[source]["table"], []).append((batch, source, path))
    return out


class _Engine:
    """Runs hcdw.rules SQL in one dialect over files, the way the engines do."""

    def __init__(self, dialect: str):
        self.dialect = dialect
        self.n = 0
        if dialect == "spark":
            from hcdw.spark.session import get_spark

            self.spark = get_spark()
        else:
            self.con = duckdb.connect()

    def view(self, name: str, sql: str) -> str:
        if self.dialect == "spark":
            self.spark.sql(sql).createOrReplaceTempView(name)
        else:
            self.con.execute(f"CREATE OR REPLACE TEMP TABLE {name} AS {sql}")
        return name

    def rows(self, sql: str) -> list[tuple]:
        if self.dialect == "spark":
            return [tuple(r) for r in self.spark.sql(sql).collect()]
        return self.con.execute(sql).fetchall()

    def bronze(self, table: str, files: list) -> str:
        parts = []
        for batch, source, path in files:
            self.n += 1
            if self.dialect == "spark":
                df = (self.spark.read.option("header", True).csv(str(path)) if file_format(path) == "csv"
                      else self.spark.read.parquet(str(path)))
                df.createOrReplaceTempView(f"file_{self.n}")
                rel, types = f"file_{self.n}", dict(df.dtypes)
            else:
                rel = reader_sql(path)
                types = {r[0]: r[1] for r in self.con.execute(f"DESCRIBE SELECT * FROM {rel}").fetchall()}
            parts.append(rules.bronze_sql(table, rel, types, self.dialect, batch_id=batch, source=source,
                                          source_file=path.name))
        return self.view(f"bronze_{self.n}", " UNION ALL ".join(parts))

    def silver(self, table: str, files: list, prior: str | None = None) -> tuple[str, str]:
        catalog = get_settings().sources
        bronze = self.bronze(table, files)
        prior_rel = None if prior is None else self.view(f"prior_{self.n}", rules.prior_sql(table, self.dialect, prior, bronze))
        accepted, refused = rules.silver_sql(table, {s: catalog[s] for _, s, _ in files}, self.dialect, bronze, prior_rel)
        return self.view(f"accepted_{self.n}", accepted), self.view(f"refused_{self.n}", refused)


def _summary(engine: _Engine, table: str, accepted: str, refused: str) -> dict:
    return {"accepted": set(engine.rows(f"SELECT {', '.join(SHOWN[table])} FROM {accepted}")),
            "reasons": {(b, r): n for b, r, n in engine.rows(
                f"SELECT _batch_id, _reason, COUNT(*) FROM {refused} GROUP BY 1, 2")}}


@pytest.mark.parametrize("dialect", DIALECTS)
@pytest.mark.parametrize("table", ["application", "bureau"])
def test_silver_decisions(tmp_path, dialect, table):
    engine = _Engine(dialect)
    accepted, refused = engine.silver(table, _write(tmp_path, ["b1", "b2"])[table])
    assert _summary(engine, table, accepted, refused) == EXPECTED[table]
    rows = engine.rows(f"SELECT _table, _source_file, _row FROM {refused} WHERE _reason = 'missing_key'")
    assert {r[0] for r in rows} == {table}
    raw = [json.loads(r[2]) for r in rows]  # the delivered text, every staging column (absent ones null)
    assert all(set(r) == {c for c, _ in rules.columns(table) if c != "is_train"} for r in raw)
    if table == "application":
        assert sorted(r["sk_id_curr"] or "" for r in raw) == ["", "", "NaN"] and raw[0]["amt_annuity"] is None


@pytest.mark.parametrize("dialect", DIALECTS)
@pytest.mark.parametrize("table", ["application", "bureau"])
def test_silver_incremental_equals_backfill(tmp_path, dialect, table):
    """b2 checked against b1's accepted rows (prior) decides as b1 + b2 together."""
    engine = _Engine(dialect)
    files = _write(tmp_path, ["b1", "b2"])[table]
    acc1, ref1 = engine.silver(table, [f for f in files if f[0] == "b1"])
    acc2, ref2 = engine.silver(table, [f for f in files if f[0] == "b2"], prior=acc1)
    both = _summary(engine, table, acc1, ref1)
    second = _summary(engine, table, acc2, ref2)
    assert both["accepted"] | second["accepted"] == EXPECTED[table]["accepted"]
    assert {**both["reasons"], **second["reasons"]} == EXPECTED[table]["reasons"]


@pytest.mark.parametrize("dialect", DIALECTS)
def test_silver_reads_a_typed_file_like_its_text(tmp_path, dialect):
    engine = _Engine(dialect)
    typed = _summary(engine, "application", *engine.silver("application", _write(tmp_path / "p", ["b1"], "parquet")["application"]))
    text = _summary(engine, "application", *engine.silver("application", _write(tmp_path / "c", ["b1"])["application"]))
    # pandas writes the key 'NaN' as a null in Parquet: missing_key all the same
    assert typed == text


@needs_spark
def test_both_dialects_quarantine_the_same_rows(tmp_path):
    out = {}
    for dialect in ("duckdb", "spark"):
        engine = _Engine(dialect)
        rows = []
        for table, files in _write(tmp_path / dialect, ["b1", "b2"]).items():
            _, refused = engine.silver(table, files)
            rows += engine.rows(f"SELECT _table, _reason, _batch_id, _source, _source_file, _row FROM {refused}")
        out[dialect] = sorted(rows)
    assert out["duckdb"] == out["spark"] and len(out["duckdb"]) == 13


def test_application_dates_are_kept_as_iso_text(tmp_path):
    path = tmp_path / "application_dates.csv"
    pd.DataFrame({"SK_ID_CURR": ["1", "2", "3"], "APPLICATION_DATE": [" 2017-06-25 ", "2017/06/25", "2017-06-25"],
                  "OUTCOME_DATE": ["", "", "2018-01-05"]}).to_csv(path, index=False)
    engine = _Engine("duckdb")
    accepted, _ = engine.silver("application_dates", [("b1", "application_dates", path)])
    lineage = ("b1", "application_dates")  # _batch_id, _source close every accepted row
    assert sorted(engine.rows(f"SELECT * FROM {accepted}")) == [
        (1, "2017-06-25", None, *lineage), (2, None, None, *lineage), (3, "2017-06-25", "2018-01-05", *lineage)]


# More casts: a whole number takes a shorter path than a decimal, and every whitespace character of the
# rule is trimmed (Spark trims a character set, DuckDB runs a regex: both must give the same text).
MORE_CASTS = [
    ("+0005", "INTEGER", 5), ("-0", "INTEGER", 0), ("-000000000000000012", "BIGINT", -12),
    ("999999999999999999", "BIGINT", 999999999999999999), ("999999999999999999", "INTEGER", None),
    ("-2147483648", "INTEGER", -2147483648), ("2147483648", "INTEGER", None),
    ("0000000000000000000012", "BIGINT", 12), ("0000000000000000000012.5", "INTEGER", 13),
    ("\u0085  42 \x0b\f", "INTEGER", 42), (" 42", "INTEGER", None),
    ("  Cash  ", "VARCHAR", "Cash"), ("\u0085", "VARCHAR", None), ("\t1.5\r\n", "DOUBLE", 1.5),
]


@pytest.mark.parametrize("dialect", DIALECTS)
def test_more_cast_rules(dialect):
    got = _select(dialect, [rules.cast_sql(sql_str(text), t, dialect) for text, t, _ in MORE_CASTS])
    assert list(got) == [want for _, _, want in MORE_CASTS]


@pytest.mark.parametrize("dialect", DIALECTS)
def test_equal_rows_of_one_file_are_ranked_by_their_delivered_text(tmp_path, dialect):
    """Two rows of one file that cast to the same values: the one whose _row (JSON text) sorts first is kept,
    in both dialects ('Active ' before 'Active': a space sorts before the closing quote)."""
    path = tmp_path / "bureau.parquet"
    pd.DataFrame([["1", "10", "Active", "5"], ["1", "10", "Active ", "5"], ["1", "10", "Active", "5.0"]],
                 columns=BUREAU_COLS).to_parquet(path, index=False)  # every value as text
    engine = _Engine(dialect)
    accepted, refused = engine.silver("bureau", [("b1", "bureau", path)])
    assert engine.rows(f"SELECT sk_id_bureau, credit_active, amt_credit_sum FROM {accepted}") == [(10, "Active", 5.0)]
    raw = sorted((json.loads(r[1])["credit_active"], json.loads(r[1])["amt_credit_sum"])
                 for r in engine.rows(f"SELECT _reason, _row FROM {refused}"))
    assert raw == [("Active", "5"), ("Active", "5.0")]


def _two_pass(engine: _Engine, table: str, files: list, prior: str | None = None) -> list[list]:
    """silver_relation (the engines' two passes) over the files, as sorted (accepted, quarantined) rows."""
    catalog = get_settings().sources
    bronze = engine.bronze(table, files)
    prior_rel = None if prior is None else engine.view(f"prior_{engine.n}", rules.prior_sql(table, engine.dialect, prior, bronze))
    rows = (lambda sql: sorted(engine.rows(sql), key=repr))

    def materialise(name, sql):
        engine.n += 1
        return engine.view(f"{name}_{engine.n}", sql)

    classified = rules.silver_relation(table, {s: catalog[s] for _, s, _ in files}, engine.dialect, bronze, prior_rel,
                                       materialise, lambda rel: not engine.rows(f"SELECT 1 FROM {rel} LIMIT 1"))
    accepted, refused = rules.split_sql(table, classified)
    return [rows(accepted), rows(refused)]


@pytest.mark.parametrize("dialect", DIALECTS)
@pytest.mark.parametrize("table", ["application", "bureau"])
def test_two_passes_decide_as_the_full_rules(tmp_path, dialect, table):
    """silver_relation gives the very rows of silver_sql (one pass, _row for every row): backfill, a delivery
    checked against prior rows, and a clean delivery (no second pass)."""
    engine = _Engine(dialect)
    files = _write(tmp_path, ["b1", "b2"])[table]
    rows = (lambda sql: sorted(engine.rows(sql), key=repr))
    full = [rows(f"SELECT * FROM {rel}") for rel in engine.silver(table, files)]
    assert _two_pass(engine, table, files) == full
    acc1, _ = engine.silver(table, [f for f in files if f[0] == "b1"])
    second = [rows(f"SELECT * FROM {rel}") for rel in engine.silver(table, [f for f in files if f[0] == "b2"], prior=acc1)]
    assert _two_pass(engine, table, [f for f in files if f[0] == "b2"], prior=acc1) == second
    clean = tmp_path / "clean.csv"
    pd.DataFrame([["7", "70", "Active", "1.0"], ["8", "80", "Closed", "2.0"]] if table == "bureau" else
                 [["7", "", "Cash loans", "1.0", "0"]], columns=BUREAU_COLS if table == "bureau" else APP_COLS).to_csv(clean, index=False)
    source = "bureau" if table == "bureau" else "application"
    assert _two_pass(engine, table, [("b3", source, clean)]) == [rows(f"SELECT * FROM {rel}") for rel in engine.silver(table, [("b3", source, clean)])]


@pytest.mark.parametrize("dialect", DIALECTS)
def test_two_passes_rank_equal_rows_by_their_delivered_text(tmp_path, dialect):
    path = tmp_path / "bureau.parquet"
    pd.DataFrame([["1", "10", "Active", "5"], ["1", "10", "Active ", "5"], ["1", "10", "Active", "5.0"],
                  ["2", "20", "Closed", "1"]], columns=BUREAU_COLS).to_parquet(path, index=False)
    engine = _Engine(dialect)
    files = [("b1", "bureau", path)]
    accepted, refused = _two_pass(engine, "bureau", files)
    assert [accepted, refused] == [sorted(engine.rows(f"SELECT * FROM {rel}"), key=repr) for rel in engine.silver("bureau", files)]
    assert len(accepted) == 2 and sorted((json.loads(r[5])["credit_active"], json.loads(r[5])["amt_credit_sum"])
                                         for r in refused) == [("Active", "5"), ("Active", "5.0")]
