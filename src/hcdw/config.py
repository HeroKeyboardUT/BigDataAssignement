"""Project settings: configs/settings.yaml + .env (environment variables win)."""
from __future__ import annotations

import os
from dataclasses import dataclass, field
from functools import lru_cache
from pathlib import Path
from typing import Any

import yaml
from dotenv import load_dotenv


def find_root() -> Path:
    """Repo root = first parent holding pyproject.toml and configs/ (override with HCDW_ROOT)."""
    env = os.getenv("HCDW_ROOT")
    if env:
        return Path(env).resolve()
    for parent in Path(__file__).resolve().parents:
        if (parent / "pyproject.toml").exists() and (parent / "configs").is_dir():
            return parent
    return Path.cwd()


ROOT = find_root()
SQL_DIR = ROOT / "src" / "sql"


@dataclass(frozen=True)
class Settings:
    raw: dict[str, Any] = field(repr=False)
    dw_target: str
    dw_path: Path
    raw_dir: Path
    sample_dir: Path
    fixture_dir: Path
    dq_report: Path
    md_database: str
    motherduck_token: str | None

    @property
    def anchor_date(self) -> str:
        return str(self.raw["time"]["anchor_date"])

    @property
    def synthetic_dir(self) -> Path:
        """Folder of the simulated source system (application_dates.csv), outside data/raw."""
        return _path(self.raw["paths"]["synthetic_dir"])

    @property
    def sources_dir(self) -> Path:
        """Simulated multi-format source systems written by `hcdw make-sources`."""
        return _path(self.raw["paths"]["sources_dir"])

    @property
    def lake_dir(self) -> Path:
        """Data lake of pipeline.storage lake (bronze / silver / quarantine / gold; hcdw.lake)."""
        return _path(os.getenv("LAKE_DIR", self.raw["paths"]["lake_dir"]))

    @property
    def bench_dir(self) -> Path:
        """`hcdw bench` / `hcdw parity`: generated inputs, runs and results (BENCH_DIR wins)."""
        return _path(os.getenv("BENCH_DIR", self.raw["paths"]["bench_dir"]))

    @property
    def landing_dir(self) -> Path:
        """Batches received through the ingest door, one folder per batch with its manifest.json."""
        return _path(os.getenv("LANDING_DIR", self.raw["paths"]["landing_dir"]))

    @property
    def ops_dir(self) -> Path:
        """Run logs, worker heartbeat and the pipeline lock."""
        return _path(os.getenv("OPS_DIR", self.raw["paths"]["ops_dir"]))

    @property
    def ingest(self) -> dict[str, Any]:
        return {"max_upload_mb": 4096, **(self.raw.get("ingest") or {})}

    @property
    def worker(self) -> dict[str, Any]:
        return {"poll_seconds": 5, "sample_rows": 5, **(self.raw.get("worker") or {})}

    @property
    def reload_on_publish(self) -> bool:
        """The API reopens the warehouse when a new one is published (HCDW_RELOAD_ON_PUBLISH wins)."""
        env = os.getenv("HCDW_RELOAD_ON_PUBLISH")
        if env is not None:
            return env.strip().lower() in ("1", "true", "yes", "on")
        if "reload_on_publish" in self.profile:
            return bool(self.profile["reload_on_publish"])
        return bool((self.raw.get("api") or {}).get("reload_on_publish", False))

    @property
    def profile(self) -> dict[str, Any]:
        """Preset chosen with HCDW_PROFILE (`v2`); empty when none."""
        name = (os.getenv("HCDW_PROFILE") or "").strip().lower()
        if name and name not in PROFILES:
            raise ValueError(f"HCDW_PROFILE must be one of {sorted(PROFILES)}, got {name!r}")
        return PROFILES.get(name, {})

    @property
    def engine(self) -> str:
        """Engine that builds the staging contract: `duckdb` (default) or `spark` (HCDW_ENGINE wins)."""
        return validate_engine(os.getenv("HCDW_ENGINE") or self.profile.get("engine")
                               or self.raw.get("pipeline", {}).get("engine", "duckdb"))

    @property
    def mode(self) -> str:
        """How the worker builds: `backfill` (default) or `incremental` (HCDW_MODE wins)."""
        return validate_mode(os.getenv("HCDW_MODE") or self.profile.get("mode")
                             or self.raw.get("pipeline", {}).get("mode", "backfill"))

    @property
    def rules(self) -> str:
        """Data rules of engine duckdb: `v1` (default) or `v2`, the shared rules of hcdw.rules (HCDW_RULES
        wins). Engine spark always runs v2: see effective_rules."""
        return validate_rules(os.getenv("HCDW_RULES") or self.profile.get("rules")
                              or self.raw.get("pipeline", {}).get("rules", "v1"))

    @property
    def storage(self) -> str:
        """Where engine duckdb builds the staging contract: `warehouse` (default, inside the warehouse file)
        or `lake` (the Parquet lake engine spark writes; HCDW_STORAGE wins). Engine spark always builds in
        the lake: see effective_storage."""
        return validate_storage(os.getenv("HCDW_STORAGE") or self.profile.get("storage")
                                or self.raw.get("pipeline", {}).get("storage", "warehouse"))

    @property
    def income_cap_basis(self) -> str:
        """Applications the income cap quantile is taken over: `all` (default) or `train`."""
        value = self.profile.get("income_cap_basis") or self.raw["cleaning"].get("income_cap_basis", "all")
        if value not in INCOME_CAP_BASES:
            raise ValueError(f"cleaning.income_cap_basis must be one of {INCOME_CAP_BASES}, got {value!r}")
        return value

    @property
    def spark(self) -> dict[str, Any]:
        return dict(self.raw.get("spark") or {})

    @property
    def sources(self) -> dict[str, dict[str, Any]]:
        """The validated source catalog (name -> table, from, format, keys, is_train)."""
        return validate_sources(self.raw["sources"])

    @property
    def synthetic_dates(self) -> dict[str, Any]:
        """The validated `synthetic_dates` block (generator of the simulated application_dates source)."""
        return validate_synthetic_dates(self.raw["synthetic_dates"])

    @property
    def dss(self) -> dict[str, Any]:
        """The validated `dss` block (grade scale, policy, segment rule, rule catalog)."""
        return validate_dss(self.raw["dss"])

    @property
    def sql_params(self) -> dict[str, str]:
        """Values substituted into {{placeholders}} in src/sql/*.sql.

        The dss_* fragments are generated here (not written in SQL) so the ETL views and the scorer
        (src/dss/rules.py) run the very same expressions taken from configs/settings.yaml.
        """
        t = self.raw["time"]
        dss = self.dss
        seg = dss["segment"]
        return {
            "anchor_date": str(t["anchor_date"]),
            "application_offset_sql": days_since_anchor_sql("s.application_date", str(t["anchor_date"])),
            "outcome_offset_sql": days_since_anchor_sql("s.outcome_date", str(t["anchor_date"])),
            "history_days": str(int(t["history_days"])),
            "future_days": str(int(t["future_days"])),
            "segment_min_n": str(int(dss["segment_min_n"])),
            "dss_trigger_grades_sql": ", ".join(sql_str(g) for g in dss["segment_trigger_grades"]),
            "dss_age_band_sql": _age_band_sql(seg["age_band"]["edges"], seg["age_band"]["labels"]),
            "dss_income_group_sql": (
                "CASE WHEN income_type IS NULL THEN NULL WHEN income_type IN ("
                + ", ".join(sql_str(g) for g in seg["income_groups"])
                + ") THEN income_type ELSE 'Other' END"
            ),
            "dss_rule_hits_sql": _rule_hits_sql(dss["rules"]),
        }

    def bucket(self, name: str) -> tuple[list[float], list[str]]:
        b = self.raw["buckets"][name]
        return [float(e) for e in b["edges"]], list(b["labels"])


GRADES = ("A", "B", "C", "D", "E")
DECISIONS = ("approve", "review", "reject")


def validate_dss(dss: dict[str, Any]) -> dict[str, Any]:
    """Reject a `dss` block the warehouse and scorer cannot use; returns it unchanged."""
    t = [float(x) for x in dss["grade_thresholds"]]
    if len(t) != len(GRADES) - 1 or any(not 0 < x < 1 for x in t) or any(a >= b for a, b in zip(t, t[1:])):
        raise ValueError(f"dss.grade_thresholds must be 4 increasing rates in (0, 1), got {t}")
    policy = dss["policy"]
    if set(policy) != set(GRADES):
        raise ValueError(f"dss.policy must define exactly grades {GRADES}, got {sorted(policy)}")
    for grade, p in policy.items():
        if p["decision"] not in DECISIONS:
            raise ValueError(f"dss.policy.{grade}.decision must be one of {DECISIONS}")
        if float(p["max_credit_to_income"]) < 0:
            raise ValueError(f"dss.policy.{grade}.max_credit_to_income must be >= 0")
    if not set(dss["segment_trigger_grades"]) <= set(GRADES):
        raise ValueError("dss.segment_trigger_grades must be grades A-E")
    missing = set(GRADES) - set(dss.get("grade_labels") or {})
    if missing:
        raise ValueError(f"dss.grade_labels has no label for grades {sorted(missing)}")
    missing = {p["decision"] for p in policy.values()} - set(dss.get("decision_labels") or {})
    if missing:
        raise ValueError(f"dss.decision_labels has no label for decisions {sorted(missing)}")
    band = dss["segment"]["age_band"]
    edges = [float(e) for e in band["edges"]]
    if any(a >= b for a, b in zip(edges, edges[1:])):
        raise ValueError(f"dss.segment.age_band.edges must be strictly increasing, got {band['edges']}")
    if len(band["labels"]) != len(edges) - 1:
        raise ValueError(f"dss.segment.age_band needs {len(edges) - 1} labels for {len(edges)} edges, "
                         f"got {len(band['labels'])}")
    codes = [r["code"] for r in dss["rules"]]
    if len(codes) != len(set(codes)):
        raise ValueError("dss.rules: duplicate rule codes")
    if sum(r["group"] == "segment" for r in dss["rules"]) != 1:
        raise ValueError("dss.rules: exactly one rule must have group 'segment'")
    for r in dss["rules"]:
        if r["group"] not in ("segment", "business"):
            raise ValueError(f"dss.rules {r['code']}: group must be segment or business")
        if (r["group"] == "business") != bool(r.get("sql")):
            raise ValueError(f"dss.rules {r['code']}: business rules need sql, the segment rule has none")
        # dim_rule.requires is NOT NULL and the simulator relies on it, so every rule must list its inputs.
        req = r.get("requires")
        if not isinstance(req, list) or not all(isinstance(c, str) for c in req):
            raise ValueError(f"dss.rules {r['code']}: requires must be a list of column names")
        # Rule sql is inlined into one-line UNION ALL queries: a ';' would start a new statement and
        # '--' would comment out the rest of the line (the following rules).
        if r.get("sql") and (";" in r["sql"] or "--" in r["sql"]):
            raise ValueError(f"dss.rules {r['code']}: sql must be one expression without ';' or '--'")
    return dss


ENGINES = ("duckdb", "spark")
SOURCE_FORMATS = ("csv", "jsonl", "parquet")


def validate_engine(engine: str) -> str:
    e = str(engine).strip().lower()
    if e not in ENGINES:
        raise ValueError(f"pipeline.engine must be one of {ENGINES}, got {engine!r}")
    return e


MODES = ("backfill", "incremental")
RULES = ("v1", "v2")
STORAGES = ("warehouse", "lake")
INCOME_CAP_BASES = ("all", "train")
PROFILES: dict[str, dict[str, Any]] = {
    "v2": {"engine": "spark", "mode": "incremental", "rules": "v2", "storage": "lake", "reload_on_publish": True,
           "income_cap_basis": "train"},
}


def validate_rules(rules: str) -> str:
    r = str(rules).strip().lower()
    if r not in RULES:
        raise ValueError(f"pipeline.rules must be one of {RULES}, got {rules!r}")
    return r


def effective_rules(engine: str, rules: str | None = None) -> str:
    """The rules a build with `engine` runs: v2 for engine spark, else `rules` (default: pipeline.rules)."""
    if validate_engine(engine) == "spark":
        return "v2"
    return validate_rules(rules or get_settings().rules)


def validate_storage(storage: str) -> str:
    s = str(storage).strip().lower()
    if s not in STORAGES:
        raise ValueError(f"pipeline.storage must be one of {STORAGES}, got {storage!r}")
    return s


def effective_storage(engine: str, storage: str | None = None, rules: str | None = None) -> str:
    """Where a build with `engine` builds the staging contract.

    Engine spark: always `lake` (pipeline.storage is the choice of engine duckdb, as pipeline.rules is);
    asking it explicitly for `warehouse` (the storage argument, e.g. `hcdw etl --storage`) is an error.
    Engine duckdb: `storage` (default: pipeline.storage); `lake` needs the shared rules (rules v2), since
    the lake holds their silver and quarantine layers. rules: the build's rules (default: effective_rules)."""
    if validate_engine(engine) == "spark":
        if storage is not None and validate_storage(storage) == "warehouse":
            raise ValueError("engine spark always builds in the lake: pipeline.storage warehouse is engine duckdb only")
        return "lake"
    storage = validate_storage(storage or get_settings().storage)
    if storage == "lake" and effective_rules(engine, rules) != "v2":
        raise ValueError("pipeline.storage lake with engine duckdb needs pipeline.rules v2 (HCDW_RULES=v2): the lake "
                         "holds the silver and quarantine layers of the shared rules, which rules v1 does not make")
    return storage


def validate_mode(mode: str) -> str:
    m = str(mode).strip().lower()
    if m not in MODES:
        raise ValueError(f"pipeline.mode must be one of {MODES}, got {mode!r}")
    return m


def validate_sources(sources: dict[str, Any]) -> dict[str, dict[str, Any]]:
    """Reject a source catalog the engines cannot use; returns it unchanged."""
    if not isinstance(sources, dict) or not sources:
        raise ValueError("sources must be a non-empty mapping of source name -> settings")
    for name, src in sources.items():
        for key in ("table", "from", "format", "keys"):
            if key not in src:
                raise ValueError(f"sources.{name}: missing '{key}'")
        if src["format"] not in SOURCE_FORMATS:
            raise ValueError(f"sources.{name}.format must be one of {SOURCE_FORMATS}")
        if not isinstance(src["keys"], list) or not src["keys"]:
            raise ValueError(f"sources.{name}.keys must be a non-empty list of columns")
        if src["table"] == "application" and not isinstance(src.get("is_train"), bool):
            raise ValueError(f"sources.{name}: application sources need is_train: true | false")
    return sources


DAYS_PER_MONTH = 30  # month length used by the simulated dates source


def validate_synthetic_dates(cfg: dict[str, Any]) -> dict[str, Any]:
    """Reject generator settings that would produce dates outside their meaning; returns cfg unchanged."""
    if not isinstance(cfg.get("seed"), int) or isinstance(cfg.get("seed"), bool):
        raise ValueError("synthetic_dates.seed must be an integer")
    for key in ("historical_window_days", "new_window_days"):
        w = cfg.get(key)
        if not (isinstance(w, list) and len(w) == 2 and all(isinstance(x, int) for x in w) and w[0] >= w[1] >= 0):
            raise ValueError(f"synthetic_dates.{key} must be [far, near] days before the snapshot, far >= near >= 0")
    m = cfg.get("default_after_months")
    if not (isinstance(m, list) and len(m) == 2 and all(isinstance(x, int) for x in m) and 1 <= m[0] <= m[1]):
        raise ValueError("synthetic_dates.default_after_months must be [min, max] months with 1 <= min <= max")
    r = cfg.get("repaid_observed_months")
    if not isinstance(r, int) or r < 1:
        raise ValueError("synthetic_dates.repaid_observed_months must be an integer >= 1")
    # Historical outcomes are known facts, so even the latest application's outcome is on or before the snapshot.
    longest = max(m[1], r) * DAYS_PER_MONTH
    if cfg["historical_window_days"][1] < longest:
        raise ValueError(f"synthetic_dates.historical_window_days near end must be >= {longest} days so every "
                         "outcome falls on or before the snapshot date")
    return cfg


def days_since_anchor_sql(column: str, anchor_date: str, dialect: str = "duckdb") -> str:
    """Days from the snapshot date to a DATE column, in the SQL dialect of the engine."""
    if dialect == "spark":
        return f"DATEDIFF({column}, DATE {sql_str(anchor_date)})"
    return f"({column} - DATE {sql_str(anchor_date)})"


def sql_str(value: str) -> str:
    """Quote a config string as a SQL literal."""
    return "'" + str(value).replace("'", "''") + "'"


def _num(x: float) -> str:
    return str(int(x)) if float(x).is_integer() else repr(float(x))


def _age_band_sql(edges: list[float], labels: list[str]) -> str:
    whens = " ".join(
        f"WHEN age_years >= {_num(lo)} AND age_years < {_num(hi)} THEN {sql_str(label)}"
        for lo, hi, label in zip(edges, edges[1:], labels)
    )
    return f"CASE {whens} END"


def _rule_hits_sql(rules: list[dict[str, Any]]) -> str:
    """(application_id, rule_code) of every business-rule violation in relation `src`; NULL -> no hit.

    The rule sql is trusted config (never user input), so it is inlined as written.
    """
    parts = [
        f"SELECT application_id, {sql_str(r['code'])} AS rule_code FROM src WHERE COALESCE(({r['sql']}), FALSE)"
        for r in rules if r["group"] == "business"
    ]
    return " UNION ALL ".join(parts) or "SELECT NULL::BIGINT AS application_id, NULL::VARCHAR AS rule_code WHERE FALSE"


def _path(value: str | os.PathLike) -> Path:
    p = Path(value)
    return p if p.is_absolute() else (ROOT / p)


@lru_cache(maxsize=1)
def get_settings() -> Settings:
    load_dotenv(ROOT / ".env")
    with open(ROOT / "configs" / "settings.yaml", encoding="utf-8") as fh:
        raw = yaml.safe_load(fh)
    paths = raw["paths"]
    return Settings(
        raw=raw,
        dw_target=os.getenv("DW_TARGET", "local").strip().lower(),
        dw_path=_path(os.getenv("DW_PATH", paths["dw_path"])),
        raw_dir=_path(os.getenv("RAW_DIR", paths["raw_dir"])),
        sample_dir=_path(paths["sample_dir"]),
        fixture_dir=_path(paths["fixture_dir"]),
        dq_report=_path(paths["dq_report"]),
        md_database=os.getenv("MD_DATABASE", "home_credit_dw"),
        motherduck_token=os.getenv("MOTHERDUCK_TOKEN") or None,
    )
