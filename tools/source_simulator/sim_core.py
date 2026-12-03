"""Source Simulator core: what the Streamlit app (app.py) and the tests share.

The simulator plays a source system. It knows the warehouse only through its public API:
GET /api/ingest/sources (the data contract), POST /api/ingest (delivery), GET /api/ingest/{id},
GET /api/pipeline/runs/{id} and GET /api/assessment/{id}. Nothing here imports the warehouse code,
and the warehouse has no idea a delivery comes from here.

Every value is SYNTHETIC (seeded random numbers), never a real customer.
"""
from __future__ import annotations

import json
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd

# ---- history types and what the warehouse should conclude ------------------------------------------
# key: (label, what is generated, business rules expected to fire)
HISTORY_TYPES: dict[str, tuple[str, str, set[str]]] = {
    "clean": ("Clean", "Pays on time, never overdue, every earlier application approved", set()),
    "no_bureau": ("No bureau", "No credit bureau record at all", set()),
    "many_refused": ("Often refused", "Fewer than half of the earlier applications approved", {"BR-RF-01"}),
    "often_late": ("Often late", "30% of the instalments paid late (under 30 days)", {"BR-RF-02"}),
    "very_often_late": ("Very often late", "70% of the instalments paid late (under 30 days)", {"BR-RF-02", "BR-RF-05"}),
    "severe_overdue": ("Severe overdue once", "One POS month more than 90 days past due", {"BR-RF-03"}),
    "bureau_overdue": ("Overdue at the bureau", "An active bureau credit overdue right now", {"BR-RF-04"}),
}
BUSINESS_RULE_PREFIX = "BR-RF-"
CHILD_SOURCES = ("bureau", "bureau_balance", "previous_application", "installments_payments",
                 "pos_cash_balance", "credit_card_balance")
DEFAULT_FORMATS = {"application": "jsonl", "application_dates": "csv", "bureau": "csv", "bureau_balance": "csv",
                   "previous_application": "parquet", "installments_payments": "parquet",
                   "pos_cash_balance": "parquet", "credit_card_balance": "parquet"}
EXTENSIONS = {"csv": ".csv", "jsonl": ".jsonl", "parquet": ".parquet"}


def check_types(types: list[str]) -> None:
    unknown = set(types) - set(HISTORY_TYPES)
    if unknown:
        raise ValueError(f"Unknown history type(s): {', '.join(sorted(unknown))}")
    if "no_bureau" in types and "bureau_overdue" in types:
        raise ValueError("'No bureau' and 'Overdue at the bureau' cannot be combined")


def expected(types: list[str]) -> dict:
    """What the warehouse should conclude for an application with this history."""
    check_types(types)
    rules = sorted(set().union(*(HISTORY_TYPES[t][2] for t in types)) if types else set())
    status = ("No bureau" if "no_bureau" in types else "Current overdue" if "bureau_overdue" in types
              else "Clean history")
    return {"rule_hits": rules, "credit_history_status": status}


# ---- generators ------------------------------------------------------------------------------------
def random_application(app_id: int, seed: int, columns: list[str] | None = None) -> dict[str, Any]:
    """A plausible new application (no TARGET). columns: the source's contract columns; any not
    generated here are left empty."""
    rng = np.random.default_rng(seed)
    income = float(round(rng.lognormal(np.log(160_000), 0.4), -2))
    credit = float(round(income * rng.uniform(1.5, 5), -2))
    row: dict[str, Any] = {
        "SK_ID_CURR": int(app_id),
        "NAME_CONTRACT_TYPE": str(rng.choice(["Cash loans", "Revolving loans"], p=[0.9, 0.1])),
        "CODE_GENDER": str(rng.choice(["F", "M"])),
        "FLAG_OWN_CAR": str(rng.choice(["Y", "N"])),
        "FLAG_OWN_REALTY": str(rng.choice(["Y", "N"])),
        "CNT_CHILDREN": int(rng.integers(0, 3)),
        "AMT_INCOME_TOTAL": income,
        "AMT_CREDIT": credit,
        "AMT_ANNUITY": float(round(credit / rng.integers(12, 60), 1)),
        "AMT_GOODS_PRICE": float(round(credit * rng.uniform(0.85, 1.0), -2)),
        "NAME_INCOME_TYPE": str(rng.choice(["Working", "Commercial associate", "Pensioner", "State servant"])),
        "NAME_EDUCATION_TYPE": str(rng.choice(["Secondary / secondary special", "Higher education"])),
        "NAME_FAMILY_STATUS": str(rng.choice(["Married", "Single / not married", "Civil marriage"])),
        "NAME_HOUSING_TYPE": "House / apartment",
        "REGION_POPULATION_RELATIVE": float(round(rng.uniform(0.005, 0.07), 6)),
        "DAYS_BIRTH": -int(rng.integers(25 * 365, 60 * 365)),
        "DAYS_EMPLOYED": -int(rng.integers(200, 8000)),
        "DAYS_REGISTRATION": -float(rng.integers(500, 12000)),
        "DAYS_ID_PUBLISH": -int(rng.integers(300, 5000)),
        "FLAG_MOBIL": 1,
        "OCCUPATION_TYPE": str(rng.choice(["Laborers", "Sales staff", "Core staff", "Managers"])),
        "CNT_FAM_MEMBERS": float(rng.integers(1, 5)),
        "REGION_RATING_CLIENT": int(rng.integers(1, 4)),
        "REGION_RATING_CLIENT_W_CITY": int(rng.integers(1, 4)),
        "WEEKDAY_APPR_PROCESS_START": str(rng.choice(["MONDAY", "TUESDAY", "WEDNESDAY", "THURSDAY", "FRIDAY"])),
        "HOUR_APPR_PROCESS_START": int(rng.integers(8, 19)),
        "ORGANIZATION_TYPE": str(rng.choice(["Business Entity Type 3", "Self-employed", "School", "Government"])),
        "EXT_SOURCE_1": float(round(rng.uniform(0.2, 0.9), 4)),
        "EXT_SOURCE_2": float(round(rng.uniform(0.2, 0.9), 4)),
        "EXT_SOURCE_3": float(round(rng.uniform(0.2, 0.9), 4)),
        "DAYS_LAST_PHONE_CHANGE": -float(rng.integers(0, 2000)),
        "AMT_REQ_CREDIT_BUREAU_YEAR": float(rng.integers(0, 4)),
    }
    for c in columns or []:
        if c not in row and c not in ("TARGET", "SK_ID_CURR"):
            row[c] = None
    return row


def generate_history(app_id: int, types: list[str], n_loans: int = 3, seed: int = 0) -> dict[str, pd.DataFrame]:
    """The six history tables of one applicant, keys consistent, values meeting the chosen types."""
    check_types(types)
    rng = np.random.default_rng(seed)
    t = set(types)
    n_loans = max(1, int(n_loans))
    # earlier Home Credit applications: refused ones only when "often refused" (approval rate <= 1/3)
    approved = 1 if "many_refused" in t else n_loans
    refused = max(2, n_loans - 1) if "many_refused" in t else 0
    prev_ids = [app_id * 100 + i for i in range(1, approved + refused + 1)]
    prev = pd.DataFrame({
        "SK_ID_PREV": prev_ids, "SK_ID_CURR": app_id, "NAME_CONTRACT_TYPE": "Cash loans",
        "AMT_ANNUITY": [float(round(rng.uniform(3000, 15000), 1)) for _ in prev_ids],
        "AMT_APPLICATION": [float(round(rng.uniform(50_000, 400_000), -2)) for _ in prev_ids],
        "NAME_CONTRACT_STATUS": ["Approved"] * approved + ["Refused"] * refused,
        "DAYS_DECISION": [-int(rng.integers(60, 2500)) for _ in prev_ids],
        "NAME_CLIENT_TYPE": "Repeater", "CNT_PAYMENT": 12.0,
    })
    prev["AMT_CREDIT"] = prev["AMT_APPLICATION"]
    prev["AMT_GOODS_PRICE"] = prev["AMT_APPLICATION"]
    approved_ids = prev_ids[:approved]

    # instalments of the approved loans: 10 each; late ones are 5-25 days late (never past 90)
    late_share = 0.7 if "very_often_late" in t else 0.3 if "often_late" in t else 0.0
    inst = []
    for pid in approved_ids:
        n_late = int(round(10 * late_share))
        late = set(rng.choice(10, size=n_late, replace=False).tolist()) if n_late else set()
        amount = float(round(rng.uniform(3000, 15000), 1))
        for k in range(10):
            due = -30 * (k + 1)
            paid = due + int(rng.integers(5, 26)) if k in late else due - int(rng.integers(0, 5))
            inst.append({"SK_ID_PREV": pid, "SK_ID_CURR": app_id, "NUM_INSTALMENT_VERSION": 1.0,
                         "NUM_INSTALMENT_NUMBER": k + 1, "DAYS_INSTALMENT": float(due),
                         "DAYS_ENTRY_PAYMENT": float(paid), "AMT_INSTALMENT": amount, "AMT_PAYMENT": amount})
    pos = [{"SK_ID_PREV": pid, "SK_ID_CURR": app_id, "MONTHS_BALANCE": -m, "CNT_INSTALMENT": 12.0,
            "CNT_INSTALMENT_FUTURE": float(max(0, 12 - m)), "NAME_CONTRACT_STATUS": "Active", "SK_DPD": 0, "SK_DPD_DEF": 0}
           for pid in approved_ids for m in range(1, 7)]
    if "severe_overdue" in t:
        pos[0] = {**pos[0], "SK_DPD": 120, "SK_DPD_DEF": 120}
    limit = 135_000.0
    cc = [{"SK_ID_PREV": approved_ids[0], "SK_ID_CURR": app_id, "MONTHS_BALANCE": -m,
           "AMT_BALANCE": float(round(limit * rng.uniform(0.1, 0.5), 2)), "AMT_CREDIT_LIMIT_ACTUAL": limit,
           "AMT_DRAWINGS_CURRENT": 0.0, "AMT_PAYMENT_TOTAL_CURRENT": 5000.0, "AMT_INST_MIN_REGULARITY": 4000.0,
           "SK_DPD": 0, "SK_DPD_DEF": 0} for m in range(1, 7)]

    bureau, balance = [], []
    if "no_bureau" not in t:
        for i in range(n_loans):
            bid = app_id * 100 + 50 + i
            active = i == 0
            overdue = active and "bureau_overdue" in t
            bureau.append({
                "SK_ID_CURR": app_id, "SK_ID_BUREAU": bid, "CREDIT_ACTIVE": "Active" if active else "Closed",
                "CREDIT_CURRENCY": "currency 1", "DAYS_CREDIT": -int(rng.integers(100, 2500)),
                "CREDIT_DAY_OVERDUE": 40 if overdue else 0,
                "DAYS_CREDIT_ENDDATE": float(rng.integers(100, 1500)) if active else -float(rng.integers(50, 1000)),
                "AMT_CREDIT_SUM": float(round(rng.uniform(50_000, 500_000), -2)),
                "AMT_CREDIT_SUM_DEBT": float(round(rng.uniform(10_000, 100_000), -2)) if active else 0.0,
                "AMT_CREDIT_SUM_OVERDUE": 5000.0 if overdue else 0.0,
                "CREDIT_TYPE": "Consumer credit", "DAYS_CREDIT_UPDATE": -int(rng.integers(1, 60)),
            })
            for m in range(12):
                status = "1" if overdue and m == 0 else ("0" if active or m > 2 else "C")
                balance.append({"SK_ID_BUREAU": bid, "MONTHS_BALANCE": -m, "STATUS": status})

    cols = {"bureau": ["SK_ID_CURR", "SK_ID_BUREAU", "CREDIT_ACTIVE", "CREDIT_DAY_OVERDUE", "AMT_CREDIT_SUM_OVERDUE"],
            "bureau_balance": ["SK_ID_BUREAU", "MONTHS_BALANCE", "STATUS"]}
    return {
        "bureau": pd.DataFrame(bureau, columns=None if bureau else cols["bureau"]),
        "bureau_balance": pd.DataFrame(balance, columns=None if balance else cols["bureau_balance"]),
        "previous_application": prev,
        "installments_payments": pd.DataFrame(inst),
        "pos_cash_balance": pd.DataFrame(pos),
        "credit_card_balance": pd.DataFrame(cc),
    }


def dates_row(app_id: int, application_date: str) -> pd.DataFrame:
    return pd.DataFrame({"SK_ID_CURR": [int(app_id)], "APPLICATION_DATE": [str(application_date)],
                         "OUTCOME_DATE": [None]})


# ---- delivery files --------------------------------------------------------------------------------
def write_files(application: dict, history: dict[str, pd.DataFrame], dates: pd.DataFrame, out: Path,
                formats: dict[str, str] | None = None) -> list[tuple[str, Path]]:
    """One file per non-empty table, in the format chosen for its source; returns (source, path)."""
    formats = {**DEFAULT_FORMATS, **(formats or {})}
    out = Path(out)
    out.mkdir(parents=True, exist_ok=True)
    tables = {"application": pd.DataFrame([application]), "application_dates": dates, **history}
    files = []
    for source, df in tables.items():
        if df is None or df.empty:
            continue  # a source system delivers nothing rather than an empty file
        fmt = formats[source]
        path = out / f"{source}{EXTENSIONS[fmt]}"
        if fmt == "csv":
            df.to_csv(path, index=False)
        elif fmt == "jsonl":
            df.to_json(path, orient="records", lines=True)
        else:
            df.to_parquet(path, index=False)
        files.append((source, path))
    return files


# ---- expected vs actual ----------------------------------------------------------------------------
def compare(expect: dict, assessment: dict) -> dict:
    """PASS/FAIL of each expectation against GET /api/assessment/{id}."""
    hits = sorted(h["code"] for h in assessment.get("rule_hits", []) if h["code"].startswith(BUSINESS_RULE_PREFIX))
    not_evaluated = sorted(r["code"] for r in assessment.get("rules_not_evaluated", []))
    status = (assessment.get("profile") or {}).get("credit_history_status")
    checks = [
        {"check": "Business rules violated", "expected": expect["rule_hits"], "actual": hits,
         "passed": hits == sorted(expect["rule_hits"])},
        {"check": "Credit history status", "expected": expect["credit_history_status"], "actual": status,
         "passed": status == expect["credit_history_status"]},
        {"check": "Expected rules evaluated", "expected": [], "actual": [c for c in not_evaluated if c in expect["rule_hits"]],
         "passed": not any(c in expect["rule_hits"] for c in not_evaluated)},
    ]
    return {"passed": all(c["passed"] for c in checks), "checks": checks}


# ---- test cases ------------------------------------------------------------------------------------
@dataclass
class Case:
    name: str
    history_types: list[str]
    application: dict
    history: dict[str, pd.DataFrame]
    application_date: str
    formats: dict[str, str] = field(default_factory=lambda: dict(DEFAULT_FORMATS))
    expected: dict = field(default_factory=dict)

    @property
    def app_id(self) -> int:
        return int(self.application["SK_ID_CURR"])

    def to_json(self) -> str:
        return json.dumps({
            "name": self.name, "history_types": self.history_types, "application": self.application,
            "application_date": self.application_date, "formats": self.formats, "expected": self.expected,
            "history": {k: json.loads(v.to_json(orient="records")) for k, v in self.history.items()},
        }, indent=2, default=str)

    @classmethod
    def from_json(cls, text: str) -> "Case":
        d = json.loads(text)
        return cls(d["name"], d["history_types"], d["application"],
                   {k: pd.DataFrame(v) for k, v in d["history"].items()}, d["application_date"],
                   {**DEFAULT_FORMATS, **d.get("formats", {})}, d.get("expected") or expected(d["history_types"]))

    def files(self, out: Path) -> list[tuple[str, Path]]:
        return write_files(self.application, self.history, dates_row(self.app_id, self.application_date), out,
                           self.formats)


def make_case(name: str, types: list[str], app_id: int, seed: int, application_date: str, n_loans: int = 3,
              columns: list[str] | None = None) -> Case:
    return Case(name, list(types), random_application(app_id, seed, columns), generate_history(app_id, types, n_loans, seed),
                application_date, expected=expected(types))


# ---- public API client -----------------------------------------------------------------------------
def _detail(r) -> str:
    """The API's error message, whatever the body is."""
    try:
        return str(r.json().get("detail", r.text))
    except ValueError:
        return r.text[:300] or r.reason_phrase
class SimClient:
    """The warehouse's public API. `http`: an httpx.Client with base_url set (or a test client)."""

    def __init__(self, http) -> None:
        self.http = http

    def _get(self, path: str):
        r = self.http.get(path)
        if r.status_code >= 400:
            raise RuntimeError(f"GET {path} {r.status_code}: {_detail(r)}")
        return r.json()

    def sources(self) -> list[dict]:
        return self._get("/api/ingest/sources")

    def anchor_date(self) -> str:
        return self._get("/api/meta")["warehouse"]["anchor_date"]

    def ingest(self, files: list[tuple[str, Path]]) -> dict:
        handles = [(source, (Path(p).name, open(p, "rb"))) for source, p in files]
        try:
            r = self.http.post("/api/ingest", files=handles)
        finally:
            for _, (_, fh) in handles:
                fh.close()
        if r.status_code != 202:
            raise RuntimeError(f"POST /api/ingest {r.status_code}: {_detail(r)}")
        return r.json()

    def batch(self, batch_id: str) -> dict:
        return self._get(f"/api/ingest/{batch_id}")

    def run(self, run_id: str) -> dict:
        return self._get(f"/api/pipeline/runs/{run_id}")

    def assessment(self, app_id: int) -> dict | None:
        r = self.http.get(f"/api/assessment/{int(app_id)}")
        if r.status_code == 404:
            return None
        if r.status_code >= 400:
            raise RuntimeError(f"GET /api/assessment/{int(app_id)} {r.status_code}: {_detail(r)}")
        return r.json()

    def id_is_free(self, app_id: int) -> bool:
        """False only when the warehouse holds an assessment for the id. Any other answer (404, or 503
        before a model is trained or the warehouse scored) does not prove the id taken."""
        return self.http.get(f"/api/assessment/{int(app_id)}").status_code != 200

    def wait(self, batch_id: str, timeout_s: float = 600, poll_s: float = 2) -> dict:
        """The batch's manifest once it is published or rejected (TimeoutError otherwise)."""
        deadline = time.monotonic() + timeout_s
        while True:
            m = self.batch(batch_id)
            if m["status"] in ("published", "rejected"):
                return m
            if time.monotonic() > deadline:
                raise TimeoutError(f"batch {batch_id} still {m['status']} after {timeout_s:.0f}s")
            time.sleep(poll_s)
