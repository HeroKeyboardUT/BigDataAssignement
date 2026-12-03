"""Source Simulator: a stand-in source system for the Home Credit warehouse.

    cd tools/source_simulator && streamlit run app.py      # HCDW_API_URL=http://127.0.0.1:8000 by default

Pick a scenario, adjust the applicant, send. The batch goes through POST /api/ingest like any other
delivery; the result panel follows it through the worker and compares what the warehouse concluded
with what the history should give. Everything generated is SYNTHETIC. The app talks to the
warehouse only through its public API (sim_core.SimClient).
"""
from __future__ import annotations

import os
import random
import tempfile
from datetime import datetime
from pathlib import Path

import httpx
import pandas as pd
import streamlit as st

import sim_core as sc

st.set_page_config(page_title="Source Simulator", page_icon="🧪", layout="wide")
DEFAULT_API = os.getenv("HCDW_API_URL", "http://127.0.0.1:8000")
S = st.session_state
S.setdefault("api_url", DEFAULT_API)
S.setdefault("types", ["clean"])
S.setdefault("n_loans", 3)
S.setdefault("formats", dict(sc.DEFAULT_FORMATS))
S.setdefault("log", [])
S.setdefault("rev", 0)  # bumped whenever the generated data is replaced, to reset the editors

INCOME_TYPES = ["Working", "Commercial associate", "Pensioner", "State servant"]
FORM_COLUMNS = {"AMT_INCOME_TOTAL", "AMT_CREDIT", "AMT_ANNUITY", "DAYS_BIRTH", "DAYS_EMPLOYED", "NAME_INCOME_TYPE",
                "EXT_SOURCE_1", "EXT_SOURCE_2", "EXT_SOURCE_3"}


def client() -> sc.SimClient:
    """One HTTP client per session and API URL (reused by every rerun and polling tick)."""
    if S.get("_http_url") != S.api_url:
        if S.get("_http") is not None:
            S._http.close()
        S._http, S._http_url = httpx.Client(base_url=S.api_url, timeout=60), S.api_url
    return sc.SimClient(S._http)


@st.cache_data(ttl=60, show_spinner=False)
def contract(api_url: str) -> list[dict]:
    return sc.SimClient(httpx.Client(base_url=api_url, timeout=30)).sources()


def blank_to_none(v):
    """An emptied editor cell comes back as None, NaN, pd.NA or ""; the delivery carries null."""
    if v is None or (isinstance(v, str) and v.strip() == ""):
        return None
    try:
        return None if pd.isna(v) else v
    except (TypeError, ValueError):  # not a scalar
        return v


def label(t: str) -> str:
    return sc.HISTORY_TYPES[t][0]


def form_values(app: dict) -> dict:
    """Widget values of the applicant form, from an application row."""
    def num(v, default=0.0):
        return default if v is None or pd.isna(v) else float(v)
    return {"f_SK_ID_CURR": int(app["SK_ID_CURR"]), "f_AMT_INCOME_TOTAL": num(app.get("AMT_INCOME_TOTAL")), "f_AMT_CREDIT": num(app.get("AMT_CREDIT")),
            "f_AMT_ANNUITY": num(app.get("AMT_ANNUITY")),
            "f_AGE": min(69, max(21, int(round(-num(app.get("DAYS_BIRTH"), -40 * 365.25) / 365.25)))),
            "f_YEARS_EMPLOYED": max(0.0, round(-num(app.get("DAYS_EMPLOYED")) / 365.25, 1)),
            "f_NAME_INCOME_TYPE": app.get("NAME_INCOME_TYPE") if app.get("NAME_INCOME_TYPE") in INCOME_TYPES else INCOME_TYPES[0],
            **{f"f_EXT_SOURCE_{i}": num(app.get(f"EXT_SOURCE_{i}")) for i in (1, 2, 3)}}


def new_applicant() -> None:
    cl = client()
    app_id = random.randint(900_000_000, 999_999_999)
    for _ in range(20):  # a random 9-digit id is almost always free; never loop forever on API errors
        if cl.id_is_free(app_id):
            break
        app_id = random.randint(900_000_000, 999_999_999)
    columns = next((s["columns"] for s in contract(S.api_url) if s["source"] == "application"), [])
    S.base_app = sc.random_application(app_id, random.randint(1, 10_000), [c["name"] for c in columns])
    S.update(form_values(S.base_app))
    regenerate()


def regenerate() -> None:
    S.base_history = sc.generate_history(int(S.base_app["SK_ID_CURR"]), S.types, int(S.n_loans), random.randint(1, 10_000))
    S.rev += 1


def load_case(case: sc.Case) -> None:
    S.base_app, S.base_history, S.app_date, S.formats = case.application, case.history, case.application_date, case.formats
    for src, fmt in case.formats.items():  # the selectboxes keep their own state: seed it
        S[f"fmt_{src}"] = fmt
    S.types = case.history_types
    S.update(form_values(case.application))
    S.rev += 1


# ---- sidebar ---------------------------------------------------------------------------------------
with st.sidebar:
    st.markdown("### Warehouse")
    S.api_url = st.text_input("API URL", S.api_url, label_visibility="collapsed")
    try:
        sources = {s["source"]: s for s in contract(S.api_url)}
        st.markdown(f":green[●] Connected · {len(sources)} sources")
        if "formats_from_api" not in S:  # default delivery formats: what the data contract says
            S.formats.update({k: v["format"] for k, v in sources.items() if v.get("format") in sc.EXTENSIONS})
            S.formats_from_api = True
    except Exception as exc:  # noqa: BLE001 - any connection problem is shown as it is
        sources = {}
        st.markdown(f":red[●] Not reachable: {exc}")
    st.link_button("Open the Pipeline page", f"{S.api_url}/pipeline", width="stretch")

    st.markdown("### Sent this session")
    if not S.log:
        st.caption("Nothing sent yet.")
    for e in reversed(S.log[-12:]):
        icon = {"PASS": "✅", "FAIL": "❌", "rejected": "⛔"}.get(e["verdict"], "⏳")
        st.markdown(f"{icon} **{e['time']}** · {e['scenario']}  \n#{e['app_id']}")

    with st.expander("Load a saved case"):
        up = st.file_uploader("Case JSON", type="json", label_visibility="collapsed")
        if up is not None and st.button("Load", width="stretch"):
            load_case(sc.Case.from_json(up.read().decode("utf-8")))
            S.pop("batch", None)
            st.rerun()
    st.caption("Every value here is synthetic. The warehouse treats it like any other delivery.")

st.title("🧪 Source Simulator")
if not sources:
    st.info("Start the warehouse API (`hcdw serve`) and the worker (`hcdw worker`), then reload this page.")
    st.stop()
if "base_app" not in S:
    try:
        S.app_date = client().anchor_date()
    except Exception:  # noqa: BLE001 - no warehouse published yet
        S.app_date = "2018-05-17"
    new_applicant()

# ---- scenario ---------------------------------------------------------------------------------------
picked = st.pills("Scenario", list(sc.HISTORY_TYPES), selection_mode="multi", format_func=label,
                  default=S.types, key=f"pills_{S.rev}") or ["clean"]
try:
    expect = sc.expected(picked)
except ValueError as exc:
    st.error(str(exc))
    st.stop()
if picked != S.types:
    S.types = picked
    regenerate()
st.caption(" · ".join(sc.HISTORY_TYPES[t][1] for t in picked))

left, right = st.columns([11, 9], gap="large")

# ---- applicant + history + send -----------------------------------------------------------------------
with left:
    with st.container(border=True):
        head, idc, button = st.columns([1.2, 1.3, 1.2], vertical_alignment="bottom")
        head.markdown("#### Applicant")
        new_id = idc.number_input("SK_ID_CURR", min_value=1, step=1, key="f_SK_ID_CURR",
                                  help="Type an existing id to see how the warehouse treats a repeated application")
        button.button("🎲 New applicant", on_click=new_applicant, width="stretch")
        if int(new_id) != int(S.base_app["SK_ID_CURR"]):  # the history follows the application's key
            S.base_app = {**S.base_app, "SK_ID_CURR": int(new_id)}
            regenerate()
        r1 = st.columns(3)
        r1[0].number_input("Income", min_value=0.0, step=10_000.0, key="f_AMT_INCOME_TOTAL")
        r1[1].number_input("Credit asked", min_value=0.0, step=10_000.0, key="f_AMT_CREDIT")
        r1[2].number_input("Annuity", min_value=0.0, step=1_000.0, key="f_AMT_ANNUITY")
        r2 = st.columns(3)
        r2[0].slider("Age (years)", 21, 69, key="f_AGE")
        r2[1].number_input("Years employed", min_value=0.0, max_value=50.0, step=0.5, key="f_YEARS_EMPLOYED")
        r2[2].selectbox("Income type", INCOME_TYPES, key="f_NAME_INCOME_TYPE")
        r3 = st.columns([1, 1, 1, 1.5])
        for i in (1, 2, 3):
            r3[i - 1].number_input(f"External score {i}", 0.0, 1.0, step=0.05, key=f"f_EXT_SOURCE_{i}")
        S.app_date = str(r3[3].date_input("Application date", pd.Timestamp(S.app_date)))
        others = [k for k in S.base_app if k != "SK_ID_CURR" and k not in FORM_COLUMNS]
        with st.expander(f"Every other contract column ({len(others)})"):
            extra = st.data_editor(pd.DataFrame({"column": others, "value": [S.base_app[k] for k in others]}).astype({"value": "object"}),
                                   hide_index=True, width="stretch", disabled=["column"], key=f"extra_{S.rev}")

    application = dict(S.base_app)
    application.update({c: blank_to_none(v) for c, v in zip(extra["column"], extra["value"])})
    application.update({"AMT_INCOME_TOTAL": S.f_AMT_INCOME_TOTAL, "AMT_CREDIT": S.f_AMT_CREDIT,
                        "AMT_ANNUITY": S.f_AMT_ANNUITY, "DAYS_BIRTH": -int(round(S.f_AGE * 365.25)),
                        "DAYS_EMPLOYED": -int(round(S.f_YEARS_EMPLOYED * 365.25)),
                        "NAME_INCOME_TYPE": S.f_NAME_INCOME_TYPE,
                        **{f"EXT_SOURCE_{i}": S[f"f_EXT_SOURCE_{i}"] for i in (1, 2, 3)}})

    n_rows = sum(len(df) for df in S.base_history.values())
    with st.expander(f"Credit history · {len(S.base_history)} tables, {n_rows} rows · review and edit"):
        c1, c2 = st.columns([1, 2], vertical_alignment="bottom")
        S.n_loans = c1.number_input("Earlier loans", 1, 10, int(S.n_loans))
        c2.button("↻ Generate again", on_click=regenerate)
        st.caption("Edit freely, even to break the rules: the warehouse decides what to do with it.")
        tabs = st.tabs([f"{t} ({len(S.base_history[t])})" for t in sc.CHILD_SOURCES])
        history = {}
        for tab, t in zip(tabs, sc.CHILD_SOURCES):
            with tab:
                # the editor keeps its edits against S.base_history; passing back its output would apply them twice
                history[t] = st.data_editor(S.base_history[t], num_rows="dynamic", width="stretch", key=f"ed_{t}_{S.rev}")

    with st.expander("Delivery formats"):
        cols = st.columns(4)
        for i, src in enumerate(sc.DEFAULT_FORMATS):
            S.formats[src] = cols[i % 4].selectbox(src, list(sc.EXTENSIONS),
                                                   index=list(sc.EXTENSIONS).index(S.formats[src]), key=f"fmt_{src}")

    case = sc.Case(", ".join(label(t) for t in picked), picked, application, history, S.app_date, dict(S.formats), expect)
    if st.button("Send batch  ➜", type="primary", width="stretch"):
        with tempfile.TemporaryDirectory() as d:
            try:
                S.batch = client().ingest(case.files(Path(d)))
                S.sent = case
                S.log.append({"time": datetime.now().strftime("%H:%M:%S"), "scenario": case.name,
                              "app_id": case.app_id, "batch_id": S.batch["batch_id"], "verdict": None})
            except Exception as exc:  # noqa: BLE001 - the door's refusal, shown as it is
                st.error(f"The door refused the delivery: {exc}")


# ---- result -------------------------------------------------------------------------------------------
def badges(codes: list[str], tone: str) -> str:
    return " ".join(f":{tone}-badge[{c}]" for c in codes) if codes else ":gray-badge[none]"


def show_expected(exp: dict) -> None:
    st.markdown(f"**Expected** · rules {badges(exp['rule_hits'], 'orange')} · history :blue-badge[{exp['credit_history_status']}]")


def record(verdict: str) -> None:
    """Note the verdict in the session log; the sidebar (drawn before this panel) is redrawn once."""
    for e in S.log:
        if e["batch_id"] == S.batch["batch_id"] and e["verdict"] != verdict:
            e["verdict"] = verdict
            st.rerun()


def short_money(v) -> str:
    if not v:
        return "–"
    return f"{v / 1e6:.2f}M" if v >= 1e6 else f"{v / 1e3:.0f}K" if v >= 1e3 else f"{v:.0f}"


pending = "batch" in S and S.get("final") != S.batch["batch_id"]


@st.fragment(run_every=2 if pending else None)
def result_panel() -> None:
    with st.container(border=True):
        try:
            _result()
        except RuntimeError as exc:  # an API error: say it once, the next tick tries again
            st.error(f"The warehouse API answered with an error: {exc}")


def _result() -> None:
    """The result panel's content: expected, waiting, rejected, or the verdict."""
    if "batch" not in S:
        st.markdown("#### Result")
        st.caption("Pick a scenario, adjust the applicant if you like, then **Send batch**.")
        show_expected(expect)
        return
    cl = client()
    m = cl.batch(S.batch["batch_id"])
    sent: sc.Case = S.sent
    if m["status"] in ("received", "processing"):
        st.markdown("#### Result")
        if m.get("reason"):  # a retryable failure (e.g. no Java for engine spark): say why it waits
            st.warning(f"Last attempt failed, the worker will retry: {m['reason']}")
        with st.status("Waiting for the worker…" if m["status"] == "received" else "The worker is building the warehouse…",
                       state="running"):
            st.write(f"Batch `{m['batch_id']}` · {len(m['files'])} files · {sum(f['rows'] for f in m['files'])} rows")
            st.caption("No worker running? Start one: `hcdw worker`")
        show_expected(sent.expected)
        return
    if S.get("final") != m["batch_id"]:
        S.final = m["batch_id"]
        st.rerun()  # stop polling: the whole page renders the final state
    run = cl.run(m["run_id"]) if m.get("run_id") else {}
    if m["status"] == "rejected":
        record("rejected")
        st.error(f"**Rejected by the warehouse** — {m.get('reason')}", icon="⛔")
        st.caption("The live warehouse is unchanged. The run log on the Pipeline page shows where it stopped.")
        st.link_button("Run log", f"{S.api_url}/pipeline?run={m['run_id']}")
        return
    a = cl.assessment(sent.app_id)
    if a is None:
        st.warning("Published, but the API does not see this application yet. It serves the warehouse it "
                   "opened at start-up: restart `hcdw serve`, or run it with `--reload-on-publish`.")
        return
    result = sc.compare(sent.expected, a)
    record("PASS" if result["passed"] else "FAIL")
    if result["passed"]:
        st.success("**PASS** — the warehouse concluded what this history should give", icon="✅")
    else:
        st.error("**FAIL** — the warehouse concluded something else", icon="❌")
    for c in result["checks"]:
        mark = "✓" if c["passed"] else "✗"
        tone = "green" if c["passed"] else "red"
        exp_v, act_v = c["expected"], c["actual"]
        if isinstance(exp_v, list):
            st.markdown(f"{mark} **{c['check']}**  \nexpected {badges(exp_v, 'orange')} · actual {badges(act_v, tone)}")
        else:
            st.markdown(f"{mark} **{c['check']}**  \nexpected :blue-badge[{exp_v}] · actual :{tone}-badge[{act_v}]")
    st.divider()
    k = st.columns([0.7, 1.4, 1, 1.1])  # "Approve" needs the room
    k[0].metric("Grade", a["final_grade"])
    k[1].metric("Decision", {"approve": "Approve", "review": "Review", "reject": "Reject"}.get(a["decision"], a["decision"]),
                help=a["decision_label"])
    k[2].metric("PD", f"{a['pd']:.1%}")
    k[3].metric("Credit up to", short_money(a["recommended_credit"]))
    shap = pd.DataFrame((a.get("shap") or {}).get("up", []) + (a.get("shap") or {}).get("down", []))
    if not shap.empty:
        st.caption("What moved the PD (SHAP, log-odds; positive raises the risk)")
        st.bar_chart(shap.set_index("label")["shap"], horizontal=True, height=220)
    if run:
        st.caption(f"Built in {run['duration_sec']:.1f}s · engine {run['engine']} · {run.get('mode', 'backfill')}")
    b = st.columns(3)
    b[0].link_button("Web app ↗", f"{S.api_url}/applications-details?id={sent.app_id}", width="stretch",
                     help="This application on the Application details page")
    b[1].link_button("Run log ↗", f"{S.api_url}/pipeline?run={m['run_id']}", width="stretch")
    b[2].download_button("Save case", sent.to_json(), file_name=f"case_{sent.app_id}.json",
                         mime="application/json", width="stretch", help="Download as a JSON test case")


with right:
    result_panel()
