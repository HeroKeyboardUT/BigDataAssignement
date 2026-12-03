"""Operations state outside the warehouse: the pipeline lock, run logs and the worker heartbeat.

    <ops_dir>/pipeline.lock        held by whoever builds the warehouse (`hcdw etl`, `hcdw worker`)
    <ops_dir>/runs/<run_id>.json   one log per worker run (stages, counts, samples, quality checks)
    <ops_dir>/worker.json          heartbeat of the running `hcdw worker`
    <ops_dir>/state.json           what the published warehouse holds (engine, storage, batches, file stamp):
                                   an incremental run builds on it only while it is still true (storage lake:
                                   and while the lake's committed batches, hcdw.lake.committed, are the
                                   published ones)
"""
from __future__ import annotations

import fcntl
import hashlib
import json
import logging
import math
import os
import re
import secrets
from contextlib import contextmanager
from datetime import date, datetime, timezone
from decimal import Decimal
from pathlib import Path
from typing import Any, Iterator

from hcdw.config import get_settings

log = logging.getLogger(__name__)

PROCESSING_MAX_S = 6 * 3600
RUN_ID_RE = re.compile(r"^r\d{8}T\d{12}Z-[0-9a-f]{6}$")


class PipelineBusyError(RuntimeError):
    """Another process is building the warehouse."""


def _ops(ops_dir: Path | None) -> Path:
    return Path(ops_dir or get_settings().ops_dir)


def utc_now() -> datetime:
    return datetime.now(timezone.utc).replace(microsecond=0)


def stamp_id(prefix: str) -> str:
    """Id that sorts in time order: <prefix>YYYYMMDDTHHMMSSffffffZ-<6 hex> (microseconds, UTC).

    Batches are processed, and duplicates resolved, in id order, so two deliveries in the same
    second must still sort by arrival."""
    return f"{prefix}{datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S%fZ')}-{secrets.token_hex(3)}"


def jsonable(value: Any) -> Any:
    """Plain JSON values: NaN/inf -> null, dates -> ISO text, numpy/Decimal -> Python numbers."""
    if isinstance(value, dict):
        return {str(k): jsonable(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [jsonable(v) for v in value]
    if isinstance(value, (datetime, date)):
        return value.isoformat()
    if isinstance(value, Decimal):
        value = float(value)
    if hasattr(value, "item") and not isinstance(value, (str, bytes)):  # numpy scalar
        value = value.item()
    if isinstance(value, float) and not math.isfinite(value):
        return None
    if value is None or isinstance(value, (str, int, float, bool)):
        return value
    return str(value)


def write_json(path: Path, data: Any) -> None:
    """Write atomically: readers never see a half-written file."""
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(f".{path.name}.{os.getpid()}.tmp")
    with open(tmp, "w", encoding="utf-8") as fh:
        fh.write(json.dumps(jsonable(data), indent=2))
        fh.flush()
        os.fsync(fh.fileno())  # never a renamed-but-empty file after a power loss
    os.replace(tmp, path)


def read_json(path: Path) -> Any | None:
    """The file's JSON; None when it is missing or unreadable (logged), so one bad file breaks nothing."""
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except FileNotFoundError:
        return None
    except (json.JSONDecodeError, UnicodeDecodeError, OSError) as exc:
        log.warning("ignoring unreadable %s: %s", path, exc)
        return None


# ---- pipeline lock ------------------------------------------------------------------------------
@contextmanager
def pipeline_lock(ops_dir: Path | None = None, wait: bool = True) -> Iterator[None]:
    """Only one process builds the warehouse at a time (an OS file lock, released if the process dies)."""
    path = _ops(ops_dir) / "pipeline.lock"
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path, "a+") as fh:
        try:
            fcntl.flock(fh, fcntl.LOCK_EX | (0 if wait else fcntl.LOCK_NB))
        except BlockingIOError as exc:
            raise PipelineBusyError("Another pipeline run (hcdw etl or hcdw worker) is building the warehouse") from exc
        try:
            yield
        finally:
            fcntl.flock(fh, fcntl.LOCK_UN)


# ---- run logs -----------------------------------------------------------------------------------
def write_run(run: dict, ops_dir: Path | None = None) -> Path:
    path = _ops(ops_dir) / "runs" / f"{run['run_id']}.json"
    write_json(path, run)
    return path


def read_run(run_id: str, ops_dir: Path | None = None) -> dict | None:
    if not RUN_ID_RE.match(run_id):
        return None
    return read_json(_ops(ops_dir) / "runs" / f"{run_id}.json")


SUMMARY_KEYS = ("run_id", "batch_id", "engine", "mode", "rules", "storage", "status", "reason", "started_at", "finished_at",
                "duration_sec", "delivered")


def list_runs(ops_dir: Path | None = None, limit: int = 50) -> list[dict]:
    """Newest first, summary fields only."""
    runs_dir = _ops(ops_dir) / "runs"
    if not runs_dir.is_dir():
        return []
    out = []
    for path in sorted(runs_dir.glob("r*.json"), reverse=True)[:limit]:
        run = read_json(path)
        if run is not None:
            out.append({k: run.get(k) for k in SUMMARY_KEYS})
    return out


# ---- worker heartbeat ---------------------------------------------------------------------------
def heartbeat(ops_dir: Path | None = None, **state: Any) -> None:
    write_json(_ops(ops_dir) / "worker.json", {"pid": os.getpid(), "last_seen": utc_now(), **state})


def _pid_alive(pid: int) -> bool:
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:  # exists, owned by someone else
        return True
    return True


def worker_status(ops_dir: Path | None = None) -> dict:
    """The last heartbeat plus `alive`: the process exists and is busy or was seen recently."""
    hb = read_json(_ops(ops_dir) / "worker.json")
    if not hb:
        return {"alive": False}
    age = (utc_now() - datetime.fromisoformat(hb["last_seen"])).total_seconds()
    recent = age <= 3 * float(hb.get("poll_seconds") or 5) + 5
    # a run takes minutes; a "processing" beat hours old is a killed worker whose pid was reused
    busy = hb.get("state") == "processing" and age <= PROCESSING_MAX_S
    hb["alive"] = _pid_alive(int(hb["pid"])) and (busy or recent)
    hb["seconds_since_seen"] = round(age)
    return hb


# ---- incremental state --------------------------------------------------------------------------
def file_stamp(path: Path) -> list[int] | None:
    try:
        st = Path(path).stat()
    except FileNotFoundError:
        return None
    return [st.st_ino, st.st_mtime_ns]


def scoring_fingerprint(model_dir: Path | None = None, engine: str | None = None) -> str:
    """What every stored row depends on besides the data: the model file, the DSS / cleaning settings, the
    source catalog, the data rules the engine runs (pipeline.rules, hcdw.rules) and the SQL files.
    When it changes, carrying the published grades over (incremental) would mix two versions."""
    from dss.train import MODEL_DIR

    s = get_settings()
    model = Path(model_dir or MODEL_DIR) / "model.pkl"
    basis = {"model": file_stamp(model) and [file_stamp(model)[1], model.stat().st_size],
             "dss": s.raw.get("dss"), "cleaning": s.raw.get("cleaning"), "income_cap_basis": s.income_cap_basis,
             **_contract_basis(engine)}
    return hashlib.sha256(json.dumps(jsonable(basis), sort_keys=True).encode()).hexdigest()[:16]


def _contract_basis(engine: str | None = None, rules_version: str | None = None) -> dict:
    """What the staging contract and the warehouse schema are made by, besides the data: the SQL files, the
    source catalog and the data rules the engine runs (pipeline.rules and the code of hcdw.rules)."""
    from hcdw import rules
    from hcdw.config import SQL_DIR, effective_rules

    s = get_settings()
    # the SQL that builds staging, the aggregates, dw and the marts the scorer reads
    sql = hashlib.sha256()
    for path in sorted(SQL_DIR.glob("*/*.sql")):
        sql.update(path.relative_to(SQL_DIR).as_posix().encode() + b"\0" + path.read_bytes())
    return {"sources": s.raw.get("sources"), "sql": sql.hexdigest(),
            "rules": effective_rules(engine or s.engine, rules_version),
            # the v2 rules are generated by this module: a new version must not be mixed with the old
            "rules_code": hashlib.sha256(Path(rules.__file__).read_bytes()).hexdigest()}


def contract_hash(engine: str | None = None, rules_version: str | None = None) -> str:
    """Hash of _contract_basis (meta.build_info.contract_hash): two builds with the same hash ran the same
    SQL, catalog and data rules, whichever engine ran them (engine duckdb with rules v2 = engine spark)."""
    basis = _contract_basis(engine, rules_version)
    return hashlib.sha256(json.dumps(jsonable(basis), sort_keys=True).encode()).hexdigest()[:16]


def _storage(engine: str, storage: str | None) -> str:
    from hcdw.config import effective_storage

    return storage or effective_storage(engine)


def write_state(ops_dir: Path | None, *, engine: str, batches: list[str], dw_path: Path, lake_dir: Path,
                model_dir: Path | None = None, storage: str | None = None) -> None:
    """Record what the warehouse just published holds (the worker calls this after every publish, before it
    commits the batch in the lake). storage (default: the configured one, hcdw.config.effective_storage):
    with `lake`, the lake holds the published batches as its committed batches, and an incremental run of
    either engine adds the next batch to it."""
    storage = _storage(engine, storage)
    write_json(_ops(ops_dir) / "state.json", {
        "engine": engine, "storage": storage, "batches": batches, "warehouse": str(dw_path),
        "warehouse_stamp": file_stamp(dw_path), "lake": str(lake_dir),
        "scoring": scoring_fingerprint(model_dir, engine), "published_at": utc_now()})


def incremental_blocker(ops_dir: Path | None, *, engine: str, published: list[str], dw_path: Path,
                        lake_dir: Path, model_dir: Path | None = None, storage: str | None = None) -> str | None:
    """Why an incremental run cannot build on the published warehouse now; None when it can.
    storage: of the run (default: the configured one, hcdw.config.effective_storage). With storage lake the
    state lives in the lake, the same whichever engine wrote it: switching engine keeps running incremental
    as long as the lake's committed batches are the published ones."""
    from hcdw import lake

    storage = _storage(engine, storage)
    state = read_json(_ops(ops_dir) / "state.json")
    if not published:
        return "no batch has been published yet"
    if not state:
        return "no published warehouse recorded by the worker yet"
    if storage != "lake" and state["engine"] != engine:
        return f"the published warehouse was built by engine {state['engine']}"
    # a state written before pipeline.storage existed: engine spark built in the lake, engine duckdb in the file
    built_in = state.get("storage") or ("lake" if state["engine"] == "spark" else "warehouse")
    if built_in != storage:
        return f"the published warehouse was built with storage {built_in}"
    if state["batches"] != published or state["warehouse"] != str(dw_path):
        return "the published warehouse does not hold exactly the published batches"
    if file_stamp(dw_path) != state["warehouse_stamp"]:
        return "the warehouse file was replaced outside the worker (hcdw etl?)"
    if storage == "lake" and state.get("lake") != str(lake_dir):
        return f"the published warehouse was built from another lake ({state.get('lake')})"
    if storage == "lake" and set(lake.committed(lake_dir)) != set(published):
        return ("the lake's committed batches are not the published batches (a build outside the worker, "
                "or a run that stopped between publishing and committing)")
    if state.get("scoring") != scoring_fingerprint(model_dir, engine):
        return ("the model, the settings (dss, cleaning, sources, rules), the rules code or the SQL changed "
                "since the last publish")
    return None
