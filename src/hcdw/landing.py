"""Landing area: batches delivered by source systems wait here for `hcdw worker`.

Every delivery, whichever way it arrives (POST /api/ingest or `hcdw ingest`), becomes one batch:

    <landing_dir>/<batch_id>/<source>.<ext>    the delivered files, renamed to their source
    <landing_dir>/<batch_id>/manifest.json     what was delivered and where the batch stands

Status: received -> processing -> published | rejected. A rejected batch is never processed again.
The door checks what can be checked per file (known source, supported format, readable, the key
columns present, at least one row); row-level rules belong to the engines.
"""
from __future__ import annotations

import logging
import re
import secrets
import shutil
import time
from pathlib import Path

import duckdb

from hcdw.config import get_settings
from hcdw.etl.extract import reader_sql
from hcdw.ops import read_json, stamp_id, utc_now, write_json
from hcdw.source_files import Located, extension, file_format

log = logging.getLogger(__name__)

STATUSES = ("received", "processing", "published", "rejected")
BATCH_ID_RE = re.compile(r"^b\d{8}T\d{12}Z-[0-9a-f]{6}$")


class IngestError(ValueError):
    """A delivery the door refuses; nothing of it is kept."""


def _landing(landing_dir: Path | None) -> Path:
    return Path(landing_dir or get_settings().landing_dir)


def inspect_file(path: Path, source: str, catalog: dict[str, dict]) -> dict:
    """Format, row count and columns of a delivered file; IngestError if the door must refuse it."""
    if source not in catalog:
        raise IngestError(f"Unknown source {source!r}; known sources: {', '.join(catalog)}")
    try:
        fmt = file_format(path)
    except ValueError as exc:
        raise IngestError(f"{source}: {exc}") from exc
    con = duckdb.connect()
    try:
        cols = [r[0] for r in con.execute(f"DESCRIBE SELECT * FROM {reader_sql(path)}").fetchall()]
        rows = con.execute(f"SELECT COUNT(*) FROM {reader_sql(path)}").fetchone()[0]
    except duckdb.Error as exc:
        raise IngestError(f"{source}: cannot read {Path(path).name} as {fmt}: {str(exc).splitlines()[0]}") from exc
    finally:
        con.close()
    missing = [k for k in catalog[source]["keys"] if k.lower() not in {c.lower() for c in cols}]
    if missing:
        raise IngestError(f"{source}: required column(s) missing: {', '.join(k.upper() for k in missing)}")
    if rows == 0:
        raise IngestError(f"{source}: {Path(path).name} has no rows")
    return {"format": fmt, "rows": int(rows), "columns": len(cols)}


def land(deliveries: list[tuple[str, Path]], landing_dir: Path | None = None, *, move: bool = False,
         origin: str = "cli", original_names: list[str] | None = None) -> dict:
    """Check every (source, file) of one delivery, then store them as a new batch; returns the manifest.

    All or nothing: if one file is refused, no batch is created. move: move the files instead of
    copying them (uploads already sit in a temporary folder)."""
    if not deliveries:
        raise IngestError("A delivery needs at least one file")
    catalog = get_settings().sources
    checked = [inspect_file(Path(p), source, catalog) for source, p in deliveries]

    landing = _landing(landing_dir)
    incoming = landing / f".{secrets.token_hex(8)}.incoming"
    incoming.mkdir(parents=True)
    files, used = [], set()
    try:
        for i, ((source, path), info) in enumerate(zip(deliveries, checked)):
            path = Path(path)
            ext = extension(path)
            name, n = f"{source}{ext}", 2
            while name in used:  # several files of one source in one delivery
                name, n = f"{source}-{n}{ext}", n + 1
            used.add(name)
            (shutil.move if move else shutil.copy2)(str(path), str(incoming / name))
            files.append({"source": source, "table": catalog[source]["table"], "file": name,
                          "delivered_as": (original_names[i] if original_names else path.name),
                          "bytes": (incoming / name).stat().st_size, **info})
        # The id is taken once the files are in place: batches sort by id, so a large delivery that
        # took long to copy must not sort before a small one that arrived while it was copying.
        batch_id = stamp_id("b")
        now = utc_now()
        manifest = {"batch_id": batch_id, "received_at": now, "origin": origin, "status": "received",
                    "files": files, "run_id": None, "reason": None,
                    "history": [{"status": "received", "at": now}]}
        write_json(incoming / "manifest.json", manifest)
        incoming.rename(landing / batch_id)  # the worker only sees complete batches
    except BaseException:
        shutil.rmtree(incoming, ignore_errors=True)
        raise
    log.info("batch %s received: %s", batch_id, ", ".join(f"{f['source']} ({f['rows']} rows)" for f in files))
    return read_manifest(batch_id, landing)


def remove_stale(landing_dir: Path | None = None, older_than_s: float = 3600) -> None:
    """Remove what interrupted deliveries left behind (upload folders, incomplete batches)."""
    landing = _landing(landing_dir)
    if not landing.is_dir():
        return
    cutoff = time.time() - older_than_s
    leftovers = [*landing.glob(".*.incoming"), *(landing / ".uploads").glob("*")]
    for d in leftovers:
        if d.is_dir() and d.stat().st_mtime < cutoff:
            log.warning("removing an interrupted delivery: %s", d.name)
            shutil.rmtree(d, ignore_errors=True)


def read_manifest(batch_id: str, landing_dir: Path | None = None) -> dict | None:
    if not BATCH_ID_RE.match(batch_id):
        return None
    return read_json(_landing(landing_dir) / batch_id / "manifest.json")


def list_batches(landing_dir: Path | None = None) -> list[dict]:
    """Every batch, oldest first (batch ids sort by delivery time)."""
    landing = _landing(landing_dir)
    if not landing.is_dir():
        return []
    out = []
    for d in sorted(landing.iterdir()):
        if d.is_dir() and BATCH_ID_RE.match(d.name) and (m := read_json(d / "manifest.json")) is not None:
            out.append(m)
    return out


def set_status(batch_id: str, status: str, landing_dir: Path | None = None, **fields) -> dict:
    """Move a batch to `status` (recorded in its history) and update other manifest fields."""
    if status not in STATUSES:
        raise ValueError(f"status must be one of {STATUSES}")
    landing = _landing(landing_dir)
    manifest = read_manifest(batch_id, landing)
    if manifest is None:
        raise KeyError(batch_id)
    now = utc_now()
    manifest.update(fields, status=status)
    manifest["history"].append({"status": status, "at": now.isoformat(), **({"reason": fields["reason"]}
                                                                               if fields.get("reason") else {})})
    write_json(landing / batch_id / "manifest.json", manifest)
    return manifest


def batch_files(manifests: list[dict], landing_dir: Path | None = None) -> list[Located]:
    """The files of these batches, as the engines read them (each tagged with its batch)."""
    landing = _landing(landing_dir)
    catalog = get_settings().sources
    return [Located(f["source"], catalog[f["source"]]["table"], landing / m["batch_id"] / f["file"], f["source"],
                    catalog[f["source"]].get("is_train"), m["batch_id"])
            for m in manifests for f in m["files"] if f["source"] in catalog]
