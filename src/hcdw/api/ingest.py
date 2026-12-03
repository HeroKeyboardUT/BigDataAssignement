"""Ingest door and pipeline monitoring: the API side of the landing area and the worker.

    GET  /api/ingest/sources          data contract for source systems (columns, types, keys, formats)
    POST /api/ingest                  multipart upload, one part per file, field name = source name
    GET  /api/ingest                  batches, newest first
    GET  /api/ingest/{batch_id}       one batch (manifest and status)
    GET  /api/pipeline/status         engine, worker heartbeat, batches per status
    GET  /api/pipeline/runs[/{id}]    run logs of the worker

The API only stores the delivered files; `hcdw worker` (a separate process) builds the warehouse.
Every delivery takes this one way in, whoever sends it.
"""
from __future__ import annotations

import secrets
import shutil
from collections import Counter
from pathlib import Path
from urllib.parse import urlsplit

from fastapi import APIRouter, HTTPException, Query, Request
from starlette.concurrency import run_in_threadpool
from starlette.datastructures import UploadFile

from hcdw import landing, ops
from hcdw.config import get_settings
from hcdw.contract import columns
from hcdw.source_files import EXTENSIONS, extension

CHUNK = 1 << 20


def _same_origin(request: Request) -> None:
    """Refuse a browser POST from another site (a page open in the browser must not inject batches);
    source systems (curl, httpx, the Source Simulator) send no Origin header."""
    origin = request.headers.get("origin")
    if origin and urlsplit(origin).netloc != request.headers.get("host"):
        raise HTTPException(403, "Cross-origin delivery refused")


def make_router(landing_dir: Path | None = None, ops_dir: Path | None = None) -> APIRouter:
    router = APIRouter()

    def _landing() -> Path:
        return Path(landing_dir or get_settings().landing_dir)

    @router.get("/api/ingest/sources")
    def ingest_sources() -> list[dict]:
        out = []
        for name, src in get_settings().sources.items():
            is_train = src.get("is_train")
            out.append({
                "source": name,
                "table": src["table"],
                "format": src["format"],
                "accepted_extensions": list(EXTENSIONS),
                "keys": [k.upper() for k in src["keys"]],
                "target": None if is_train is None else ("required" if is_train else "not allowed"),
                # Column names match case-insensitively; columns the warehouse does not know are ignored.
                "columns": [{"name": c.upper(), "type": t} for c, t in columns(src["table"]) if c != "is_train"],
            })
        return out

    @router.post("/api/ingest", status_code=202)
    async def ingest(request: Request) -> dict:
        _same_origin(request)
        limit = int(get_settings().ingest["max_upload_mb"]) * 1024 * 1024
        length = request.headers.get("content-length")
        # The size must be known up front: the form parser stores the whole body before the copy loop
        # below could count it, so a chunked upload of any size would fill the disk first.
        if not (length and length.isdigit()):
            raise HTTPException(411, "Content-Length required")
        if int(length) > limit:
            raise HTTPException(413, f"Upload larger than {limit // (1024 * 1024)} MB")
        form = await request.form(max_files=1000, max_fields=1000)
        tmp = _landing() / ".uploads" / secrets.token_hex(8)
        try:
            deliveries, names, total = [], [], 0
            for i, (field, value) in enumerate(form.multi_items()):
                if not isinstance(value, UploadFile):
                    raise HTTPException(400, f"Field {field!r} is not a file; send each file under its source name")
                original = Path(value.filename or "").name
                try:
                    ext = extension(original)
                except ValueError as exc:
                    raise HTTPException(422, f"{field}: {exc}") from exc
                tmp.mkdir(parents=True, exist_ok=True)
                dest = tmp / f"{i}{ext}"
                with open(dest, "wb") as out:
                    while chunk := await value.read(CHUNK):
                        total += len(chunk)
                        if total > limit:
                            raise HTTPException(413, f"Upload larger than {limit // (1024 * 1024)} MB")
                        out.write(chunk)
                deliveries.append((field, dest))
                names.append(original)
            if not deliveries:
                raise HTTPException(422, "No file: send each file as a multipart part named after its source")
            try:
                return await run_in_threadpool(landing.land, deliveries, _landing(), move=True, origin="api",
                                               original_names=names)
            except landing.IngestError as exc:
                raise HTTPException(422, str(exc)) from exc
        finally:
            await form.close()
            shutil.rmtree(tmp, ignore_errors=True)

    @router.get("/api/ingest")
    def ingest_list(limit: int = Query(100, ge=1, le=1000)) -> list[dict]:
        return list(reversed(landing.list_batches(_landing())))[:limit]

    @router.get("/api/ingest/{batch_id}")
    def ingest_batch(batch_id: str) -> dict:
        manifest = landing.read_manifest(batch_id, _landing())
        if manifest is None:
            raise HTTPException(404, f"No batch {batch_id}")
        return manifest

    @router.get("/api/pipeline/status")
    def pipeline_status() -> dict:
        s = get_settings()
        counts = Counter(b["status"] for b in landing.list_batches(_landing()))
        worker = ops.worker_status(ops_dir)
        live = worker if worker["alive"] else {}  # a running worker may run with --engine / --mode / --profile
        return {"engine": live.get("engine") or s.engine, "mode": live.get("mode") or s.mode,
                "income_cap_basis": live.get("income_cap_basis") or s.income_cap_basis,
                "configured": {"engine": s.engine, "mode": s.mode, "income_cap_basis": s.income_cap_basis},
                "reload_on_publish": s.reload_on_publish,
                "worker": worker,
                "batches": {st: counts.get(st, 0) for st in landing.STATUSES}}

    @router.get("/api/pipeline/runs")
    def pipeline_runs(limit: int = Query(50, ge=1, le=500)) -> list[dict]:
        return ops.list_runs(ops_dir, limit)

    @router.get("/api/pipeline/runs/{run_id}")
    def pipeline_run(run_id: str) -> dict:
        run = ops.read_run(run_id, ops_dir)
        if run is None:
            raise HTTPException(404, f"No run {run_id}")
        return run

    return router
