"""Timing of pipeline steps (the numbers in dq_report.json and in `hcdw bench`)."""
from __future__ import annotations

import logging
import time
from contextlib import contextmanager

log = logging.getLogger("hcdw.etl.pipeline")


@contextmanager
def step(name: str, timings: dict[str, float]):
    """Log the step and record its duration (seconds, 2 decimals) in timings[name]."""
    log.info("== %s ...", name)
    t0 = time.perf_counter()
    yield
    timings[name] = round(time.perf_counter() - t0, 2)
    log.info("== %s done in %.2fs", name, timings[name])
