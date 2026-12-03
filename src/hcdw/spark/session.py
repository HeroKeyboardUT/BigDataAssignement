"""SparkSession for the spark engine: local mode, Java 17 found without touching the user's shell."""
from __future__ import annotations

import os
import sys
import tempfile
from pathlib import Path
from typing import Mapping, Sequence

from hcdw.config import get_settings

_SESSION = None


class SparkUnavailableError(RuntimeError):
    """engine=spark was chosen but PySpark or Java 17 is missing."""


def find_java_home(env: Mapping[str, str] | None = None, candidates: Sequence[str] = ()) -> Path:
    """JAVA_HOME if it holds bin/java, else the first candidate that does."""
    env = os.environ if env is None else env
    options = ([env["JAVA_HOME"]] if env.get("JAVA_HOME") else []) + list(candidates)
    for opt in options:
        if (Path(opt) / "bin" / "java").exists():
            return Path(opt)
    raise SparkUnavailableError(
        "Java 17 not found: set JAVA_HOME or install it (macOS: brew install openjdk@17). "
        f"Looked in: {', '.join(options) or '(nothing configured)'}"
    )


def ensure_available() -> Path:
    """Raise SparkUnavailableError unless PySpark is installed and Java 17 is found; returns JAVA_HOME."""
    try:
        import pyspark  # noqa: F401
    except ImportError as exc:
        raise SparkUnavailableError("PySpark is not installed: run `uv sync --all-extras` "
                                    "(or pip install -e '.[spark]')") from exc
    return find_java_home(candidates=get_settings().spark.get("java_home_candidates", ()))


def get_spark():
    """The process-wide SparkSession (created on first use)."""
    global _SESSION
    if _SESSION is not None:
        return _SESSION
    os.environ["JAVA_HOME"] = str(ensure_available())
    from pyspark.sql import SparkSession

    cfg = get_settings().spark
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    local_dir = Path(tempfile.gettempdir()) / "hcdw-spark"
    local_dir.mkdir(parents=True, exist_ok=True)
    _SESSION = (
        SparkSession.builder.appName("hcdw")
        .master(str(cfg.get("master", "local[*]")))
        .config("spark.driver.memory", str(cfg.get("driver_memory", "4g")))
        .config("spark.sql.shuffle.partitions", int(cfg.get("shuffle_partitions", 32)))
        # Casts that fail give NULL, like DuckDB's TRY_CAST in the duckdb engine.
        .config("spark.sql.ansi.enabled", "false")
        .config("spark.sql.session.timeZone", "UTC")
        # a lake partition folder _batch_id=<id> is read back as text, whatever the id looks like
        .config("spark.sql.sources.partitionColumnTypeInference.enabled", "false")
        .config("spark.ui.enabled", "false")
        .config("spark.ui.showConsoleProgress", "false")
        .config("spark.driver.host", "127.0.0.1")
        .config("spark.driver.bindAddress", "127.0.0.1")
        .config("spark.local.dir", str(local_dir))
        # The JVM's own temp files follow TMPDIR too (Java ignores it and uses the OS default). The generated
        # code of the shared rules' casts (hcdw.rules) has methods past HotSpot's 8000-byte JIT limit, which
        # would stay interpreted: several times slower silver.
        .config("spark.driver.extraJavaOptions", f"-Djava.io.tmpdir={local_dir} -XX:-DontCompileHugeMethods")
        .getOrCreate()
    )
    _SESSION.sparkContext.setLogLevel("WARN")
    return _SESSION


def stop_spark() -> None:
    global _SESSION
    if _SESSION is not None:
        _SESSION.stop()
        _SESSION = None
