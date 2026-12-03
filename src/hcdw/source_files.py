"""Finding source files: by name, in several folders, in any supported format.

The `sources` catalog in configs/settings.yaml is the only list of sources. Every source is looked
up by its source-system name (the files of `hcdw make-sources`), then by the Kaggle name it comes
from (data/raw, sample, fixture), so both engines read either kind of folder.
"""
from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
from typing import Iterable

# CSV first: in a folder holding both, the Kaggle file wins, as it always did.
EXTENSIONS = (".csv", ".csv.gz", ".jsonl", ".ndjson", ".json", ".parquet")
FORMATS = {".csv": "csv", ".csv.gz": "csv", ".jsonl": "jsonl", ".ndjson": "jsonl", ".json": "json",
           ".parquet": "parquet"}


def find_source_file(source_dir: Path, stem: str) -> Path | None:
    """Find <stem> with a supported extension in source_dir (case-insensitive; CSV first)."""
    names = {p.name.lower(): p for p in sorted(Path(source_dir).iterdir()) if p.is_file()}
    for ext in EXTENSIONS:
        p = names.get(f"{stem}{ext}".lower())
        if p is not None:
            return p
    return None


def find_in_dirs(dirs: Iterable[Path], stem: str) -> Path | None:
    """The first <stem> file found, trying the folders in order (missing folders are skipped)."""
    for d in dirs:
        if Path(d).is_dir() and (p := find_source_file(Path(d), stem)) is not None:
            return p
    return None


def extension(path: Path | str) -> str:
    """The supported extension a file name ends with (.csv.gz before .csv); ValueError otherwise."""
    name = Path(path).name.lower()
    for ext in sorted(FORMATS, key=len, reverse=True):
        if name.endswith(ext):
            return ext
    raise ValueError(f"Unsupported source file type: {path} (expected one of {', '.join(EXTENSIONS)})")


def file_format(path: Path) -> str:
    """csv | jsonl | json | parquet, from the file name; a glob such as dir/*.parquet works too."""
    return FORMATS[extension(path)]


@dataclass(frozen=True)
class Located:
    source: str          # name in the catalog
    table: str           # staging table it feeds
    path: Path
    stem: str            # the name it was found under (source name or Kaggle name)
    is_train: bool | None
    batch_id: str | None = None  # the delivery it came in (landing batches); None: a source folder


def locate(dirs: list[Path], catalog: dict[str, dict]) -> list[Located]:
    """One file per catalog source that exists; raises when no historical-application file exists."""
    found = find_sources(dirs, catalog)
    require_history(found, catalog, where=", ".join(map(str, dirs)))
    return found


def find_sources(dirs: list[Path], catalog: dict[str, dict]) -> list[Located]:
    """One file per catalog source that exists in dirs (by source name, then by Kaggle name)."""
    found = []
    for name, src in catalog.items():
        for stem in dict.fromkeys((name, src["from"])):
            path = find_in_dirs(dirs, stem)
            if path is not None:
                found.append(Located(name, src["table"], path, stem, src.get("is_train")))
                break
    return found


def source_of(path: Path, catalog: dict[str, dict]) -> str | None:
    """The catalog source a file name stands for (source name or Kaggle name, any case), if any."""
    stem = Path(path).name[: -len(extension(path))].lower()
    for name, src in catalog.items():
        if stem in (name.lower(), str(src["from"]).lower()):
            return name
    return None


def require_history(files: list[Located], catalog: dict[str, dict], where: str = "the batches") -> None:
    """Raise unless the files include historical applications (the model and the KPIs need them)."""
    if not any(f.table == "application" and f.is_train for f in files):
        name, src = next((n, s) for n, s in catalog.items() if s["table"] == "application" and s.get("is_train"))
        raise FileNotFoundError(f"{src['from']}.csv (source {name}) not found in {where}")
