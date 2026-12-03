"""The lake's commit log (hcdw.lake): commit, rollback and recovery, on a small hand-made lake."""
from __future__ import annotations

import json
from pathlib import Path

import duckdb
import pytest

from hcdw import lake as layout
from hcdw.db import sql_literal_path


class _Died(BaseException):
    """The process stopped here (not an error the code may catch)."""


def _write(folder: Path, value: int) -> None:
    folder.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect()
    try:
        con.execute(f"COPY (SELECT {int(value)} AS v) TO {sql_literal_path(folder / f'part-{value}.parquet')} "
                    "(FORMAT PARQUET)")
    finally:
        con.close()


def _value(folder: Path) -> list[int]:
    con = duckdb.connect()
    try:
        return [r[0] for r in con.execute(f"SELECT v FROM {layout.parquet_glob(folder)} ORDER BY v").fetchall()]
    finally:
        con.close()


def _batch(lake: Path, batch_id: str, value: int) -> None:
    """What a run writes for one batch: a partition in each partitioned layer."""
    for layer, name in (("bronze", "application"), ("silver", "application"), ("quarantine", "bureau")):
        _write(layout.partition_dir(lake / layer / name, batch_id), value)


def _incremental(lake: Path, batch_id: str, value: int, tables=("agg_a", "agg_b")) -> None:
    _batch(lake, batch_id, value)
    for table in tables:
        _write(layout.gold_next_dir(lake, table), value)
    layout.swap_gold(lake, tables, batch_id)


def _partitions(lake: Path) -> set[str]:
    return {p.relative_to(lake).as_posix() for p in lake.glob("*/*/_batch_id=*")}


@pytest.fixture
def lake(tmp_path) -> Path:
    """A lake after a backfill of b1 that the worker committed: gold holds 1."""
    lake = tmp_path / "lake"
    layout.clear(lake)
    _batch(lake, "b1", 1)
    for table in ("agg_a", "agg_b"):
        _write(layout.gold_dir(lake, table), 1)
    layout.commit(lake, "b1")
    return lake


def test_a_backfill_starts_with_no_committed_batch(lake):
    assert layout.committed(lake) == ["b1"]
    layout.clear(lake)
    assert layout.committed(lake) == [] and [p.name for p in lake.iterdir()] == [layout.COMMITS]
    assert layout.committed(lake.parent / "never_written") == []


def test_commit_keeps_order_and_ignores_repeats(lake):
    layout.commit(lake, "b2", "b3", "b2")
    layout.commit(lake, "b3")
    assert layout.committed(lake) == ["b1", "b2", "b3"]
    assert json.loads((lake / layout.COMMITS).read_text())["batches"] == ["b1", "b2", "b3"]


def test_rollback_removes_exactly_the_batch_and_restores_gold(lake):
    _incremental(lake, "b2", 2)
    assert _value(layout.gold_dir(lake, "agg_a")) == [2] and (lake / layout.GOLD_PREV).is_dir()
    layout.rollback(lake, "b2")
    assert _partitions(lake) == {"bronze/application/_batch_id=b1", "silver/application/_batch_id=b1",
                                 "quarantine/bureau/_batch_id=b1"}
    assert _value(layout.gold_dir(lake, "agg_a")) == _value(layout.gold_dir(lake, "agg_b")) == [1]
    assert not (lake / layout.GOLD_PREV).exists() and not (lake / layout.GOLD_NEXT).exists()
    assert layout.committed(lake) == ["b1"]


def test_commit_keeps_the_new_gold(lake):
    _incremental(lake, "b2", 2)
    layout.commit(lake, "b2")
    assert _value(layout.gold_dir(lake, "agg_a")) == [2] and not (lake / layout.GOLD_PREV).exists()
    with pytest.raises(ValueError, match="committed"):
        layout.rollback(lake, "b2")
    assert layout.recover(lake) == []
    assert _value(layout.gold_dir(lake, "agg_a")) == [2] and len(_partitions(lake)) == 6


def test_recover_after_a_crash_in_the_middle_of_the_gold_swap(lake, monkeypatch):
    """agg_a was moved to gold_prev, its merged table not yet moved in, agg_b not touched."""
    _batch(lake, "b2", 2)
    for table in ("agg_a", "agg_b"):
        _write(layout.gold_next_dir(lake, table), 2)
    renames = []
    real = Path.rename

    def rename(self, target):
        renames.append(self)
        if len(renames) == 2:
            raise _Died
        return real(self, target)

    monkeypatch.setattr(Path, "rename", rename)
    with pytest.raises(_Died):
        layout.swap_gold(lake, ("agg_a", "agg_b"), "b2")
    monkeypatch.undo()
    assert not layout.gold_dir(lake, "agg_a").exists()
    assert layout.recover(lake) == ["b2"]
    assert _value(layout.gold_dir(lake, "agg_a")) == _value(layout.gold_dir(lake, "agg_b")) == [1]
    assert len(_partitions(lake)) == 3 and not (lake / layout.GOLD_PREV).exists()
    assert not (lake / layout.GOLD_NEXT).exists()


def test_recover_finishes_a_rollback_that_died(lake, monkeypatch):
    _incremental(lake, "b2", 2)
    real = Path.rename
    calls = []

    def rename(self, target):
        calls.append(self)
        if len(calls) == 2:  # agg_a is back, agg_b still in gold_prev
            raise _Died
        return real(self, target)

    monkeypatch.setattr(Path, "rename", rename)
    with pytest.raises(_Died):
        layout.rollback(lake, "b2")
    monkeypatch.undo()
    layout.recover(lake)
    assert _value(layout.gold_dir(lake, "agg_a")) == _value(layout.gold_dir(lake, "agg_b")) == [1]


def test_gold_prev_of_a_committed_batch_is_not_restored(lake):
    """A crash between writing the commit log and deleting gold_prev."""
    _incremental(lake, "b2", 2)
    layout._write_commits(lake, ["b1", "b2"])  # commit() died before removing gold_prev
    assert (lake / layout.GOLD_PREV).is_dir()
    assert layout.recover(lake) == []
    assert _value(layout.gold_dir(lake, "agg_a")) == [2] and not (lake / layout.GOLD_PREV).exists()
    _incremental(lake, "b3", 3)  # and a later run keeps the committed gold of b2 aside, not that of b1
    layout.rollback(lake, "b3")
    assert _value(layout.gold_dir(lake, "agg_a")) == [2]


def test_recover_drops_every_uncommitted_batch(lake):
    _batch(lake, "b2", 2)
    _batch(lake, "b3", 3)
    assert layout.recover(lake) == ["b2", "b3"]
    assert {p.split("=")[1] for p in _partitions(lake)} == {"b1"}


def test_batch_ids_are_checked(lake):
    for bad in ("*", "../b1", "", "b1/x"):
        with pytest.raises(ValueError, match="not a batch id"):
            layout.rollback(lake, bad)
        with pytest.raises(ValueError, match="not a batch id"):
            layout.commit(lake, bad)
    assert len(_partitions(lake)) == 3


def test_a_partitioned_folder_reads_the_batch_from_its_name(lake):
    _batch(lake, "b2", 2)
    con = duckdb.connect()
    try:
        rel = layout.read_partitioned(lake / "silver" / "application")
        assert [r[0] for r in con.execute(f"DESCRIBE SELECT * FROM {rel}").fetchall()] == ["v", "_batch_id"]
        assert con.execute(f"SELECT _batch_id, v FROM {rel} ORDER BY v").fetchall() == [("b1", 1), ("b2", 2)]
        every = layout.read_partitioned(lake / "quarantine", every_table=True)
        assert con.execute(f"SELECT COUNT(*) FROM {every}").fetchone()[0] == 2
    finally:
        con.close()
    assert layout.has_partitions(lake / "silver" / "application")
    assert not layout.has_partitions(lake / "silver" / "bureau")
