"""Restart safety of the Kafka -> Bronze batch read: every message is read once, none skipped."""

import json

import pytest

pytest.importorskip("pyspark")

from ingestion.ais_raw_to_bronze import next_offsets  # noqa: E402


def test_resumes_after_last_stored_offset() -> None:
    offsets = json.loads(next_offsets("ais.raw", {0: 41}, [0]))
    assert offsets == {"ais.raw": {"0": 42}}


def test_new_partition_starts_at_earliest() -> None:
    offsets = json.loads(next_offsets("ais.raw", {0: 9}, [0, 1]))
    assert offsets == {"ais.raw": {"0": 10, "1": -2}}


def test_offsets_are_contiguous_across_runs() -> None:
    """Simulate three runs reading what is new each time: the union has no gap and no repeat."""
    stored: list[int] = []
    end = 0
    for produced in (5, 0, 7):  # messages produced between runs (a run may find nothing)
        end += produced
        start = json.loads(next_offsets("t", {0: max(stored)} if stored else {}, [0]))["t"]["0"]
        start = 0 if start == -2 else start
        stored.extend(range(start, end))
    assert stored == list(range(12))
