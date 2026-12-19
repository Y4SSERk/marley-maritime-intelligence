"""Restart safety and bounded chunks of the Kafka -> Bronze batch read: every message read once, none skipped."""

import json

import pytest

pytest.importorskip("pyspark")
pytest.importorskip("confluent_kafka")

from ingestion.ais_raw_to_bronze import offsets_json, plan_chunks


def covered(chunks: list[dict[int, tuple[int, int]]], partition: int) -> list[int]:
    return [o for chunk in chunks if partition in chunk for o in range(*chunk[partition])]


def test_resumes_after_last_stored_offset() -> None:
    assert plan_chunks({0: 41}, {0: (0, 50)}) == [{0: (42, 50)}]


def test_new_partition_starts_at_oldest_message() -> None:
    assert plan_chunks({0: 9}, {0: (0, 12), 1: (3, 5)}) == [{0: (10, 12), 1: (3, 5)}]


def test_expired_messages_are_skipped_not_waited_for() -> None:
    # Retention removed offsets 10..19: resume at the oldest one Kafka still has.
    assert plan_chunks({0: 9}, {0: (20, 25)}) == [{0: (20, 25)}]


def test_nothing_new_means_no_chunk() -> None:
    assert plan_chunks({0: 49, 1: 9}, {0: (0, 50), 1: (0, 10)}) == []


def test_backlog_is_split_into_bounded_chunks() -> None:
    bounds = {0: (0, 1000), 1: (0, 400)}
    chunks = plan_chunks({}, bounds, max_messages=200)
    assert all(sum(e - s for s, e in c.values()) <= 200 for c in chunks)
    assert covered(chunks, 0) == list(range(1000))
    assert covered(chunks, 1) == list(range(400))


def test_offsets_are_contiguous_across_runs() -> None:
    """Three runs reading what is new each time (one finds nothing): no gap and no repeat."""
    stored: list[int] = []
    end = 0
    for produced in (5, 0, 7):
        end += produced
        chunks = plan_chunks({0: max(stored)} if stored else {}, {0: (0, end)}, max_messages=3)
        stored.extend(covered(chunks, 0))
    assert stored == list(range(12))


def test_offsets_json_has_every_partition() -> None:
    assert json.loads(offsets_json("t", {1: 7}, [0, 1], -2)) == {"t": {"0": -2, "1": 7}}
