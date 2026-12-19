"""Silver AIS rounds: a Bronze backlog is read in whole ingest batches, at most MAX_ROWS_PER_ROUND rows."""

from datetime import UTC, datetime, timedelta

import pytest

pytest.importorskip("pyspark")

from transform.silver_ais import round_cutoff

T0 = datetime(2026, 12, 1, tzinfo=UTC)


def batches(*sizes: int) -> list[tuple[datetime, int]]:
    return [(T0 + timedelta(hours=i), n) for i, n in enumerate(sizes)]


def test_nothing_new_means_no_round() -> None:
    assert round_cutoff([]) is None


def test_whole_batches_up_to_the_limit() -> None:
    assert round_cutoff(batches(300, 300, 300), max_rows=700) == T0 + timedelta(hours=1)


def test_a_batch_bigger_than_the_limit_still_moves_on() -> None:
    assert round_cutoff(batches(5000, 10), max_rows=700) == T0


def test_rounds_cover_the_backlog_once() -> None:
    pending, rounds = batches(400, 400, 100, 900, 50), []
    while (cutoff := round_cutoff(pending, max_rows=800)) is not None:
        rounds.append([n for t, n in pending if t <= cutoff])
        pending = [(t, n) for t, n in pending if t > cutoff]
    assert rounds == [[400, 400], [100], [900], [50]]
