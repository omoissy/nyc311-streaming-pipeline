"""Seeded replay: a request that closes after it leaves the refresh window.

This is a constructed case, not a recorded outage. Request 70000100 is created and
captured as Open on Nov 1. NYC closes it on Nov 11 and publishes the change in the
Nov 12 load. By then the 7-day refresh only re-reads requests created on or after
Nov 5, so without reconciliation the pipeline keeps showing the request as Open.
"""

from __future__ import annotations

from pathlib import Path

import pytest

from nyc311_stream import replay
from nyc311_stream.nyc311 import NYC311Error, keys_where
from nyc311_stream.replay import (
    LATE_KEY,
    RUN_NOV_12,
    FakeSocrata,
    MemoryStore,
    run,
    seeded_case,
)

GOLDEN = Path(__file__).parent / "golden" / "late_closure.json"


def test_seven_day_window_alone_misses_the_late_closure():
    source, store, sink = seeded_case()

    run(source, store, sink, RUN_NOV_12, reconcile_lookback_days=0)

    assert sink.table[LATE_KEY]["status"] == "Open"
    assert sink.table[LATE_KEY]["closed_date"] is None


def test_reconciliation_picks_up_the_late_closure_without_a_duplicate():
    source, store, sink = seeded_case()

    result = run(source, store, sink, RUN_NOV_12)

    late = sink.table[LATE_KEY]
    assert late["status"] == "Closed"
    assert late["closed_date"] == "2026-11-11T19:05:00.000Z"
    assert sorted(sink.table) == [LATE_KEY, "70000101", "70000200"]
    assert source.key_calls == [[LATE_KEY]]
    assert result["reconcile_checked"] == 1
    assert result["reconcile_closed"] == 1
    assert LATE_KEY not in store.open
    assert store.state.reconciled is True


def test_replay_matches_the_golden_file(capsys):
    """`make replay-check` runs the same comparison from the command line."""
    assert replay.main(["--check", str(GOLDEN)]) == 0
    out = capsys.readouterr().out
    assert "window + reconciliation   Closed" in out


def test_replay_check_fails_and_shows_a_diff_when_the_result_changes(tmp_path, capsys):
    stale = tmp_path / "late_closure.json"
    stale.write_text(GOLDEN.read_text(encoding="utf-8").replace('"Closed"', '"Open"'))

    assert replay.main(["--check", str(stale)]) == 1
    assert "replay differs from the golden file" in capsys.readouterr().out


def test_second_run_on_the_same_load_is_a_no_op():
    source, store, sink = seeded_case()
    run(source, store, sink, RUN_NOV_12)
    sent = len(sink.sent)

    result = run(source, store, sink, RUN_NOV_12)

    assert result["status"] == "no_change"
    assert len(sink.sent) == sent
    assert len(source.key_calls) == 1


def test_failed_reconciliation_is_retried_on_the_next_run():
    source, store, sink = seeded_case()

    class FlakyLookup:
        calls = 0

        def __call__(self, keys):
            FlakyLookup.calls += 1
            if FlakyLookup.calls == 1:
                raise NYC311Error("lookup failed")
            return FakeSocrata.fetch_by_keys(source, keys)

    source.fetch_by_keys = FlakyLookup()
    with pytest.raises(NYC311Error):
        run(source, store, sink, RUN_NOV_12)
    assert store.state.complete is True
    assert store.state.reconciled is False
    assert store.runs[-1]["status"] == "failed"

    result = run(source, store, sink, RUN_NOV_12)

    assert result["status"] == "success"
    assert result["fetched"] == 1  # the late request, read again by reconciliation
    assert sink.table[LATE_KEY]["status"] == "Closed"


def test_reconciliation_is_bounded_by_age_and_count():
    source, store, sink = seeded_case()
    store.open = {}
    store.sync_open(
        {
            "60000001": ("2026-07-01T09:00:00.000", True),
            "60000002": ("2026-10-20T09:00:00.000", True),
            "60000003": ("2026-10-21T09:00:00.000", True),
            "60000004": ("2026-10-22T09:00:00.000", True),
        },
        "2026-11-01T00:00:00Z",
    )

    run(source, store, sink, RUN_NOV_12, reconcile_max_keys=3, reconcile_batch_keys=2)

    looked_up = [key for call in source.key_calls for key in call]
    assert "60000001" not in looked_up  # older than the 90-day lookback
    assert len(looked_up) == 3
    assert all(len(call) <= 2 for call in source.key_calls)


def test_keys_still_open_are_rotated_to_the_back_of_the_queue():
    store = MemoryStore()
    store.sync_open(
        {
            "1": ("2026-10-01T00:00:00.000", True),
            "2": ("2026-10-02T00:00:00.000", True),
        },
        "2026-11-01T00:00:00Z",
    )
    store.mark_checked(["1"], "2026-11-02T00:00:00Z")

    assert store.stale_open("2026-11-05T00:00:00.000", "2026-08-01T00:00:00.000", 1) == ["2"]


def test_keys_where_quotes_and_validates_keys():
    assert keys_where(["70000100", "70000101"]) == "unique_key in ('70000100', '70000101')"
    with pytest.raises(NYC311Error):
        keys_where(["1') OR (1=1"])
    with pytest.raises(NYC311Error):
        keys_where([])
