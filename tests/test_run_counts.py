"""Every row a run reads is counted, including rows read by reconciliation."""

import pytest

from nyc311_stream.nyc311 import NYC311Error
from nyc311_stream.quality import reject_problem
from nyc311_stream.replay import LATE_KEY, RUN_NOV_12, run, seeded_case

MAX_REJECT_RATIO = 0.2


def _assert_counts_add_up(runs):
    for audit in runs:
        if audit["status"] == "success":
            assert audit["fetched"] == audit["produced"] + audit["dead_lettered"], audit


def test_reconciled_rows_are_counted_as_fetched_and_produced():
    source, store, sink = seeded_case()

    result = run(source, store, sink, RUN_NOV_12)

    assert result["reconcile_checked"] == 1
    # One row from the 7-day window plus the late request found by reconciliation.
    assert result["fetched"] == 2
    assert result["produced"] == 2
    _assert_counts_add_up(store.runs)


def test_a_reconcile_only_retry_that_rejects_every_row_fails_the_gate():
    source, store, sink = seeded_case()
    real_lookup = source.fetch_by_keys

    class BrokenThenInvalid:
        calls = 0

        def __call__(self, keys):
            BrokenThenInvalid.calls += 1
            if BrokenThenInvalid.calls == 1:
                raise NYC311Error("lookup failed")
            rows = real_lookup(keys)
            for row in rows:
                del row["agency"]
            return rows

    source.fetch_by_keys = BrokenThenInvalid()
    with pytest.raises(NYC311Error):
        run(source, store, sink, RUN_NOV_12)

    result = run(source, store, sink, RUN_NOV_12)

    assert result["status"] == "success"
    assert result["reconcile_checked"] == 1
    assert result["fetched"] == 1
    assert result["dead_lettered"] == 1
    assert sink.dead_letters[-1]["payload"]["unique_key"] == LATE_KEY
    assert reject_problem(result, MAX_REJECT_RATIO) == "100% of records were rejected (limit 20%)"
    _assert_counts_add_up(store.runs)


def test_a_run_with_nothing_new_passes_the_gate():
    assert reject_problem({"fetched": 0, "dead_lettered": 0}, MAX_REJECT_RATIO) is None


def test_the_gate_allows_rejects_up_to_the_limit():
    assert reject_problem({"fetched": 10, "dead_lettered": 2}, MAX_REJECT_RATIO) is None
    assert reject_problem({"fetched": 10, "dead_lettered": 3}, MAX_REJECT_RATIO) is not None
