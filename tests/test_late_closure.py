"""Seeded replay: a request that closes after it leaves the refresh window.

This is a constructed case, not a recorded outage. Request 70000100 is created and
captured as Open on Nov 1. NYC closes it on Nov 11 and publishes the change in the
Nov 12 load. By then the 7-day refresh only re-reads requests created on or after
Nov 5, so without reconciliation the pipeline keeps showing the request as Open.
"""

from __future__ import annotations

import copy
from datetime import UTC, datetime

import pytest

from nyc311_stream.config import Settings
from nyc311_stream.nyc311 import NYC311Error, keys_where
from nyc311_stream.producer import run_ingestion
from nyc311_stream.state import RefreshState

LOAD_NOV_1 = datetime(2026, 11, 1, 7, 30, tzinfo=UTC)
LOAD_NOV_12 = datetime(2026, 11, 12, 7, 30, tzinfo=UTC)
RUN_NOV_1 = datetime(2026, 11, 1, 16, 0, tzinfo=UTC)
RUN_NOV_12 = datetime(2026, 11, 12, 17, 0, tzinfo=UTC)
LATE_KEY = "70000100"


def request(key, created, status="Open", closed=None, updated="2026-11-01T07:30:00.000Z"):
    row = {
        "unique_key": key,
        "created_date": created,
        "agency": "DOT",
        "complaint_type": "Street Condition",
        "status": status,
        ":updated_at": updated,
    }
    if closed:
        row["closed_date"] = closed
    return row


class FakeSocrata:
    """Serves the window query and the key lookup the way Socrata would."""

    def __init__(self, rows, version):
        self.rows = {row["unique_key"]: row for row in rows}
        self.version = version
        self.key_calls: list[list[str]] = []

    def source_version(self):
        return self.version

    def fetch_page(self, start, cursor, *, limit):
        rows = sorted(self.rows.values(), key=lambda r: (r["created_date"], r["unique_key"]))
        rows = [r for r in rows if r["created_date"] >= start]
        if cursor:
            rows = [
                r
                for r in rows
                if (r["created_date"], r["unique_key"]) > (cursor.created_date, cursor.unique_key)
            ]
        return copy.deepcopy(rows[:limit])

    def fetch_by_keys(self, keys):
        self.key_calls.append(list(keys))
        return [copy.deepcopy(self.rows[key]) for key in keys if key in self.rows]

    def publish_load(self, version, *rows):
        """A new NYC daily load: new requests and changed versions of existing ones."""
        self.version = version
        for row in rows:
            self.rows[row["unique_key"]] = row


class Delivered:
    def __init__(self, key):
        self._key = key

    def topic(self):
        return "nyc311_requests"

    def key(self):
        return self._key


class CassandraLikeSink:
    """Kafka producer whose messages land in a table keyed by unique_key.

    It mirrors the real sink: Spark keeps the newest `source_updated_at` per key and
    Cassandra upserts on `unique_key`, so a re-sent request replaces its row.
    """

    def __init__(self):
        self.table: dict[str, dict] = {}
        self.sent: list[str] = []

    def produce(self, topic, key, value, on_delivery):
        import json

        record = json.loads(value)
        if topic == "nyc311_requests":
            self.sent.append(key)
            current = self.table.get(key)
            if current is None or record["source_updated_at"] >= current["source_updated_at"]:
                self.table[key] = record
        on_delivery(None, Delivered(key))

    def poll(self, _timeout):
        return 0

    def flush(self, _timeout):
        return 0


class MemoryStore:
    """In-memory version of the Postgres refresh state, run audit and open-request list."""

    def __init__(self):
        self.state: RefreshState | None = None
        self.runs: list[dict] = []
        self.open: dict[str, dict] = {}

    def ensure_schema(self):
        pass

    def get_state(self, _source_name):
        return self.state

    def save_state(self, _source_name, state):
        self.state = state

    def record_run(self, values):
        self.runs.append(dict(values))

    def sync_open(self, seen, checked_at):
        for key, (created, is_open) in seen.items():
            if is_open:
                self.open[key] = {"created_date": created, "checked_at": checked_at}
            else:
                self.open.pop(key, None)

    def mark_checked(self, keys, checked_at):
        for key in keys:
            if key in self.open:
                self.open[key]["checked_at"] = checked_at

    def stale_open(self, before, since, limit):
        rows = [
            (key, row) for key, row in self.open.items() if since <= row["created_date"] < before
        ]
        rows.sort(key=lambda item: (item[1]["checked_at"], item[1]["created_date"], item[0]))
        return [key for key, _row in rows[:limit]]


def run(source, store, sink, now, **settings):
    return run_ingestion(
        Settings(**settings), client=source, producer=sink, store=store, now=lambda: now
    )


def seeded_case():
    """Nov 1: one late-closing request plus a normal one. Nov 12: the late closure lands."""
    source = FakeSocrata(
        [
            request(LATE_KEY, "2026-11-01T09:15:00.000"),
            request("70000101", "2026-11-01T09:20:00.000", "Closed", "2026-11-01T11:00:00.000"),
        ],
        LOAD_NOV_1,
    )
    store, sink = MemoryStore(), CassandraLikeSink()
    run(source, store, sink, RUN_NOV_1)
    source.publish_load(
        LOAD_NOV_12,
        request(
            LATE_KEY,
            "2026-11-01T09:15:00.000",
            "Closed",
            "2026-11-11T14:05:00.000",
            updated="2026-11-12T07:30:00.000Z",
        ),
        request("70000200", "2026-11-11T08:00:00.000", updated="2026-11-12T07:30:00.000Z"),
    )
    return source, store, sink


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


def test_replay_prints_before_and_after(capsys):
    """`make replay-late-closure` runs this to show the seeded case end to end."""
    _source, _store, before = seeded_case()
    source, store, after = seeded_case()
    run(_source, _store, before, RUN_NOV_12, reconcile_lookback_days=0)
    result = run(source, store, after, RUN_NOV_12)

    lines = [
        f"Seeded case (not a recorded outage): request {LATE_KEY} created Nov 1,",
        "captured Open, closed by NYC on Nov 11, published in the Nov 12 load.",
        "",
        f"{'pipeline':<26}{'status':<9}{'closed_date (UTC)':<27}{'rows in table':<15}lookups",
    ]
    for label, sink, lookups in (
        ("7-day window only", before, len(_source.key_calls)),
        ("window + reconciliation", after, len(source.key_calls)),
    ):
        row = sink.table[LATE_KEY]
        rows = len(sink.table)
        lines.append(
            f"{label:<26}{row['status']:<9}{str(row['closed_date']):<27}{rows:<15}{lookups}"
        )
    lines.append("")
    lines.append(
        f"reconcile_checked={result['reconcile_checked']} "
        f"reconcile_closed={result['reconcile_closed']}"
    )
    with capsys.disabled():
        print("\n" + "\n".join(lines))

    assert before.table[LATE_KEY]["status"] == "Open"
    assert after.table[LATE_KEY]["status"] == "Closed"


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
    assert result["fetched"] == 0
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
