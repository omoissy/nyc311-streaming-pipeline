"""Offline replay of the seeded late-closure case, with a golden file to check against.

A request is created on Nov 1 and captured as Open. NYC closes it on Nov 11 and
publishes the change in the Nov 12 load. The replay runs the real `run_ingestion`
twice over in-memory stand-ins for Socrata, Kafka plus Spark plus Cassandra, and the
Postgres state store: once with the 7-day window alone, once with reconciliation.

It needs none of Kafka, Spark, Cassandra, Postgres or the network:

    python -m nyc311_stream.replay                                  # print the result
    python -m nyc311_stream.replay --check tests/golden/late_closure.json
    python -m nyc311_stream.replay --write tests/golden/late_closure.json

`--check` exits 1 and prints a diff when the result differs from the golden file.
This is a constructed case, not a recorded outage.
"""

from __future__ import annotations

import argparse
import copy
import difflib
import json
import sys
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from nyc311_stream.config import Settings
from nyc311_stream.producer import run_ingestion
from nyc311_stream.state import RefreshState

LOAD_NOV_1 = datetime(2026, 11, 1, 7, 30, tzinfo=UTC)
LOAD_NOV_12 = datetime(2026, 11, 12, 7, 30, tzinfo=UTC)
RUN_NOV_1 = datetime(2026, 11, 1, 16, 0, tzinfo=UTC)
RUN_NOV_12 = datetime(2026, 11, 12, 17, 0, tzinfo=UTC)
LATE_KEY = "70000100"
TOPIC = Settings().topic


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
    def __init__(self, topic, key):
        self._topic = topic
        self._key = key

    def topic(self):
        return self._topic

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
        self.dead_letters: list[dict] = []

    def produce(self, topic, key, value, on_delivery):
        record = json.loads(value)
        if topic == TOPIC:
            self.sent.append(key)
            current = self.table.get(key)
            if current is None or record["source_updated_at"] >= current["source_updated_at"]:
                self.table[key] = record
        else:
            self.dead_letters.append(record)
        on_delivery(None, Delivered(topic, key))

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


AUDIT_FIELDS = (
    "status",
    "fetched",
    "produced",
    "dead_lettered",
    "refresh_complete",
    "reconcile_checked",
    "reconcile_closed",
)


def _outcome(source: FakeSocrata, store: MemoryStore, sink: CassandraLikeSink) -> dict[str, Any]:
    row = sink.table[LATE_KEY]
    last_run = store.runs[-1]
    return {
        "late_request": {"status": row["status"], "closed_date": row["closed_date"]},
        "rows_in_table": len(sink.table),
        "key_lookups": len(source.key_calls),
        "still_tracked_open": sorted(store.open),
        "last_audit_row": {field: last_run.get(field) for field in AUDIT_FIELDS},
    }


def late_closure_report() -> dict[str, Any]:
    """Run the Nov 12 load with and without reconciliation and describe both outcomes."""
    without = seeded_case()
    run(*without, RUN_NOV_12, reconcile_lookback_days=0)
    with_reconcile = seeded_case()
    run(*with_reconcile, RUN_NOV_12)
    return {
        "case": (
            f"Seeded case, not a recorded outage: request {LATE_KEY} created Nov 1, captured "
            "Open, closed by NYC on Nov 11, published in the Nov 12 load."
        ),
        "window_only": _outcome(*without),
        "window_plus_reconciliation": _outcome(*with_reconcile),
    }


def render_table(report: dict[str, Any]) -> str:
    lines = [
        report["case"],
        "",
        f"{'pipeline':<26}{'status':<9}{'closed_date (UTC)':<27}{'rows in table':<15}lookups",
    ]
    for label, key in (
        ("7-day window only", "window_only"),
        ("window + reconciliation", "window_plus_reconciliation"),
    ):
        outcome = report[key]
        late = outcome["late_request"]
        lines.append(
            f"{label:<26}{late['status']:<9}{str(late['closed_date']):<27}"
            f"{outcome['rows_in_table']:<15}{outcome['key_lookups']}"
        )
    audit = report["window_plus_reconciliation"]["last_audit_row"]
    lines += [
        "",
        f"reconcile_checked={audit['reconcile_checked']} "
        f"reconcile_closed={audit['reconcile_closed']}",
    ]
    return "\n".join(lines)


def to_json(report: dict[str, Any]) -> str:
    return json.dumps(report, indent=2, sort_keys=True) + "\n"


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Replay the seeded late-closure case offline")
    group = parser.add_mutually_exclusive_group()
    group.add_argument("--check", type=Path, help="golden JSON file to compare against")
    group.add_argument("--write", type=Path, help="write the result to this golden JSON file")
    args = parser.parse_args(argv)

    report = late_closure_report()
    actual = to_json(report)
    print(render_table(report))
    if args.write:
        args.write.parent.mkdir(parents=True, exist_ok=True)
        args.write.write_text(actual, encoding="utf-8")
        print(f"\nwrote {args.write}")
        return 0
    if args.check:
        expected = args.check.read_text(encoding="utf-8")
        if actual != expected:
            diff = difflib.unified_diff(
                expected.splitlines(keepends=True),
                actual.splitlines(keepends=True),
                fromfile=str(args.check),
                tofile="replay",
            )
            sys.stdout.writelines(["\nreplay differs from the golden file:\n", *diff])
            return 1
        print(f"\nreplay matches {args.check}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
