"""Property tests: Hypothesis generates the inputs, the assertions must hold for all of them."""

from __future__ import annotations

import copy
import json
from datetime import UTC, datetime, timedelta
from pathlib import Path

from hypothesis import example, given, settings
from hypothesis import strategies as st

from nyc311_stream.config import Settings
from nyc311_stream.nyc311 import NYC_TZ, floating_literal, parse_floating
from nyc311_stream.producer import refresh_requests

TEMPLATE = json.loads((Path(__file__).parent / "fixtures" / "nyc311_response.json").read_text())[0]
# A few creation times, so many rows share one and paging has to break ties on unique_key.
CREATED = [f"2026-11-0{day}T09:00:00.000" for day in range(1, 6)]


class Sink:
    def __init__(self):
        self.keys = []

    def produce(self, topic, key, value, on_delivery):
        self.keys.append(key)
        on_delivery(None, None)

    def poll(self, _timeout):
        return 0

    def flush(self, _timeout):
        return 0


class Source:
    """Applies the same filter and order as the SoQL that page_where builds."""

    def __init__(self, rows):
        self.rows = sorted(rows, key=lambda r: (r["created_date"], r["unique_key"]))

    def fetch_page(self, start, cursor, *, limit):
        rows = [r for r in self.rows if r["created_date"] >= start]
        if cursor is not None:
            after = (cursor.created_date, cursor.unique_key)
            rows = [r for r in rows if (r["created_date"], r["unique_key"]) > after]
        return copy.deepcopy(rows[:limit])


def _row(key: str, created: str) -> dict:
    row = copy.deepcopy(TEMPLATE)
    row.update(unique_key=key, created_date=created)
    return row


@settings(max_examples=300, deadline=None)
@given(
    rows=st.dictionaries(
        keys=st.integers(min_value=1, max_value=99_999).map(str),
        values=st.sampled_from(CREATED),
        max_size=40,
    ),
    start=st.sampled_from(CREATED),
    batch_size=st.integers(min_value=1, max_value=6),
    limit_per_run=st.integers(min_value=1, max_value=9),
)
def test_paging_reads_every_row_in_the_window_once_and_in_order(
    rows, start, batch_size, limit_per_run
):
    source = Source([_row(key, created) for key, created in rows.items()])
    sink = Sink()
    config = Settings(batch_size=batch_size)

    cursor, complete, runs = None, False, 0
    while not complete:
        runs += 1
        assert runs <= len(rows) + 2, "paging did not finish"
        _stats, cursor, complete = refresh_requests(
            source, sink, config, start, cursor, limit=limit_per_run
        )

    expected = [r["unique_key"] for r in source.rows if r["created_date"] >= start]
    assert sink.keys == expected


MOMENTS = st.datetimes(
    min_value=datetime(2000, 1, 1), max_value=datetime(2040, 12, 31), timezones=st.just(UTC)
).map(lambda moment: moment.replace(microsecond=moment.microsecond // 1000 * 1000))


@settings(max_examples=500, deadline=None)
@given(MOMENTS)
@example(datetime(2026, 11, 1, 5, 30, tzinfo=UTC))  # 1:30 AM EDT, the first 1:30
@example(datetime(2026, 11, 1, 6, 30, tzinfo=UTC))  # 1:30 AM EST, the repeated 1:30
def test_a_utc_moment_survives_the_round_trip_through_nyc_local_time(moment):
    restored = parse_floating(floating_literal(moment))
    if moment.astimezone(NYC_TZ).fold:
        # The second 1 AM hour on the day clocks go back. A zone-less NYC timestamp
        # cannot tell it from the first, so it reads as one hour earlier.
        assert restored == moment - timedelta(hours=1)
    else:
        assert restored == moment


LOCAL_TIMES = st.datetimes(min_value=datetime(2000, 1, 1), max_value=datetime(2040, 12, 31)).map(
    lambda moment: moment.replace(microsecond=moment.microsecond // 1000 * 1000)
)


def _skipped_by_spring_forward(local: datetime) -> bool:
    aware = local.replace(tzinfo=NYC_TZ)
    return aware.astimezone(UTC).astimezone(NYC_TZ).replace(tzinfo=None) != local


@settings(max_examples=500, deadline=None)
@given(LOCAL_TIMES)
@example(datetime(2026, 3, 8, 2, 30))  # skipped when clocks go forward
@example(datetime(2026, 11, 1, 1, 30))  # happens twice when clocks go back
def test_a_floating_timestamp_survives_the_round_trip_through_utc(local):
    literal = floating_literal(local)
    restored = floating_literal(parse_floating(literal))
    if _skipped_by_spring_forward(local):
        # 2:00 to 2:59 AM never happens on the day clocks go forward; it reads as 3 AM local.
        assert restored == floating_literal(local + timedelta(hours=1))
    else:
        assert restored == literal
