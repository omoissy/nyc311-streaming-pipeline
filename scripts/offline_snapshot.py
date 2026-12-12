"""Offline snapshot: real NYC 311 rows through the pipeline's own code, without Docker.

Fetches recent requests with the same client the Airflow DAG uses, validates them with
the producer's `format_request`, parses them with the Spark job's `parse_requests` /
`valid_requests` on a local Spark session, and draws the dashboard's charts from
`dashboard/metrics.py`. Kafka, Cassandra and Airflow are not involved, so the timings
measure the validation and parsing code on one machine, not the deployed stack.

    pip install -e .[dev] matplotlib
    PYTHONPATH=src:spark/app:dashboard python scripts/offline_snapshot.py

Writes docs/offline-snapshot.png and docs/offline-snapshot.json. Spark needs Java 17.
"""

from __future__ import annotations

import argparse
import json
import os
import platform
import time
from datetime import UTC, datetime
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
import pandas as pd  # noqa: E402
from metrics import data_quality, hourly_volume, prepare, resolution_times, top_counts  # noqa: E402

from nyc311_stream.nyc311 import NYC311Client, cursor_after, window_start  # noqa: E402
from nyc311_stream.transform import InvalidRecord, format_request  # noqa: E402

ROOT = Path(__file__).resolve().parents[1]
ACCENT = "#2563eb"


def fetch(days: int, max_records: int, page_size: int) -> tuple[list[dict], float]:
    client = NYC311Client()
    start = window_start(datetime.now(UTC), days)
    rows: list[dict] = []
    cursor = None
    began = time.perf_counter()
    while len(rows) < max_records:
        page = client.fetch_page(start, cursor, limit=min(page_size, max_records - len(rows)))
        if not page:
            break
        rows.extend(page)
        cursor = cursor_after(page)
    return rows, time.perf_counter() - began


def validate(rows: list[dict]) -> tuple[list[dict], int, float]:
    began = time.perf_counter()
    valid, invalid = [], 0
    for raw in rows:
        try:
            valid.append(format_request(raw))
        except InvalidRecord:
            invalid += 1
    return valid, invalid, time.perf_counter() - began


def spark_parse(messages: list[dict]) -> dict:
    from pyspark.sql import SparkSession
    from pyspark.sql.types import (
        BinaryType,
        IntegerType,
        LongType,
        StructField,
        StructType,
        TimestampType,
    )
    from stream_to_cassandra import parse_requests, rejected_records, valid_requests

    schema = StructType(
        [
            StructField("value", BinaryType()),
            StructField("partition", IntegerType()),
            StructField("offset", LongType()),
            StructField("timestamp", TimestampType()),
        ]
    )
    spark = (
        SparkSession.builder.master("local[*]")
        .appName("nyc311-offline-snapshot")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    now = datetime.now(UTC)
    rows = [(json.dumps(m).encode(), 0, i, now) for i, m in enumerate(messages)]
    frame = spark.createDataFrame(rows, schema).cache()
    frame.count()

    def run() -> tuple[int, int, float]:
        began = time.perf_counter()
        parsed = parse_requests(frame).cache()
        kept = valid_requests(parsed).count()
        rejected = rejected_records(parsed).count()
        elapsed = time.perf_counter() - began
        parsed.unpersist()
        return kept, rejected, elapsed

    run()  # warm-up: JIT and query planning
    timings = [run() for _ in range(3)]
    kept, rejected = timings[0][0], timings[0][1]
    seconds = sorted(t[2] for t in timings)[1]
    result = {
        "spark_version": spark.version,
        "master": "local[*]",
        "input_messages": len(messages),
        "valid_newest_per_key": kept,
        "rejected": rejected,
        "median_seconds_of_3": round(seconds, 3),
        "messages_per_second": round(len(messages) / seconds),
    }
    spark.stop()
    return result


def draw(valid: list[dict], fetched_at: datetime, out: Path) -> dict:
    data = prepare(pd.DataFrame(valid))
    quality = data_quality(data)
    first, last = data["created_date"].min(), data["created_date"].max()
    fig, axes = plt.subplots(2, 2, figsize=(14, 8.5))
    fig.suptitle(
        f"NYC 311: {quality['rows']:,} real requests created {first:%b %d} to {last:%b %d %Y}"
        f" (New York time), fetched {fetched_at:%Y-%m-%d %H:%M} UTC from NYC Open Data",
        fontsize=13,
        x=0.01,
        ha="left",
    )

    volume = hourly_volume(data)
    ax = axes[0, 0]
    ax.plot(volume["hour"], volume["requests"], color=ACCENT, linewidth=1.2)
    ax.set_title("Requests created per hour", loc="left")
    ax.set_ylabel("Requests")
    ax.tick_params(axis="x", labelrotation=30)

    def bars(ax, frame, column, title):
        frame = frame.iloc[::-1]
        ax.barh(frame[column], frame["requests"], color=ACCENT)
        for y, (count, label) in enumerate(zip(frame["requests"], frame["label"], strict=True)):
            ax.text(count, y, f" {label}", va="center", fontsize=9)
        ax.set_title(title, loc="left")
        ax.set_xlabel("Requests")
        ax.margins(x=0.15)

    bars(axes[0, 1], top_counts(data, "complaint_type", 10), "complaint_type",
         "Top 10 complaint types (share of all requests)")

    times = resolution_times(data)
    ax = axes[1, 0]
    ys = range(len(times))
    ax.hlines(ys, times["p25"], times["p75"], color="#94a3b8", linewidth=3)
    ax.plot(times["median_hours"], ys, "o", color=ACCENT)
    ax.set_yticks(list(ys), times["complaint_type"])
    ax.set_title("Hours to close: median (dot) and middle 50% (line), closed only", loc="left")
    ax.set_xlabel("Hours from creation to closure")

    bars(axes[1, 1], top_counts(data, "borough"), "borough", "Requests by borough")
    for ax in axes.flat:
        ax.spines[["top", "right"]].set_visible(False)
    fig.tight_layout()
    out.parent.mkdir(parents=True, exist_ok=True)
    fig.savefig(out, dpi=110)
    return {
        **quality,
        "created_from": str(first),
        "created_to": str(last),
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--days", type=int, default=7)
    parser.add_argument("--max-records", type=int, default=100_000)
    parser.add_argument("--page-size", type=int, default=10_000)
    parser.add_argument("--no-spark", action="store_true")
    args = parser.parse_args()

    fetched_at = datetime.now(UTC)
    rows, fetch_seconds = fetch(args.days, args.max_records, args.page_size)
    valid, invalid, validate_seconds = validate(rows)
    report = {
        "fetched_at_utc": fetched_at.isoformat(timespec="seconds"),
        "window_days": args.days,
        "fetched_rows": len(rows),
        "fetch_seconds": round(fetch_seconds, 1),
        "validation": {
            "valid": len(valid),
            "invalid": invalid,
            "seconds": round(validate_seconds, 3),
            "rows_per_second": round(len(rows) / validate_seconds) if validate_seconds else None,
        },
        "machine": {
            "python": platform.python_version(),
            "cpus": os.cpu_count(),
            "platform": platform.platform(terse=True),
        },
    }
    if not args.no_spark:
        report["spark"] = spark_parse(valid)
    report["charts"] = draw(valid, fetched_at, ROOT / "docs" / "offline-snapshot.png")
    out = ROOT / "docs" / "offline-snapshot.json"
    out.write_text(json.dumps(report, indent=2) + "\n")
    print(json.dumps(report, indent=2))


if __name__ == "__main__":
    main()
