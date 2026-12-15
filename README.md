# NYC 311 Real-Time Data Streaming Pipeline

[![CI](https://github.com/omoissy/nyc311-streaming-pipeline/actions/workflows/ci.yml/badge.svg)](https://github.com/omoissy/nyc311-streaming-pipeline/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)
![Python 3.11+](https://img.shields.io/badge/python-3.11%2B-blue.svg)

**Airflow · Kafka (KRaft) · Spark Structured Streaming · Cassandra · Postgres · Docker Compose**

A streaming pipeline that keeps an up-to-date, deduplicated copy of NYC's real 311 service requests, including closures that NYC publishes after the refresh window has moved on.

**Headline result:** in the seeded late-closure replay below, a 7-day refresh alone leaves a closed request showing Open; the reconciliation step finds and fixes it with one key lookup. CI builds the full 13-service Docker Compose stack and runs an end-to-end check on every push.

![Charts from dashboard/metrics.py over 67,955 real NYC 311 requests](docs/offline-snapshot.png)

*The charts above come from [`scripts/offline_snapshot.py`](scripts/offline_snapshot.py), not from a screenshot of the live dashboard. It pulled 67,955 real requests (created Dec 4 to Dec 11, 2026) with the pipeline's own API client, then drew them with the dashboard's `dashboard/metrics.py` functions. Kafka, Cassandra and Airflow were not running.*

**Measured throughput (local, not the deployed stack):** the same run timed the producer's validation (`format_request`) at about 70,000 rows/s, and the Spark job's `parse_requests` + `valid_requests` at about 28,000 messages/s (`local[*]` on 8 vCPUs, Spark 3.5.8, Python 3.12, median of 3 timed runs after a warm-up). Raw numbers are in [`docs/offline-snapshot.json`](docs/offline-snapshot.json). They vary between runs on a shared machine, and they leave out Kafka, Cassandra and network time.

**Quickstart** (Python 3.11+, no Docker needed):

```bash
make install && make replay-late-closure
```

The full stack (Docker, about 6 GB of RAM) is under [Quick start](#quick-start).

## Case study: a closure that lands after the refresh window

```mermaid
flowchart LR
    LOAD[NYC daily load<br/>rowsUpdatedAt changes] --> R[Refresh<br/>requests created in the last 7 days]
    R -->|publish| K[(Kafka)]
    R -->|keys seen Open / Closed| OPEN[(Postgres<br/>open_requests)]
    OPEN -->|"Open, created 7 to 90 days ago,<br/>least recently checked, max 2,000"| L["Reconcile<br/>unique_key in (...) lookups"]
    L -->|current version| K
    L -->|closed keys leave the list| OPEN
    K --> SS[Spark: newest version per key] --> C[(Cassandra<br/>upsert on unique_key)]
```

**What wasn't working.** NYC publishes 311 changes in one bulk load a day, and the API cannot sort the dataset by last update. So after each load the pipeline re-reads every request *created* in the last 7 days. A request created on Nov 1 and closed on Nov 11 falls outside that window by the time its closure is published. The pipeline kept showing it as Open, and nothing in the run audit said so.

**What I built.** The refresh now records which requests it saw Open in a small Postgres table. After the window is fully read, a reconciliation step looks up, by `unique_key`, the Open requests that have aged out of the window and publishes their current version. Closed ones leave the list. Ones still open, or no longer published, go to the back of the queue. Each run's audit row records `reconcile_checked` and `reconcile_closed`.

**Why this design.** Widening the window to 90 days would re-read roughly 13 times as many rows on every load to find a few closures. Key lookups only touch requests the pipeline already believes are open. The work is bounded on purpose: only requests created within `RECONCILE_LOOKBACK_DAYS` (default 90), at most `RECONCILE_MAX_KEYS` per run (default 2,000), in lookups of 200 keys. A larger backlog is worked through over several loads, oldest-checked first, instead of making one run unpredictable. Reconciliation runs only after Kafka acknowledges the refresh, and a failed reconciliation is retried on the next run without re-reading the window. The closure lands as a newer version of the same key, so Spark's newest-version-wins rule and Cassandra's upsert replace the row instead of adding one.

**What the tests prove.** `src/nyc311_stream/replay.py` replays a **seeded case**, not a recorded outage, and `make replay-check` (part of `make check` in CI) fails if the result drifts from [`tests/golden/late_closure.json`](tests/golden/late_closure.json). Request 70000100 is captured Open on Nov 1, closed by NYC on Nov 11, and published in the Nov 12 load:

```text
pipeline                  status   closed_date (UTC)          rows in table  lookups
7-day window only         Open     None                       3              0
window + reconciliation   Closed   2026-11-11T19:05:00.000Z   3              1

reconcile_checked=1 reconcile_closed=1
```

The same file shows that a second run on the same load does nothing, that a failed lookup is retried on the next run, that the age and count limits hold (a July request is never looked up, no lookup exceeds the batch size), that keys still open rotate to the back of the queue, and that keys are validated before they reach a SoQL query. The sink in this test is an in-memory stand-in that keeps the newest version per key; the real Spark and Cassandra behavior is covered by the contract tests and the Compose run in CI.

What it does not do: a request older than the lookback, or one first published after it aged out of the window, is still not reconciled. The live API was not available while this was built, so there is no measured count of late closures yet.

Reproduce it (Python 3.11, no Docker needed):

```bash
make install && make replay-late-closure
```

## How the pipeline works

An end-to-end pipeline for real NYC 311 service-request data. Airflow checks the official NYC Open Data Socrata API for each new daily load and refreshes recent requests (new requests, late arrivals, and status or closure changes), publishes versioned events to Kafka, Spark validates and parses the stream, and Cassandra stores the latest version of each request. Postgres keeps the refresh progress and an audit row for every run; Kafka UI, Spark UI, and Airflow expose operational state.

The source dataset is [NYC 311 Service Requests from 2020 to Present](https://data.cityofnewyork.us/Social-Services/311-Service-Requests/erm2-nwe9). NYC Open Data says the dataset is updated daily, includes request type, responding agency, status, and location, and does not expose the customer’s personally identifying information.

```mermaid
flowchart LR
    API[NYC Open Data<br/>311 Service Requests] -->|load check + paged refresh| AF[Airflow DAG<br/>nyc311_stream]
    AF -->|versioned JSON, keyed by unique_key| K[(Kafka<br/>nyc311_requests)]
    AF -->|invalid source rows| DLQ[(Kafka DLQ)]
    AF -->|refresh state + run audit| PG[(Postgres)]
    K --> SS[Spark Structured Streaming<br/>explicit schema + checkpoints]
    SS -->|idempotent upsert| C1[(Cassandra<br/>service_requests)]
    SS -->|parse/validation failures| C2[(Cassandra<br/>rejected_records)]
    UI[Kafka UI] --- K
```

## Why it is robust

| Layer | Safeguard |
|---|---|
| Source | Official API, bounded SoQL queries, request timeouts, retries for 429/5xx responses, and `Retry-After` support. |
| Change capture | NYC publishes in daily bulk loads. Each hourly run reads the dataset's `rowsUpdatedAt`; without a new load it is a no-op. After a load it re-reads every request created in the last `REFRESH_WINDOW_DAYS` (default 7; about 60,000 rows in November 2026), keyset-paged on `(created_date, unique_key)`, so closures and late-published requests are captured. Requests last seen Open that are older than the window are then re-checked by key (see the case study above), within `RECONCILE_LOOKBACK_DAYS` and `RECONCILE_MAX_KEYS`. The API cannot sort the dataset by `:updated_at`, which rules out a pure change cursor. |
| Incremental state | Postgres stores the refresh position, which is saved only after Kafka acknowledges every message. A refresh that hits `MAX_RECORDS_PER_RUN` resumes on the next run. Every run, including failures, gets an audit row. Replays are safe because Cassandra upserts on `unique_key`, and Spark keeps only the newest version of a request within each micro-batch. |
| Validation | Required fields, timestamps, and coordinates are normalized before publishing. Source timestamps are NYC wall-clock time with no zone; they are converted to UTC (handling daylight saving time) and SoQL queries use zone-less literals, which is what Socrata accepts. Invalid rows go to a dead-letter topic with the original payload and reason. |
| Kafka | KRaft mode, explicit topic creation, auto-creation disabled, idempotent producer, `acks=all`, keyed messages, and delivery tracking. |
| Spark | Explicit schema, corrupt JSON capture, typed timestamps and coordinates, per-batch persistence, checkpoint recovery, offset backpressure, and `failOnDataLoss=true` (fail loudly rather than skip offsets). |
| Cassandra | `unique_key` is the primary key, so replayed micro-batches upsert the same service request instead of duplicating it. Rejected rows retain Kafka coordinates for diagnosis. |
| Operations | Airflow retries with exponential backoff, a quality gate, healthchecks, persistent volumes, Kafka UI, Spark UI, and a full Compose smoke test in GitHub Actions. |

## Quick start

Requires Docker Desktop or another Docker Engine with Compose v2 and approximately 6 GB of RAM.

Create `.env` (gitignored) from the template and fill in every value. Compose refuses to start while a required value is empty, and there are no default passwords.

```bash
cp .env.example .env
# Fernet key (AIRFLOW_FERNET_KEY):
python3 -c "import base64, os; print(base64.urlsafe_b64encode(os.urandom(32)).decode())"
# Webserver secret key (AIRFLOW_SECRET_KEY) and URL-safe passwords (POSTGRES_PASSWORD, AIRFLOW_ADMIN_PASSWORD):
python3 -c "import secrets; print(secrets.token_hex(32))"
```

Then start the stack:

```bash
docker compose up -d --build
docker compose ps
```

Every published port is bound to `127.0.0.1`, so the UIs, Kafka, Cassandra and Spark are reachable only from this machine.

The scheduled DAG is paused by default. Open Airflow at http://localhost:8080, unpause `nyc311_stream`, and trigger it. Or run the end-to-end check:

```bash
make e2e
```

The e2e check waits for the stack, triggers an Airflow run for recent NYC 311 records, waits for the run to succeed, and verifies rows in Cassandra.

| Service | URL |
|---|---|
| Airflow (`AIRFLOW_ADMIN_USER` / `AIRFLOW_ADMIN_PASSWORD` from `.env`) | http://localhost:8080 |
| Kafka UI | http://localhost:8085 |
| Spark master | http://localhost:9090 |
| Spark streaming query | http://localhost:4040 |
| Operations dashboard | http://localhost:8501 |

Inspect stored events:

```bash
docker compose exec cassandra cqlsh -e \
  "SELECT unique_key, complaint_type, agency, borough, status FROM nyc311_streams.service_requests LIMIT 10;"
```

Inspect the refresh state and run audit in Postgres:

```bash
docker compose exec postgres psql -U airflow -d airflow -c "SELECT * FROM pipeline.refresh_state;"
docker compose exec postgres psql -U airflow -d airflow -c \
  "SELECT status, pages, fetched, produced, dead_lettered, refresh_complete,
          reconcile_checked, reconcile_closed, error
   FROM pipeline.ingestion_runs ORDER BY finished_at DESC LIMIT 5;"
```

Set `NYC311_APP_TOKEN` (a free Socrata app token) for a higher API rate limit.

### Operations dashboard

http://localhost:8501 is a Streamlit dashboard over the same stack. It shows:

- **Pipeline health:** Airflow, Kafka topics, the Spark master and the streaming job.
- **Charts:** requests per hour (New York time, with recent still-filling hours shaded), the top complaint types, the median time to close per complaint type (with the middle 50% of closures), current status, and borough. Bar labels show each category's share of all requests.
- **Lineage:** the Postgres refresh state, recent ingestion runs (including failures), Kafka topic sizes, and the reasons Spark rejected records.

Charts read every stored request (up to `DASHBOARD_MAX_ROWS`, default 300,000) and warn if that cap cuts the read short. Closure times only count closed requests, so slow-closing types read short; the caption says so.

Stop the stack with `docker compose down`. Use `docker compose down -v` to remove local state and force a full refresh of the window on the next run.

## Testing

```bash
make install   # package plus pytest, ruff, and PySpark
make check     # lint, all unit and contract tests, and the golden replay check
make replay-check  # offline late-closure replay compared with its golden file (no Docker)
make compose-up
make e2e
make compose-down
```

`RUN_LIVE_TESTS=1 python -m pytest tests/test_live_api.py` runs two opt-in checks against the real NYC API, confirming Socrata accepts the queries the client builds.

The tests cover the dashboard's data preparation (New York time, shares, closure-time statistics, data-quality counts), Socrata response handling, query literal format, NYC time-zone conversion across daylight saving time, keyset paging and resume, no-op runs without a new load, late-closure reconciliation and its limits, failed-run auditing, newest-version-wins deduplication, cursor ordering, timestamp and coordinate validation, DLQ behavior, delivery failures, Postgres state boundaries, Kafka/Spark/Cassandra schema alignment, malformed messages, and no-record-loss partitioning between valid and rejected outputs.

GitHub Actions runs lint, tests and a `pip-audit` dependency audit (which fails on any known vulnerability), then builds the complete 13-service Docker Compose stack and executes the end-to-end check.

## Project layout

```text
airflow/                 Airflow image and Kafka/Postgres client dependencies
dags/                    nyc311_stream Airflow DAG
src/nyc311_stream/       API client, cursor store, validation, Kafka producer
spark/app/               Spark Structured Streaming parser and Cassandra writer
cassandra/               keyspace and table definitions
scripts/e2e.sh           end-to-end check against the running stack
dashboard/               Streamlit operations dashboard and easy-viz charts
tests/                   unit, Spark, Cassandra-contract, and fixture tests
docker-compose.yml       complete local stack
```

Run one ingestion batch outside Airflow after the stack is up:

```bash
PYTHONPATH=src python -m nyc311_stream --bootstrap localhost:9092 --max-records 100
```

## Data and privacy

This project stores service-request metadata needed for operational analysis. It does not ingest customer names, phone numbers, or email addresses. Exact incident locations from the public dataset should be handled according to the NYC Open Data terms and can be removed or generalized before wider publication.

## License

MIT, see [LICENSE](LICENSE).
