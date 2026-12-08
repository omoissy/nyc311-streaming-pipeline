"""Postgres-backed refresh state and run audit for NYC 311 ingestion."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from typing import Any

from nyc311_stream.nyc311 import Cursor

SCHEMA_SQL = """
CREATE SCHEMA IF NOT EXISTS pipeline;
CREATE TABLE IF NOT EXISTS pipeline.refresh_state (
  source_name text PRIMARY KEY,
  source_version timestamptz NOT NULL,
  window_start text NOT NULL,
  cursor_created_date text,
  cursor_unique_key text,
  complete boolean NOT NULL,
  updated_at timestamptz NOT NULL DEFAULT now()
);
CREATE TABLE IF NOT EXISTS pipeline.ingestion_runs (
  run_id uuid PRIMARY KEY,
  source_name text NOT NULL,
  status text NOT NULL,
  started_at timestamptz NOT NULL,
  finished_at timestamptz NOT NULL DEFAULT now(),
  source_version timestamptz,
  window_start text,
  pages integer NOT NULL DEFAULT 0,
  fetched integer NOT NULL DEFAULT 0,
  produced integer NOT NULL DEFAULT 0,
  dead_lettered integer NOT NULL DEFAULT 0,
  cursor_before text,
  cursor_after text,
  refresh_complete boolean,
  error text
);
ALTER TABLE pipeline.refresh_state
  ADD COLUMN IF NOT EXISTS reconciled boolean NOT NULL DEFAULT true;
ALTER TABLE pipeline.ingestion_runs
  ADD COLUMN IF NOT EXISTS reconcile_checked integer NOT NULL DEFAULT 0;
ALTER TABLE pipeline.ingestion_runs
  ADD COLUMN IF NOT EXISTS reconcile_closed integer NOT NULL DEFAULT 0;
-- Requests last seen Open. Reconciliation re-checks the ones that have aged out of
-- the refresh window, least recently checked first.
CREATE TABLE IF NOT EXISTS pipeline.open_requests (
  unique_key text PRIMARY KEY,
  created_date text NOT NULL,
  last_checked_at timestamptz NOT NULL
);
CREATE INDEX IF NOT EXISTS open_requests_queue
  ON pipeline.open_requests (last_checked_at, created_date, unique_key);
"""


@dataclass(frozen=True)
class RefreshState:
    """Progress of the refresh for one source version (one NYC data load)."""

    source_version: datetime
    window_start: str
    cursor: Cursor | None
    complete: bool
    # False until open requests older than the window have been re-checked for this
    # version. Defaults to True so states written before reconciliation existed load.
    reconciled: bool = True


def _format_cursor(cursor: Cursor | None) -> str | None:
    return f"{cursor.created_date}|{cursor.unique_key}" if cursor else None


class PostgresStateStore:
    def __init__(self, dsn: str) -> None:
        self.dsn = dsn

    def _connect(self):
        import psycopg2

        return psycopg2.connect(self.dsn)

    def ensure_schema(self) -> None:
        with self._connect() as connection, connection.cursor() as cursor:
            cursor.execute(SCHEMA_SQL)

    def get_state(self, source_name: str) -> RefreshState | None:
        with self._connect() as connection, connection.cursor() as cursor:
            cursor.execute(
                "SELECT source_version, window_start, cursor_created_date, cursor_unique_key, "
                "complete, reconciled FROM pipeline.refresh_state WHERE source_name = %s",
                (source_name,),
            )
            row = cursor.fetchone()
        if row is None:
            return None
        version, start, created, key, complete, reconciled = row
        cursor_value = Cursor(created, key) if created else None
        return RefreshState(version, start, cursor_value, complete, reconciled)

    def save_state(self, source_name: str, state: RefreshState) -> None:
        cursor_value = state.cursor
        with self._connect() as connection, connection.cursor() as cursor:
            cursor.execute(
                "INSERT INTO pipeline.refresh_state (source_name, source_version, window_start, "
                "cursor_created_date, cursor_unique_key, complete, reconciled) "
                "VALUES (%s, %s, %s, %s, %s, %s, %s) "
                "ON CONFLICT (source_name) DO UPDATE SET "
                "source_version = EXCLUDED.source_version, window_start = EXCLUDED.window_start, "
                "cursor_created_date = EXCLUDED.cursor_created_date, "
                "cursor_unique_key = EXCLUDED.cursor_unique_key, "
                "complete = EXCLUDED.complete, reconciled = EXCLUDED.reconciled, "
                "updated_at = now()",
                (
                    source_name,
                    state.source_version,
                    state.window_start,
                    cursor_value.created_date if cursor_value else None,
                    cursor_value.unique_key if cursor_value else None,
                    state.complete,
                    state.reconciled,
                ),
            )

    def sync_open(self, seen: dict[str, tuple[str, bool]], checked_at: str) -> None:
        """Record what a run saw: `{unique_key: (created_date, is_open)}`.

        Open requests are added or refreshed; requests seen closed leave the list.
        """
        opened = [(key, created, checked_at) for key, (created, is_open) in seen.items() if is_open]
        closed = [key for key, (_created, is_open) in seen.items() if not is_open]
        with self._connect() as connection, connection.cursor() as cursor:
            if opened:
                cursor.executemany(
                    "INSERT INTO pipeline.open_requests "
                    "(unique_key, created_date, last_checked_at) "
                    "VALUES (%s, %s, %s) ON CONFLICT (unique_key) DO UPDATE SET "
                    "created_date = EXCLUDED.created_date, "
                    "last_checked_at = EXCLUDED.last_checked_at",
                    opened,
                )
            if closed:
                cursor.execute(
                    "DELETE FROM pipeline.open_requests WHERE unique_key = ANY(%s)", (closed,)
                )

    def mark_checked(self, keys: list[str], checked_at: str) -> None:
        """Move keys that were looked up but not returned to the back of the queue."""
        if not keys:
            return
        with self._connect() as connection, connection.cursor() as cursor:
            cursor.execute(
                "UPDATE pipeline.open_requests SET last_checked_at = %s WHERE unique_key = ANY(%s)",
                (checked_at, list(keys)),
            )

    def stale_open(self, before: str, since: str, limit: int) -> list[str]:
        """Open requests created in `[since, before)`, least recently checked first."""
        with self._connect() as connection, connection.cursor() as cursor:
            cursor.execute(
                "SELECT unique_key FROM pipeline.open_requests "
                "WHERE created_date >= %s AND created_date < %s "
                "ORDER BY last_checked_at, created_date, unique_key LIMIT %s",
                (since, before, limit),
            )
            return [row[0] for row in cursor.fetchall()]

    def record_run(self, values: dict[str, Any]) -> None:
        values = dict(values)
        for key in ("cursor_before", "cursor_after"):
            values[key] = _format_cursor(values.get(key))
        columns = ", ".join(values)
        placeholders = ", ".join(["%s"] * len(values))
        with self._connect() as connection, connection.cursor() as cursor:
            cursor.execute(
                f"INSERT INTO pipeline.ingestion_runs ({columns}) VALUES ({placeholders})",
                tuple(values.values()),
            )
