"""The ingestion run's quality gate, kept out of the DAG so it is tested without Airflow."""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any


def reject_problem(stats: Mapping[str, Any], max_ratio: float) -> str | None:
    """Return why the run should fail, or None when its reject ratio is within the limit.

    `fetched` counts every row the run read, from the refresh window and from
    reconciliation, so a run that only reconciled is still checked.
    """
    fetched = stats["fetched"]
    if fetched == 0:
        return None
    ratio = stats["dead_lettered"] / fetched
    if ratio > max_ratio:
        return f"{ratio:.0%} of records were rejected (limit {max_ratio:.0%})"
    return None
