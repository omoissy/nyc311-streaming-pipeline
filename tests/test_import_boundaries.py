"""The core library and the offline replay must import without the service drivers.

Drivers are imported where they are used, so `make replay-check` and these tests run
without Kafka, Postgres, Cassandra or Spark installed. A module-level driver import
anywhere in these modules fails this test.
"""

from __future__ import annotations

import subprocess
import sys

import pytest

DRIVERS = ("confluent_kafka", "psycopg2", "cassandra", "pyspark")
CORE_MODULES = (
    "nyc311_stream.config",
    "nyc311_stream.nyc311",
    "nyc311_stream.quality",
    "nyc311_stream.transform",
    "nyc311_stream.state",
    "nyc311_stream.producer",
    "nyc311_stream.replay",
)


@pytest.mark.parametrize("module", CORE_MODULES)
def test_core_module_imports_no_driver(module):
    code = (
        "import sys, importlib\n"
        f"importlib.import_module({module!r})\n"
        f"loaded = sorted(d for d in {DRIVERS!r} if d in sys.modules)\n"
        "print(','.join(loaded))\n"
    )
    result = subprocess.run(
        [sys.executable, "-c", code], capture_output=True, text=True, check=True
    )
    assert result.stdout.strip() == "", f"{module} imports {result.stdout.strip()} at load time"
