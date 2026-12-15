.PHONY: install test replay-late-closure replay-check lint dashboard-check check pins-check compose-up compose-down e2e logs clean

install:
	python3 -m pip install -e .[dev]

test:
	python3 -m pytest

# Seeded replay of a request that closes after leaving the 7-day refresh window.
# Runs offline: no Kafka, Spark, Cassandra, Postgres or network.
replay-late-closure:
	python3 -m nyc311_stream.replay

# The replay must match the golden file; prints a diff and fails if it does not.
replay-check:
	python3 -m nyc311_stream.replay --check tests/golden/late_closure.json

lint:
	python3 -m ruff check .

dashboard-check:
	python3 -m compileall -q dashboard/app.py

# Every file that installs a package must pin the same version (spark/Dockerfile included).
pins-check:
	python3 scripts/check_pins.py

check: lint dashboard-check pins-check test replay-check

compose-up:
	docker compose up -d --build

compose-down:
	docker compose down

e2e:
	./scripts/e2e.sh

logs:
	docker compose logs -f --tail=100

clean:
	docker compose down -v
