# Local run: Spark (local mode) + Iceberg on disk + PostgreSQL 17 in Docker.
export JAVA_HOME ?= $(shell /usr/libexec/java_home -v 17 2>/dev/null)
PG_PORT ?= 54331

.PHONY: postgres data replay report test lint wheel

postgres:
	docker run -d --name tieout-pg -e POSTGRES_USER=tieout -e POSTGRES_PASSWORD=tieout \
	  -e POSTGRES_DB=tieout -p $(PG_PORT):5432 postgres:17-alpine

data:  # needs SEC_USER_AGENT="<name> <email>"
	uv run tieout fetch --first 2024q1 --last 2025q1
	uv run tieout land --fault 2024-05-15:shifted_columns --fault 2024-08-14:duplicated \
	  --fault 2024-11-13:truncated

replay:
	uv run tieout replay --every 5

report:
	uv run tieout report

test:
	TIEOUT_PG_TEST=postgresql://tieout:tieout@localhost:$(PG_PORT)/tieout_test uv run pytest -q

lint:
	uv run ruff check && uv run ruff format --check && uv run mypy
	cd infra/terraform && terraform fmt -check && terraform validate

wheel:  # what the Glue jobs install (--additional-python-modules)
	uv build --wheel
