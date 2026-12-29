.PHONY: up init demo test down logs shell demo-pipeline flink-up flink-test

# Bring up the single-node stack (Redpanda, ClickHouse, MinIO, bucket, app).
up:
	docker compose up -d --build
	@echo "waiting for services to become healthy..."
	@docker compose ps

# Create the canonical demo topic + Iceberg table (CH tables come from init.sql).
init:
	docker compose exec -T app python scripts/bootstrap.py

# Phase 1 acceptance: the three correctness tests must go green.
demo test:
	docker compose exec -T app pytest -v

# Run the canonical pipeline live (generate -> land -> seam query) for a demo.
demo-pipeline:
	docker compose exec -T app python -m streaming_lab.events.generator -n 100000
	docker compose exec -T app python -m streaming_lab.lake.landing_job --idle-exit-ms 5000
	docker compose exec -T app python -m streaming_lab.query.service --once

# Flink scenarios: a separate image and only the services they need.
flink-up:
	docker compose --profile flink up -d --build flink

# One pytest process per file: the JVM that PyFlink starts grows with every job
# start (see docs/FINDINGS.md), so each file gets a fresh one.
flink-test:
	@set -e; for f in tests_flink/test_*.py; do \
		docker compose --profile flink exec -T flink pytest $$f -v; \
	done

down:
	docker compose --profile flink down -v

logs:
	docker compose logs -f

shell:
	docker compose exec app bash
