.PHONY: dev down logs produce consume lake flow \
        dbt-run dbt-test dbt-snapshot dbt-freshness \
        test test-unit test-integration test-e2e \
        demo seed lint

# ── Infrastructure ────────────────────────────────────────────────────────
dev:
	docker compose up -d
	@echo ""
	@echo "  Services:"
	@echo "    Kafka UI        → http://localhost:8080"
	@echo "    Schema Registry → http://localhost:8081"
	@echo "    Flink UI        → http://localhost:8082"
	@echo "    Prometheus      → http://localhost:9090"
	@echo "    Grafana         → http://localhost:3001  (admin/jobtracker)"
	@echo "    API             → http://localhost:8000/docs  (after make api)"
	@echo ""

down:
	docker compose down

logs:
	docker compose logs -f

# ── API ───────────────────────────────────────────────────────────────────
api:
	uvicorn api.main:app --reload --port 8000

worker:
	celery -A api.workers.tasks worker --loglevel=info

# ── Phase 1: Ingestion ────────────────────────────────────────────────────
produce:
	python -m ingestion.producer

consume:
	python -m ingestion.consumer

# ── Phase 2: Lake + dbt ───────────────────────────────────────────────────
lake:
	python -m storage.lake

dbt-run:
	cd dbt && dbt run --profiles-dir . --project-dir .

dbt-test:
	cd dbt && dbt test --profiles-dir . --project-dir .

dbt-snapshot:
	cd dbt && dbt snapshot --profiles-dir . --project-dir .

dbt-freshness:
	cd dbt && dbt source freshness --profiles-dir . --project-dir .

# ── Phase 3: Streaming ────────────────────────────────────────────────────
streaming:
	python -m streaming.flink.hiring_signals

dlq-stats:
	python -m streaming.dlq stats

dlq-replay:
	python -m streaming.dlq replay

# ── Full pipeline (all phases) ────────────────────────────────────────────
flow:
	python -m orchestration.flows

# ── Testing ───────────────────────────────────────────────────────────────
test:
	pytest tests/ -v

test-unit:
	pytest tests/ -v -m "not integration and not e2e"

test-integration:
	pytest tests/integration/ -v

test-e2e:
	@echo "E2E tests require live Docker stack (make dev first)"
	pytest tests/ -v -m e2e

test-fast:
	pytest tests/ -q --tb=short

# ── Demo ──────────────────────────────────────────────────────────────────
demo:
	python demo.py

# ── Seed (direct DB inserts for smoke testing) ────────────────────────────
seed:
	python -m tests.seed

# ── Lint ──────────────────────────────────────────────────────────────────
lint:
	python -m py_compile ingestion/**/*.py api/**/*.py streaming/**/*.py observability/*.py
	@echo "Syntax check passed"
