.PHONY: setup build run dev-up dev-down dev-clean download hash describe translate \
        translate-descriptions covers quality-silver localized-catalog \
        universal-metadata query query-local inspect-redis inspect-buckets \
        test lint

# ── Setup ────────────────────────────────────────────────────────────────────

setup:
	uv sync --group dev

# ── End-to-end run (local filesystem, no Docker Compose required) ────────────

run:
	STORAGE_BACKEND=local uv run python -m data_foundry.main

# ── Docker ───────────────────────────────────────────────────────────────────

build:
	docker compose build bronze-worker silver-worker

# ── Dev stack ────────────────────────────────────────────────────────────────

dev-up:
	docker compose up -d postgres redis minio minio-init
	@echo "Waiting for minio-init to finish..."
	docker compose wait minio-init
	docker compose up -d airflow-init
	@echo "Waiting for airflow-init to finish..."
	docker compose wait airflow-init
	docker compose up -d airflow-webserver airflow-scheduler bronze-worker silver-worker mailhog
	@echo ""
	@echo "Airflow UI  → http://localhost:8080  (admin/admin)"
	@echo "MinIO UI    → http://localhost:9001  (minioadmin/minioadmin)"
	@echo "Mailhog     → http://localhost:8025"

dev-down:
	docker compose down

dev-clean:
	docker compose down -v

# ── Ingest (run externally, drops PDFs into MinIO) ───────────────────────────

download:
	uv run python -m data_foundry.scripts.s01_download --mode incremental

download-all:
	uv run python -m data_foundry.scripts.s01_download --mode sequential

hash:
	uv run python -m data_foundry.scripts.s02_hash

# ── Standalone script targets (STORAGE_BACKEND=local, for local dev) ─────────

describe:
	uv run python -m data_foundry.scripts.s03_describe

translate:
	uv run python -m data_foundry.scripts.s04_translate

translate-descriptions:
	uv run python -m data_foundry.scripts.s05_translate_descriptions

covers:
	uv run python -m data_foundry.scripts.s06_covers

quality-silver:
	uv run python -m data_foundry.scripts.quality.run_silver_checks

localized-catalog:
	uv run python -m data_foundry.scripts.s07_localized_catalog

universal-metadata:
	uv run python -m data_foundry.scripts.s08_universal_metadata

# ── Query Gold outputs (DuckDB over MinIO Parquet) ───────────────────────────

query:
	@uv run python -c "\
import duckdb, os; \
endpoint = os.getenv('AWS_ENDPOINT_URL', 'http://localhost:9000').replace('http://', ''); \
conn = duckdb.connect(); \
conn.execute(\"\"\"INSTALL httpfs; LOAD httpfs; \
SET s3_endpoint='\"\"\" + endpoint + \"\"\"'; \
SET s3_access_key_id='minioadmin'; \
SET s3_secret_access_key='minioadmin'; \
SET s3_use_ssl=false; \
SET s3_url_style='path'\"\"\"); \
print('=== books (top 5) ==='); \
print(conn.execute(\"SELECT id, \\\"title.pt\\\", \\\"title.en\\\", author, year FROM read_parquet('s3://bookforge-gold/books.parquet') LIMIT 10\").df().to_string(index=False))"

query-local:
	@uv run python -c "\
import duckdb; \
print('=== books (top 5) ==='); \
print(duckdb.sql(\"SELECT id, \\\"title.pt\\\", \\\"title.en\\\", author, year FROM read_parquet('data/gold/localized_catalog.parquet') LIMIT 5\"))"

# ── Inspect services ─────────────────────────────────────────────────────────

inspect-redis:
	docker compose exec redis redis-cli -n 1 INFO keyspace

inspect-buckets:
	docker compose exec -T minio-init mc ls local/ 2>/dev/null || \
	  docker compose run --rm minio/mc mc ls local/

# ── Tests ─────────────────────────────────────────────────────────────────────

test:
	uv run pytest tests/ -v

# ── Lint ──────────────────────────────────────────────────────────────────────

lint:
	uv run ruff check --fix src/ tests/ dags/
	uv run ruff format src/ tests/ dags/
