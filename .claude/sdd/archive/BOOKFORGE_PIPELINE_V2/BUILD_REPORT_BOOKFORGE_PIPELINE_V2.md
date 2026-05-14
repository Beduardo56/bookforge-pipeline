# BUILD REPORT: BookForge Pipeline V2 — Event-Driven Medallion

## Metadata

| Attribute | Value |
|-----------|-------|
| **Feature** | BOOKFORGE_PIPELINE_V2 |
| **Date** | 2026-05-13 |
| **DESIGN** | [DESIGN_BOOKFORGE_PIPELINE_V2.md](../features/DESIGN_BOOKFORGE_PIPELINE_V2.md) |
| **Status** | Shipped 2026-05-14 |
| **Tests** | 77/77 passing |

---

## Summary

Full rewrite from AWS-heavy V1 (LocalStack + SQS + Terraform + K8s) to open-source V2 (MinIO + Redis Streams + Docker Compose). Scatter-gather medallion pipeline with stateless parallel workers.

---

## Files Created / Modified

| File | Action |
|------|--------|
| `compose.yaml` | Rewrite — MinIO, Redis, workers, Mailhog; removed LocalStack |
| `Dockerfile.airflow` | New — extends apache/airflow:2.9.3 with data deps |
| `Makefile` | Rewrite — dev-up, download, query, inspect targets |
| `.env.example` | Rewrite — MinIO/Redis/LLM/SMTP vars |
| `pyproject.toml` | Modified — added `redis>=5.0.0`, `duckdb>=0.9.0`; updated dev deps |
| `src/data_foundry/config.py` | Rewrite — removed SQS/DynamoDB/RUN_ID; added REDIS_URL |
| `src/data_foundry/workers/__init__.py` | New — package init |
| `src/data_foundry/workers/bronze_worker.py` | New — stateless Redis XREADGROUP consumer, SHA-256 hash |
| `src/data_foundry/workers/silver_worker.py` | New — stateless Redis XREADGROUP consumer, calls s03–s06 |
| `src/data_foundry/scripts/s01_download.py` | Modified — argparse --mode/--limit, per-code catalog/{code}.json |
| `src/data_foundry/scripts/s03_describe.py` | Modified — per-doc silver/{code}/description.json in single-code mode |
| `src/data_foundry/scripts/s04_translate.py` | Modified — per-doc silver/{code}/translation.json in single-code mode |
| `src/data_foundry/scripts/s05_translate_descriptions.py` | Modified — per-doc silver/{code}/desc_translation.json |
| `src/data_foundry/scripts/s06_covers.py` | Modified — per-doc silver/{code}/cover.png in single-code mode |
| `src/data_foundry/scripts/quality/run_silver_checks.py` | Rewrite — `build_silver_documents()` callable by DAG |
| `src/data_foundry/scripts/s07_localized_catalog.py` | Rewrite — reads per-doc translation.json, falls back to batch |
| `src/data_foundry/scripts/s08_universal_metadata.py` | Rewrite — reads per-doc cover.png, catalog/{code}.json |
| `dags/bookforge_transform.py` | New — unified scatter-gather DAG |
| `tests/test_workers.py` | New — bronze/silver worker unit tests |
| `tests/test_transform_dag.py` | New — DAG task unit tests (detect, reduce, sensor) |
| `tests/test_fanout.py` | Updated — replaced SQS dispatch tests with Redis Stream tests |

## Files Deleted

| File | Reason |
|------|--------|
| `dags/bookforge_pipeline.py` | Replaced by bookforge_transform.py |
| `dags/bookforge_ingest.py` | Sensor is now inside bookforge_transform.py |
| `src/data_foundry/scripts/silver_worker.py` | Replaced by workers/silver_worker.py |
| `src/data_foundry/scripts/dispatch.py` | Logic in publish_bronze_jobs DAG task |
| `src/data_foundry/scripts/registry/update_run.py` | No DynamoDB |
| `src/data_foundry/scripts/quality/run_bronze_checks.py` | Logic in bronze_reduce DAG task |
| `src/data_foundry/scripts/quality/run_gold_checks.py` | Logic in gold_assemble DAG task |
| `infra/` | No Terraform |
| `k8s/` | No Kubernetes |

---

## Test Results

```
77 passed in 0.80s
```

| Test File | Tests | Focus |
|-----------|-------|-------|
| `test_workers.py` | 11 | Bronze/silver worker logic, Redis protocol |
| `test_transform_dag.py` | 12 | detect_new_pdfs, reduce logic, sensors |
| `test_fanout.py` | 7 | Redis scatter-gather publish, consumer groups |
| `test_quality.py` | 14 | Pydantic validation, quarantine |
| `test_storage.py` | 13 | LocalStorageClient, get_storage_client |
| `test_outputs.py` | 20 | End-to-end pipeline output files |

---

## Architecture Delivered

```
make download (any process)
  → MinIO bronze/pdfs/{code}.pdf + bronze/catalog/{code}.json

Airflow DAG bookforge_transform (*/2 * * * *)
  detect_new_pdfs → route → publish_bronze_jobs
    → bronze-workers (×K, XREADGROUP) → hash.json
  wait_bronze_results (5min sensor) → bronze_reduce (dedup, quarantine, email)
    → publish_silver_jobs
      → silver-workers (×N, XREADGROUP) → description/translation/cover per-doc
  wait_silver_results (30min sensor) → silver_reduce (Pydantic, documents.jsonl)
    → gold_assemble → localized_catalog.parquet + universal_metadata.parquet

make query → DuckDB over MinIO Parquet
```

---

## Key Design Decisions Implemented

1. **LocalExecutor** — no CeleryExecutor, no airflow-worker service. Redis is solely for Streams.
2. **Per-doc file layout** — zero write contention between parallel workers. Reduce tasks are single-threaded.
3. **soft_fail sensor + NONE_FAILED_MIN_ONE_SUCCESS** — pipeline never hangs; worker crashes → quarantine + email.
4. **Dual-mode scripts (s03–s06)** — single-DOCUMENT_CODES → per-doc output; no DOCUMENT_CODES → batch mode for local dev.
5. **Fallback reads** — s07/s08 read per-doc files first, fall back to batch shared files (backward compat).

---

## Usage

```bash
# Start full stack
make dev-up

# Populate bronze
make download

# Scale silver workers
docker compose up --scale silver-worker=3

# Query gold outputs
make query

# Run tests
make test
```

---

## Next Step

**Ready for:** `/ship .claude/sdd/features/DESIGN_BOOKFORGE_PIPELINE_V2.md`
