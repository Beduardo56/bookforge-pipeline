# BookForge Pipeline

Data pipeline that ingests and enriches documents from [Domínio Público](https://dominiopublico.mec.gov.br), Brazil's public domain digital library, producing two queryable gold datasets via a Medallion Architecture.

---

## Quick Start

```bash
# 1. Install dependencies
make setup

# 2. Configure environment
cp .env.example .env
# Set LLM_API_KEY (OpenAI key or "ollama" for local)

# 3. Run the full pipeline
make run

# 4. Validate outputs
make test
```

`make run` runs all stages sequentially against the local filesystem — no Docker Compose or external services required. Outputs land in `data/gold/`.

---

## Architecture

The pipeline has two execution modes that share the same codebase:

- **Sequential mode** (`make run`) — all stages run in-process, local filesystem, no services needed
- **Event-driven mode** (`make dev-up`) — Airflow orchestrates parallel workers via Redis Streams

### Medallion Layers

```
┌─────────────────────────────────────────────────────────────────┐
│  INGEST  (make download / make run)                             │
│                                                                 │
│  s01_download ──► bronze/pdfs/{code}.pdf                        │
│                   bronze/catalog/{code}.json                    │
│                   bronze/catalog_raw.json                       │
└──────────────────────────────┬──────────────────────────────────┘
                               │ new PDFs detected
                               ▼
┌─────────────────────────────────────────────────────────────────┐
│  BRONZE LAYER                                                   │
│                                                                 │
│  s02_hash ──► SHA-256 per PDF ──► silver/hashes.json           │
│  bronze_checks: ≥10 PDFs present                                │
└──────────────────────────────┬──────────────────────────────────┘
                               │
                               ▼
┌─────────────────────────────────────────────────────────────────┐
│  SILVER LAYER  (LLM enrichment)                                 │
│                                                                 │
│  s03_describe ──► silver/{code}/description.json               │
│  s04_translate ──► silver/{code}/translation.json              │
│  s05_translate_descriptions ──► silver/{code}/desc_translation  │
│  s06_covers ──► silver/{code}/cover.png                        │
│                                                                 │
│  silver_checks ──► Pydantic validation                          │
│                    quarantine on failure                        │
│                    silver/documents.jsonl  (accumulative)       │
└──────────────────────────────┬──────────────────────────────────┘
                               │
                               ▼
┌─────────────────────────────────────────────────────────────────┐
│  GOLD LAYER  (query-ready output)                               │
│                                                                 │
│  s07 ──► gold/localized_catalog.json + .parquet                │
│  s08 ──► gold/universal_metadata.json + .parquet               │
│          gold/books.parquet  (merged, single file)             │
│                                                                 │
│  gold_checks ──► ID consistency gate ──► quality_report.json   │
│  snapshot ──► gold/runs/{run_id}/  (versioned, immutable)      │
└─────────────────────────────────────────────────────────────────┘
```

### Event-Driven Mode: Scatter-Gather with Redis Streams

When running with `make dev-up`, the Airflow DAG (`bookforge_transform`) replaces the sequential runner. It triggers every 2 minutes and uses a scatter-gather pattern to process documents in parallel:

```
detect_new_pdfs
      │
      ▼  XADD bronze:jobs — one message per document
┌─────────────────────────┐
│  bronze-worker × N      │  XREADGROUP (exactly-once)
│  SHA-256 hash           │  HSET bronze:results:{run_id}
└─────────────────────────┘
      │
      ▼  PythonSensor polls HLEN until N results
bronze_reduce — dedup by hash, quarantine failures
      │
      ▼  XADD silver:jobs
┌─────────────────────────┐
│  silver-worker × N      │  describe + translate + covers
│  per-doc enrichment     │  HSET silver:results:{run_id}
└─────────────────────────┘
      │
      ▼  PythonSensor polls HLEN until N results
silver_reduce — Pydantic validation, merge into documents.jsonl
      │
      ▼
gold_assemble — s07 + s08 + books.parquet + versioned snapshot
```

Each worker writes to its own namespace (`silver/{code}/`), so there is no write contention between parallel workers — no locking required.

---

## Output Datasets

| File | Description |
|------|-------------|
| `gold/localized_catalog.json` | Work ID, author, title and description in PT/EN/ES/FR |
| `gold/universal_metadata.json` | Work ID, SHA-256 hash, cover path, accesses, file size, category, year |
| `gold/localized_catalog.parquet` | Parquet version of localized catalog |
| `gold/universal_metadata.parquet` | Parquet version of universal metadata |
| `gold/books.parquet` | Single merged Parquet joining both datasets on ID |
| `gold/runs/{run_id}/` | Immutable snapshot of each run's gold output |

### Querying with DuckDB

```bash
make query-local
```

```python
import duckdb

# All books with multilingual titles
duckdb.sql("""
    SELECT id, "title.pt", "title.en", author, year, category
    FROM read_parquet('data/gold/books.parquet')
    ORDER BY year DESC
    LIMIT 10
""")

# Compare two historical runs
duckdb.sql("""
    SELECT a.id, a."title.pt"
    FROM read_parquet('data/gold/runs/20250510_abc12345/localized_catalog.parquet') a
    LEFT JOIN read_parquet('data/gold/runs/20250513_def67890/localized_catalog.parquet') b
      ON a.id = b.id
    WHERE b.id IS NULL  -- books present in old run but missing in new
""")
```

---

## Design Decisions

### 1. Medallion Architecture with Pydantic Enforcement

Each layer has a distinct purpose and schema contract:

| Layer | Purpose | Enforcement |
|-------|---------|-------------|
| Bronze | Raw ingestion — exactly as scraped | None (immutable) |
| Silver | Validated + enriched | `SilverDocument` (Pydantic) |
| Gold | Query-ready output | `GoldLocalizedCatalog`, `GoldUniversalMetadata` |

The boundary between Silver and Gold is `documents.jsonl` — a validated, accumulated record of every document that passed quality checks across all runs.

### 2. Scatter-Gather with Redis Streams

Each layer publishes one `XADD` message per document. Workers consume via `XREADGROUP` (exactly-once delivery per consumer group). Results are reported to a shared Redis Hash (`HSET {layer}:results:{run_id}`), which the Airflow sensor polls via `HLEN`. This decouples producers from consumers and allows independent scaling per layer.

The Airflow sensor uses `mode="reschedule"` to avoid holding worker slots while waiting, and `soft_fail=True` so a timeout produces a SKIPPED task rather than blocking the pipeline. `TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS` on reduce tasks allows the pipeline to continue with partial results.

### 3. Per-Document File Layout

Workers write to `{layer}/{code}/filename` rather than to a shared file. This eliminates write contention entirely — no locking, no coordination between workers. Reduce tasks aggregate at the end of each layer. The tradeoff is more objects in storage, but at this scale it's negligible.

### 4. Fail-Soft Quality Gates

`bronze_reduce` detects SHA-256 duplicates before they enter Silver. `silver_reduce` runs Pydantic validation on each document — failures go to `{layer}/quarantine/{code}.json` and trigger an email alert. A pipeline that delivers 9 out of 10 documents with a quality report is better than a crashed pipeline.

### 5. Accumulative `documents.jsonl`

Silver's `documents.jsonl` is never overwritten — each run merges new documents by ID into the existing file. This means the gold output always reflects the complete corpus processed across all runs, not just the latest batch.

### 6. Versioned Gold Snapshots

After each successful gold assembly, all gold files are copied to `gold/runs/{run_id}/`. The `gold/runs/_index.json` maintains a registry of all runs. The files at `gold/localized_catalog.json` always reflect the latest state; the versioned paths are immutable. Re-runs never destroy previous outputs.

### 7. Storage Abstraction

A `StorageClient` Protocol with two implementations — `LocalStorageClient` (filesystem) and `S3StorageClient` (boto3 + MinIO) — is selected at runtime via `STORAGE_BACKEND=local|s3`. All pipeline code is storage-agnostic. Switching from local dev to MinIO requires only an env var change.

### 8. LLM Rate Limiting

`s03_describe.py` uses a token-bucket (`_TokenBucket`) to enforce `LLM_RATE_LIMIT_RPM`. In worker mode, each worker runs its own bucket — the effective aggregate rate is `N_workers × RPM`. Adjust `LLM_RATE_LIMIT_RPM` accordingly when scaling.

### 9. Anti-Bot Scraping

`s01_download.py` uses `curl-cffi` with `impersonate="chrome"` as the primary fetcher. If the response contains a challenge page, it falls back to Playwright headless. Incremental mode (`--mode incremental`) skips codes already present in MinIO, so re-runs only fetch new documents.

---

## Target Areas

| # | Area | Implementation |
|---|------|----------------|
| 1 | **Event-Driven Pipeline** | Airflow DAG polls for new PDFs every 2 min; Redis Streams scatter-gather per layer; `PythonSensor` with `mode="reschedule"` |
| 2 | **Data Architecture** | Bronze/Silver/Gold Medallion; Pydantic schemas; two JSON+Parquet output datasets; single merged `books.parquet` |
| 3 | **Versioning** | `gold/runs/{run_id}/` immutable snapshots per run; `_index.json` run registry; accumulative `documents.jsonl` across runs |
| 4 | **Scalability** | `docker compose up --scale silver-worker=8`; per-doc parallelism with no locks; token-bucket rate limiting; dynamic pagination |
| 5 | **Data Quality** | SHA-256 deduplication in `bronze_reduce`; Pydantic quarantine in `silver_reduce`; ID consistency gate; email alerts via Mailhog |

---

## Event-Driven Stack

```bash
make dev-up
```

| Service | URL | Credentials |
|---------|-----|-------------|
| Airflow | http://localhost:8080 | admin / admin |
| MinIO | http://localhost:9001 | minioadmin / minioadmin |
| Mailhog | http://localhost:8025 | — |

```bash
# Download PDFs into MinIO bronze bucket
make download

# Scale workers for throughput
docker compose up -d --scale bronze-worker=2 --scale silver-worker=4

# Query gold outputs on MinIO
make query

# Tear down (removes volumes)
make dev-down
```

---

## Make Targets

| Target | Description |
|--------|-------------|
| `make run` | Full pipeline, local filesystem, no services needed |
| `make test` | Validate all outputs against schema |
| `make setup` | Install Python dependencies (`uv sync`) |
| `make dev-up` | Start full event-driven stack |
| `make dev-down` | Stop and remove all containers and volumes |
| `make build` | Build bronze-worker and silver-worker Docker images |
| `make download` | Incremental scrape — skip already-downloaded codes |
| `make download-all` | Re-scrape from scratch |
| `make hash` | Compute SHA-256 hashes |
| `make describe` | Run LLM descriptions |
| `make translate` | Translate titles |
| `make translate-descriptions` | Translate descriptions |
| `make covers` | Extract cover PNGs |
| `make quality-silver` | Build `documents.jsonl` with Pydantic validation |
| `make localized-catalog` | Assemble `localized_catalog.json` + Parquet |
| `make universal-metadata` | Assemble `universal_metadata.json` + Parquet |
| `make query` | DuckDB query over MinIO Parquet (event-driven mode) |
| `make query-local` | DuckDB query over local Parquet (`make run` mode) |
| `make lint` | Ruff check + format |

---

## Configuration

| Variable | Default | Description |
|----------|---------|-------------|
| `STORAGE_BACKEND` | `local` | `local` = `data/` filesystem; `s3` = MinIO/S3 |
| `BOOK_LIMIT` | `10` | Number of books to scrape per run |
| `LLM_BASE_URL` | `http://localhost:11434/v1` | OpenAI-compatible endpoint |
| `LLM_API_KEY` | `ollama` | `sk-...` for OpenAI, `ollama` for local |
| `LLM_MODEL` | `llama3.2:3b` | Model name |
| `LLM_RATE_LIMIT_RPM` | `10` | Max LLM requests per minute per worker |
| `REDIS_URL` | `redis://localhost:6379/1` | Redis connection (event-driven mode) |
| `S3_BUCKET_BRONZE` | `bookforge-bronze` | MinIO/S3 bucket |
| `AWS_ENDPOINT_URL` | — | `http://localhost:9000` for MinIO |
| `AIRFLOW_ALERT_EMAIL` | `ops@bookforge.local` | Quality alert recipient |

---

## Project Structure

```
bookforge-pipeline/
├── src/data_foundry/
│   ├── config.py                          env vars
│   ├── main.py                            sequential runner (make run)
│   ├── models/
│   │   ├── silver.py                      SilverDocument (Pydantic)
│   │   └── gold.py                        GoldLocalizedCatalog, GoldUniversalMetadata
│   ├── storage/
│   │   ├── client.py                      LocalStorageClient + S3StorageClient
│   │   └── __init__.py                    get_storage_client() factory
│   ├── workers/
│   │   ├── bronze_worker.py               Redis Stream consumer: hash PDFs
│   │   └── silver_worker.py               Redis Stream consumer: describe/translate/covers
│   └── scripts/
│       ├── s01_download.py                scrape + download PDFs
│       ├── s02_hash.py                    SHA-256 hashes
│       ├── s03_describe.py                LLM vision descriptions
│       ├── s04_translate.py               translate titles (EN/ES/FR)
│       ├── s05_translate_descriptions.py  translate descriptions
│       ├── s06_covers.py                  extract cover PNGs (PyMuPDF)
│       ├── s07_localized_catalog.py       gold localized JSON + Parquet
│       ├── s08_universal_metadata.py      gold universal JSON + Parquet
│       ├── quality/
│       │   ├── run_bronze_checks.py       validate PDF count
│       │   ├── run_silver_checks.py       Pydantic validation → documents.jsonl
│       │   └── run_gold_checks.py         ID consistency → quality_report.json
│       └── registry/
│           ├── snapshot_run.py            copy gold → runs/{run_id}/ + _index.json
│           └── update_run.py              write run summary metadata
├── dags/
│   └── bookforge_transform.py             Airflow DAG (event-driven mode)
├── tests/
│   ├── test_outputs.py                    end-to-end schema validation (make test)
│   ├── test_workers.py                    bronze/silver worker unit tests
│   ├── test_transform_dag.py              DAG task unit tests
│   ├── test_fanout.py                     Redis Streams scatter-gather tests
│   └── test_storage.py                    storage client tests
├── compose.yaml                           Airflow + Redis + MinIO + Workers + Mailhog
├── Dockerfile                             pipeline image (uv + playwright)
├── Dockerfile.airflow                     Airflow image with pipeline deps
├── Makefile
└── .env.example
```
