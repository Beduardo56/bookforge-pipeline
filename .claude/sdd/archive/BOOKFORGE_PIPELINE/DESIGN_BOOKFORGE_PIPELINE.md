# DESIGN: BookForge Pipeline — Tractian Data Foundry Challenge

> Technical architecture and implementation specification for the event-driven, medallion-based document ingestion pipeline.

## Metadata

| Attribute | Value |
|-----------|-------|
| **Feature** | BOOKFORGE_PIPELINE |
| **Date** | 2026-05-11 |
| **Author** | design-agent |
| **DEFINE** | [DEFINE_BOOKFORGE_PIPELINE.md](./DEFINE_BOOKFORGE_PIPELINE.md) |
| **Status** | Archived — Shipped 2026-05-14 (superseded by V2) |

---

## Architecture Overview

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                          LOCAL DEV (docker compose)                         │
│                                                                             │
│  ┌──────────────────────────────────────────────────┐                      │
│  │                AIRFLOW (LocalExecutor)            │                      │
│  │  scheduler + webserver  :8080                    │                      │
│  │  DAG: bookforge_pipeline                          │                      │
│  └──────────┬───────────────────────────────────────┘                      │
│             │  DockerOperator (local)                                        │
│             │  KubernetesPodOperator (prod/EKS)                              │
│             ▼                                                               │
│  ┌──────────────────────────────────────────────────┐                      │
│  │       bookforge/pipeline:latest (container)       │                      │
│  │  scripts/01_download  →  02_hash  →  03_describe  │                      │
│  │  04_translate  →  05_translate_desc  →  06_covers │                      │
│  │  07_localized_catalog  →  08_universal_metadata   │                      │
│  └──────────┬───────────────────────────────────────┘                      │
│             │  boto3 (AWS_ENDPOINT_URL=localstack:4566)                      │
│             ▼                                                               │
│  ┌──────────────────────────────────────────────────┐                      │
│  │                LOCALSTACK  :4566                  │                      │
│  │  S3: bookforge-bronze / silver / gold             │                      │
│  │  SQS: bronze-events / silver-events / dlq         │                      │
│  │  DynamoDB: bookforge-runs                         │                      │
│  │  Glue: bookforge_catalog (DB)                     │                      │
│  │  Athena: bookforge-workgroup                      │                      │
│  └──────────────────────────────────────────────────┘                      │
│                                                                             │
│  OLLAMA  :11434   ─── LLM_BASE_URL ───►  scripts/03, 04, 05                │
│  POSTGRES :5432   ─── Airflow metadata DB                                  │
└─────────────────────────────────────────────────────────────────────────────┘

┌─────────────────────────────────────────────────────────────────────────────┐
│                          MEDALLION DATA LAYERS                              │
│                                                                             │
│  BRONZE  s3://bookforge-bronze/{run_id}/                                   │
│    catalog_raw.json  metadata_raw.json  pdfs/{code}.pdf  _meta.json        │
│    ↓  Pydantic BronzeDocument validation                                   │
│                                                                             │
│  SILVER  s3://bookforge-silver/{run_id}/                                   │
│    documents.jsonl  hashes.jsonl  descriptions.jsonl  translations.jsonl   │
│    desc_translations.jsonl  covers/{code}.png                               │
│    quality_report.json  _quarantine.jsonl                                  │
│    ↓  Pydantic SilverDocument validation                                   │
│                                                                             │
│  GOLD    s3://bookforge-gold/{run_id}/                                     │
│    localized_catalog.json  localized_catalog.parquet                       │
│    universal_metadata.json  universal_metadata.parquet                     │
│    quality_report.json                                                     │
└─────────────────────────────────────────────────────────────────────────────┘

┌─────────────────────────────────────────────────────────────────────────────┐
│           AIRFLOW DAG: bookforge_pipeline  (PIPELINE_MODE=sequential)       │
│                          ← default, demo, small datasets →                  │
│                                                                             │
│  [download] ──► [notify_bronze] ──► [hash] ──► [quality_bronze]            │
│                                                        │                    │
│                                          ┌─────────────┴──────────┐        │
│                                     [describe]                [covers]      │
│                                          │                                  │
│                                     [translate]                             │
│                                          │                                  │
│                                  [translate_desc] ──────────────────┐       │
│                                                                      │       │
│                                                             [quality_silver] │
│                                                                      │       │
│                                                           [notify_silver]    │
│                                                                 │            │
│                                              ┌──────────────────┤            │
│                                  [assemble_localized]  [assemble_universal]  │
│                                              └──────────────────┘            │
│                                                        │                    │
│                                               [quality_gold]                │
│                                                        │                    │
│                                             [update_run_registry]           │
└─────────────────────────────────────────────────────────────────────────────┘

┌─────────────────────────────────────────────────────────────────────────────┐
│           AIRFLOW DAG: bookforge_pipeline  (PIPELINE_MODE=fanout)           │
│                    ← production, large datasets, EKS+KEDA →                 │
│                                                                             │
│  [download] ──► [notify_bronze] ──► [dispatch_silver]                      │
│                                             │                               │
│                                  SQS: silver-jobs queue                     │
│                                  ┌──────────┴──────────┐                   │
│                              msg:{code_1}          msg:{code_N}             │
│                                                                             │
│   KEDA watches queue depth → scales silver-worker Deployment (0 → N pods)  │
│   ┌────────────────────────────────────────────────────────────────────┐   │
│   │  silver-worker pod × N  (same bookforge/pipeline:latest image)     │   │
│   │   poll SQS → process 1 doc (describe + covers + translate) → S3   │   │
│   │   delete SQS message → poll next                                   │   │
│   └────────────────────────────────────────────────────────────────────┘   │
│                                             │                               │
│                                   [wait_for_silver]  ← PythonSensor        │
│                                   (polls queue: msgs + in-flight == 0)      │
│                                             │                               │
│                                    [quality_silver]                         │
│                                             │                               │
│                                   [notify_silver]                           │
│                                             │                               │
│                        ┌────────────────────┴────────────────────┐         │
│              [assemble_localized]                    [assemble_universal]   │
│                        └────────────────────┬────────────────────┘         │
│                                    [quality_gold]                           │
│                                    [update_run_registry]                    │
└─────────────────────────────────────────────────────────────────────────────┘
```

---

## Components

| Component | Purpose | Technology |
|-----------|---------|------------|
| **Airflow Scheduler + Webserver** | DAG orchestration, task dependency management, UI | Apache Airflow 2.9, LocalExecutor (dev) / KubernetesExecutor (prod) |
| **Pipeline Container** | Executes each of the 8 processing scripts | Python 3.12, `bookforge/pipeline:latest` Docker image |
| **StorageClient** | Abstracts local filesystem ↔ S3; scripts are storage-agnostic | boto3 + pathlib, env-var switched |
| **Pydantic Models** | Schema definitions + validation at Bronze/Silver/Gold boundaries | Pydantic v2 |
| **Quality Validator** | Validates records at layer transitions, writes quarantine + reports | Custom, uses Pydantic models |
| **LocalStack** | AWS service mock for local development | LocalStack Community `3.x` |
| **S3 (3 buckets)** | Medallion storage: bronze, silver, gold | AWS S3 / LocalStack |
| **SQS (5 queues + DLQ)** | Stage completion events (bronze/silver/gold) + per-doc job queues (silver-jobs, gold-jobs) | AWS SQS / LocalStack |
| **DynamoDB** | Run registry: run_id → status + S3 prefixes + stats | AWS DynamoDB / LocalStack |
| **Glue Data Catalog** | Schema registry for Gold Parquet tables | AWS Glue / LocalStack |
| **Athena** | Serverless SQL query layer over Gold Parquet | AWS Athena / LocalStack |
| **EKS (prod only)** | Kubernetes cluster for KubernetesPodOperator workers + KEDA-scaled silver-worker Deployment | AWS EKS, managed node group |
| **KEDA** | Kubernetes Event-Driven Autoscaler — scales `silver-worker` pods based on SQS queue depth | KEDA 2.x, `aws-sqs-queue` trigger |
| **silver-worker** | Fan-out worker: processes 1 document (describe + covers + translate) per SQS message | Same `bookforge/pipeline:latest` image, `silver_worker.py` entrypoint |
| **Ollama** | Local LLM server for describe + translate steps | `ollama/ollama`, `gemma4:e2b` model |
| **Terraform** | Infrastructure as Code for all AWS resources | Terraform ≥ 1.6, hashicorp/aws provider |

---

## Key Decisions

### Decision 1: Dual-Mode Operator Pattern (DockerOperator / KubernetesPodOperator)

| Attribute | Value |
|-----------|-------|
| **Status** | Accepted |
| **Date** | 2026-05-11 |

**Context:** The DAG must run locally (docker compose) without a Kubernetes cluster, but map cleanly to EKS in production. KubernetesPodOperator is the target; DockerOperator is needed for local dev.

**Choice:** A `make_pipeline_task()` factory function in the DAG creates either operator based on `AIRFLOW_OPERATOR_MODE=docker|kubernetes` env var. Same image (`bookforge/pipeline:latest`) is used in both modes. The factory is the only place that knows about the operator type — tasks themselves are oblivious.

**Rationale:** Both operators execute the same Docker image with the same env vars. The only difference is the runtime target. One env var switch gives a clean local → production path.

**Alternatives Rejected:**
1. `LocalExecutor` + Python callables — mixes orchestration and business logic; no container isolation
2. Hard-coded `KubernetesPodOperator` only — requires `kind` running locally, adds complexity to `make run`

**Consequences:**
- Local dev works with just Docker (no Kubernetes required)
- Production path is clearly documented and demonstrated via Terraform EKS definition

---

### Decision 2: StorageClient Abstraction

| Attribute | Value |
|-----------|-------|
| **Status** | Accepted |
| **Date** | 2026-05-11 |

**Context:** Scripts currently use `pathlib.Path` hardcoded to `data/`. They must work both locally (filesystem) and in containers targeting S3.

**Choice:** A `StorageClient` protocol with two implementations: `LocalStorageClient` (wraps `pathlib`) and `S3StorageClient` (wraps `boto3`). Selected via `STORAGE_BACKEND=local|s3` env var. All scripts call `storage.read_json()`, `storage.write_json()`, `storage.write_bytes()`, `storage.exists()`.

**Rationale:** Scripts keep their logic unchanged; only the I/O layer switches. `RUN_ID` is passed as env var; `StorageClient` builds the full path `{bucket}/{run_id}/{filename}`.

**Alternatives Rejected:**
1. `s3fs` / `fsspec` — adds abstraction layer but obscures boto3 retry logic
2. Mount S3 bucket as filesystem in container — operational complexity, not portable

**Consequences:**
- Standalone `make download` / `make hash` still work (STORAGE_BACKEND=local, no run_id prefix)
- All scripts become stateless: they take env vars, read from storage, write to storage

---

### Decision 3: Pydantic Quarantine (Fail-Soft Quality Gates)

| Attribute | Value |
|-----------|-------|
| **Status** | Accepted |
| **Date** | 2026-05-11 |

**Context:** A bad PDF download or LLM failure should not stop the entire pipeline. The challenge specifically mentions handling missing data, encoding issues, and duplicates.

**Choice:** `validate_layer(records, model_class)` attempts Pydantic validation on each record. Failures are written to `_quarantine.jsonl` with the error message. Valid records continue to the next layer. A `quality_report.json` is always written regardless of failures.

**Rationale:** Partial Gold output (18/20 books) is more valuable than a crashed pipeline (0/20). Quarantined records are preserved for debugging. The pipeline operator can inspect `_quarantine.jsonl` to understand exactly what failed.

**Alternatives Rejected:**
1. Fail-fast on first validation error — crashes entire run for one bad PDF
2. Skip validation entirely — produces undocumented garbage in Gold layer

**Consequences:**
- `quality_report.json` has `passed`, `failed`, `quarantined` counts per layer
- Pipeline always produces output; challenge test suite passes even if some books fail

---

### Decision 4: Parquet Dual Output

| Attribute | Value |
|-----------|-------|
| **Status** | Accepted |
| **Date** | 2026-05-11 |

**Context:** The challenge requires JSON outputs. We want to demonstrate data platform maturity with a queryable layer.

**Choice:** Scripts `07` and `08` write both `.json` (required) and `.parquet` (bonus). `pandas.DataFrame.to_parquet()` with `pyarrow` engine. Glue table definitions point to the Parquet files on S3.

**Rationale:** Zero pipeline cost — writing Parquet is one extra line after JSON assembly. Enables Athena SQL and DuckDB local queries. Shows awareness of columnar formats.

**Alternatives Rejected:**
1. Parquet only — breaks challenge spec requirement for JSON outputs
2. Delta Lake — significant overhead, overkill for 10–100 records

**Consequences:**
- `pyarrow` + `pandas` added to dependencies
- Glue crawler not needed — schema defined explicitly in `infra/glue.tf`

---

### Decision 5: run_id Versioning via S3 Prefix

| Attribute | Value |
|-----------|-------|
| **Status** | Accepted |
| **Date** | 2026-05-11 |

**Context:** Re-runs must not overwrite previous outputs. Need a versioning strategy that works across S3 and DynamoDB.

**Choice:** `run_id = f"{date.today():%Y%m%d}_{uuid4().hex[:8]}"` generated once by the Airflow DAG at trigger time, passed to all tasks via `op_kwargs` / env var. All S3 writes prefixed with `run_id`. DynamoDB `bookforge-runs` stores the registry. A special S3 object `s3://bookforge-gold/_latest_run_id` (plain text) is updated after each successful Gold write.

**Rationale:** S3 prefixes are immutable per run. UUID suffix prevents same-day collision. DynamoDB enables programmatic lookup of any historical run. The `_latest_run_id` object enables `make query` without knowing the run_id.

**Alternatives Rejected:**
1. Timestamps only — millisecond collisions possible under concurrent runs
2. Git commit SHA — not available in container context without extra tooling

**Consequences:**
- Athena queries need `WHERE run_id = '...'` or use `_latest_run_id` to filter
- Each run adds ~50–200 MB to S3 (PDFs + derived data)

---

### Decision 6: LocalStack for Full AWS Dev Parity

| Attribute | Value |
|-----------|-------|
| **Status** | Accepted |
| **Date** | 2026-05-11 |

**Context:** The challenge deliverable must work with `make run`. Real AWS would require credentials and incur cost. No-AWS mode would mean different code paths in dev vs prod.

**Choice:** LocalStack Community 3.x in docker compose. Terraform uses `endpoint_override` pointing to `http://localstack:4566`. boto3 uses `AWS_ENDPOINT_URL=http://localstack:4566`. Credentials are dummy (`test`/`test`). Glue and Athena use LocalStack's community-tier support (limited but sufficient for schema registration).

**Rationale:** Identical code path for S3, SQS, and DynamoDB between local and AWS. Terraform plan/apply tested locally. Engineers can iterate without AWS costs.

**Alternatives Rejected:**
1. Moto (Python mock) — only mocks at unit test level; no Terraform compatibility
2. Real AWS dev environment — costs money, requires IAM setup for every developer

**Consequences:**
- Glue/Athena in LocalStack Community have partial support; Athena queries won't execute locally, but the resource definitions (schema) are tested
- Real Athena queries require real AWS deployment

---

### Decision 7: Dual Execution Mode — Sequential vs Fan-out (PIPELINE_MODE)

| Attribute | Value |
|-----------|-------|
| **Status** | Accepted |
| **Date** | 2026-05-11 |

**Context:** The pipeline must demo with 10 documents (`make run`) but be architected for millions. The bottleneck at scale is the per-document LLM calls (describe + translate) running sequentially in a single pod — at 3M docs this takes weeks. A fundamentally different execution pattern is needed, but it must not break the simple local demo.

**Choice:** A `PIPELINE_MODE=sequential|fanout` env var controls two execution paths inside the same DAG:

- **`sequential`** (default): current behavior — 1 pod per stage processes all docs in a loop. No external dependencies. Works with `docker compose up`. For demos, CI, and small datasets.
- **`fanout`**: `dispatch_silver` task publishes one SQS message per document code. KEDA scales `silver-worker` pods (0 → `KEDA_MAX_REPLICAS`) based on SQS queue depth. Each pod processes 1 document. A `wait_for_silver` PythonSensor waits until queue drains to 0. Assembly (gold) always runs sequentially — it's a reduce step that needs all data.

Scripts support `DOCUMENT_CODES` env var (comma-separated list). When set, the script processes only those codes. When empty, processes all codes. This is how fan-out workers run the same script code in per-document mode.

**Rationale:** This is the MapReduce pattern applied to the pipeline:
- **Map** (fan-out): per-document LLM calls, cover extraction, translation — naturally parallel, embarrassingly so
- **Reduce** (sequential): quality gate, catalog assembly — require all records to be present

Scaling from 10 → 3M docs is purely a provisioning decision: set `PIPELINE_MODE=fanout`, `KEDA_MAX_REPLICAS=500`, and provision enough EKS nodes. Zero code changes.

**Alternatives Rejected:**
1. Always fan-out — requires Kubernetes running locally; `make run` would need `kind` setup
2. Airflow Dynamic Task Mapping only — creates thousands of Airflow task instances for large datasets, overwhelming the scheduler
3. Spark/EMR — correct tool for true data engineering at scale, but overkill for document enrichment with LLM calls; Spark doesn't help with LLM API rate limits

**Consequences:**
- `silver_worker.py` is a new entrypoint — thin wrapper that reads one SQS message and calls the three enrichment scripts for that code
- Scripts `03_describe.py`, `04_translate.py`, `05_translate_descriptions.py`, `06_covers.py` all respect `DOCUMENT_CODES` — no other changes needed
- KEDA must be installed in EKS cluster (`helm install keda kedacore/keda`)
- LocalStack supports SQS queue attributes — `wait_for_silver` sensor works locally too

**Scaling math (illustrative):**
```
3M documents, KEDA_MAX_REPLICAS=500, 5s per doc per worker:
  → 3M / 500 = 6000 docs per worker
  → 6000 × 5s = 30000s ≈ 8 hours (vs 173 days sequential)
  → With managed LLM API (Bedrock/OpenAI): further parallelism within each worker
```

---

## File Manifest

### Infrastructure (Terraform)

| # | File | Action | Purpose | Dependencies |
|---|------|--------|---------|--------------|
| 1 | `infra/main.tf` | Create | Provider config; LocalStack endpoint override via variable | None |
| 2 | `infra/variables.tf` | Create | `environment`, `localstack_endpoint`, bucket/queue names, EKS config | None |
| 3 | `infra/outputs.tf` | Create | Exports S3 URLs, SQS ARNs, DynamoDB table name, Athena workgroup | 4–10 |
| 4 | `infra/s3.tf` | Create | 3 buckets: bronze, silver, gold; 1 Athena results bucket | 1, 2 |
| 5 | `infra/sqs.tf` | Create | 5 queues: bronze-events, silver-events, gold-events, **silver-jobs** (fan-out), dlq | 1, 2 |
| 6 | `infra/dynamodb.tf` | Create | `bookforge-runs` table; PK=run_id | 1, 2 |
| 7 | `infra/glue.tf` | Create | Glue DB `bookforge_catalog`; 2 tables pointing to Gold Parquet | 1, 2, 4 |
| 8 | `infra/athena.tf` | Create | Athena workgroup `bookforge`; results bucket | 1, 2, 4 |
| 9 | `infra/eks.tf` | Create | EKS cluster, managed node group (t3.medium), IRSA setup | 1, 2, 10 |
| 10 | `infra/iam.tf` | Create | IAM roles: pipeline-runner (S3/SQS/DynamoDB), EKS node | 1, 2 |

### Kubernetes Manifests

| # | File | Action | Purpose | Dependencies |
|---|------|--------|---------|--------------|
| 11 | `k8s/namespace.yaml` | Create | `bookforge` namespace | None |
| 12 | `k8s/serviceaccount.yaml` | Create | IRSA-annotated service account for pod S3/SQS/DynamoDB access | 10, 11 |
| 13 | `k8s/keda-scaled-objects.yaml` | Create | KEDA `ScaledObject` for `silver-worker` Deployment; SQS trigger; min=0, max=`KEDA_MAX_REPLICAS` | 5, 11 |

### Airflow DAG

| # | File | Action | Purpose | Dependencies |
|---|------|--------|---------|--------------|
| 13 | `dags/bookforge_pipeline.py` | Create | Main DAG; `make_pipeline_task()` factory; all 10 tasks + SQS notifiers | 14–21 |

### Python Models

| # | File | Action | Purpose | Dependencies |
|---|------|--------|---------|--------------|
| 14 | `src/data_foundry/models/__init__.py` | Create | Re-exports BronzeDocument, SilverDocument, Gold models | 15–17 |
| 15 | `src/data_foundry/models/bronze.py` | Create | `BronzeDocument`, `BronzeMeta` dataclasses (no enforcement, just structure) | None |
| 16 | `src/data_foundry/models/silver.py` | Create | `SilverDocument` Pydantic model (strict); `SilverQualityReport` | None |
| 17 | `src/data_foundry/models/gold.py` | Create | `GoldLocalizedCatalog`, `GoldUniversalMetadata` Pydantic models | None |

### Storage Abstraction

| # | File | Action | Purpose | Dependencies |
|---|------|--------|---------|--------------|
| 18 | `src/data_foundry/storage/__init__.py` | Create | Exports `get_storage_client()` factory | 19 |
| 19 | `src/data_foundry/storage/client.py` | Create | `StorageClient` protocol; `LocalStorageClient`; `S3StorageClient` | None |

### Quality Layer

| # | File | Action | Purpose | Dependencies |
|---|------|--------|---------|--------------|
| 20 | `src/data_foundry/quality/__init__.py` | Create | Exports `validate_layer`, `QualityReport` | 21 |
| 21 | `src/data_foundry/quality/validator.py` | Create | `validate_layer()` → passes valid records, quarantines failures, writes report | 16, 17 |

### Fan-out Worker

| # | File | Action | Purpose | Dependencies |
|---|------|--------|---------|--------------|
| 22 | `src/data_foundry/scripts/dispatch.py` | Create | Reads `catalog_raw.json` from Bronze; publishes one SQS message per doc code to `silver-jobs` queue | 18, 22 |
| 23 | `src/data_foundry/scripts/silver_worker.py` | Create | Fan-out entrypoint; polls `silver-jobs` SQS queue; processes 1 doc (describe + covers + translate) per message | 18, 19, 22 |

### Updated Scripts

| # | File | Action | Purpose | Dependencies |
|---|------|--------|---------|--------------|
| 24 | `src/data_foundry/config.py` | Update | Add S3 config, `run_id` generation, `STORAGE_BACKEND` | None |
| 25 | `src/data_foundry/scripts/01_download.py` | Update | Replace `Path` writes with `StorageClient`; write to Bronze S3 prefix | 18, 24 |
| 26 | `src/data_foundry/scripts/02_hash.py` | Update | Read PDFs from Bronze S3; write `hashes.jsonl` to Silver | 18, 24 |
| 27 | `src/data_foundry/scripts/03_describe.py` | Update | Read PDFs from Bronze; add token-bucket rate limiter; respect `DOCUMENT_CODES` | 18, 24 |
| 28 | `src/data_foundry/scripts/04_translate.py` | Update | Read catalog from Bronze; write `translations.jsonl` to Silver; respect `DOCUMENT_CODES` | 18, 24 |
| 29 | `src/data_foundry/scripts/05_translate_descriptions.py` | Update | Read descriptions from Silver; write to Silver; respect `DOCUMENT_CODES` | 18, 24 |
| 30 | `src/data_foundry/scripts/06_covers.py` | Update | Read PDFs from Bronze; write cover PNGs to Silver S3; respect `DOCUMENT_CODES` | 18, 24 |
| 31 | `src/data_foundry/scripts/07_localized_catalog.py` | Update | Read Silver; write JSON + Parquet to Gold; validate GoldLocalizedCatalog | 17, 18, 21 |
| 32 | `src/data_foundry/scripts/08_universal_metadata.py` | Update | Read Silver; write JSON + Parquet to Gold; validate GoldUniversalMetadata | 17, 18, 21 |

### Project Files

| # | File | Action | Purpose | Dependencies |
|---|------|--------|---------|--------------|
| 33 | `Dockerfile` | Update | Add `boto3`, `pyarrow`, `pandas`; keep existing deps | None |
| 34 | `compose.yaml` | Update | Add `localstack`, `postgres`, `airflow-webserver`, `airflow-scheduler`, `airflow-init`; remove `pipeline` service | None |
| 35 | `pyproject.toml` | Update | Add `boto3`, `pyarrow`, `pandas`, `apache-airflow[docker]` | None |
| 36 | `Makefile` | Update | Add `dev-up`, `tf-init`, `tf-apply`, `tf-destroy`, `query` targets | None |
| 37 | `.env.example` | Update | Add `AWS_*`, `LOCALSTACK_*`, `RUN_ID`, `STORAGE_BACKEND`, `AIRFLOW_*`, `PIPELINE_MODE`, `KEDA_MAX_REPLICAS` vars | None |
| 38 | `README.md` | Create | Architecture diagram, setup instructions, design decisions, query examples, scaling guide | All |

### Tests

| # | File | Action | Purpose | Dependencies |
|---|------|--------|---------|--------------|
| 39 | `tests/test_outputs.py` | Update | Add Parquet validation, Pydantic schema checks against Gold outputs | 17 |
| 40 | `tests/test_quality.py` | Create | Unit tests for `validate_layer()`, quarantine behavior, quality report format | 21 |
| 41 | `tests/test_storage.py` | Create | Unit tests for `LocalStorageClient`; integration tests for `S3StorageClient` vs LocalStack | 19 |
| 42 | `tests/test_fanout.py` | Create | Unit tests for `dispatch.py` (SQS publish count), `silver_worker.py` (1 doc processing) | 22, 23 |

**Total Files:** 42 (22 new, 20 update)

---

## Code Patterns

### Pattern 1: StorageClient Protocol + Factory

```python
# src/data_foundry/storage/client.py
import json
import os
from pathlib import Path
from typing import Protocol, runtime_checkable

import boto3


@runtime_checkable
class StorageClient(Protocol):
    def read_json(self, key: str) -> dict | list: ...
    def write_json(self, key: str, data: dict | list) -> None: ...
    def write_bytes(self, key: str, data: bytes) -> None: ...
    def read_bytes(self, key: str) -> bytes: ...
    def exists(self, key: str) -> bool: ...
    def list_keys(self, prefix: str) -> list[str]: ...


class LocalStorageClient:
    def __init__(self, base_dir: Path, run_id: str | None = None):
        self._base = base_dir / run_id if run_id else base_dir
        self._base.mkdir(parents=True, exist_ok=True)

    def _path(self, key: str) -> Path:
        p = self._base / key
        p.parent.mkdir(parents=True, exist_ok=True)
        return p

    def read_json(self, key: str) -> dict | list:
        with open(self._path(key), encoding="utf-8") as f:
            return json.load(f)

    def write_json(self, key: str, data: dict | list) -> None:
        with open(self._path(key), "w", encoding="utf-8") as f:
            json.dump(data, f, ensure_ascii=False, indent=2)

    def write_bytes(self, key: str, data: bytes) -> None:
        self._path(key).write_bytes(data)

    def read_bytes(self, key: str) -> bytes:
        return self._path(key).read_bytes()

    def exists(self, key: str) -> bool:
        return self._path(key).exists()

    def list_keys(self, prefix: str) -> list[str]:
        return [str(p.relative_to(self._base)) for p in self._base.glob(f"{prefix}*")]


class S3StorageClient:
    def __init__(self, bucket: str, run_id: str | None = None):
        self._bucket = bucket
        self._prefix = f"{run_id}/" if run_id else ""
        endpoint = os.getenv("AWS_ENDPOINT_URL")
        self._s3 = boto3.client("s3", endpoint_url=endpoint)

    def _key(self, key: str) -> str:
        return f"{self._prefix}{key}"

    def read_json(self, key: str) -> dict | list:
        obj = self._s3.get_object(Bucket=self._bucket, Key=self._key(key))
        return json.loads(obj["Body"].read())

    def write_json(self, key: str, data: dict | list) -> None:
        body = json.dumps(data, ensure_ascii=False, indent=2).encode()
        self._s3.put_object(Bucket=self._bucket, Key=self._key(key), Body=body)

    def write_bytes(self, key: str, data: bytes) -> None:
        self._s3.put_object(Bucket=self._bucket, Key=self._key(key), Body=data)

    def read_bytes(self, key: str) -> bytes:
        obj = self._s3.get_object(Bucket=self._bucket, Key=self._key(key))
        return obj["Body"].read()

    def exists(self, key: str) -> bool:
        try:
            self._s3.head_object(Bucket=self._bucket, Key=self._key(key))
            return True
        except self._s3.exceptions.ClientError:
            return False

    def list_keys(self, prefix: str) -> list[str]:
        resp = self._s3.list_objects_v2(
            Bucket=self._bucket, Prefix=f"{self._prefix}{prefix}"
        )
        return [o["Key"].removeprefix(self._prefix) for o in resp.get("Contents", [])]


# src/data_foundry/storage/__init__.py
def get_storage_client(
    layer: str,  # "bronze" | "silver" | "gold"
    run_id: str | None = None,
) -> StorageClient:
    backend = os.getenv("STORAGE_BACKEND", "local")
    if backend == "s3":
        bucket = os.environ[f"S3_BUCKET_{layer.upper()}"]
        return S3StorageClient(bucket, run_id)
    base = Path(__file__).resolve().parents[3] / "data" / layer
    return LocalStorageClient(base, run_id)
```

---

### Pattern 2: Pydantic Quality Validator

```python
# src/data_foundry/quality/validator.py
import json
from datetime import UTC, datetime
from typing import Any, TypeVar

from pydantic import BaseModel, ValidationError

M = TypeVar("M", bound=BaseModel)


def validate_layer(
    records: list[dict],
    model_class: type[M],
    storage,
    quarantine_key: str = "_quarantine.jsonl",
    report_key: str = "quality_report.json",
) -> list[M]:
    valid: list[M] = []
    quarantine: list[dict] = []

    for record in records:
        try:
            valid.append(model_class.model_validate(record))
        except ValidationError as exc:
            quarantine.append({
                "record": record,
                "errors": exc.errors(include_url=False),
            })

    report = {
        "timestamp": datetime.now(UTC).isoformat(),
        "model": model_class.__name__,
        "total": len(records),
        "passed": len(valid),
        "failed": len(quarantine),
        "quarantined": len(quarantine),
    }
    storage.write_json(report_key, report)

    if quarantine:
        lines = "\n".join(json.dumps(q, ensure_ascii=False) for q in quarantine)
        storage.write_bytes(quarantine_key, lines.encode())

    return valid
```

---

### Pattern 3: DAG Task Factory (Dual-Mode)

```python
# dags/bookforge_pipeline.py
import os
from datetime import datetime, timedelta

from airflow.decorators import dag
from airflow.providers.docker.operators.docker import DockerOperator
from airflow.providers.cncf.kubernetes.operators.pod import KubernetesPodOperator

OPERATOR_MODE = os.getenv("AIRFLOW_OPERATOR_MODE", "docker")
PIPELINE_IMAGE = os.getenv("PIPELINE_IMAGE", "bookforge/pipeline:latest")


def make_pipeline_task(task_id: str, script_module: str, run_id: str, extra_env: dict = {}):
    env = {
        "RUN_ID": run_id,
        "STORAGE_BACKEND": os.getenv("STORAGE_BACKEND", "s3"),
        "S3_BUCKET_BRONZE": os.getenv("S3_BUCKET_BRONZE", "bookforge-bronze"),
        "S3_BUCKET_SILVER": os.getenv("S3_BUCKET_SILVER", "bookforge-silver"),
        "S3_BUCKET_GOLD": os.getenv("S3_BUCKET_GOLD", "bookforge-gold"),
        "AWS_ENDPOINT_URL": os.getenv("AWS_ENDPOINT_URL", ""),
        "AWS_ACCESS_KEY_ID": os.getenv("AWS_ACCESS_KEY_ID", "test"),
        "AWS_SECRET_ACCESS_KEY": os.getenv("AWS_SECRET_ACCESS_KEY", "test"),
        "AWS_DEFAULT_REGION": os.getenv("AWS_DEFAULT_REGION", "us-east-1"),
        "LLM_BASE_URL": os.getenv("LLM_BASE_URL", "http://ollama:11434/v1"),
        "LLM_MODEL": os.getenv("LLM_MODEL", "gemma4:e2b"),
        **extra_env,
    }

    if OPERATOR_MODE == "kubernetes":
        return KubernetesPodOperator(
            task_id=task_id,
            image=PIPELINE_IMAGE,
            cmds=["python", "-m", f"data_foundry.scripts.{script_module}"],
            namespace="bookforge",
            env_vars=env,
            service_account_name="bookforge-pipeline",
            get_logs=True,
            is_delete_operator_pod=True,
        )
    else:
        return DockerOperator(
            task_id=task_id,
            image=PIPELINE_IMAGE,
            command=f"python -m data_foundry.scripts.{script_module}",
            environment=env,
            docker_url="unix://var/run/docker.sock",
            network_mode="bookforge-pipeline_default",
            auto_remove="success",
        )


@dag(
    dag_id="bookforge_pipeline",
    schedule=None,
    start_date=datetime(2024, 1, 1),
    catchup=False,
    default_args={"retries": 2, "retry_delay": timedelta(minutes=3)},
    tags=["bookforge", "tractian"],
)
def bookforge_pipeline():
    from airflow.providers.amazon.aws.operators.sqs import SqsPublishOperator

    run_id = "{{ dag_run.conf.get('run_id', macros.ds_nodash(ds) ~ '_' ~ run_id[:8]) }}"

    # Bronze
    download = make_pipeline_task("download", "s01_download", run_id)
    notify_bronze = SqsPublishOperator(
        task_id="notify_bronze",
        sqs_queue="{{ var.value.SQS_BRONZE_URL }}",
        message_content='{"run_id": "' + run_id + '", "layer": "bronze", "status": "ready"}',
    )

    # Silver — hashing + quality
    hash_docs = make_pipeline_task("hash", "s02_hash", run_id)
    quality_bronze = make_pipeline_task("quality_bronze", "quality.run_bronze_checks", run_id)

    # Silver — parallel enrichment
    describe = make_pipeline_task("describe", "s03_describe", run_id)
    covers = make_pipeline_task("covers", "s06_covers", run_id)
    translate = make_pipeline_task("translate", "s04_translate", run_id)
    translate_desc = make_pipeline_task("translate_descriptions", "s05_translate_descriptions", run_id)

    # Silver — quality gate + event
    quality_silver = make_pipeline_task("quality_silver", "quality.run_silver_checks", run_id)
    notify_silver = SqsPublishOperator(
        task_id="notify_silver",
        sqs_queue="{{ var.value.SQS_SILVER_URL }}",
        message_content='{"run_id": "' + run_id + '", "layer": "silver", "status": "ready"}',
    )

    # Gold
    assemble_localized = make_pipeline_task("assemble_localized", "s07_localized_catalog", run_id)
    assemble_universal = make_pipeline_task("assemble_universal", "s08_universal_metadata", run_id)
    quality_gold = make_pipeline_task("quality_gold", "quality.run_gold_checks", run_id)
    update_registry = make_pipeline_task("update_run_registry", "registry.update_run", run_id)

    # Dependencies
    download >> notify_bronze >> hash_docs >> quality_bronze
    quality_bronze >> [describe, covers]
    describe >> translate >> translate_desc
    [translate_desc, covers] >> quality_silver >> notify_silver
    notify_silver >> [assemble_localized, assemble_universal]
    [assemble_localized, assemble_universal] >> quality_gold >> update_registry


bookforge_pipeline()
```

---

### Pattern 4: Script Refactor Template (StorageClient usage)

```python
# Example: updated 02_hash.py
import hashlib
import json
import os

from data_foundry.storage import get_storage_client

RUN_ID = os.getenv("RUN_ID")


def compute_sha256(data: bytes) -> str:
    sha = hashlib.sha256()
    sha.update(data)
    return sha.hexdigest()


def main():
    bronze = get_storage_client("bronze", RUN_ID)
    silver = get_storage_client("silver", RUN_ID)

    pdf_keys = bronze.list_keys("pdfs/")
    if not pdf_keys:
        raise RuntimeError("No PDFs in Bronze. Run download first.")

    hashes: dict[str, dict] = {}
    hash_to_files: dict[str, list[str]] = {}

    for key in sorted(pdf_keys):
        code = key.removeprefix("pdfs/").removesuffix(".pdf")
        data = bronze.read_bytes(key)
        h = compute_sha256(data)
        hashes[code] = {"sha256": h, "size_bytes": len(data)}
        hash_to_files.setdefault(h, []).append(code)

    duplicates = {h: codes for h, codes in hash_to_files.items() if len(codes) > 1}
    result = {
        "total_files": len(pdf_keys),
        "unique_hashes": len(hash_to_files),
        "duplicates": duplicates,
        "files": hashes,
    }
    silver.write_json("hashes.jsonl", result)
    print(f"Hashed {len(pdf_keys)} files. Duplicates: {len(duplicates)}")


if __name__ == "__main__":
    main()
```

---

### Pattern 5: Gold Parquet Output

```python
# In 07_localized_catalog.py — after assembling localized list
import pandas as pd

localized: list[dict] = [...]  # assembled records

# Required: JSON output
gold.write_json("localized_catalog.json", localized)

# Bonus: Parquet output for Athena
df = pd.json_normalize(localized)
parquet_bytes = df.to_parquet(index=False, engine="pyarrow")
gold.write_bytes("localized_catalog.parquet", parquet_bytes)

# Update latest pointer
gold_bucket = os.getenv("S3_BUCKET_GOLD", "bookforge-gold")
import boto3, os
s3 = boto3.client("s3", endpoint_url=os.getenv("AWS_ENDPOINT_URL"))
s3.put_object(
    Bucket=gold_bucket,
    Key="_latest_run_id",
    Body=RUN_ID.encode(),
)
```

---

### Pattern 6: Terraform LocalStack Provider

```hcl
# infra/main.tf
terraform {
  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 5.0"
    }
  }
}

provider "aws" {
  region                      = var.aws_region
  access_key                  = "test"
  secret_key                  = "test"
  skip_credentials_validation = true
  skip_metadata_api_check     = true
  skip_requesting_account_id  = true

  dynamic "endpoints" {
    for_each = var.localstack_endpoint != "" ? [1] : []
    content {
      s3       = var.localstack_endpoint
      sqs      = var.localstack_endpoint
      dynamodb = var.localstack_endpoint
      glue     = var.localstack_endpoint
      athena   = var.localstack_endpoint
      iam      = var.localstack_endpoint
    }
  }
}

# infra/variables.tf
variable "localstack_endpoint" {
  description = "Set to http://localhost:4566 for local dev; empty for real AWS"
  default     = "http://localhost:4566"
}
variable "aws_region" { default = "us-east-1" }
variable "environment" { default = "dev" }
```

---

### Pattern 7: Fan-out DAG (PIPELINE_MODE=fanout branch)

```python
# dags/bookforge_pipeline.py  — fanout branch inside bookforge_pipeline()
import os
from airflow.sensors.python import PythonSensor
import boto3

PIPELINE_MODE = os.getenv("PIPELINE_MODE", "sequential")

def _silver_queue_drained(**context) -> bool:
    sqs = boto3.client("sqs", endpoint_url=os.getenv("AWS_ENDPOINT_URL"))
    attrs = sqs.get_queue_attributes(
        QueueUrl=os.environ["SQS_SILVER_JOBS_URL"],
        AttributeNames=["ApproximateNumberOfMessages", "ApproximateNumberOfMessagesNotVisible"],
    )["Attributes"]
    return int(attrs["ApproximateNumberOfMessages"]) + int(attrs["ApproximateNumberOfMessagesNotVisible"]) == 0


def build_dag(run_id: str):
    # Bronze (always sequential — source website rate-limits anyway)
    download = make_pipeline_task("download", "s01_download", run_id)
    notify_bronze = ...  # SqsPublishOperator

    # Silver — conditional on PIPELINE_MODE
    if PIPELINE_MODE == "fanout":
        dispatch = make_pipeline_task("dispatch_silver", "dispatch", run_id)
        wait_workers = PythonSensor(
            task_id="wait_for_silver_workers",
            python_callable=_silver_queue_drained,
            poke_interval=15,       # check every 15s
            timeout=14400,          # 4h max (covers millions of docs)
            mode="reschedule",      # frees worker slot while waiting
        )
        download >> notify_bronze >> dispatch >> wait_workers >> quality_silver
    else:
        hash_docs = make_pipeline_task("hash", "s02_hash", run_id)
        quality_bronze = make_pipeline_task("quality_bronze", "quality.run_bronze_checks", run_id)
        describe = make_pipeline_task("describe", "s03_describe", run_id)
        covers = make_pipeline_task("covers", "s06_covers", run_id)
        translate = make_pipeline_task("translate", "s04_translate", run_id)
        translate_desc = make_pipeline_task("translate_desc", "s05_translate_descriptions", run_id)
        download >> notify_bronze >> hash_docs >> quality_bronze
        quality_bronze >> [describe, covers]
        describe >> translate >> translate_desc
        [translate_desc, covers] >> quality_silver

    # Gold (always sequential — reduce step needs all data)
    quality_silver >> notify_silver
    notify_silver >> [assemble_localized, assemble_universal]
    [assemble_localized, assemble_universal] >> quality_gold >> update_registry
```

---

### Pattern 8: silver_worker.py (Fan-out entrypoint)

```python
# src/data_foundry/scripts/silver_worker.py
"""
Fan-out worker: runs as a KEDA-scaled Deployment.
Each instance polls SQS silver-jobs queue and processes 1 document per message.
Same bookforge/pipeline:latest image — just a different entrypoint.
"""
import json
import os
import signal
import sys

import boto3

from data_foundry.storage import get_storage_client

SQS_URL = os.environ["SQS_SILVER_JOBS_URL"]
RUN_ID = os.environ["RUN_ID"]
_running = True


def _handle_sigterm(*_):
    global _running
    _running = False  # finish current doc, then exit cleanly
    print("SIGTERM received — finishing current document then stopping")


signal.signal(signal.SIGTERM, _handle_sigterm)


def process_document(code: str) -> None:
    os.environ["DOCUMENT_CODES"] = code
    # Reuse existing script logic via import (same process, no subprocess overhead)
    from data_foundry.scripts import s03_describe, s04_translate, s05_translate_descriptions, s06_covers
    s03_describe.main()
    s04_translate.main()
    s05_translate_descriptions.main()
    s06_covers.main()


def main():
    sqs = boto3.client("sqs", endpoint_url=os.getenv("AWS_ENDPOINT_URL"))
    print(f"silver-worker started | run_id={RUN_ID} | queue={SQS_URL}")

    while _running:
        resp = sqs.receive_message(
            QueueUrl=SQS_URL,
            MaxNumberOfMessages=1,
            WaitTimeSeconds=10,   # long-poll: blocks up to 10s if queue empty
        )
        messages = resp.get("Messages", [])
        if not messages:
            print("Queue empty — worker exiting (KEDA will scale to 0)")
            break

        msg = messages[0]
        body = json.loads(msg["Body"])
        code = body["code"]
        receipt = msg["ReceiptHandle"]

        print(f"Processing doc: {code}")
        try:
            process_document(code)
            sqs.delete_message(QueueUrl=SQS_URL, ReceiptHandle=receipt)
            print(f"Done: {code}")
        except Exception as exc:
            print(f"ERROR processing {code}: {exc}", file=sys.stderr)
            # Message visibility timeout expires → SQS re-queues → another worker retries


if __name__ == "__main__":
    main()
```

---

### Pattern 9: KEDA ScaledObject

```yaml
# k8s/keda-scaled-objects.yaml
apiVersion: keda.sh/v1alpha1
kind: ScaledObject
metadata:
  name: silver-worker-scaler
  namespace: bookforge
spec:
  scaleTargetRef:
    name: silver-worker          # Kubernetes Deployment name
  minReplicaCount: 0             # scales to 0 when queue is empty
  maxReplicaCount: 500           # adjust per environment (10 for demo, 500 for prod)
  cooldownPeriod: 60             # seconds before scaling down after queue drains
  triggers:
    - type: aws-sqs-queue
      authenticationRef:
        name: keda-sqs-auth
      metadata:
        queueURL: "https://sqs.us-east-1.amazonaws.com/{account}/bookforge-silver-jobs"
        queueLength: "10"        # 1 replica per 10 messages in queue
        awsRegion: "us-east-1"
---
# IAM credentials for KEDA to read SQS queue attributes
apiVersion: keda.sh/v1alpha1
kind: TriggerAuthentication
metadata:
  name: keda-sqs-auth
  namespace: bookforge
spec:
  podIdentity:
    provider: aws-eks   # uses IRSA — same service account as worker pods
```

---

### Pattern 10: DOCUMENT_CODES support in scripts

```python
# Pattern to add at top of 03_describe.py, 04_translate.py, 05_translate_desc.py, 06_covers.py
import os

def _get_codes_to_process(bronze: StorageClient) -> list[str]:
    """
    Returns doc codes to process.
    - DOCUMENT_CODES env var: comma-separated list (fan-out mode, 1 code per worker)
    - Empty: all codes from Bronze catalog (sequential mode)
    """
    env_codes = os.getenv("DOCUMENT_CODES", "").strip()
    if env_codes:
        return [c.strip() for c in env_codes.split(",") if c.strip()]
    catalog = bronze.read_json("catalog_raw.json")
    return [entry["code"] for entry in catalog]


def main():
    bronze = get_storage_client("bronze", RUN_ID)
    silver = get_storage_client("silver", RUN_ID)

    codes = _get_codes_to_process(bronze)
    print(f"Processing {len(codes)} document(s)")

    for code in codes:
        # ... existing processing logic, keyed by code
```

---

### Pattern 12: SilverDocument Pydantic Model

```python
# src/data_foundry/models/silver.py
import re
from pydantic import BaseModel, Field, HttpUrl, field_validator


class SilverDocument(BaseModel):
    id: str = Field(pattern=r"^\d+$")
    document_hash: str = Field(pattern=r"^[a-f0-9]{64}$")
    size_bytes: int = Field(gt=1000)
    title_pt: str = Field(min_length=1)
    author: str | None = None
    category: str | None = None
    language: str | None = None
    year: str | None = None
    download_url: HttpUrl
    description_pt: str | None = None

    @field_validator("title_pt", mode="before")
    @classmethod
    def strip_title(cls, v: str) -> str:
        return v.strip()

    @field_validator("year", mode="before")
    @classmethod
    def normalize_year(cls, v: str | None) -> str | None:
        if v is None:
            return None
        cleaned = re.sub(r"[^\d]", "", str(v))[:4]
        return cleaned if len(cleaned) == 4 else None


class SilverQualityReport(BaseModel):
    run_id: str
    layer: str = "silver"
    total: int
    passed: int
    failed: int
    quarantined: int
    errors: list[dict] = []
```

---

## Data Flow

```
1. AIRFLOW TRIGGER (manual or @daily schedule)
   run_id = f"{date.today():%Y%m%d}_{uuid4().hex[:8]}"
   DynamoDB: PUT bookforge-runs {run_id, status=STARTED, started_at}
   │
   ▼
2. BRONZE PHASE
   [download pod] reads: dominiopublico.mec.gov.br
     → writes: s3://bronze/{run_id}/catalog_raw.json
     → writes: s3://bronze/{run_id}/metadata_raw.json
     → writes: s3://bronze/{run_id}/pdfs/{code}.pdf  (≥10 files)
     → writes: s3://bronze/{run_id}/_meta.json
   [notify_bronze] → SQS bronze-events: {run_id, layer=bronze, status=ready}
   │
   ▼
3. SILVER PHASE — SERIAL
   [hash pod] reads: bronze pdfs/
     → writes: s3://silver/{run_id}/hashes.jsonl
   [quality_bronze pod]
     → validates BronzeDocument for each catalog entry
     → writes: s3://silver/{run_id}/quality_bronze.json
     → writes: s3://silver/{run_id}/_quarantine_bronze.jsonl (if any failures)
   │
   ▼
4. SILVER PHASE — PARALLEL
   [describe pod]  reads: bronze/pdfs/ + bronze/catalog_raw.json
     → LLM vision call per PDF (rate limited)
     → writes: s3://silver/{run_id}/descriptions.jsonl

   [covers pod]  reads: bronze/pdfs/
     → extracts first page PNG per PDF
     → writes: s3://silver/{run_id}/covers/{hash}.png

   (both pods run concurrently via Airflow parallel tasks)
   │
   ▼
5. SILVER PHASE — TRANSLATE (depends on describe)
   [translate pod]  reads: bronze/catalog_raw.json
     → LLM translate title PT→EN/ES/FR
     → writes: s3://silver/{run_id}/translations.jsonl
   [translate_desc pod]  reads: silver/descriptions.jsonl
     → LLM translate description PT→EN/ES/FR
     → writes: s3://silver/{run_id}/desc_translations.jsonl
   │
   ▼
6. SILVER QUALITY GATE
   [quality_silver pod]
     → joins: hashes + descriptions + translations + desc_translations + covers
     → validates SilverDocument per record
     → writes: s3://silver/{run_id}/documents.jsonl  (valid records only)
     → writes: s3://silver/{run_id}/quality_report.json
     → writes: s3://silver/{run_id}/_quarantine.jsonl (failed records)
   [notify_silver] → SQS silver-events: {run_id, layer=silver, status=ready}
   │
   ▼
7. GOLD PHASE — PARALLEL
   [assemble_localized pod]  reads: silver/documents.jsonl + translations + desc_translations
     → validates GoldLocalizedCatalog per record
     → writes: s3://gold/{run_id}/localized_catalog.json
     → writes: s3://gold/{run_id}/localized_catalog.parquet

   [assemble_universal pod]  reads: silver/documents.jsonl + hashes + covers
     → validates GoldUniversalMetadata per record
     → writes: s3://gold/{run_id}/universal_metadata.json
     → writes: s3://gold/{run_id}/universal_metadata.parquet
   │
   ▼
8. GOLD QUALITY + REGISTRY
   [quality_gold pod]
     → cross-validates: localized IDs == universal IDs
     → validates final schemas
     → writes: s3://gold/{run_id}/quality_report.json
   [update_run_registry pod]
     → DynamoDB: UPDATE bookforge-runs {status=COMPLETED, completed_at, stats}
     → S3: PUT bookforge-gold/_latest_run_id = run_id
```

---

## Integration Points

| External System | Integration Type | Auth | Notes |
|-----------------|-----------------|------|-------|
| Domínio Público (dominiopublico.mec.gov.br) | HTTP scrape (curl-cffi + Playwright fallback) | None (public) | Anti-bot: impersonation headers + fallback |
| Ollama (local) / Any OpenAI-compatible API | REST via `openai` SDK | `LLM_API_KEY` env var | Endpoint swappable via `LLM_BASE_URL` |
| AWS S3 / LocalStack | boto3 SDK | IAM role (prod) / test credentials (local) | `AWS_ENDPOINT_URL` overrides to LocalStack |
| AWS SQS / LocalStack | boto3 + Airflow `SqsPublishOperator` | IAM role | Queue URL from Terraform output |
| AWS DynamoDB / LocalStack | boto3 SDK | IAM role | Run registry only |
| AWS Glue / LocalStack | Terraform resource definition | IAM role | Schema-only; no crawler |
| AWS Athena / LocalStack | SQL via boto3 (prod) / DuckDB (local) | IAM role | LocalStack Athena has limited query support |

---

## Testing Strategy

| Test Type | Scope | Files | Tools | Coverage Goal |
|-----------|-------|-------|-------|---------------|
| Unit | `validate_layer()`, quarantine logic | `tests/test_quality.py` | pytest | 100% of validator branches |
| Unit | `StorageClient.read/write/exists` | `tests/test_storage.py` | pytest + `tmp_path` fixture | LocalStorageClient: 100% |
| Integration | `S3StorageClient` vs LocalStack | `tests/test_storage.py` | pytest + `moto` or LocalStack | S3 read/write/list/exists |
| Integration | Full end-to-end | `tests/test_outputs.py` | pytest (existing, updated) | ≥10 books, schema consistent |
| Schema | Pydantic model field constraints | `tests/test_quality.py` | pytest | All field validators |
| Contract | ID consistency across Gold outputs | `tests/test_outputs.py` | pytest | localized == universal == catalog |

---

## Error Handling

| Error Type | Handling Strategy | Retry? |
|------------|-------------------|--------|
| HTTP scraping failure (connection) | Playwright fallback; if both fail, skip document | Yes (3x) |
| PDF download failure (empty/corrupt) | Record `downloaded=False` in Bronze; quarantined in Silver | No |
| LLM call timeout / error | Set `description_pt=None` or `translation=None`; continue | Yes (3x) |
| Pydantic validation failure | Write to `_quarantine.jsonl`; continue with valid records | No |
| S3 upload failure | Exponential backoff via boto3 retry config | Yes (5x) |
| SQS publish failure | Airflow task fails; Airflow retries the task (retries=2) | Yes (2x) |
| KubernetesPodOperator pod failure | Airflow retries the task; pod logs captured | Yes (2x) |
| DynamoDB write failure | Log warning; pipeline continues (registry is best-effort) | Yes (2x) |
| Duplicate document (same hash) | Logged in `hashes.jsonl` duplicates field; only one kept | No |

---

## Configuration

| Env Var | Type | Default | Description |
|---------|------|---------|-------------|
| `RUN_ID` | string | `{YYYYMMDD}_{uuid8}` | Set by DAG; passed to all pods |
| `STORAGE_BACKEND` | `local\|s3` | `local` | Selects LocalStorageClient or S3StorageClient |
| `S3_BUCKET_BRONZE` | string | `bookforge-bronze` | Bronze S3 bucket name |
| `S3_BUCKET_SILVER` | string | `bookforge-silver` | Silver S3 bucket name |
| `S3_BUCKET_GOLD` | string | `bookforge-gold` | Gold S3 bucket name |
| `AWS_ENDPOINT_URL` | string | `` (empty = real AWS) | LocalStack endpoint |
| `AWS_ACCESS_KEY_ID` | string | `test` | AWS or LocalStack credential |
| `AWS_SECRET_ACCESS_KEY` | string | `test` | AWS or LocalStack credential |
| `AWS_DEFAULT_REGION` | string | `us-east-1` | AWS region |
| `SQS_BRONZE_URL` | string | — | Full SQS queue URL for bronze events |
| `SQS_SILVER_URL` | string | — | Full SQS queue URL for silver events |
| `DYNAMODB_RUNS_TABLE` | string | `bookforge-runs` | DynamoDB table name |
| `LLM_BASE_URL` | string | `http://ollama:11434/v1` | OpenAI-compatible LLM endpoint |
| `LLM_API_KEY` | string | `ollama` | LLM API key |
| `LLM_MODEL` | string | `gemma4:e2b` | Model name |
| `LLM_RATE_LIMIT_RPM` | int | `10` | LLM requests per minute (token bucket) |
| `AIRFLOW_OPERATOR_MODE` | `docker\|kubernetes` | `docker` | Selects operator type in DAG factory |
| `PIPELINE_IMAGE` | string | `bookforge/pipeline:latest` | Container image for pipeline tasks |
| `PIPELINE_MODE` | `sequential\|fanout` | `sequential` | `sequential`: 1 pod per stage (demo/small). `fanout`: KEDA-scaled per-doc workers (production/large) |
| `BOOK_LIMIT` | int | `10` | Number of books to scrape per run |
| `DOCUMENT_CODES` | string | `` (empty = all) | Comma-separated doc codes for fan-out workers; empty = process all codes |
| `SQS_SILVER_JOBS_URL` | string | — | SQS queue URL for per-document fan-out jobs (fanout mode only) |
| `KEDA_MAX_REPLICAS` | int | `10` | Max silver-worker pods KEDA can scale to. `10` for demo, `500` for 3M docs |

---

## Security Considerations

- **No secrets in code or Dockerfile** — all credentials via env vars; `.env.example` has placeholders only
- **IAM least privilege** — `iam.tf` defines separate roles: pipeline-runner (S3/SQS/DynamoDB ReadWrite, Glue ReadOnly) and EKS node role (ECR pull, minimal EC2 permissions)
- **IRSA (IAM Roles for Service Accounts)** — K8s pods get AWS permissions via OIDC, not instance metadata
- **LocalStack credentials are dummy** (`test`/`test`) — never committed as real AWS credentials
- **S3 bucket policies** — no public access; bronze/silver buckets deny public reads
- **LLM API key** — passed via env var; never logged; Ollama default requires no real key

---

## Observability

| Aspect | Implementation |
|--------|----------------|
| **Logging** | Each script prints structured progress to stdout; captured by Airflow task logs and pod logs |
| **Quality Reports** | `quality_report.json` written per layer per run; contains `total/passed/failed/quarantined` |
| **Run Registry** | DynamoDB `bookforge-runs` table; queryable by run_id for status + stats |
| **Airflow UI** | DAG graph view shows task success/failure; task logs accessible at `:8080` |
| **DuckDB local queries** | `duckdb -c "SELECT * FROM read_parquet('data/gold/*/localized_catalog.parquet')"` |

---

## Pipeline Architecture

### DAG Diagram

```
Bronze Layer:
  [Domínio Público] ──scrape──► [download pod]
                                     │
                          s3://bronze/{run_id}/
                                     │
                          [notify_bronze → SQS]
                                     │
Silver Layer:             ┌──────────┘
                     [hash pod] → [quality_bronze pod]
                                          │
                         ┌────────────────┼────────────────┐
                    [describe pod]   [covers pod]    (parallel)
                         │
                    [translate pod]
                         │
                  [translate_desc pod]
                         │
                  [quality_silver pod] ──► _quarantine.jsonl
                         │
                 [notify_silver → SQS]
                         │
Gold Layer:    ┌──────────┘
    [assemble_localized pod]    [assemble_universal pod]
               └──────────┬──────────────┘
                    [quality_gold pod]
                    [update_run_registry pod]
                           │
                  s3://gold/{run_id}/
                  localized_catalog.{json,parquet}
                  universal_metadata.{json,parquet}
```

### Partition Strategy

| Output | Partition Key | Granularity | Rationale |
|--------|-------------|-------------|-----------|
| `localized_catalog.parquet` | `run_id` (S3 prefix) | Per pipeline run | Enables historical queries via Athena |
| `universal_metadata.parquet` | `run_id` (S3 prefix) | Per pipeline run | Same as above |
| DynamoDB `bookforge-runs` | `run_id` (PK) | Per pipeline run | O(1) lookup by run |

### Data Quality Gates

| Gate | Tool | Threshold | Action on Failure |
|------|------|-----------|-------------------|
| Bronze: document has `code` and `title` | BronzeDocument | 0 nulls on required fields | Quarantine; continue |
| Silver: hash is 64-char hex | SilverDocument `pattern` | All downloaded PDFs | Quarantine; continue |
| Silver: size_bytes > 1000 | SilverDocument `Field(gt=1000)` | All downloaded PDFs | Quarantine; likely corrupt download |
| Silver: no duplicate IDs | `validate_layer` dedup check | 0 duplicates | Log; keep first occurrence |
| Gold: localized IDs == universal IDs | `quality_gold` cross-check | 100% match | Fail task; DynamoDB status=FAILED |
| Gold: `document_hash` non-null | GoldUniversalMetadata | 100% of Gold records | Quarantine; never silently drop |

---

## Revision History

| Version | Date | Author | Changes |
|---------|------|--------|---------|
| 1.0 | 2026-05-11 | design-agent | Initial version from DEFINE_BOOKFORGE_PIPELINE.md v1.1 |
| 1.1 | 2026-05-11 | Bruno Freire | Added Decision 7 (PIPELINE_MODE=sequential\|fanout); KEDA ScaledObject; silver_worker.py; dispatch.py; DOCUMENT_CODES pattern; 3 new files; updated SQS to 5 queues |

---

## Next Step

**Ready for:** `/build .claude/sdd/features/DESIGN_BOOKFORGE_PIPELINE.md`
