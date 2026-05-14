# BRAINSTORM: BookForge Pipeline — Tractian Data Foundry Challenge

**Date:** 2026-05-10  
**Author:** Bruno Freire  
**Status:** Archived — Shipped 2026-05-14 (superseded by V2)

---

## Context

This is a technical challenge from **Tractian** for a Data Engineer position. The challenge provides 8 building-block scripts that scrape, hash, describe, translate, and assemble documents from [Domínio Público](https://dominiopublico.mec.gov.br) — Brazil's public domain digital library.

**Evaluation criteria:** Pipeline design and engineering decisions — not the scripts themselves.

**Minimum scope:** Process ≥10 books end-to-end.

**Required outputs:**
- `localized_catalog.json` — Work ID, author, title + description in PT/EN/ES/FR
- `universal_metadata.json` — Work ID, document hash, cover path, accesses, file size, category, year

---

## What's Already Provided

| Script | Purpose |
|--------|---------|
| `01_download.py` | Scrapes catalog + downloads PDFs (curl-cffi + Playwright fallback) |
| `02_hash.py` | SHA256 hashes + duplicate detection |
| `03_describe.py` | Vision LLM generates description in Portuguese |
| `04_translate.py` | Translates titles PT→EN/ES/FR |
| `05_translate_descriptions.py` | Translates descriptions PT→EN/ES/FR |
| `06_covers.py` | Extracts cover pages as images |
| `07_localized_catalog.py` | Assembles `localized_catalog.json` |
| `08_universal_metadata.py` | Assembles `universal_metadata.json` |

**Current state:** Sequential subprocess runner (`main.py`). No fault tolerance, no data architecture, no quality checks.

---

## Target Areas Tackled (All 5)

1. **Event-Driven Pipeline** — SQS queues between stages; stages react to S3 events
2. **Data Architecture** — S3 Medallion (Bronze/Silver/Gold) with Parquet + Athena query layer
3. **Versioning** — `run_id` prefix on all S3 paths; DynamoDB run registry; re-runs never overwrite
4. **Scalability** — Parallel tasks in Airflow; rate limiting on LLM calls; paginated scraping
5. **Data Quality** — Pydantic v2 validation at each layer transition; quarantine for bad records

---

## Selected Approach

### Architecture Overview

```
┌─────────────────────────────────────────────────────────────────┐
│                      AIRFLOW (Orchestrator)                     │
│                 KubernetesPodOperator per task (1 pod)                 │
└─────────┬───────────┬─────────────┬──────────┬────────────────┘
          │           │             │          │
          ▼           ▼             ▼          ▼
    [01_download] [02_hash]  [03_describe] [06_covers]
         │              │         │ (parallel)  │
         ▼              ▼         ▼             │
    BRONZE (S3)    ─────────► SILVER (S3) ◄────┘
    raw catalog         SQS   validated +
    raw PDFs          events  structured
                              Pydantic ✓
                                  │
                     [04_translate][05_translate_desc]
                                  │
                         quality_silver ✓
                                  │
                    [07_localized] [08_universal]
                                  │
                             GOLD (S3)
                         localized_catalog.json
                         localized_catalog.parquet
                         universal_metadata.json
                         universal_metadata.parquet
                                  │
                         Glue Catalog + Athena
                        (SQL query layer over Gold)
```

### Stack Decision Log

| Component | Decision | Rationale |
|-----------|----------|-----------|
| Orchestrator | **Apache Airflow** | DAGs as code, sensors, open source, industry standard |
| Worker pattern | **KubernetesPodOperator** | Clean separation; each task = 1 K8s pod; maps 1:1 to EKS in prod |
| Infrastructure | **Terraform + LocalStack** | Full AWS IaC; `make run` works without real AWS |
| Data storage | **S3 Medallion** | Bronze/Silver/Gold; clear layer semantics |
| Event-driven | **SQS queues** | Stages publish completion events; downstream sensors listen |
| Data quality | **Pydantic v2** | Schema validation at every layer transition; quarantine bad records |
| Query layer | **Parquet + Glue + Athena** | Serverless SQL over Gold outputs; shows data platform maturity |
| Run tracking | **DynamoDB** | Lightweight run registry; enables versioning and re-run safety |
| LLM | **Ollama (configurable)** | OpenAI-compatible API via env vars; swappable |
| Local query | **DuckDB** | Zero-infra SQL over local Parquet files for development |

---

## S3 Medallion Layer Definitions

### Bronze — Raw Ingestion
```
s3://bookforge-bronze/{run_id}/
  catalog_raw.json          ← scraped listing (as-is from HTML)
  metadata_raw.json         ← detail page fields (as-is)
  pdfs/{code}.pdf           ← downloaded PDFs (binary)
  _meta.json                ← run metadata (timestamp, source URL, count)
```
**Schema:** None enforced. Raw preservation. Immutable.

### Silver — Cleaned & Validated
```
s3://bookforge-silver/{run_id}/
  documents.jsonl           ← deduplicated, Pydantic-validated records
  hashes.jsonl              ← SHA256 + size per document
  descriptions.jsonl        ← LLM-generated PT descriptions
  translations.jsonl        ← title translations (EN/ES/FR)
  desc_translations.jsonl   ← description translations (EN/ES/FR)
  covers/{code}.png         ← extracted cover images
  quality_report.json       ← validation results per record
  _quarantine.jsonl         ← records that failed validation
```
**Schema:** Pydantic `SilverDocument` enforced. Duplicates removed. Encoding normalized.

### Gold — Final Outputs
```
s3://bookforge-gold/{run_id}/
  localized_catalog.json    ← required output (challenge spec)
  localized_catalog.parquet ← Athena-queryable version
  universal_metadata.json   ← required output (challenge spec)
  universal_metadata.parquet← Athena-queryable version
  quality_report.json       ← final quality summary
s3://bookforge-gold/latest/ ← symlink/redirect to most recent run
```
**Schema:** `GoldLocalizedCatalog` + `GoldUniversalMetadata` Pydantic models. Strict.

---

## Airflow DAG Structure

```python
@dag(
    schedule="@daily",
    start_date=datetime(2024, 1, 1),
    catchup=False,
    default_args={"retries": 2, "retry_delay": timedelta(minutes=5)},
)
def bookforge_pipeline():
    run_id = "{{ ds }}_{{ run_id[:8] }}"

    # Bronze
    download = KubernetesPodOperator(task_id="download", command="python scripts/01_download.py")
    notify_bronze = SqsPublishOperator(task_id="notify_bronze", ...)

    # Silver
    hash_docs = KubernetesPodOperator(task_id="hash", ...)
    quality_bronze = KubernetesPodOperator(task_id="quality_bronze", ...)

    # Parallel enrichment
    describe = KubernetesPodOperator(task_id="describe", ...)
    covers = KubernetesPodOperator(task_id="covers", ...)
    translate = KubernetesPodOperator(task_id="translate", ...)
    translate_desc = KubernetesPodOperator(task_id="translate_descriptions", ...)

    quality_silver = KubernetesPodOperator(task_id="quality_silver", ...)
    notify_silver = SqsPublishOperator(task_id="notify_silver", ...)

    # Gold
    assemble_localized = KubernetesPodOperator(task_id="assemble_localized", ...)
    assemble_universal = KubernetesPodOperator(task_id="assemble_universal", ...)
    quality_gold = KubernetesPodOperator(task_id="quality_gold", ...)
    update_latest = KubernetesPodOperator(task_id="update_latest_pointer", ...)

    # DAG dependencies
    download >> notify_bronze >> hash_docs >> quality_bronze
    quality_bronze >> [describe, covers]
    describe >> translate >> translate_desc
    [translate_desc, covers] >> quality_silver >> notify_silver
    notify_silver >> [assemble_localized, assemble_universal]
    [assemble_localized, assemble_universal] >> quality_gold >> update_latest
```

---

## Pydantic Quality Schemas

```python
# models/silver.py
class SilverDocument(BaseModel):
    id: str = Field(pattern=r'^\d+$')
    document_hash: str = Field(pattern=r'^[a-f0-9]{64}$')
    size_bytes: int = Field(gt=1000)           # > 1KB (real PDF)
    title_pt: str = Field(min_length=1)
    author: str | None
    category: str | None
    language: str | None
    year: str | None
    download_url: HttpUrl
    description_pt: str | None                 # may be None if LLM failed

# models/gold.py
class GoldLocalizedCatalog(BaseModel):
    id: str
    title: dict[Literal["pt","en","es","fr"], str | None]
    description: dict[Literal["pt","en","es","fr"], str | None]
    author: str | None

class GoldUniversalMetadata(BaseModel):
    id: str
    document_hash: str
    cover_path: str | None
    accesses: int | None = Field(ge=0)
    size_bytes: int | None
    category: str | None
    language: str | None
    year: str | None
```

**Quality report per run:**
```json
{
  "run_id": "20240115_a3b4c5",
  "layer": "silver",
  "total": 20,
  "passed": 18,
  "failed": 2,
  "quarantined": 2,
  "errors": [
    {"id": "12345", "field": "document_hash", "error": "none — PDF download failed"},
    {"id": "67890", "field": "size_bytes", "error": "value=800 below minimum 1000"}
  ]
}
```

---

## Versioning Strategy

- `run_id` format: `{YYYYMMDD}_{uuid4[:8]}` (e.g., `20240115_a3b4c5d6`)
- All S3 paths include `run_id` → re-runs write to new prefix, never overwrite
- DynamoDB `bookforge-runs` table:
  - PK: `run_id`, attributes: `status`, `started_at`, `completed_at`, `stats`, `gold_s3_prefix`
- `s3://bookforge-gold/latest/` → updated by `update_latest` task after successful run
- Athena partitioned by `run_id` → can query any historical version

---

## Scalability Patterns

1. **Parallel enrichment:** `describe` + `covers` run concurrently (independent stages)
2. **LLM rate limiting:** Token bucket in `03_describe.py` — configurable requests/min
3. **Idempotent scripts:** All scripts check if output already exists before reprocessing
4. **Paginated scraping:** Scraper reads multiple listing pages until desired count reached
5. **KubernetesPodOperator parallelism:** Each Airflow task = 1 K8s pod; KubernetesExecutor scales workers natively; KEDA autoscales based on SQS queue depth

---

## Infra Components (Terraform)

```
infra/
  main.tf          ← provider config (LocalStack endpoint override)
  variables.tf     ← environment, bucket names, etc.
  outputs.tf       ← S3 URLs, SQS ARNs for documentation
  s3.tf            ← 3 buckets: bronze, silver, gold
  sqs.tf           ← 4 queues: bronze-ready, silver-ready, gold-ready, dlq
  dynamodb.tf      ← bookforge-runs table
  glue.tf          ← Glue database + 2 table definitions (localized, universal)
  athena.tf        ← Athena workgroup + results bucket
  eks.tf           ← EKS cluster + managed node group + IRSA (for AWS deploy)
  iam.tf           ← Roles + policies (least privilege)
```

**Local dev flow:**
```bash
make dev-up     # starts LocalStack + Airflow + Ollama
make tf-init    # terraform init (LocalStack endpoint)
make tf-apply   # provision LocalStack resources
make run        # trigger Airflow DAG run
make test       # run pytest suite
```

**AWS deploy flow:**
```bash
AWS_PROFILE=prod make tf-apply  # provisions real AWS resources
# Push image to ECR
# Airflow uses KubernetesPodOperator pointing to EKS cluster
```

---

## File Structure

```
bookforge-pipeline/
├── src/data_foundry/
│   ├── config.py                  (update: S3 paths, run_id)
│   ├── main.py                    (keep: local fallback without Airflow)
│   ├── models/                    (NEW)
│   │   ├── bronze.py
│   │   ├── silver.py
│   │   └── gold.py
│   ├── quality/                   (NEW)
│   │   └── validator.py           (validate_layer, QualityReport)
│   ├── storage/                   (NEW)
│   │   └── client.py              (StorageClient: local ↔ S3 via boto3)
│   └── scripts/                   (existing, refactored to use StorageClient)
├── dags/                          (NEW)
│   └── bookforge_pipeline.py
├── infra/                         (NEW)
│   ├── main.tf
│   ├── s3.tf, sqs.tf, dynamodb.tf, glue.tf, athena.tf, ecs.tf, iam.tf
│   └── variables.tf + outputs.tf
├── Dockerfile                     (update: add boto3, pyarrow, pandas)
├── compose.yaml                   (update: add Airflow services + LocalStack)
├── pyproject.toml                 (update: add boto3, pyarrow, pandas, apache-airflow)
├── Makefile                       (update: dev-up, tf-init, tf-apply, deploy)
├── .env.example                   (update: add AWS_*, LOCALSTACK_*)
└── README.md                      (required by challenge)
```

---

## YAGNI — Removed Features

| Feature | Reason Removed |
|---------|----------------|
| ECR container registry | Terraform defined but not implemented — Docker Hub suffices for challenge |
| MWAA (Managed Airflow) | Self-hosted on ECS is more open source and shows more expertise |
| API Gateway | Not in challenge scope |
| Spark/EMR | Overkill for 10-100 documents |
| Great Expectations | Pydantic covers quality needs without extra dependency |
| Kafka | SQS is simpler and sufficient for this throughput |

---

## Key Engineering Decisions for README

1. **KubernetesPodOperator pattern:** Airflow is orchestrator-only. Each task spawns a dedicated K8s pod. Local dev uses `kind`; production maps to EKS with KEDA autoscaling based on SQS queue depth.
2. **LocalStack for dev:** Full AWS stack runs locally. Zero cost during development. Identical code path as production.
3. **Parquet alongside JSON:** Satisfies challenge spec (JSON) while enabling serverless SQL analytics (Athena). No extra processing cost.
4. **Pydantic quarantine:** Bad records don't fail the pipeline — they're quarantined. Pipeline produces partial output with a quality report rather than crashing.
5. **Idempotent by design:** Every script checks before reprocessing. Re-runs are safe and cheap.

---

## Draft Requirements (for /define)

- [ ] **R1:** Airflow DAG orchestrates all 8 pipeline stages via KubernetesPodOperator (1 pod per task)
- [ ] **R2:** S3 storage with Bronze/Silver/Gold layers; paths include `run_id`
- [ ] **R3:** SQS events published at Bronze and Silver completion
- [ ] **R4:** Pydantic models validate all records at Bronze→Silver and Silver→Gold transitions
- [ ] **R5:** Failed records quarantined to `_quarantine.jsonl`; quality report saved per layer
- [ ] **R6:** Gold outputs include both JSON (required) and Parquet (Athena)
- [ ] **R7:** Glue Data Catalog + Athena configured for Gold layer querying
- [ ] **R8:** DynamoDB run registry tracks all pipeline runs with status + stats
- [ ] **R9:** Terraform provisions all AWS resources (LocalStack-compatible)
- [ ] **R10:** `make run` executes the full pipeline end-to-end (LocalStack + Airflow)
- [ ] **R11:** `make test` runs pytest suite validating output schemas and consistency
- [ ] **R12:** Pipeline processes ≥10 books; parallel describe + covers tasks
- [ ] **R13:** Existing scripts refactored to use `StorageClient` abstraction (local ↔ S3)
- [ ] **R14:** README includes architecture diagram, setup instructions, design decisions

---

## Next Step

```bash
/define .claude/sdd/features/BRAINSTORM_BOOKFORGE_PIPELINE.md
```
