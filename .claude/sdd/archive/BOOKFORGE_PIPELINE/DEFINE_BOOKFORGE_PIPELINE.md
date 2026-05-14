# DEFINE: BookForge Pipeline — Tractian Data Foundry Challenge

> A production-grade data ingestion and enrichment pipeline that scrapes documents from Brazil's public domain library, applies medallion architecture on AWS S3, and delivers two queryable output datasets.

## Metadata

| Attribute | Value |
|-----------|-------|
| **Feature** | BOOKFORGE_PIPELINE |
| **Date** | 2026-05-11 |
| **Author** | Bruno Freire |
| **Status** | Archived — Shipped 2026-05-14 (superseded by V2) |
| **Clarity Score** | 15/15 |
| **Source** | BRAINSTORM_BOOKFORGE_PIPELINE.md |

---

## Problem Statement

The provided 8-script pipeline is a sequential subprocess runner with no fault tolerance, no data architecture, and no quality guarantees. Tractian evaluates pipeline design and engineering decisions — the goal is to orchestrate these scripts into a production-quality system that demonstrates event-driven patterns, layered data architecture, versioning, scalability, and data quality enforcement.

---

## Target Users

| User | Role | Pain Point |
|------|------|------------|
| Tractian Reviewer | Data Engineering evaluator | Wants to see production-level pipeline thinking, not just scripted automation |
| Data Consumer | Analyst querying the Gold outputs | Needs reliable, versioned, schema-consistent datasets accessible via SQL |
| Pipeline Operator | Engineer re-running or debugging the pipeline | Needs idempotent runs, quarantined bad records, and a quality report per run |

---

## Goals

| Priority | Goal |
|----------|------|
| **MUST** | Airflow DAG orchestrates all 8 stages via KubernetesPodOperator (pure orchestration, no logic in DAG) |
| **MUST** | S3 Medallion architecture: Bronze (raw) → Silver (validated) → Gold (final outputs) |
| **MUST** | Pydantic v2 quality validation at every layer transition; bad records quarantined, not dropped |
| **MUST** | Two required output files: `localized_catalog.json` + `universal_metadata.json` (≥10 books) |
| **MUST** | `make run` executes the full pipeline end-to-end; `make test` validates all outputs |
| **SHOULD** | SQS events published at Bronze and Silver completion (event-driven pattern) |
| **SHOULD** | `run_id`-prefixed S3 paths + DynamoDB run registry (versioning — re-runs never overwrite) |
| **SHOULD** | Gold outputs also written as Parquet; Glue Data Catalog + Athena configured (query layer) |
| **SHOULD** | Terraform provisions all AWS resources; LocalStack mocks them locally (IaC) |
| **COULD** | Parallel `describe` + `covers` tasks in Airflow (scalability) |
| **COULD** | LLM rate limiting (token bucket) in `03_describe.py` |
| **COULD** | Paginated scraper (more than the default 10 listings) |

---

## Success Criteria

- [ ] `make run` completes end-to-end without error on a machine with Docker and docker compose
- [ ] `make test` passes all pytest assertions (≥10 books, output files exist, schemas consistent)
- [ ] `localized_catalog.json` contains ≥10 entries; each has `id`, `author`, and `title.pt`
- [ ] `universal_metadata.json` contains ≥10 entries; each has `id` and `document_hash`
- [ ] Both outputs are ID-consistent (same set of IDs across both files)
- [ ] Quality report exists per run with `passed`, `failed`, and `quarantined` counts
- [ ] Re-running `make run` a second time writes to a new `run_id` prefix (no overwrite)
- [ ] Terraform plan completes without errors against LocalStack
- [ ] Airflow DAG is visible and triggerable in the Airflow UI

---

## Acceptance Tests

| ID | Scenario | Given | When | Then |
|----|----------|-------|------|------|
| AT-001 | Happy path end-to-end | LocalStack + Airflow + Ollama running | `make run` triggered | Pipeline completes; Gold outputs on S3; quality report shows ≥10 passed |
| AT-002 | Re-run idempotency | A completed run with `run_id=A` exists | `make run` triggered again | New `run_id=B` prefix created; run A untouched |
| AT-003 | Bad record quarantine | One PDF fails download (size < 1KB) | Silver quality check runs | Bad record in `_quarantine.jsonl`; rest of pipeline completes normally |
| AT-004 | Output schema consistency | Gold outputs produced | `make test` run | All IDs match across `localized_catalog`, `universal_metadata`, and `catalog` |
| AT-005 | Parquet query | Gold Parquet files exist | DuckDB/Athena query runs | `SELECT id, title_pt FROM localized_catalog` returns ≥10 rows |
| AT-006 | Event-driven SQS | Bronze stage completes | SQS Bronze queue checked | Message present with `run_id` and Bronze S3 prefix |
| AT-007 | Missing LLM description | Ollama unavailable for one document | Describe stage runs | `description_pt` is `null`; record still reaches Gold (graceful degradation) |

---

## Out of Scope

- **ECR container registry** — Docker Hub or local image sufficient for the challenge
- **MWAA (Managed Airflow)** — Self-hosted Airflow on docker compose demonstrates more control
- **API Gateway / REST API** — Not in challenge scope
- **Spark / EMR / Flink** — Overkill for 10–100 document volumes
- **Great Expectations** — Pydantic v2 covers all required quality checks without the dependency overhead
- **Kafka** — SQS is simpler and sufficient at this throughput
- **Full EKS cluster live deployment** — Terraform defines EKS resources; `make run` uses a local `kind` cluster; EKS is the prod path, not required to run for the challenge
- **User authentication / access control** — No multi-user scenario in this challenge

---

## Constraints

| Type | Constraint | Impact |
|------|------------|--------|
| Technical | Scripts must remain functional standalone (`make download`, `make hash`, etc.) | Storage abstraction must support local filesystem fallback |
| Technical | LLM via OpenAI-compatible API (env var configurable) — Ollama default | No hard coupling to any specific LLM provider |
| Technical | Python ≥ 3.12, uv package manager | Dependencies must be compatible |
| Scope | Must tackle ≥2 of 5 target areas | We tackle all 5 |
| Deliverable | Public GitHub repo + README + `.env.example` | README is a required artifact |
| Deliverable | `make run` must work | Full local stack must be launchable with one command |

---

## Technical Context

| Aspect | Value | Notes |
|--------|-------|-------|
| **Deployment Location** | `src/data_foundry/`, `dags/`, `infra/`, `k8s/` | Pipeline code in src; Airflow DAGs in dags/; Terraform in infra/; K8s manifests in k8s/ |
| **KB Domains** | medallion-architecture, airflow, terraform, pydantic-quality, kubernetes | Standard data engineering patterns |
| **IaC Impact** | New resources — S3 (3), SQS (4), DynamoDB (1), Glue (1 DB + 2 tables), Athena (1 workgroup), EKS (cluster + managed node group + IRSA), IAM | LocalStack-compatible for AWS services; kind for local K8s |

---

## Data Contract

### Source Inventory

| Source | Type | Volume | Freshness | Owner |
|--------|------|--------|-----------|-------|
| Domínio Público listing page | HTTP scrape | ~10–50 records/run | On-demand | Public |
| Domínio Público detail pages | HTTP scrape | 1 per document | On-demand | Public |
| Domínio Público PDFs | HTTP download | ~1–50 MB/file | On-demand | Public |

### Bronze Schema (raw, no enforcement)

| Field | Type | Notes |
|-------|------|-------|
| `code` | string | Document ID from URL param `co_obra` |
| `title` | string | Raw title from listing HTML |
| `author` | string | Raw author field |
| `category` | string | Raw category from detail page |
| `language` | string | Raw language field |
| `year` | string | Raw year field |
| `accesses` | string | Raw access count (may have commas/dots) |
| `size` | string | Raw file size string |
| `download_url` | string | Direct PDF download URL |

### Silver Schema (Pydantic-enforced)

| Field | Type | Constraints | Notes |
|-------|------|-------------|-------|
| `id` | `str` | `pattern=r'^\d+$'` | Numeric document code |
| `document_hash` | `str` | `pattern=r'^[a-f0-9]{64}$'` | SHA256 hex |
| `size_bytes` | `int` | `gt=1000` | Real PDF, not empty |
| `title_pt` | `str` | `min_length=1` | Non-empty |
| `author` | `str \| None` | — | May be missing |
| `category` | `str \| None` | — | |
| `language` | `str \| None` | — | |
| `year` | `str \| None` | — | |
| `download_url` | `HttpUrl` | Valid URL | |
| `description_pt` | `str \| None` | — | Null if LLM failed |

### Gold Schema (strict)

**`localized_catalog`**

| Field | Type | Constraints |
|-------|------|-------------|
| `id` | `str` | Required |
| `title` | `dict[Literal["pt","en","es","fr"], str \| None]` | `title.pt` required |
| `description` | `dict[Literal["pt","en","es","fr"], str \| None]` | May be null |
| `author` | `str \| None` | |

**`universal_metadata`**

| Field | Type | Constraints |
|-------|------|-------------|
| `id` | `str` | Required |
| `document_hash` | `str` | Required, 64-char hex |
| `cover_path` | `str \| None` | S3 path or local path |
| `accesses` | `int \| None` | `ge=0` |
| `size_bytes` | `int \| None` | |
| `category` | `str \| None` | |
| `language` | `str \| None` | |
| `year` | `str \| None` | |

### Freshness SLAs

| Layer | Target | Measurement |
|-------|--------|-------------|
| Bronze | Written within 60s of `download` task start | `_meta.json` timestamp |
| Silver | Written within 30s of quality check completion | Quality report timestamp |
| Gold | Written within 30s of assembly task completion | File `LastModified` on S3 |

### Completeness Metrics

- 100% of successfully downloaded PDFs must appear in Silver (no silent drops)
- 100% of Silver records must appear in Gold (quarantine is separate, not dropped)
- Zero null `id` fields in any layer
- Zero null `document_hash` fields in Gold `universal_metadata`

### Lineage Requirements

- Each Gold record traceable to its `run_id` prefix in Bronze and Silver
- DynamoDB run registry maps `run_id → {bronze_prefix, silver_prefix, gold_prefix}`

---

## Assumptions

| ID | Assumption | If Wrong, Impact | Validated? |
|----|------------|------------------|------------|
| A-001 | Domínio Público website is accessible and HTML structure stable | Scraper fails; need to update selectors | [ ] |
| A-002 | Ollama runs locally with `gemma4:e2b` model pulled | LLM steps produce null descriptions; pipeline still completes | [x] (graceful degradation designed in) |
| A-003 | `kind` (Kubernetes IN Docker) is available locally for KubernetesPodOperator dev | Fall back to DockerOperator locally + document KubernetesPodOperator as prod path | [ ] |
| A-004 | LocalStack community edition supports S3, SQS, DynamoDB, Glue | If Glue not in community tier, skip Glue in local dev | [ ] |
| A-006 | EKS managed node group t3.medium is sufficient for pipeline worker pods | May need larger instance types if PDF processing is memory-intensive | [ ] |
| A-005 | `run_id` prefix format avoids S3 key conflicts across concurrent runs | Two simultaneous runs on same day would collide without UUID suffix | [x] (uuid[:8] suffix included) |

---

## Requirements Traceability

| ID | Requirement | Target Area | Priority |
|----|-------------|-------------|----------|
| R1 | Airflow DAG with KubernetesPodOperator for all 8 stages | Event-Driven | MUST |
| R2 | S3 Bronze/Silver/Gold layers; `run_id`-prefixed paths | Data Architecture | MUST |
| R3 | SQS events at Bronze and Silver completion | Event-Driven | SHOULD |
| R4 | Pydantic v2 models at Bronze→Silver and Silver→Gold | Data Quality | MUST |
| R5 | Quarantine file + quality report per layer | Data Quality | MUST |
| R6 | Gold: JSON (required) + Parquet (Athena) | Data Architecture | SHOULD |
| R7 | Glue Data Catalog + Athena workgroup for Gold | Data Architecture | SHOULD |
| R8 | DynamoDB run registry | Versioning | SHOULD |
| R9 | Terraform for all AWS resources (LocalStack-compatible) | Infra | SHOULD |
| R10 | `make run` = full pipeline; `make test` = pytest suite | Deliverable | MUST |
| R11 | ≥10 books processed end-to-end | Minimum Scope | MUST |
| R12 | Parallel `describe` + `covers` Airflow tasks | Scalability | COULD |
| R13 | LLM rate limiting in `03_describe.py` | Scalability | COULD |
| R14 | Paginated scraper for >10 listings | Scalability | COULD |
| R15 | `StorageClient` abstraction (local ↔ S3) in all scripts | Technical | MUST |
| R16 | README with architecture diagram, setup, design decisions | Deliverable | MUST |
| R17 | EKS managed node group + KEDA for SQS-driven pod autoscaling | Scalability | COULD |

---

## Clarity Score Breakdown

| Element | Score | Notes |
|---------|-------|-------|
| Problem | 3/3 | Specific: sequential runner with no fault tolerance, no architecture, no quality. Evaluation criteria explicit. |
| Users | 3/3 | Three distinct users with distinct pain points. Tractian reviewer is the primary. |
| Goals | 3/3 | MoSCoW-prioritized, all 5 target areas mapped to requirements. |
| Success | 3/3 | All criteria testable and measurable with specific numbers. |
| Scope | 3/3 | YAGNI table explicit; out-of-scope items documented with reasons. |
| **Total** | **15/15** | |

---

## Open Questions

None — ready for Design.

---

## Revision History

| Version | Date | Author | Changes |
|---------|------|--------|---------|
| 1.0 | 2026-05-11 | define-agent | Initial version from BRAINSTORM_BOOKFORGE_PIPELINE.md |
| 1.1 | 2026-05-11 | Bruno Freire | ECS → EKS; DockerOperator → KubernetesPodOperator; added KEDA (R17), kind for local K8s |

---

## Next Step

**Ready for:** `/design .claude/sdd/features/DEFINE_BOOKFORGE_PIPELINE.md`
