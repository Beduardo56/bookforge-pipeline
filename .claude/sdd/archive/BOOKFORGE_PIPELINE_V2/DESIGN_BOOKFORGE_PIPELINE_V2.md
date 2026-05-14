# DESIGN: BookForge Pipeline V2 — Event-Driven Medallion (Open Source)

> Technical design for the scatter-gather medallion pipeline with MinIO + Redis Streams + Docker Compose workers.

## Metadata

| Attribute | Value |
|-----------|-------|
| **Feature** | BOOKFORGE_PIPELINE_V2 |
| **Date** | 2026-05-13 |
| **Author** | design-agent |
| **DEFINE** | [DEFINE_BOOKFORGE_PIPELINE_V2.md](./DEFINE_BOOKFORGE_PIPELINE_V2.md) |
| **Status** | Shipped 2026-05-14 |

---

## Architecture Overview

```
┌────────────────────────────────────────────────────────────────────────┐
│  INGEST  (any external process — decoupled from transform)             │
│                                                                        │
│  s01_download --mode incremental --limit 10                            │
│  mc cp myfile.pdf minio/bookforge-bronze/pdfs/12345.pdf                │
│  any boto3 / MinIO SDK upload                                          │
│               ↓  drops files into MinIO bookforge-bronze/pdfs/         │
└───────────────┼────────────────────────────────────────────────────────┘
                │
┌───────────────▼────────────────────────────────────────────────────────┐
│  TRANSFORM  (Airflow DAG: bookforge_transform, schedule=*/2 * * * *)   │
│                                                                        │
│  ① detect_new_pdfs()    — MinIO list vs Redis bronze:seen Set          │
│         │ new codes found?                                             │
│         ▼                                                              │
│  ② publish_bronze_jobs()  — XADD bronze:jobs × N (1 msg/file)         │
│         │                                                              │
│         │    ┌──── bronze-worker ×K (docker compose --scale) ────┐    │
│         │    │  XREADGROUP bronze:jobs                            │    │
│         │    │  SHA-256 PDF → bronze/{code}/hash.json             │    │
│         │    │  HSET bronze:results:{run_id} code "pass|fail"     │    │
│         │    └───────────────────────────────────────────────────┘    │
│         ▼                                                              │
│  ③ wait_bronze_results   — PythonSensor: HLEN==N OR timeout(5min)     │
│         ▼                                                              │
│  ④ bronze_reduce()        — dedup SHA-256, quarantine, email          │
│         │ passing codes                                               │
│         ▼                                                              │
│  ⑤ publish_silver_jobs()  — XADD silver:jobs × M (1 msg/file)         │
│         │                                                              │
│         │    ┌──── silver-worker ×N (docker compose --scale) ────┐    │
│         │    │  XREADGROUP silver:jobs                            │    │
│         │    │  describe → silver/{code}/description.json         │    │
│         │    │  translate → silver/{code}/translation.json        │    │
│         │    │  translate_desc → silver/{code}/desc_translation.json│  │
│         │    │  covers → silver/{code}/cover.png                  │    │
│         │    │  HSET silver:results:{run_id} code "pass|fail"     │    │
│         │    └───────────────────────────────────────────────────┘    │
│         ▼                                                              │
│  ⑥ wait_silver_results   — PythonSensor: HLEN==M OR timeout(30min)    │
│         ▼                                                              │
│  ⑦ silver_reduce()        — Pydantic validate, quarantine, email      │
│         │  writes silver/documents.jsonl                              │
│         ▼                                                              │
│  ⑧ gold_assemble()        — parquet files, quality report             │
│                                                                        │
└────────────────────────────────────────────────────────────────────────┘

┌─────────────────────────────────────────────────────────────────────────┐
│  QUERY  (ad-hoc, no Athena needed)                                      │
│                                                                         │
│  make query → DuckDB reads s3://bookforge-gold/*.parquet via MinIO      │
└─────────────────────────────────────────────────────────────────────────┘
```

---

## Components

| Component | Purpose | Technology |
|-----------|---------|------------|
| `airflow-webserver/scheduler` | DAG orchestration | Apache Airflow 2.9, LocalExecutor |
| `postgres` | Airflow metadata DB | PostgreSQL 15 |
| `redis` | Event streams (db=1) | Redis 7 OSS |
| `minio` | S3-compatible object storage | MinIO Community |
| `bronze-worker` | Hash PDFs, write per-doc results | Python service, Redis XREADGROUP |
| `silver-worker` | Enrich per-doc (LLM + covers) | Python service, Redis XREADGROUP |
| `mailhog` | SMTP catch-all for dev emails | MailHog |
| `ollama` | Local LLM (optional) | Ollama |
| `S3StorageClient` | MinIO/S3 I/O (unchanged) | boto3, endpoint_url override |

---

## Key Decisions

### Decision 1: LocalExecutor instead of CeleryExecutor

| Attribute | Value |
|-----------|-------|
| **Status** | Accepted |
| **Date** | 2026-05-13 |

**Context:** DEFINE specified CeleryExecutor + Redis broker. But external workers (bronze-worker, silver-worker) are standalone Docker services reading from Redis Streams — they are NOT Airflow Celery workers. Airflow tasks in this DAG are lightweight coordination tasks (publish/wait/reduce), not heavy compute.

**Choice:** LocalExecutor (Airflow tasks run as subprocesses on the scheduler). Redis is used only for Streams (db=1).

**Rationale:** Eliminates Celery/Redis DB isolation risk (Assumption A-003), removes `airflow-worker` service from compose, simplifies setup. LocalExecutor handles ≤ 16 parallel Airflow tasks trivially.

**Alternatives Rejected:**
1. CeleryExecutor — requires airflow-worker service + Redis broker configuration; overkill since the heavy parallelism is in standalone workers, not Airflow tasks.

**Consequences:**
- Compose is simpler (no airflow-worker service)
- Redis is solely for Streams (resolves A-003)

---

### Decision 2: Per-document file layout in MinIO

| Attribute | Value |
|-----------|-------|
| **Status** | Accepted |
| **Date** | 2026-05-13 |

**Context:** V1 had shared JSON files (descriptions.json, translations.json) written by workers → race conditions with parallel writes. Need to eliminate shared mutable state between concurrent workers.

**Choice:** Each worker writes only to its own namespace: `bronze/{code}/hash.json`, `silver/{code}/description.json`, etc. Reduce tasks (single-threaded in Airflow) are the only writers to shared outputs (`silver/documents.jsonl`, gold parquet).

**Rationale:** MinIO PUT is atomic per-object. Different workers write to different keys — zero contention. Reduce step is single-threaded by design (Airflow task) so shared outputs are safe.

**Alternatives Rejected:**
1. Redis as state store — adds SQL-like schema to project; MinIO is already the source of truth.
2. File locking — complex retry logic; fundamentally wrong approach for distributed workers.

**Consequences:**
- All enrichment scripts (s03–s06) must be adapted to write to `silver/{code}/X.json` instead of shared files.
- Reduce steps must list all `silver/*/X.json` keys and aggregate.

---

### Decision 3: Sensor with soft_fail + partial reduce

| Attribute | Value |
|-----------|-------|
| **Status** | Accepted |
| **Date** | 2026-05-13 |

**Context:** If a worker crashes mid-processing, the Airflow sensor would wait forever without a timeout mechanism.

**Choice:** `PythonSensor` with `soft_fail=True` and layer-specific `timeout` (bronze: 300s, silver: 1800s). Downstream reduce tasks use `trigger_rule=TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS`. Codes missing from results hash are treated as failures and quarantined.

**Rationale:** Pipeline never blocks indefinitely. Worker crashes produce quarantine entries + email, not a hung DAG run.

**Alternatives Rejected:**
1. Hard timeout (sensor raises AirflowTaskTimeout) — marks sensor as FAILED, cascades failures downstream.

**Consequences:**
- `bronze_reduce` and `silver_reduce` must handle partial result sets gracefully.

---

### Decision 4: Enrichment scripts adapted for per-doc output; silver_worker imports them

| Attribute | Value |
|-----------|-------|
| **Status** | Accepted |
| **Date** | 2026-05-13 |

**Context:** s03–s06 currently write to shared silver JSON files. silver_worker needs to call enrichment logic per-code without race conditions.

**Choice:** Adapt s03–s06 to detect `DOCUMENT_CODES` env var (single code) and write to `silver/{code}/description.json` etc. silver_worker sets `os.environ["DOCUMENT_CODES"] = code` then imports and calls each script's `main()`.

**Rationale:** Reuses existing, tested LLM + PDF logic. No code duplication. Scripts remain individually runnable for debugging (`make describe CODE=12345`).

**Alternatives Rejected:**
1. Inline all logic in silver_worker — duplicates code and makes testing harder.

---

## File Manifest

| # | File | Action | Purpose | Dependencies |
|---|------|--------|---------|--------------|
| 1 | `compose.yaml` | Rewrite | MinIO, Redis, workers, mailhog; remove LocalStack/KEDA | None |
| 2 | `src/data_foundry/config.py` | Rewrite | Remove AWS vars; add MINIO_ENDPOINT, REDIS_URL, SMTP | None |
| 3 | `.env.example` | Rewrite | MinIO/Redis/LLM/SMTP vars; no AWS keys | 2 |
| 4 | `pyproject.toml` | Modify | Add `redis`, `duckdb`; keep `boto3` (MinIO uses S3 API) | None |
| 5 | `Makefile` | Rewrite | dev-up, download, query, inspect targets | 1 |
| 6 | `src/data_foundry/workers/__init__.py` | Create | Package init | None |
| 7 | `src/data_foundry/workers/bronze_worker.py` | Create | Stateless worker: hash PDF, write bronze/{code}/hash.json, HSET results | 2 |
| 8 | `src/data_foundry/workers/silver_worker.py` | Create | Stateless worker: enrich per-code (s03–s06), HSET results | 2, s03–s06 |
| 9 | `src/data_foundry/scripts/s01_download.py` | Modify | Add `--mode incremental\|sequential --limit N` argparse | 2 |
| 10 | `src/data_foundry/scripts/s03_describe.py` | Modify | Write to `silver/{code}/description.json` when DOCUMENT_CODES set | 2 |
| 11 | `src/data_foundry/scripts/s04_translate.py` | Modify | Write to `silver/{code}/translation.json` when DOCUMENT_CODES set | 2 |
| 12 | `src/data_foundry/scripts/s05_translate_descriptions.py` | Modify | Write to `silver/{code}/desc_translation.json` when DOCUMENT_CODES set | 2 |
| 13 | `src/data_foundry/scripts/s06_covers.py` | Modify | Write to `silver/{code}/cover.png` when DOCUMENT_CODES set | 2 |
| 14 | `src/data_foundry/scripts/quality/run_silver_checks.py` | Rewrite | Read per-doc files, validate Pydantic, write documents.jsonl | 2 |
| 15 | `src/data_foundry/scripts/s07_localized_catalog.py` | Rewrite | Read per-doc silver/ files, write gold parquet | 2, 14 |
| 16 | `src/data_foundry/scripts/s08_universal_metadata.py` | Rewrite | Read per-doc silver/ files, write gold parquet | 2, 14 |
| 17 | `dags/bookforge_transform.py` | Create | Unified DAG: sensor → bronze → silver → gold | 2, 7, 8 |
| 18 | `tests/test_workers.py` | Create | Unit tests for bronze_worker and silver_worker logic | 7, 8 |
| 19 | `tests/test_transform_dag.py` | Create | Unit tests for DAG tasks (detect, publish, reduce) | 17 |
| — | `dags/bookforge_pipeline.py` | Delete | Replaced by bookforge_transform.py | — |
| — | `dags/bookforge_ingest.py` | Delete | Sensor is now inside bookforge_transform.py | — |
| — | `src/data_foundry/scripts/silver_worker.py` | Delete | Replaced by workers/silver_worker.py | — |
| — | `src/data_foundry/scripts/dispatch.py` | Delete | Logic moved to publish_bronze_jobs DAG task | — |
| — | `src/data_foundry/scripts/registry/update_run.py` | Delete | No DynamoDB | — |
| — | `src/data_foundry/scripts/quality/run_bronze_checks.py` | Delete | Logic moved to bronze_reduce DAG task | — |
| — | `src/data_foundry/scripts/quality/run_gold_checks.py` | Delete | Logic moved to gold_assemble DAG task | — |
| — | `infra/` | Delete | No Terraform | — |
| — | `k8s/` | Delete | No Kubernetes | — |

**Total files to create/modify: 19**

---

## Code Patterns

### Pattern 1: compose.yaml structure

```yaml
x-airflow-common: &airflow-common
  image: apache/airflow:2.9.3
  environment: &airflow-env
    AIRFLOW__CORE__EXECUTOR: LocalExecutor
    AIRFLOW__DATABASE__SQL_ALCHEMY_CONN: postgresql+psycopg2://airflow:airflow@postgres/airflow
    AIRFLOW__CORE__LOAD_EXAMPLES: "false"
    AIRFLOW__SMTP__SMTP_HOST: mailhog
    AIRFLOW__SMTP__SMTP_PORT: "1025"
    AIRFLOW__SMTP__SMTP_MAIL_FROM: airflow@bookforge.local
    # Storage — MinIO as S3
    STORAGE_BACKEND: s3
    S3_BUCKET_BRONZE: bookforge-bronze
    S3_BUCKET_SILVER: bookforge-silver
    S3_BUCKET_GOLD: bookforge-gold
    AWS_ENDPOINT_URL: http://minio:9000
    AWS_ACCESS_KEY_ID: minioadmin
    AWS_SECRET_ACCESS_KEY: minioadmin
    AWS_DEFAULT_REGION: us-east-1
    # Redis
    REDIS_URL: redis://redis:6379/1
    # LLM
    LLM_BASE_URL: ${LLM_BASE_URL:-http://ollama:11434/v1}
    LLM_API_KEY: ${LLM_API_KEY:-ollama}
    LLM_MODEL: ${LLM_MODEL:-llama3.2:3b}
  volumes:
    - ./dags:/opt/airflow/dags
    - airflow_logs:/opt/airflow/logs
  depends_on:
    postgres:
      condition: service_healthy
    minio:
      condition: service_healthy

services:
  postgres:
    image: postgres:15
    environment: {POSTGRES_USER: airflow, POSTGRES_PASSWORD: airflow, POSTGRES_DB: airflow}
    healthcheck:
      test: ["CMD", "pg_isready", "-U", "airflow"]

  redis:
    image: redis:7-alpine
    healthcheck:
      test: ["CMD", "redis-cli", "ping"]

  minio:
    image: minio/minio
    command: server /data --console-address ":9001"
    ports: ["9000:9000", "9001:9001"]
    environment: {MINIO_ROOT_USER: minioadmin, MINIO_ROOT_PASSWORD: minioadmin}
    healthcheck:
      test: ["CMD", "mc", "ready", "local"]
    volumes: [minio_data:/data]

  minio-init:
    image: minio/mc
    depends_on:
      minio:
        condition: service_healthy
    entrypoint: >
      /bin/sh -c "
        mc alias set local http://minio:9000 minioadmin minioadmin &&
        mc mb --ignore-existing local/bookforge-bronze &&
        mc mb --ignore-existing local/bookforge-silver &&
        mc mb --ignore-existing local/bookforge-gold
      "
    restart: "no"

  airflow-init:
    <<: *airflow-common
    command:
      - bash
      - -c
      - >-
        airflow db migrate &&
        airflow users create
        --username admin --password admin
        --firstname Admin --lastname User
        --role Admin --email admin@bookforge.local
    restart: "no"

  airflow-webserver:
    <<: *airflow-common
    command: webserver
    ports: ["8080:8080"]
    depends_on:
      airflow-init:
        condition: service_completed_successfully

  airflow-scheduler:
    <<: *airflow-common
    command: scheduler
    depends_on:
      airflow-init:
        condition: service_completed_successfully

  bronze-worker:
    build: .
    command: python -m data_foundry.workers.bronze_worker
    environment:
      <<: *airflow-env
    depends_on: [redis, minio]

  silver-worker:
    build: .
    command: python -m data_foundry.workers.silver_worker
    environment:
      <<: *airflow-env
    depends_on: [redis, minio]

  mailhog:
    image: mailhog/mailhog
    ports: ["1025:1025", "8025:8025"]

  ollama:
    image: ollama/ollama
    ports: ["11434:11434"]
    volumes: [ollama_data:/root/.ollama]
```

---

### Pattern 2: bronze_worker.py — Stateless Redis consumer

```python
import hashlib, json, os, signal
import redis as redis_lib
from data_foundry.storage import get_storage_client

STREAM = "bronze:jobs"
GROUP = "bronze-workers"
RESULTS_PREFIX = "bronze:results"

def _get_redis() -> redis_lib.Redis:
    return redis_lib.from_url(os.getenv("REDIS_URL", "redis://localhost:6379/1"))

def _ensure_group(r: redis_lib.Redis) -> None:
    try:
        r.xgroup_create(STREAM, GROUP, id="$", mkstream=True)
    except redis_lib.exceptions.ResponseError as e:
        if "BUSYGROUP" not in str(e):
            raise

def main() -> None:
    r = _get_redis()
    _ensure_group(r)
    bronze = get_storage_client("bronze")
    worker_id = f"bronze-{os.getenv('HOSTNAME', 'local')}"

    running = True
    signal.signal(signal.SIGTERM, lambda *_: globals().update(running=False))

    while running:
        messages = r.xreadgroup(GROUP, worker_id, {STREAM: ">"}, count=1, block=5000)
        if not messages:
            continue
        for _stream, msgs in messages:
            for msg_id, data in msgs:
                code = data[b"code"].decode()
                dag_run_id = data[b"dag_run_id"].decode()
                try:
                    pdf_bytes = bronze.read_bytes(f"pdfs/{code}.pdf")
                    sha256 = hashlib.sha256(pdf_bytes).hexdigest()
                    bronze.write_json(f"{code}/hash.json", {
                        "code": code, "sha256": sha256, "size_bytes": len(pdf_bytes),
                    })
                    r.hset(f"{RESULTS_PREFIX}:{dag_run_id}", code, f"pass:{sha256}")
                except Exception as exc:
                    r.hset(f"{RESULTS_PREFIX}:{dag_run_id}", code, f"fail:{exc}")
                finally:
                    r.xack(STREAM, GROUP, msg_id)

if __name__ == "__main__":
    main()
```

---

### Pattern 3: silver_worker.py — Stateless enrichment consumer

```python
import os, signal
import redis as redis_lib
from data_foundry.storage import get_storage_client

STREAM = "silver:jobs"
GROUP = "silver-workers"
RESULTS_PREFIX = "silver:results"

def _process_code(code: str) -> None:
    os.environ["DOCUMENT_CODES"] = code
    from data_foundry.scripts import s03_describe, s04_translate
    from data_foundry.scripts import s05_translate_descriptions, s06_covers
    s03_describe.main()
    s04_translate.main()
    s05_translate_descriptions.main()
    s06_covers.main()

def main() -> None:
    r = redis_lib.from_url(os.getenv("REDIS_URL", "redis://localhost:6379/1"))
    try:
        r.xgroup_create(STREAM, GROUP, id="$", mkstream=True)
    except redis_lib.exceptions.ResponseError as e:
        if "BUSYGROUP" not in str(e):
            raise

    worker_id = f"silver-{os.getenv('HOSTNAME', 'local')}"
    running = True
    signal.signal(signal.SIGTERM, lambda *_: globals().update(running=False))

    while running:
        messages = r.xreadgroup(GROUP, worker_id, {STREAM: ">"}, count=1, block=5000)
        if not messages:
            continue
        for _stream, msgs in messages:
            for msg_id, data in msgs:
                code = data[b"code"].decode()
                dag_run_id = data[b"dag_run_id"].decode()
                try:
                    _process_code(code)
                    r.hset(f"{RESULTS_PREFIX}:{dag_run_id}", code, "pass")
                except Exception as exc:
                    r.hset(f"{RESULTS_PREFIX}:{dag_run_id}", code, f"fail:{exc}")
                finally:
                    r.xack(STREAM, GROUP, msg_id)

if __name__ == "__main__":
    main()
```

---

### Pattern 4: bookforge_transform.py — Airflow DAG

```python
import json, os
from datetime import datetime, timedelta
import redis as redis_lib
from airflow.decorators import dag, task
from airflow.operators.python import BranchPythonOperator
from airflow.sensors.python import PythonSensor
from airflow.utils.trigger_rule import TriggerRule
from airflow.operators.email import EmailOperator

REDIS_URL = os.getenv("REDIS_URL", "redis://redis:6379/1")

def _redis() -> redis_lib.Redis:
    return redis_lib.from_url(REDIS_URL)

@dag(
    dag_id="bookforge_transform",
    schedule="*/2 * * * *",
    start_date=datetime(2024, 1, 1),
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 1, "retry_delay": timedelta(minutes=2)},
    tags=["bookforge", "v2"],
)
def bookforge_transform():

    @task
    def detect_new_pdfs() -> list[str]:
        from data_foundry.storage import get_storage_client
        r = _redis()
        bronze = get_storage_client("bronze")
        all_keys = bronze.list_keys("pdfs/")
        codes = [k.removeprefix("pdfs/").removesuffix(".pdf") for k in all_keys]
        seen = {s.decode() if isinstance(s, bytes) else s for s in r.smembers("bronze:seen")}
        return [c for c in codes if c not in seen]

    @task.branch
    def route(codes: list[str]) -> str:
        return "publish_bronze_jobs" if codes else "pipeline_idle"

    @task
    def pipeline_idle() -> None:
        print("No new PDFs. Pipeline idle.")

    @task
    def publish_bronze_jobs(codes: list[str], **context) -> dict:
        r = _redis()
        run_id = context["dag_run"].run_id
        for code in codes:
            r.xadd("bronze:jobs", {"code": code, "dag_run_id": run_id})
        return {"codes": codes, "run_id": run_id, "count": len(codes)}

    def _wait_bronze(**context) -> bool:
        r = _redis()
        ti = context["ti"]
        info = ti.xcom_pull(task_ids="publish_bronze_jobs")
        if not info:
            return False
        received = r.hlen(f"bronze:results:{info['run_id']}")
        return received >= info["count"]

    wait_bronze = PythonSensor(
        task_id="wait_bronze_results",
        python_callable=_wait_bronze,
        poke_interval=15,
        timeout=300,     # 5 min
        soft_fail=True,
        mode="reschedule",
    )

    @task(trigger_rule=TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS)
    def bronze_reduce(job_info: dict, **context) -> dict:
        from data_foundry.storage import get_storage_client
        r = _redis()
        bronze = get_storage_client("bronze")
        run_id = job_info["run_id"]
        results = {
            k.decode(): v.decode()
            for k, v in r.hgetall(f"bronze:results:{run_id}").items()
        }
        passing, failed, duplicates = [], [], {}
        seen_hashes: dict[str, str] = {}
        for code, result in results.items():
            if result.startswith("fail"):
                failed.append({"code": code, "reason": result})
                bronze.write_json(f"quarantine/{code}.json", {"code": code, "reason": result})
            elif result.startswith("pass:"):
                sha = result.split(":", 1)[1]
                if sha in seen_hashes:
                    duplicates[code] = seen_hashes[sha]
                    bronze.write_json(f"quarantine/{code}.json", {
                        "code": code, "reason": f"duplicate_of:{seen_hashes[sha]}"
                    })
                else:
                    seen_hashes[sha] = code
                    passing.append(code)
        # mark processed
        r.sadd("bronze:seen", *job_info["codes"])
        return {"passing": passing, "failed": failed, "duplicates": duplicates, "run_id": run_id}

    @task
    def publish_silver_jobs(bronze_result: dict) -> dict:
        r = _redis()
        run_id = bronze_result["run_id"]
        for code in bronze_result["passing"]:
            r.xadd("silver:jobs", {"code": code, "dag_run_id": run_id})
        return {"codes": bronze_result["passing"], "run_id": run_id, "count": len(bronze_result["passing"])}

    def _wait_silver(**context) -> bool:
        r = _redis()
        ti = context["ti"]
        info = ti.xcom_pull(task_ids="publish_silver_jobs")
        if not info:
            return False
        received = r.hlen(f"silver:results:{info['run_id']}")
        return received >= info["count"]

    wait_silver = PythonSensor(
        task_id="wait_silver_results",
        python_callable=_wait_silver,
        poke_interval=30,
        timeout=1800,    # 30 min (LLM calls)
        soft_fail=True,
        mode="reschedule",
    )

    @task(trigger_rule=TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS)
    def silver_reduce(job_info: dict) -> dict:
        from data_foundry.scripts.quality.run_silver_checks import build_silver_documents
        from data_foundry.storage import get_storage_client
        r = _redis()
        silver = get_storage_client("silver")
        run_id = job_info["run_id"]
        results = {
            k.decode(): v.decode()
            for k, v in r.hgetall(f"silver:results:{run_id}").items()
        }
        valid_docs, failed = build_silver_documents(results, job_info["codes"])
        lines = "\n".join(json.dumps(d.model_dump(mode="json"), ensure_ascii=False) for d in valid_docs)
        silver.write_bytes("documents.jsonl", lines.encode())
        return {"valid": len(valid_docs), "failed": len(failed), "run_id": run_id}

    @task
    def gold_assemble(silver_result: dict) -> None:
        from data_foundry.scripts.s07_localized_catalog import main as build_localized
        from data_foundry.scripts.s08_universal_metadata import main as build_universal
        build_localized()
        build_universal()

    # ── DAG wiring ──────────────────────────────────────────────────────
    codes = detect_new_pdfs()
    branch = route(codes)
    idle = pipeline_idle()
    job_info = publish_bronze_jobs(codes)

    branch >> [job_info, idle]
    job_info >> wait_bronze >> bronze_reduce(job_info)

    silver_info = publish_silver_jobs(bronze_reduce(job_info))
    silver_info >> wait_silver >> silver_reduce(silver_info)
    silver_reduce(silver_info) >> gold_assemble(silver_reduce(silver_info))

bookforge_transform()
```

---

### Pattern 5: Per-document output in s03_describe.py

```python
# When DOCUMENT_CODES is set (single code), write to silver/{code}/description.json
# When not set (full run), write to silver/descriptions.json (legacy batch mode)

def main():
    bronze = get_storage_client("bronze")
    silver = get_storage_client("silver")
    codes = _get_codes_to_process(bronze)

    for code in codes:
        # ... (existing LLM logic) ...
        result = {"title": title, "description": description}

        if len(codes) == 1:
            # Per-document mode (invoked by silver-worker)
            silver.write_json(f"{code}/description.json", result)
        else:
            # Batch mode (legacy / manual run)
            descriptions = silver.read_json("descriptions.json") if silver.exists("descriptions.json") else {}
            descriptions[code] = result
            silver.write_json("descriptions.json", descriptions)
```

---

### Pattern 6: run_silver_checks.py — exportable function for DAG

```python
def build_silver_documents(
    results: dict[str, str],    # {code: "pass|fail:..."}
    expected_codes: list[str],  # all codes dispatched to silver
) -> tuple[list[SilverDocument], list[dict]]:
    """Called by silver_reduce DAG task. Returns (valid_docs, failed_entries)."""
    bronze = get_storage_client("bronze")
    silver = get_storage_client("silver")
    valid, failed = [], []

    for code in expected_codes:
        result = results.get(code, "fail:timeout")
        if not result.startswith("pass"):
            silver.write_json(f"quarantine/{code}.json", {"code": code, "reason": result})
            failed.append({"code": code, "reason": result})
            continue
        try:
            hash_info = bronze.read_json(f"{code}/hash.json")
            catalog = _load_catalog(bronze, code)
            description = silver.read_json(f"{code}/description.json") if silver.exists(f"{code}/description.json") else {}
            translation = silver.read_json(f"{code}/translation.json") if silver.exists(f"{code}/translation.json") else {}
            doc = SilverDocument(
                id=code,
                document_hash=hash_info["sha256"],
                size_bytes=hash_info["size_bytes"],
                title_pt=catalog.get("title", code),
                author=catalog.get("author"),
                year=catalog.get("year"),
                download_url=catalog.get("download_url", f"https://dominiopublico.mec.gov.br/download/arquivo/pdf/{code}"),
                description_pt=description.get("description"),
            )
            valid.append(doc)
        except ValidationError as exc:
            silver.write_json(f"quarantine/{code}.json", {"code": code, "errors": exc.errors()})
            failed.append({"code": code, "reason": "pydantic_validation"})

    return valid, failed

def _load_catalog(bronze, code: str) -> dict:
    key = f"catalog/{code}.json"
    if bronze.exists(key):
        return bronze.read_json(key)
    return {"code": code, "title": code}  # auto-generated fallback
```

---

### Pattern 7: s01_download.py argparse for incremental mode

```python
import argparse

def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--mode", choices=["incremental", "sequential"], default="incremental",
                        help="incremental: skip existing codes; sequential: process all from start")
    parser.add_argument("--limit", type=int, default=None,
                        help="override BOOK_LIMIT env var")
    args = parser.parse_args()

    limit = args.limit or BOOK_LIMIT
    bronze = get_storage_client("bronze")

    if args.mode == "incremental":
        existing_codes = {
            k.removeprefix("pdfs/").removesuffix(".pdf")
            for k in bronze.list_keys("pdfs/")
        }
    else:
        existing_codes = set()

    entries = _fetch_catalog(limit * 2)       # fetch extra to account for skips
    new_entries = [e for e in entries if e["code"] not in existing_codes][:limit]
    _download_and_store(new_entries, bronze)
```

---

### Pattern 8: DuckDB query over MinIO Parquet

```python
import duckdb, os

def query_gold(sql: str) -> None:
    endpoint = os.getenv("MINIO_ENDPOINT", "localhost:9000")
    access_key = os.getenv("AWS_ACCESS_KEY_ID", "minioadmin")
    secret_key = os.getenv("AWS_SECRET_ACCESS_KEY", "minioadmin")

    conn = duckdb.connect()
    conn.execute(f"""
        INSTALL httpfs; LOAD httpfs;
        SET s3_endpoint='{endpoint}';
        SET s3_access_key_id='{access_key}';
        SET s3_secret_access_key='{secret_key}';
        SET s3_use_ssl=false;
        SET s3_url_style='path';
    """)
    result = conn.execute(sql).fetchdf()
    print(result.to_string(index=False))
```

---

### Pattern 9: config.py cleanup

```python
# config.py — V2
import os
from pathlib import Path
from dotenv import load_dotenv

load_dotenv()

# ── Scraper ───────────────────────────────────────────────────────────────────
BASE_URL = "https://dominiopublico.mec.gov.br/pesquisa"
LIST_URL = (f"{BASE_URL}/ResultadoPesquisaObraForm.do?..."  )
BOOK_LIMIT = int(os.getenv("BOOK_LIMIT", "10"))

# ── Storage (MinIO via S3-compat) ─────────────────────────────────────────────
STORAGE_BACKEND = os.getenv("STORAGE_BACKEND", "local")
S3_BUCKET_BRONZE = os.getenv("S3_BUCKET_BRONZE", "bookforge-bronze")
S3_BUCKET_SILVER = os.getenv("S3_BUCKET_SILVER", "bookforge-silver")
S3_BUCKET_GOLD   = os.getenv("S3_BUCKET_GOLD",   "bookforge-gold")
# AWS_ENDPOINT_URL already read by boto3 from env — no explicit var needed

# ── Redis ─────────────────────────────────────────────────────────────────────
REDIS_URL = os.getenv("REDIS_URL", "redis://localhost:6379/1")

# ── LLM ──────────────────────────────────────────────────────────────────────
LLM_BASE_URL       = os.getenv("LLM_BASE_URL", "http://localhost:11434/v1")
LLM_API_KEY        = os.getenv("LLM_API_KEY", "ollama")
LLM_MODEL          = os.getenv("LLM_MODEL", "llama3.2:3b")
LLM_RATE_LIMIT_RPM = int(os.getenv("LLM_RATE_LIMIT_RPM", "10"))

# ── Legacy local paths ────────────────────────────────────────────────────────
DATA_DIR = Path(__file__).resolve().parent.parent.parent / "data"
```

---

## Data Flow

```
1. Ingest (external)
   Any process → MinIO bookforge-bronze/pdfs/{code}.pdf
   s01_download also writes bronze/catalog/{code}.json per book

2. detect_new_pdfs()
   MinIO list_keys("pdfs/") minus Redis SET bronze:seen → [new_code_1, ...]

3. publish_bronze_jobs()
   XADD bronze:jobs × N → {code, dag_run_id}

4. bronze-worker (×K, parallel)
   XREADGROUP bronze:jobs → SHA-256 PDF
   Write bronze/{code}/hash.json
   HSET bronze:results:{run_id} code "pass:{sha256}"

5. wait_bronze_results (sensor)
   HLEN bronze:results:{run_id} == N  OR  timeout 5min

6. bronze_reduce()
   Read all results → detect dup SHA-256 → quarantine/email dupes
   SADD bronze:seen passing_codes
   Return {passing: [...], run_id}

7. publish_silver_jobs()
   XADD silver:jobs × M → {code, dag_run_id}

8. silver-worker (×N, parallel)
   XREADGROUP silver:jobs → s03+s04+s05+s06 for one code
   Write silver/{code}/description.json
   Write silver/{code}/translation.json
   Write silver/{code}/desc_translation.json
   Write silver/{code}/cover.png
   HSET silver:results:{run_id} code "pass"

9. wait_silver_results (sensor)
   HLEN silver:results:{run_id} == M  OR  timeout 30min

10. silver_reduce()
    Read per-doc files → Pydantic SilverDocument validate
    Quarantine + email failures
    Write silver/documents.jsonl

11. gold_assemble()
    Read silver/documents.jsonl + per-doc translations
    Write gold/localized_catalog.parquet + .json
    Write gold/universal_metadata.parquet + .json
    Write gold/quality_report.json
```

---

## Integration Points

| External System | Integration | Auth |
|-----------------|-------------|------|
| MinIO | boto3 S3 API (`AWS_ENDPOINT_URL=http://minio:9000`) | `minioadmin/minioadmin` (dev) |
| Redis | redis-py (`REDIS_URL=redis://redis:6379/1`) | None (dev) |
| OpenAI / Ollama | OpenAI SDK (`LLM_BASE_URL`, `LLM_API_KEY`) | Bearer token |
| Mailhog | SMTP (`mailhog:1025`) | None |
| Domínio Público | curl_cffi + Playwright scraper | None (public) |

---

## Testing Strategy

| Test Type | Scope | Files | Tools | Goal |
|-----------|-------|-------|-------|------|
| Unit | Worker logic (hash, enrich) | `tests/test_workers.py` | pytest + moto (S3 mock) | Workers process 1 doc correctly |
| Unit | DAG tasks (detect, reduce) | `tests/test_transform_dag.py` | pytest + fakeredis | detect/reduce logic |
| Unit | Existing: quality, storage, fanout | `tests/test_quality.py`, `test_storage.py` | pytest | Regression guard |
| Integration | Full transform on 2 docs | `tests/test_outputs.py` | pytest (real MinIO + Redis) | Happy path + quarantine |
| Manual | Scale test | — | `docker compose up --scale silver-worker=3` | Job distribution |

---

## Error Handling

| Error | Strategy | Retry |
|-------|----------|-------|
| Worker crashes mid-processing | XACK not sent → message stays pending → next worker claims via XAUTOCLAIM on restart | Automatic |
| LLM timeout / error | description_pt = None; HSET "pass" anyway (graceful degradation) | No |
| PDF not found in MinIO | HSET "fail:pdf_not_found" → quarantine in reduce | No |
| Pydantic validation failure | Quarantine to `silver/quarantine/{code}.json` + email | No |
| gold_assemble fails | Airflow task retry (2 retries, 2min delay) | Yes (×2) |
| Bronze duplicate | Quarantine the later occurrence, keep first | No |

---

## Configuration (.env.example)

```bash
# ── Storage (MinIO) ──────────────────────────────────────────────────────────
STORAGE_BACKEND=s3
S3_BUCKET_BRONZE=bookforge-bronze
S3_BUCKET_SILVER=bookforge-silver
S3_BUCKET_GOLD=bookforge-gold
AWS_ENDPOINT_URL=http://localhost:9000
AWS_ACCESS_KEY_ID=minioadmin
AWS_SECRET_ACCESS_KEY=minioadmin
AWS_DEFAULT_REGION=us-east-1

# ── Redis ────────────────────────────────────────────────────────────────────
REDIS_URL=redis://localhost:6379/1

# ── LLM ─────────────────────────────────────────────────────────────────────
LLM_BASE_URL=https://api.openai.com/v1
LLM_API_KEY=sk-...
LLM_MODEL=gpt-4o-mini
LLM_RATE_LIMIT_RPM=60

# ── Pipeline tuning ──────────────────────────────────────────────────────────
BOOK_LIMIT=10

# ── Email (Airflow) ──────────────────────────────────────────────────────────
AIRFLOW_ALERT_EMAIL=ops@bookforge.local
```

---

## Observability

| Aspect | Implementation |
|--------|----------------|
| Logging | `print()` statements (Airflow captures to task logs) |
| Airflow UI | DAG run status, task durations, XCom inspection at `:8080` |
| MinIO UI | Bucket explorer at `:9001` — inspect per-doc files |
| Mailhog UI | Email capture at `:8025` — quality alerts |
| Redis inspection | `redis-cli -n 1 HGETALL bronze:results:{run_id}` |

---

## Pipeline Architecture

### DAG Task Dependency Graph

```
detect_new_pdfs
      │
   route ──────────────────→ pipeline_idle
      │
publish_bronze_jobs
      │
wait_bronze_results  (sensor, soft_fail)
      │  [NONE_FAILED_MIN_ONE_SUCCESS]
bronze_reduce
      │
publish_silver_jobs
      │
wait_silver_results  (sensor, soft_fail)
      │  [NONE_FAILED_MIN_ONE_SUCCESS]
silver_reduce
      │
gold_assemble
```

### Partition / Storage Strategy

| Output | Format | Partitioning | Query pattern |
|--------|--------|-------------|---------------|
| `localized_catalog.parquet` | Parquet (snappy) | Single file (≤10K rows) | `SELECT id, title_pt` |
| `universal_metadata.parquet` | Parquet (snappy) | Single file | `SELECT id, document_hash` |

### Data Quality Gates

| Gate | Where | Threshold | On Failure |
|------|-------|-----------|------------|
| PDF size > 1KB | bronze_worker | > 1000 bytes | `fail:too_small` → quarantine |
| SHA-256 uniqueness | bronze_reduce | 0 duplicates | quarantine duplicate + email |
| Pydantic SilverDocument | silver_reduce | 100% valid or quarantine | quarantine + email |
| Gold ID consistency | gold_assemble | localized IDs == universal IDs | raise ValueError (Airflow retry) |

---

## Revision History

| Version | Date | Author | Changes |
|---------|------|--------|---------|
| 1.0 | 2026-05-13 | design-agent | Initial design from DEFINE_BOOKFORGE_PIPELINE_V2.md |

---

## Next Step

**Ready for:** `/build .claude/sdd/features/DESIGN_BOOKFORGE_PIPELINE_V2.md`
