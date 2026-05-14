# DEFINE: BookForge Pipeline V2 — Event-Driven Medallion (Open Source)

> Pipeline de ingestão e enriquecimento de documentos com arquitetura medallion, paralelização scatter-gather por arquivo, stack 100% open source e orquestração via Airflow + Redis Streams.

## Metadata

| Attribute | Value |
|-----------|-------|
| **Feature** | BOOKFORGE_PIPELINE_V2 |
| **Date** | 2026-05-13 |
| **Author** | Bruno Freire |
| **Status** | Shipped 2026-05-14 |
| **Clarity Score** | 15/15 |
| **Source** | BRAINSTORM_BOOKFORGE_PIPELINE_V2.md |

---

## Problem Statement

O pipeline V1 usa LocalStack + SQS + KEDA + EKS + Terraform — uma stack AWS-específica, pesada e difícil de rodar localmente. Workers compartilhavam arquivos JSON de estado (hashes.json, descriptions.json), criando race conditions inevitáveis com paralelização. Ingestão e transformação estavam acopladas no mesmo DAG, impedindo que qualquer processo externo alimentasse o pipeline sem modificar o Airflow.

---

## Target Users

| User | Role | Pain Point |
|------|------|------------|
| Pipeline Operator | Engineer rodando o pipeline localmente | Quer `make dev-up` + `make run` sem instalar AWS CLI, Terraform ou K8s |
| Data Consumer | Analista consultando os outputs | Quer fazer `SELECT` sobre os dados finais com DuckDB, sem Athena |
| Tractian Reviewer | Avaliador de Data Engineering | Quer ver padrões de produção reais: event-driven, paralelização, qualidade com notificação |

---

## Goals

| Priority | Goal |
|----------|------|
| **MUST** | `s01_download` separado do pipeline de transformação; aceita `--mode incremental\|sequential` e `--limit N` |
| **MUST** | Airflow DAG `bookforge_transform` detecta novos PDFs no MinIO via sensor e orquestra Bronze → Silver → Gold |
| **MUST** | Padrão scatter-gather: Airflow publica N eventos Redis (1 por arquivo), workers consomem em paralelo, Airflow aguarda N resultados ou timeout |
| **MUST** | Bronze layer: hash SHA-256 por arquivo, detecção de duplicatas no reduce, quarentena + email se falhar |
| **MUST** | Silver layer: workers stateless (describe + translate + covers) por arquivo, Pydantic validate no reduce, quarentena + email se falhar |
| **MUST** | Gold layer: `localized_catalog.parquet` + `universal_metadata.parquet` queryáveis via DuckDB |
| **MUST** | `docker compose up --scale silver-worker=N` funciona sem nenhuma configuração extra |
| **SHOULD** | Mailhog captura emails de qualidade em dev (`:8025`) |
| **SHOULD** | MinIO UI disponível em `:9001` para inspecionar buckets |
| **SHOULD** | Workers stateless — cada container lê de Redis, escreve no MinIO, sem estado local |
| **COULD** | `make query` roda DuckDB sobre os Parquet do MinIO |
| **COULD** | `bronze-worker` também escalável via `--scale bronze-worker=N` |

---

## Success Criteria

- [ ] `make dev-up` sobe toda a stack (Airflow, MinIO, Redis, Mailhog, Ollama) sem erros
- [ ] `make download` popula `bronze/pdfs/` com ≥ 10 PDFs no MinIO
- [ ] DAG `bookforge_transform` detecta os PDFs novos automaticamente (sem trigger manual)
- [ ] `docker compose up --scale silver-worker=3` distribui o processamento entre 3 workers em paralelo
- [ ] Bronze layer: quality report registra hashes, duplicatas detectadas, quarentena gerada se houver falha
- [ ] Silver layer: `silver/documents.jsonl` contém ≥ 10 registros válidos com `id`, `document_hash`, `title_pt`
- [ ] Gold layer: `gold/localized_catalog.parquet` e `gold/universal_metadata.parquet` existem e têm ≥ 10 rows
- [ ] `make query` retorna 5 títulos do Parquet via DuckDB sem erro
- [ ] Mailhog em `:8025` recebe email quando qualquer documento vai para quarentena
- [ ] Pipeline re-executado com mesmo PDF não reprocessa (idempotente via `bronze:seen` Redis Set)
- [ ] Nenhum serviço AWS-específico, Terraform ou LocalStack no projeto

---

## Acceptance Tests

| ID | Scenario | Given | When | Then |
|----|----------|-------|------|------|
| AT-001 | Happy path completo | Stack rodando, 0 PDFs no MinIO | `make download` + aguardar DAG | Pipeline completa; Parquet gerado; 0 emails enviados |
| AT-002 | Upload manual de PDF | Stack rodando, bronze/pdfs/ vazio | PDF copiado via `mc cp` ou MinIO UI | Sensor detecta em ≤ 2 min; pipeline roda para aquele código |
| AT-003 | Paralelização silver | 10 PDFs no bronze, 3 silver-workers rodando | DAG trigger | 10 silver:jobs distribuídos; cada worker processa subset diferente |
| AT-004 | Duplicata detectada | 2 PDFs com mesmo conteúdo (SHA-256 idêntico) | bronze_reduce roda | Duplicata quarentenada; email enviado ao Mailhog; 1 dos 2 passa |
| AT-005 | Timeout do worker | 1 silver-worker travado, 9 de 10 resultados chegaram | Timeout silver (30 min) | Reduce roda com 9 resultados; 1 quarentenado; email enviado |
| AT-006 | Idempotência | Run completo para código `12345` | `make download` novamente com mesmo PDF | Sensor não detecta `12345` como novo (está em `bronze:seen`) |
| AT-007 | Query Parquet | Gold layer completo | `make query` | DuckDB retorna ≥ 5 linhas de `localized_catalog.parquet` |
| AT-008 | Escala silver | Gargalo no silver (muitos docs) | `docker compose up --scale silver-worker=5` | 5 workers ativados; jobs distribuídos via Redis consumer groups |

---

## Out of Scope

- **Terraform / IaC**: não necessário para Docker Compose
- **LocalStack**: substituído por MinIO + Redis nativos
- **EKS / KEDA / Kubernetes**: `docker compose --scale` é suficiente
- **SQS / SNS / DynamoDB**: substituídos por Redis Streams + MinIO
- **AWS Glue / Athena**: substituídos por DuckDB local
- **DAG de ingestão no Airflow**: ingestão é processo externo; sensor detecta resultado
- **run_id no DynamoDB**: Airflow `dag_run.run_id` serve como identificador de run
- **Versionamento de runs (S3 prefixes por run_id)**: simplificado; dados sobrescrevem in-place por código

---

## Constraints

| Type | Constraint | Impact |
|------|------------|--------|
| Technical | Workers devem ser stateless (sem disco local persistente) | Tudo lido/escrito no MinIO via boto3 |
| Technical | Redis consumer groups para garantir exactly-once por worker | Sem duplicação de processamento com múltiplos workers |
| Technical | `bronze:seen` Redis Set garante que mesmo PDF não é reprocessado | Requer limpeza manual para forçar re-run de um código |
| Deployment | Docker Compose como único runtime | Sem suporte a K8s neste escopo |
| Stack | 100% open source (sem licença paga) | MinIO Community, Redis OSS, Airflow, Mailhog |

---

## Technical Context

| Aspect | Value | Notes |
|--------|-------|-------|
| **Deployment** | Docker Compose (`compose.yaml`) | Reescrita completa do compose atual |
| **Storage** | MinIO (S3-compat) | Buckets: `bookforge-bronze`, `bookforge-silver`, `bookforge-gold` |
| **Event bus** | Redis Streams | Streams: `bronze:jobs`, `bronze:results`, `silver:jobs`, `silver:results` |
| **Orchestration** | Airflow 2.9 + CeleryExecutor (Redis broker) | DAG: `bookforge_transform` |
| **Workers** | Docker Compose services (`bronze-worker`, `silver-worker`) | Stateless; XREADGROUP consumer groups |
| **LLM** | OpenAI API ou Ollama (via `LLM_BASE_URL`) | Configurado via `.env` |
| **Queries** | DuckDB + `httpfs` → MinIO | Sem Athena |
| **Email** | Airflow EmailOperator → SMTP → Mailhog (dev) | `airflow.cfg` SMTP aponta para Mailhog |
| **IaC Impact** | Nenhum (Docker Compose only) | Remove toda infra Terraform do projeto |

---

## Data Contract

### Estrutura de Arquivos por Camada

| Path no MinIO | Tipo | Escritor | Leitor |
|---------------|------|---------|--------|
| `bronze/pdfs/{code}.pdf` | PDF | Processo externo / s01_download | bronze-worker |
| `bronze/catalog/{code}.json` | JSON | s01_download ou auto-gerado | bronze_reduce, silver_reduce |
| `bronze/{code}/hash.json` | JSON | bronze-worker | bronze_reduce |
| `bronze/quarantine/{code}.json` | JSON | bronze_reduce | Operador (debug) |
| `silver/{code}/description.json` | JSON | silver-worker | silver_reduce |
| `silver/{code}/translation.json` | JSON | silver-worker | silver_reduce |
| `silver/{code}/desc_translation.json` | JSON | silver-worker | silver_reduce |
| `silver/{code}/cover.png` | PNG | silver-worker | silver_reduce, gold |
| `silver/documents.jsonl` | JSONL | silver_reduce | gold_task |
| `silver/quarantine/{code}.json` | JSON | silver_reduce | Operador (debug) |
| `gold/localized_catalog.parquet` | Parquet | gold_task | DuckDB / consumidor |
| `gold/universal_metadata.parquet` | Parquet | gold_task | DuckDB / consumidor |
| `gold/quality_report.json` | JSON | gold_task | Airflow / operador |

### Schema Silver Document (Pydantic)

| Campo | Tipo | Constraints |
|-------|------|-------------|
| `id` | `str` | pattern `^\d+$` |
| `document_hash` | `str` | pattern `^[a-f0-9]{64}$` |
| `size_bytes` | `int` | > 1000 |
| `title_pt` | `str` | min_length=1, stripped |
| `author` | `str \| None` | — |
| `year` | `str \| None` | normalizado (só 4 dígitos) |
| `download_url` | `HttpUrl` | — |
| `description_pt` | `str \| None` | nullable (falha LLM não bloqueia) |

### Redis State Schema

| Key | Tipo Redis | Semântica |
|-----|-----------|-----------|
| `bronze:seen` | Set | Códigos já processados pelo bronze layer (idempotência) |
| `bronze:jobs` | Stream | Work queue: `{code, dag_run_id}` por arquivo |
| `bronze:results:{dag_run_id}` | Hash | `{code: "pass\|fail\|duplicate"}` por run |
| `silver:jobs` | Stream | Work queue: `{code, dag_run_id}` por arquivo |
| `silver:results:{dag_run_id}` | Hash | `{code: "pass\|fail\|error_msg"}` por run |

---

## Padrão Scatter-Gather (detalhe técnico)

```
Airflow Task                Redis                    Worker (N instâncias)
─────────────────────────────────────────────────────────────────────────
publish_jobs()
  XADD bronze:jobs ×N ──→ Stream bronze:jobs
                                    ←── XREADGROUP(count=1) ── worker_1
                                    ←── XREADGROUP(count=1) ── worker_2
                                    ...processa 1 doc cada...
                           Hash bronze:results ←── HSET code "pass"
                                               ←── XACK msg_id

wait_results() [sensor]
  HLEN(results) == N?  ──→ Redis: HLEN bronze:results:{run_id}
  OU elapsed >= timeout?
  → True → next task
```

**Regra do reduce:**
- Aguarda `HLEN == expected` OU `elapsed >= timeout`
- Códigos ausentes no hash de resultados = timeout = quarentena + email
- Bronze timeout: 5 min | Silver timeout: 30 min

---

## Assumptions

| ID | Assumption | If Wrong, Impact | Validated? |
|----|------------|------------------|------------|
| A-001 | `docker compose up --scale silver-worker=N` distribui jobs via Redis consumer groups corretamente | Workers processariam o mesmo doc múltiplas vezes (duplicação) | [x] Redis XREADGROUP garante exactly-once por consumer group |
| A-002 | MinIO client (boto3 + endpoint override) funciona com o mesmo `S3StorageClient` atual | Precisa de client separado para MinIO | [x] MinIO é S3-compatible; endpoint_url suficiente |
| A-003 | Airflow CeleryExecutor com Redis como broker não conflita com Redis Streams para eventos | Precisaria de Redis separado | [ ] Validar na prática — brokers usam databases separados (db=0 para Celery, db=1 para Streams) |
| A-004 | LLM (OpenAI API ou Ollama) responde em < 30 min por documento no silver timeout | Silver timeout precisaria ser aumentado | [ ] Dependente de conectividade e modelo escolhido |
| A-005 | `bronze/catalog/{code}.json` sempre existe quando o PDF chega (criado pelo downloader ou auto-gerado) | silver_reduce não teria título para o documento | [x] Auto-gerado com `{"code": code, "title": code}` se ausente |

---

## Clarity Score Breakdown

| Element | Score | Notes |
|---------|-------|-------|
| Problem | 3/3 | Race conditions, acoplamento ingest/transform, stack AWS-específica — tudo específico |
| Users | 3/3 | 3 personas com pain points concretos |
| Goals | 3/3 | MUST/SHOULD/COULD com critérios mensuráveis |
| Success | 3/3 | 11 critérios testáveis com números |
| Scope | 3/3 | Lista explícita do que foi removido (Terraform, LocalStack, EKS, SQS, Athena) |
| **Total** | **15/15** | |

---

## Open Questions

Nenhuma — ready for Design.

A-003 e A-004 das Assumptions são riscos técnicos a validar durante o Design (Redis DB isolation para Celery vs Streams) e Build (LLM timeout real).

---

## Revision History

| Version | Date | Author | Changes |
|---------|------|--------|---------|
| 1.0 | 2026-05-13 | define-agent | Initial version from BRAINSTORM_BOOKFORGE_PIPELINE_V2.md |

---

## Next Step

**Ready for:** `/design .claude/sdd/features/DEFINE_BOOKFORGE_PIPELINE_V2.md`
