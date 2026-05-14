# BRAINSTORM: BookForge Pipeline V2 — Event-Driven Medallion

> Reformulação da arquitetura para solução mais simples, open source e verdadeiramente event-driven com paralelização por arquivo.

## Metadata

| Attribute | Value |
|-----------|-------|
| **Feature** | BOOKFORGE_PIPELINE_V2 |
| **Date** | 2026-05-13 |
| **Author** | Bruno Freire |
| **Status** | Shipped 2026-05-14 |
| **Source** | Brainstorm interativo — insatisfação com design AWS-heavy anterior |

---

## Contexto e Motivação

O design anterior (V1) usava LocalStack + SQS + KEDA + EKS + Terraform, o que é pesado, AWS-específico e difícil de rodar localmente. A reformulação prioriza:

- Stack 100% open source (MinIO, Redis, Mailhog)
- Docker Compose como plataforma de execução (sem K8s local)
- Verdadeira separação entre **ingestão** e **transformação**
- Paralelização real por arquivo via scatter-gather
- Sem race conditions no estado compartilhado

---

## Decisões de Exploração

| Questão | Decisão | Motivo |
|---------|---------|--------|
| Deployment | Docker Compose | Simples, `--scale` para workers, sem K8s overhead |
| Fila de eventos | Redis Streams | Já no compose para Airflow broker; mais simples que Kafka |
| Storage | MinIO | S3-compatible open source; elimina LocalStack |
| Estado compartilhado | Por-documento + reduce | Zero race condition; fácil re-processar um doc |
| Alertas | Airflow EmailOperator + Mailhog | Nativo ao Airflow; Mailhog captura emails em dev |

---

## Stack Definitiva

```
┌──────────────────────────────────────────────────────────┐
│ Docker Compose Services                                   │
├──────────────────────────────────────────────────────────┤
│ airflow-scheduler + airflow-webserver  (:8080)           │
│ postgres          — Airflow metadata DB                  │
│ redis             — Streams (eventos) + Broker Airflow   │
│ minio             — Object storage S3-compat (:9000/9001)│
│ bronze-worker     — hash + catalog (escalável)           │
│ silver-worker     — describe/translate/covers (escalável)│
│ mailhog           — SMTP catch-all dev (:8025)           │
│ ollama            — LLM local                            │
└──────────────────────────────────────────────────────────┘
```

---

## Arquitetura: Dois Pipelines Separados

### Pipeline 1 — Ingestão (agnóstico)

```
[qualquer processo]
  s01_download --mode incremental  (próximos N livros do site)
  s01_download --mode sequential   (todos de uma vez)
  upload manual via MinIO UI / mc / boto3
  qualquer outro processo externo
        ↓
  MinIO: bronze/pdfs/{code}.pdf
  MinIO: bronze/catalog/{code}.json  (metadados mínimos)
```

O pipeline de ingestão é desacoplado. Não sabe que o pipeline de transformação existe.

### Pipeline 2 — Transformação (event-driven, Airflow orquestra)

```
[MinioSensor]
  Poll MinIO bronze/pdfs/ a cada 30s
  Detecta PDFs sem entrada em bronze:seen (Redis Set)
        ↓ novos códigos encontrados
━━━━━━━━━━━━━━━━━ BRONZE LAYER ━━━━━━━━━━━━━━━━━━━━
[publish_bronze_jobs]
  XADD bronze:jobs  {code: "12345"} × N  (1 msg por arquivo)
        ↓ bronze-workers consomem em paralelo
  Para cada código:
    SHA-256 do PDF
    Escreve bronze/{code}/hash.json
    HSET bronze:results {code: "pass|fail"}
        ↓
[wait_bronze_results]  ← PythonSensor
  Retorna True quando:
    HLEN(bronze:results) == N  (todos responderam)
    OU elapsed >= timeout_minutes  (janela de tempo esgotou)
        ↓
[bronze_reduce]
  Lê todos bronze:results
  Detecta duplicatas (mesmo SHA-256, códigos diferentes)
  Quarentena: bronze/quarantine/{code}.json
  Email se qualquer falha/duplicata
  Publica 1 evento: silver:start  {codes: [...passing...]}
  Marca codes como bronze:seen

━━━━━━━━━━━━━━━━━ SILVER LAYER ━━━━━━━━━━━━━━━━━━━━
[publish_silver_jobs]
  Para cada code em passing:
    XADD silver:jobs  {code, run_id}  (1 msg por arquivo)
        ↓ silver-workers consomem em paralelo
  Para cada código:
    s03_describe  → silver/{code}/description.json
    s04_translate → silver/{code}/translation.json
    s05_translate_descriptions → silver/{code}/desc_translation.json
    s06_covers    → silver/{code}/cover.png
    HSET silver:results {code: "pass|fail|error_msg"}
        ↓
[wait_silver_results]  ← PythonSensor (mesmo padrão bronze)
  N respostas OU timeout
        ↓
[silver_reduce]
  Valida com Pydantic SilverDocument
  Quarentena: silver/quarantine/{code}.json
  Gera silver/documents.jsonl  (todos os válidos)
  Email se qualquer falha
  Publica 1 evento: gold:start  {run_id}

━━━━━━━━━━━━━━━━━ GOLD LAYER ━━━━━━━━━━━━━━━━━━━━━
[gold_task]  ← triggered por gold:start
  Lê silver/documents.jsonl
  Gera gold/localized_catalog.parquet
  Gera gold/universal_metadata.parquet
  Quality check final
  Email se falhar
  Escreve gold/quality_report.json
```

---

## Padrão Scatter-Gather (por camada)

```
Airflow                Redis Stream          Workers (escalável)
   │                        │                      │
   │── XADD jobs × N ──────→│                      │
   │                        │←── XREADGROUP ───────│
   │                        │                      │ processa 1 doc
   │                        │──── HSET results ───→│
   │                        │                      │
   │── poll HLEN ──────────→│                      │
   │  (sensor: N resultados │                      │
   │   OU timeout)          │                      │
   │                        │                      │
   │── reduce(todos) ───────┘                      │
   │   → próxima camada                            │
```

---

## Regra do Reduce (Janela Temporal)

O sensor do Airflow retorna `True` quando:
1. `HLEN(camada:results) == len(expected_codes)` — todos os workers responderam
2. `elapsed >= timeout_minutes` — janela de tempo esgotou

O `reduce` trata códigos sem resultado como falha → quarentena + email.

Isso garante que **uma falha de worker não bloqueia o pipeline para sempre**.

Timeout por camada:
- Bronze: 5 min (só hash, rápido)
- Silver: 30 min (LLM calls, pode ser lento)

---

## Armazenamento por Documento (sem race condition)

```
MinIO bronze/
  pdfs/{code}.pdf
  catalog/{code}.json       ← metadados do livro
  {code}/hash.json          ← resultado do bronze-worker
  quarantine/{code}.json    ← registros rejeitados

MinIO silver/
  {code}/description.json
  {code}/translation.json
  {code}/desc_translation.json
  {code}/cover.png
  documents.jsonl           ← output do silver_reduce (todos válidos)
  quarantine/{code}.json

MinIO gold/
  localized_catalog.parquet
  localized_catalog.json
  universal_metadata.parquet
  universal_metadata.json
  quality_report.json
```

Nenhum arquivo é escrito por dois workers ao mesmo tempo. O `reduce` é sempre single-threaded no Airflow.

---

## Escalabilidade

```bash
# Gargalo na camada prata? Aumenta workers:
docker compose up --scale silver-worker=5

# Gargalo no bronze (muitos PDFs)?
docker compose up --scale bronze-worker=3

# Volta ao normal:
docker compose up --scale silver-worker=1
```

Cada worker é stateless — lê de Redis, escreve em MinIO, pronto.

---

## Queries sobre Parquet

DuckDB (zero-config, sem Athena) para queries locais:

```python
import duckdb
duckdb.sql("SELECT id, title.pt FROM read_parquet('s3://gold/localized_catalog.parquet') LIMIT 10")
```

MinIO configurado como endpoint S3 para DuckDB via `httpfs`.

---

## O que foi REMOVIDO (YAGNI)

| Removido | Motivo |
|----------|--------|
| LocalStack | Substituído por MinIO + Redis nativos |
| Terraform | Docker Compose é suficiente para o challenge |
| EKS + KEDA | Docker Compose `--scale` atende o mesmo objetivo |
| SQS | Redis Streams é mais simples e open source |
| DynamoDB run registry | Redis key simples ou JSON no MinIO |
| AWS Glue + Athena | DuckDB lê Parquet direto do MinIO |
| `bookforge_ingest` DAG | Ingestão é externa; sensor detecta automaticamente |

---

## Abordagens Consideradas e Rejeitadas

### Abordagem Rejeitada: Kafka
**Por quê não:** Kafka KRaft no Docker Compose adiciona 3+ serviços (broker, controller, schema registry). Redis Streams entrega o mesmo scatter-gather com 1 serviço que já existe no compose.

### Abordagem Rejeitada: Airflow Dynamic Task Mapping interno
**Por quê não:** Usar `task.expand()` no Airflow coloca toda lógica de paralelização dentro do DAG, sem workers externos. Não permite `docker compose --scale` e acoplaria a lógica de worker ao Airflow.

### Abordagem Rejeitada: PostgreSQL como state store
**Por quê não:** Adiciona SQL schema ao projeto. Redis Hash/Set cobre o mesmo caso de uso com menos complexidade.

---

## Draft de Requisitos para /define

- [ ] `s01_download` aceita `--mode incremental|sequential` e `--limit N`
- [ ] MinioSensor detecta PDFs novos comparando com Redis Set `bronze:seen`
- [ ] `bronze-worker`: stateless, consome `bronze:jobs`, escreve hash, atualiza `bronze:results`
- [ ] `silver-worker`: stateless, consome `silver:jobs`, roda describe+translate+covers, atualiza `silver:results`
- [ ] Sensor `wait_results`: `HLEN == N || elapsed >= timeout` → trigger reduce
- [ ] `bronze_reduce`: dedup + quarantine + email + publica `silver:start`
- [ ] `silver_reduce`: Pydantic validate + quarantine + email + publica `gold:start`
- [ ] `gold_task`: lê `silver/documents.jsonl` → parquet → quality report
- [ ] Mailhog no compose para captura de emails em dev
- [ ] `docker compose up --scale silver-worker=N` funciona sem configuração extra
- [ ] DuckDB para queries sobre Parquet no MinIO

---

**Próximo passo:** `/define .claude/sdd/features/BRAINSTORM_BOOKFORGE_PIPELINE_V2.md`
