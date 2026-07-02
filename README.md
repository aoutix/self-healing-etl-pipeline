# Self-Healing Guardrailed ETL Pipeline

A production-grade ETL pipeline for industrial sensor logs built with **LangGraph**, **Instructor**, **SQLAlchemy**, and **Kubernetes**.

```
Raw S3 Logs → [Input Guardrail] → [Extractor Agent] → [Output Guardrail] → PostgreSQL
                     ↓                    ↑                   ↓
                  (PII/SQLi)         Self-Heal Loop      (bounds fail)
                  Dead-Letter ←──── max 3 retries ──────────────┘
```

---

## Directory Structure

```
etl-pipeline/
├── src/
│   ├── extract.py      Stage 1 – mock S3 event trigger + RawBatch
│   ├── transform.py    Stage 2 – LangGraph graph (3 nodes + self-healing edge)
│   ├── load.py         Stage 3 – SQLAlchemy batch upsert to PostgreSQL
│   └── main.py         Orchestrator (argparse CLI)
├── tests/
│   └── test_pipeline.py  25 offline unit tests (no DB, no OpenAI key needed)
├── k8s/
│   └── job.yaml        Kubernetes CronJob + one-shot Job manifests
├── Dockerfile          Multi-stage build (builder + runtime, non-root user)
├── docker-compose.yml  Local dev stack (postgres + etl service)
├── requirements.txt    Pinned Python dependencies
└── .env.example        Environment variable template
```

---

## Architecture Deep-Dive

### Stage 1 — Extract (`extract.py`)

Simulates an S3 `PutObject` event trigger. In production, replace the mock corpus with a real `boto3.client("s3").get_object(...)` call. The `S3Event` / `RawBatch` dataclasses mirror the AWS Lambda SQS event envelope.

### Stage 2 — Transform (`transform.py`)

A **LangGraph `StateGraph`** with immutable `PipelineState` (Pydantic model) threaded through every node:

| Node | Role | On failure |
|------|------|------------|
| `input_guardrail` | Regex scan for PII (email, SSN) and prompt-injection patterns | Immediately routes to `dead_letter` — no retries |
| `extractor_agent` | Parses raw text → `LogRecord` via Instructor/LLM (or heuristic fallback offline) | Sets `parse_error`, proceeds to `output_guardrail` |
| `output_guardrail` | Re-validates `LogRecord` against Pydantic field validators (ISO timestamp + engineering bounds) | Routes to `increment_retry` → `extractor_agent` |
| `increment_retry` | Increments `retry_count` | Always flows to `extractor_agent` |
| `dead_letter` | Marks record as failed, logs reason | Always flows to `END` |

**Self-Healing Loop**: `output_guardrail` → `increment_retry` → `extractor_agent` loops up to `max_retries=3` times, passing the previous error message back into the LLM prompt so it can self-correct. After 3 failures the record is routed to the dead-letter node.

### Stage 3 — Load (`load.py`)

Two PostgreSQL tables managed via **SQLAlchemy 2.x ORM**:

- `sensor_metrics` — validated records, batch-upserted with `ON CONFLICT DO UPDATE` on `(timestamp, metric_name)`.
- `dead_letter_queue` — rejected records with `raw_text`, `reason`, and `retry_count`.

Connection pooling (`pool_size=5`, `max_overflow=10`, `pool_pre_ping=True`) is configured for production use.

---

## Quick Start

### Local (no Docker)

```bash
# 1. Clone and install
pip install -r requirements.txt

# 2. Copy env template
cp .env.example .env
# Edit .env if you have a real OpenAI key or local postgres

# 3. Dry-run (no DB required)
PYTHONPATH=src python src/main.py --dry-run

# 4. Single record mode
PYTHONPATH=src python src/main.py --record "2024-03-15T08:23:41Z | SENSOR-42 | temperature_celsius | 87.3 | OK"
```

### Docker Compose (with PostgreSQL)

```bash
# Optionally set your real OpenAI key
export OPENAI_API_KEY=sk-...

# Start postgres + run the ETL job
docker compose up --build

# To run with real DB writes, edit docker-compose.yml:
# command: []   # remove --dry-run
```

### Run Tests

```bash
# No DB or OpenAI key needed — fully offline
PYTHONPATH=src pytest tests/ -v
```

---

## Kubernetes Deployment

### 1. Build and push the image

```bash
docker build -t <REGISTRY>/etl-pipeline:latest .
docker push <REGISTRY>/etl-pipeline:latest
```

Replace `<REGISTRY>` in `k8s/job.yaml` with your actual registry (e.g. `gcr.io/my-project`).

### 2. Create secrets

```bash
kubectl create secret generic etl-db-secret \
  --from-literal=POSTGRES_PASSWORD='<your-db-password>'

kubectl create secret generic etl-openai-secret \
  --from-literal=OPENAI_API_KEY='sk-...'
```

### 3. Apply manifests

```bash
kubectl apply -f k8s/job.yaml
```

This creates:
- A **`Namespace`** (`etl`)
- A **`ServiceAccount`** (no k8s API token mounted)
- A **`ConfigMap`** for non-secret env vars
- A **`CronJob`** running every 15 minutes (`Forbid` concurrency policy)
- A one-shot **`Job`** for manual/CI triggers

### 4. Monitor

```bash
# Watch the job
kubectl -n etl get pods -w

# Tail logs
kubectl -n etl logs -f -l app.kubernetes.io/name=etl-pipeline

# Describe failures
kubectl -n etl describe job etl-pipeline-job
```

---

## Configuration Reference

| Variable | Default | Description |
|----------|---------|-------------|
| `POSTGRES_HOST` | `localhost` | PostgreSQL hostname |
| `POSTGRES_PORT` | `5432` | PostgreSQL port |
| `POSTGRES_DB` | `etl_db` | Database name |
| `POSTGRES_USER` | `etl_user` | Database user |
| `POSTGRES_PASSWORD` | `etl_pass` | Database password (use a secret in prod) |
| `OPENAI_API_KEY` | `sk-placeholder` | OpenAI key; omit to use heuristic parser |
| `SQLALCHEMY_ECHO` | `0` | Set to `1` to log all SQL statements |

---

## Extending the Pipeline

**Add a new PII pattern** — append to `_PII_PATTERNS` in `transform.py`.

**Add a new metric with custom bounds** — add an entry to `ENGINEERING_BOUNDS` in `transform.py`.

**Replace mock extract with real S3** — replace the body of `extract()` in `extract.py`:
```python
import boto3
obj = boto3.client("s3").get_object(Bucket=event.bucket, Key=event.key)
lines = obj["Body"].read().decode().splitlines()
```

**Use a real LLM** — set `OPENAI_API_KEY` to a valid key. The pipeline automatically switches from heuristic to LLM-based extraction.

**Swap OpenAI for another provider** — `_get_client()` in `transform.py` wraps any Instructor-compatible client (Anthropic, Cohere, Gemini, local Ollama, etc.).
