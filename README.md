# ⚡ PayStream — Real-time Payments & Fraud Lakehouse

**Kafka → Spark Structured Streaming → Delta Lake (medallion) → stateful fraud detection → Terraform on AWS**

[![ci](https://github.com/ManasiRawas/realtime-payments-lakehouse/actions/workflows/ci.yml/badge.svg)](https://github.com/ManasiRawas/realtime-payments-lakehouse/actions/workflows/ci.yml)
· **Live dashboard:** https://paystream-lakehouse.streamlit.app

A streaming data platform for card payments. It ingests authorisation events from Kafka and lands them in Delta Lake.
On the way through it handles the problems that real streams have: late events, duplicate deliveries, malformed messages and changing reference data.
It also flags fraud patterns in real time with per-card state.

Every push runs the **whole pipeline end to end in CI**, against a real Kafka broker with Spark 4 and Delta Lake 4.
CI then asserts the results and publishes the gold tables to the dashboard.

---

## What it does

| Layer | Table | What happens |
|---|---|---|
| Source | Kafka `payments`, `merchant_updates` | A Python simulator streams card payments (≈3% late by up to 20 min, ≈2% duplicate deliveries, ≈0.5% malformed) plus merchant change events |
| **Bronze** | `bronze/payments`, `bronze/quarantine` | Raw records parsed with Kafka metadata (partition, offset, timestamp). Unparseable records go to quarantine, so they **never stop the stream** |
| **Silver** | `silver/payments` | `dropDuplicatesWithinWatermark(event_id)` gives exactly-once results on at-least-once delivery with bounded state. Also: typed columns, USD conversion, merchant enrichment, and 7 data-quality expectations (failures are flagged, not dropped). Partitioned by date |
| **Silver** | `silver/merchants` | SCD type 1 dimension kept current by a `foreachBatch` **MERGE** of CDC events (latest change wins, older out-of-order changes ignored). Delta time travel shows any past version |
| **Gold** | `gold/minute_metrics` | 1-minute tumbling windows by category × country: volume, approval rate, unique cards, cross-border share |
| **Gold** | `gold/fraud_alerts` | Real-time fraud rules (below) |
| Ops | all tables | `OPTIMIZE` + `Z-ORDER BY card_id`, `VACUUM`, table history |

### Fraud rules

| Rule | Type | Logic |
|---|---|---|
| Card testing | **stateful** (`applyInPandasWithState`) | ≥5 e-commerce charges under $5 on one card within 3 minutes |
| Impossible travel | **stateful** | Card-present payments in two countries within 30 minutes. Late arrivals also count |
| High-risk spend | stateless | ≥7× the merchant's typical ticket at a high-risk merchant |

State is kept per card with an event-time timeout, so it stays small however long the stream runs.
The simulator writes a hidden ground-truth label on each event; the detection logic never reads it. CI uses those labels to **score every rule's precision and recall** and fails the build if either drops below 0.6.

**Latest CI run: 40,000 events through a real Kafka broker**

| Rule | Alerts | Precision | Recall |
|---|---|---|---|
| Card testing | 143 | **1.00** | **1.00** |
| Impossible travel | 183 | **1.00** | **1.00** |
| High-risk spend | 117 | 0.78 | 0.92 |

Pipeline checks from the same run:
- 39,838 messages reached bronze and 162 malformed ones were quarantined.
- 39,082 rows landed in silver with **0 duplicates**; 145 rows were flagged by data-quality checks.
- The merchant CDC MERGE moved high-risk merchants from 166 to 155, and the change is visible through time travel.
- Gold produced 10,110 one-minute metric windows.

Each run writes these numbers to `snapshot/run_summary.json`.

## Architecture

```
producer ──► Kafka (KRaft) ──► Spark Structured Streaming ──► Delta Lake on S3 / MinIO
                payments          bronze ─► silver ─► gold          │
                merchant_updates  foreachBatch MERGE (CDC)          ├─► Glue crawlers ─► Athena
                                  applyInPandasWithState rules      └─► Streamlit dashboard (delta-rs + DuckDB, no Spark)
```

Each layer is its own streaming query with its own checkpoint, so any layer can be restarted or replayed on its own.
CI runs the pipeline twice and asserts that **the second run adds nothing**, which proves replays are idempotent.

## Infrastructure (Terraform, `terraform/`)

| Module | Resources |
|---|---|
| `storage` | S3 lake bucket: versioned, KMS-encrypted, public access blocked, lifecycle (bronze → Standard-IA after 30 days, old versions expire after 14) |
| `catalog` | Glue databases for bronze/silver/gold, plus **native Delta crawlers** so the tables are queryable in Athena |
| `compute` | EMR Serverless Spark application (auto start/stop, capacity caps) and a least-privilege job role |
| `streaming` | MSK Serverless with IAM auth. **Off by default** (`enable_msk`) because it bills hourly |
| `envs/dev` | Wires the modules together and adds an AWS Budgets alarm at 80% of forecast spend |

```bash
cd terraform/envs/dev
cp terraform.tfvars.example terraform.tfvars
terraform init && terraform plan
```

CI runs `terraform fmt -check` and `terraform validate` on every push.

## Run it

**Everything in Docker** (Kafka, MinIO as S3, producer, streaming jobs, dashboard):

```bash
docker compose up -d --build
# dashboard     http://localhost:8501
# MinIO console http://localhost:9001   (minio / minio12345)
```

**Step by step** (Python 3.12 and Java 17, with a Kafka on localhost:9092):

```bash
pip install -r requirements-dev.txt
make test        # unit + streaming tests, no Kafka needed
make produce     # 40k events into Kafka
python -m lakehouse.jobs.pipeline run --available-now
make maintain    # OPTIMIZE / Z-ORDER / VACUUM
make report      # assertions, rule scores, dashboard snapshot
make dashboard
```

## Tests and CI

- **Unit tests** (no Spark): simulator messiness and determinism, and the per-card fraud state machine (sliding windows, alerting once per burst, state carried across micro-batches, out-of-order input).
- **Spark tests**: quarantine of malformed records; silver de-duplication, DQ flags, enrichment and cross-border logic; gold windows; and a **real streaming query over three micro-batches** with the rules scored against ground truth.
- **End-to-end CI job**, using a real Kafka broker as a service container:
  1. Produce 40k events.
  2. Run all layers with `availableNow`.
  3. Run them again to check the replay is a no-op.
  4. Run maintenance.
  5. Assert: no duplicates in silver, quarantine populated, DQ checks firing, CDC MERGE executed, every rule at precision and recall ≥ 0.6.
  6. Commit the gold snapshot that the dashboard reads.
- **Terraform**: `fmt` and `validate` on every push.

## Engineering notes

- **Watermarks:** 30 minutes for de-duplication (covers the simulator's 20-minute lateness) and 10 minutes for windows and fraud state. Events later than that are dropped from those operators by design. Bronze still keeps every event.
- **Late events and state timeouts:** a late event can make a card's last-seen time older than the current watermark. The state timeout is therefore set to `max(last event + TTL, watermark + 1 min)`, because Spark rejects timeouts that are behind the watermark. Testing with late data caught this bug.
- **Version pins:** PySpark 4.0's `applyInPandasWithState` is not yet compatible with pandas 3, so the pipeline pins pandas 2.2 and pyarrow 18.
- **Concurrent writers:** the two alert queries append to the same Delta table. Delta's optimistic concurrency lets blind appends commit without conflicts.

## Stack

Python 3.12 · Apache Kafka 3.9 (KRaft) · Apache Spark 4.0 Structured Streaming · Delta Lake 4.0 · delta-rs · DuckDB · Streamlit · Plotly · Terraform (AWS S3, Glue, EMR Serverless, MSK Serverless, IAM, Budgets) · Docker Compose · MinIO · GitHub Actions · pytest
