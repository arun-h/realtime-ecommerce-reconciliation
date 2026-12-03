# realtime-ecommerce-reconciliation

Streaming reconciliation of **orders, payments (real Stripe webhooks) and inventory events**.
For every order, the pipeline records whether a payment and an inventory reservation
arrived within a 60-second SLA window, and routes malformed events to a dead-letter store.

**Stack:** Kafka · PySpark Structured Streaming · PostgreSQL · FastAPI · Airflow · Docker Compose

---

## Problem

Order, payment and inventory services emit events independently, so their views of
one order can disagree. This project handles these cases:

| Scenario | How this project handles it |
|---|---|
| Stripe retries a webhook → duplicate payment events | Composite primary keys + `ON CONFLICT`; reconciliation picks one payment per order (`DISTINCT ON`) |
| Malformed or incomplete event | Rejected to `dead_letter_events` with a failure reason; the pipeline keeps running |
| Payment late or missing | Order row shows `payment_sla_met = false` / null `payment_id` |
| Inventory reservation late or missing | Same, via `inventory_sla_met` |
| Payment exists but the order is missing | **Not detected yet** — reconciliation is anchored on orders (see [Roadmap](#roadmap)) |

---

## Architecture

![Core architecture](docs/architecture.png)

```
Order producer ─────────────► order-events ──────┐
Inventory producer ─────────► inventory-events ──┼─► PySpark foreachBatch
                                                 │     (1 subscription, 30 s trigger, MinIO checkpoints)
Stripe ─► FastAPI receiver ─┬─► payment-events ──┘   │
                            └─► stripe-raw-events    ├─ 1. parse JSON (explicit schemas)
                                  (append-only)      ├─ 2. null-key reject ─┐
                                                     ├─ 3. UDF rule reject ─┴─► PostgreSQL dead_letter_events
                                                     │                          + Kafka dead-letter-events
                                                     │                              ─► dlq_consumer
                                                     ├─ 4. write raw events  ─► PostgreSQL raw_*_events
                                                     └─ 5. SQL LEFT JOIN     ─► PostgreSQL reconciled_order_events
                                                           (60 s window)          + pipeline_metrics
                                                                                       │
                                                                                       ▼
                                                                         Airflow (daily) reads PostgreSQL
                                                                         ─► quality_check_results,
                                                                            hourly_sla_summary, dlq_daily_summary
```

### Event flow

1. Order created → `order-events`; inventory reserved → `inventory-events`.
2. Stripe webhook arrives at FastAPI. The raw payload is written to `stripe-raw-events`
   first, then normalised (cents → dollars, Unix time → ISO 8601) into `payment-events`.
3. Spark reads all three topics every 30 s. Each micro-batch validates events, writes
   them to PostgreSQL, then runs one SQL reconciliation query.
4. The query joins payments and inventory to orders within 60 s, computes latency and
   SLA flags, and upserts into `reconciled_order_events`.
5. Airflow runs daily data-quality checks and builds summary tables.

---

## Design decisions

**Reconciliation runs as SQL inside `foreachBatch`, not as a Spark stream-stream join.**
A three-way left outer join needs watermarks on both sides, but a joined stream can carry
only one event-time column — the two requirements conflict. After several failed fixes
the join moved into PostgreSQL. Trade-off: it is not a "true" streaming join, but it is
idempotent, tolerates arrival gaps between related events, and the query can be run and
debugged on its own. Full story: [`docs/INCIDENTS.md`](docs/INCIDENTS.md).

**Raw Stripe events are stored before any transformation.** `stripe-raw-events` is
append-only, so the original payload is preserved for replay.

**Idempotent writes.** Every table has a composite key on business fields; raw tables use
`ON CONFLICT DO NOTHING`, the reconciled table uses `ON CONFLICT DO UPDATE`. Kafka replays
and re-runs do not create duplicates.

**Two validation layers.**
1. Null primary-key filter (schema-level).
2. Business-rule validators in `spark/validators.py` (event-type whitelist, amount bounds,
   timestamp parsing, schema version).

Rejected rows go to `dead_letter_events` in PostgreSQL (authoritative store, includes the
raw payload). A summary is also published to the Kafka `dead-letter-events` topic on a
best-effort basis. `consumers/dlq_consumer.py` reads that topic for monitoring only
(`make dlq`); it does not write to PostgreSQL.

**Fault injection.** Producers deliberately emit bad data:

| Producer | Fault rate | Fault types |
|---|---|---|
| Order | 5% | missing id / timestamp / event type, invalid amount, unknown schema version |
| Inventory | 3% | missing SKU / timestamp, invalid quantity, unknown warehouse |
| Payment (simulated, optional) | 8% + 5% duplicates | missing ids, string amount, future timestamp |

---

## Results

One ~20-minute clean local run on WSL2 (Spark `local[2]`, orders produced at `2.0/s`,
inventory at `1.5/s`, and `60` Stripe CLI test triggers):

| Metric | Result | How measured |
|---|---|---|
| Ingest throughput | `1.77` order events/s (`2,042`), `1.24` inventory events/s (`1,478`), `0.24` payment events/s (`180`, incl. `120` `PAYMENT_CONFIRMED`) | `raw_*_events.ingested_at` span |
| Reconciliation SQL step | avg `33 ms`, min `18 ms`, max `100 ms` (`31` batches) | `pipeline_metrics.processing_duration_ms` — times the upsert query only |
| Full micro-batch wall time | avg `38.2 s`, min `17.5 s`, max `48.9 s` (`31` batches) | `logs/spark.log` (`batch_completed` lines) |
| Webhook-to-DB ingestion lag | `55.18 s` P50, `77.72 s` P95, `80.15 s` P99 (`n = 120`) | `raw_payment_events` (`ingested_at - event_timestamp`) |
| Events rejected to DLQ | `144` across `8` failure categories (`145` received by `make dlq`, `0` errors) | `dead_letter_events` / `consumers/dlq_consumer.py` |
| Duplicate handling | Duplicate order sent twice (`ORD-DUPE-TEST`) stored once (`count = 1`) | `raw_order_events` `ON CONFLICT DO NOTHING` |

Notes:
- The SQL step is fast; the rest of each micro-batch is Spark-side work (several actions
  per batch on `local[2]`). It was not profiled. Local Spark is the bottleneck here.
- Payment/inventory match rates and payment "latency" in this demo depend on the
  simulated order linkage described below, so they are **not** reported as accuracy or
  performance figures.

---

## Test data and order linkage

Stripe test triggers carry no order metadata. For local runs, `get_recent_order_id()`
(in `consumers/stripe_receiver.py` and `producers/inventory_producer.py`) attaches a
recently ingested order id from PostgreSQL to each payment / inventory event.

- This is a **demo bridge, not production logic**. In production the order service passes
  `order_id` in the PaymentIntent metadata and in the inventory reservation request.
- Producers also back-date event timestamps (orders up to 300 s, inventory up to 120 s) to
  exercise late-arrival handling. Because of that, whether a bridged event falls inside
  the 60 s window is largely decided by the simulated skew.

---

## Quickstart

**Prerequisites:** Docker Desktop, Python 3.12, **Java 11** (PySpark), Stripe CLI
(`stripe login`), and about 6 GB RAM available to WSL2 (3.8 GB crashed the Spark JVM; 5.7 GB worked).

```bash
git clone https://github.com/arun-h/realtime-ecommerce-reconciliation.git
cd realtime-ecommerce-reconciliation

# Environment — the demo scripts expect a venv named "ecomvenv"
python3 -m venv ecomvenv && source ecomvenv/bin/activate
pip install "apache-airflow==2.10.0" \
  --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-2.10.0/constraints-3.12.txt"
pip install -r requirements.txt

# Config
cp .env.example .env
#   Fill in POSTGRES_*, MINIO_ROOT_USER / MINIO_ROOT_PASSWORD (must not be empty),
#   and STRIPE_WEBHOOK_SECRET (from `stripe listen --print-secret`).
#   If STRIPE_WEBHOOK_SECRET is empty, signature verification is skipped (dev only).

make init          # start Docker services and create Kafka topics
make demo          # start producers, Stripe receiver + listener, Spark job
```

The first Spark start downloads Kafka / S3A JARs and can take 10+ minutes.

In other terminals:

```bash
make demo-watch    # filtered live Spark output
make demo-status   # which components are running
make db-counts     # row counts per table

stripe trigger payment_intent.succeeded    # send a real Stripe test event

make demo-stop     # graceful shutdown
```

Inspect results:

```bash
make psql
SELECT order_id, payment_sla_met, payment_latency_seconds, inventory_sla_met
FROM reconciled_order_events WHERE payment_id IS NOT NULL LIMIT 10;
SELECT source_topic, failure_reason, COUNT(*) FROM dead_letter_events GROUP BY 1, 2;
```

### Airflow

```bash
export AIRFLOW_HOME=$(pwd)/airflow_project
export AIRFLOW__CORE__LOAD_EXAMPLES=False
airflow standalone      # creates the metadata DB and an admin user (password is printed)
```

| DAG | Schedule | What it does |
|---|---|---|
| `daily_quality_checks` | 06:00 | row counts, null rates, DLQ growth ratio, pipeline-metrics health |
| `daily_aggregations` | 07:00 | hourly SLA summary, daily DLQ breakdown |

The DAGs look at the last 24 h / previous day, so run them after fresh data exists.
Airflow here uses SQLite + `SequentialExecutor` (development only).

### Tests

```bash
make test      # 21 unit tests: 13 validators + 8 DLQ consumer (no Spark / Docker needed)
```

---

## Repository structure

```
├── docker-compose.yml        Kafka, Zookeeper, PostgreSQL, MinIO, Kafka UI
├── Makefile                  init / demo / demo-watch / test / db-counts ...
├── requirements.txt
├── .env.example
├── docs/
│   ├── architecture.png
│   └── INCIDENTS.md          two postmortems (stream-join failure, JVM memory crash)
├── infra/postgres/migrations/001_init.sql     9 tables
├── producers/                base, order, inventory, payment (simulated)
├── consumers/                stripe_receiver.py (FastAPI), dlq_consumer.py (monitoring)
├── spark/                    streaming_job, schemas, validators, sinks, normaliser (unused)
├── airflow_project/dags/     quality_checks.py, daily_aggregations.py
├── scripts/                  start_demo.sh, stop_demo.sh
└── tests/                    test_validators.py, test_dlq_consumer.py
```

Kafka topics are created by `make topics`.

---

## Limitations

- Local only: single-node Spark (`local[2]`), no CI/CD, no cloud deployment.
- Security: no auth or TLS on internal services, no secrets manager; Stripe signature
  verification is skipped when `STRIPE_WEBHOOK_SECRET` is unset.
- MinIO is used for Spark checkpoints. The Parquet archive writer exists in `spark/sinks.py`
  but the streaming job does not call it — no events are archived yet. `spark/normaliser.py` is
  likewise not used by the current job.
- Tests cover the validators and the DLQ monitor only - not the reconciliation SQL, batch writers or DAGs.
- Observability is SQL tables (`pipeline_metrics`, `quality_check_results`, summary tables);
  there is no dashboard or alerting, and `pipeline_metrics` does not record full micro-batch time.
- The order/payment/inventory linkage in the demo is simulated (see above).

## Roadmap

1. Detect orphan payments (payment with no order) — reverse-direction reconciliation.
2. Wire up MinIO Parquet archival and a replay path from `stripe-raw-events`.
3. Tests for the reconciliation SQL and batch writers; gate `get_recent_order_id()` behind a `TEST_MODE` flag.
4. Record full micro-batch time and Kafka lag in `pipeline_metrics`.
5. Airflow on PostgreSQL metadata + `LocalExecutor`.
6. Evaluate Kafka exactly-once vs idempotent sinks at higher volume.
