# FinMesh Architecture

FinMesh is an event-driven financial transaction simulation designed around a

network-of-networks model.

Instead of direct service-to-service calls, independent financial domains

exchange events through Redpanda using the Kafka API.

The current FinMesh runtime combines:

- real-time transaction generation,

- validation,

- exchange execution,

- settlement,

- custody,

- stateful reconciliation,

- tamper-evident ledger persistence,

- analytical storage,

- event search,

- orchestration,

- observability,

- a natural-language intelligence layer,

- a FastAPI application layer,

- and a browser-based investigation and analytics interface.

---

## High-Level Architecture

````mermaid

flowchart TB

BANK[Bank Network\<br/>Trade Producer]

RP[(Redpanda\<br/>Event Streaming)]

VAL[Validator Service]

EX[Exchange Network]

SET[Settlement Network]

CUST[Custody Network]

FLINK[Flink\<br/>Stateful Reconciliation]

LEDGER[Ledger Writer]

PG[(PostgreSQL\<br/>Hash-Chained Ledger)]

VERIFY[Ledger Verifier]

CHW[ClickHouse Writer]

CH[(ClickHouse\<br/>Analytics)]

ESW[Elasticsearch Writer]

ES[(Elasticsearch\<br/>Lifecycle Search)]

INTEL[FinMesh Intelligence]

ROUTER{Query Router}

LLM[LLM]

API[FastAPI\<br/>Application API]

WEB[FinMesh Web UI\<br/>Trade Explorer · Analytics · Ask FinMesh]

BANK -->|raw\.trade\_orders| RP

RP --> VAL

VAL -->|approved.trade\_orders| RP

VAL -->|rejected.trade\_orders| RP

RP --> EX

EX -->|exchange.trade\_executions| RP

RP --> SET

SET -->|settlement.events| RP

RP --> CUST

CUST -->|custody.asset\_movements| RP

RP --> FLINK

FLINK -->|reconciliation.results.v2| RP

RP --> LEDGER

LEDGER --> PG

PG --> VERIFY

RP --> CHW

CHW --> CH

RP --> ESW

ESW --> ES

WEB --> API

API -->|Trade lifecycle| ES

API -->|Platform analytics| CH

API -->|Natural-language questions| INTEL

INTEL --> ROUTER

ROUTER -->|Trade lifecycle queries| ES

ROUTER -->|Aggregate analytics| CH

ES --> LLM

CH --> LLM

LLM --> INTEL

```

## Event-Driven Transaction Lifecycle

The transaction lifecycle is asynchronous.

A trade begins in the Bank Network and is published to:

```text

raw.trade_orders

```

The Validator consumes the raw order and either rejects or approves it.

Approved orders continue through:

```text

approved.trade_orders

    ↓

exchange.trade_executions

    ↓

settlement.events

    ↓

custody.asset_movements

```

Each network owns its part of the lifecycle and communicates through Redpanda

rather than directly calling another service.

This separation is the core of the FinMesh network-of-networks design.

## Bank Network

The Bank Network acts as the transaction producer.

It creates simulated trade orders containing fields such as:

trade ID,

customer ID,

asset,

side,

quantity,

price.

The producer intentionally generates invalid orders occasionally to exercise the

validation and rejection paths.

Events are published to:

```text

raw.trade_orders

```

## Validator Service

The Validator consumes raw trade orders and applies business validation rules.

Examples include:

- allowed asset validation,

- positive quantity validation,

- positive price validation.

- Valid trades are published to:

```text

approved.trade_orders

```

Invalid trades are published to:

```text

rejected.trade_orders

```

Downstream financial networks process approved trades only.

## Exchange Network

The Exchange Network consumes approved orders and simulates execution.

It generates an execution event containing information such as:

- execution ID,

- trade ID,

- asset,

- executed quantity,

- execution price,

- execution timestamp.

- Execution events are published to:

```text

exchange.trade_executions

```

## Settlement Network

The Settlement Network consumes exchange execution events.

Settlement can either succeed or fail.

Typical statuses include:

```text

SETTLED

FAILED

```

Failure scenarios can include simulated reasons such as:

```text

counterparty_timeout

```

Settlement events are published to:

```text

settlement.events

```

## Custody Network

The Custody Network processes asset movements after settlement.

Successful custody produces:

```text

DELIVERED

```

Failure scenarios can produce:

```text

BLOCKED

```

with reasons such as:

```text

asset_freeze

custody_account_mismatch

```

If settlement has already failed, custody processing may be skipped.

Custody events are published to:

```text

custody.asset_movements

```

## Stateful Reconciliation with Apache Flink

The current FinMesh runtime uses Apache Flink for reconciliation.

Flink consumes:

```text

approved.trade_orders

exchange.trade_executions

settlement.events

custody.asset_movements

```

Each stream is transformed into lifecycle flags and combined using UNION ALL.

The stream is then grouped by:

```text

trade_id

```

Flink derives the current reconciliation state.

Possible results include:

```text

CONSISTENT

SETTLEMENT_FAILED

CUSTODY_BLOCKED

PENDING

```

The result is written to an upsert Kafka topic:

```text

reconciliation.results.v2

```

Because the sink uses trade_id as its logical primary key, reconciliation

represents an evolving state for each transaction.

The repository also contains a Python reconciliation implementation under:

```text

core/reconciliation_service/

```

This implementation remains useful for validation and unit testing, while the

full runtime started through make start uses Flink.

## PostgreSQL Hash-Chained Ledger

FinMesh maintains an auditable ledger in PostgreSQL.

Each event is stored with:

the event payload,

the previous ledger hash,

the current event hash.

The hash is calculated using SHA-256 over:

```text

previous_hash + canonical_json(payload)

```

Canonical JSON ensures that logically identical payloads generate the same hash

regardless of dictionary key ordering.

This produces a chain:

```text

Event 1

hash_1

↓

Event 2 includes hash_1

hash_2

↓

Event 3 includes hash_2

hash_3

```

Unreconciled modifications to historical payloads or hash links can be detected by the ledger verifier.

## Ledger Verifier

The ledger verifier reads ledger records in order and validates two invariants.

First:

```text

previous_hash == previous event's event_hash

```

Second:

```text

recalculated event hash == stored event_hash

```

The verifier can detect:

- modified payloads,

- broken links,

- corrupted historical records.

A valid chain produces:

```text

CHAIN_VALID

```

## ClickHouse Analytics

ClickHouse stores analytical copies of FinMesh data.

The current analytical model includes:

```text

approved_trade_events

reconciliation_results

```

The intelligence layer uses ClickHouse for aggregate questions such as:

reconciliation status distribution,

- settlement outcome counts,

- custody outcome counts,

- trades by asset,

- total traded quantity,

- total notional value.

Because reconciliation generates multiple snapshots during a lifecycle, analytics

queries use the latest state per trade through:

```text

argMax(value, inserted_at)

```

This prevents intermediate reconciliation states from being incorrectly counted

as separate trades.

Elasticsearch Lifecycle Search

The Elasticsearch writer consumes lifecycle events from Redpanda and stores them

in:

```text

finmesh-events

```

Indexed streams include:

```text

approved.trade_orders

exchange.trade_executions

settlement.events

custody.asset_movements

reconciliation.results.v2

```

Elasticsearch is used for transaction-specific retrieval.

For example:

```text

What happened to TRD-DEMO-6C3E90?

```

The retriever searches Elasticsearch for the trade ID, reconstructs the lifecycle

chronologically, and passes the event evidence to the intelligence layer.

## FinMesh Intelligence Layer

The natural-language interface is implemented under:

```text

intelligence/

```

The main components are:

```text

main.py

router.py

retriever.py

analytics.py

rag.py

```

The query router determines which backend should answer the question.

Trade-specific queries:

```text

Why did TRD-... fail?

What happened to TRD-DEMO-...?

```

route to:

```text

Elasticsearch

```

Agg

```text

How many trades failed settlement?

Which asset has the highest notional value?

What is the reconciliation status distribution?

```

route to:

```text

ClickHouse

```

The retrieved data is then supplied to the LLM as authoritative context.

The LLM is responsible for explanation, not for generating the underlying

financial facts.

## Orchestration

Apache Airflow provides scheduled operational and data-quality workflows around

the continuously running FinMesh streaming platform.

The current DAGs are:

### `finmesh_health_audit`

Runs every 15 minutes and verifies connectivity to:

- Redpanda,

- Flink,

- ClickHouse,

- Elasticsearch.

### `finmesh_reconciliation_audit`

Runs hourly and performs reconciliation data-quality checks in ClickHouse.

It verifies that:

- reconciliation data exists,

- reconciliation statuses belong to the supported state set,

- the current reconciliation distribution can be summarized.

### `finmesh_ledger_verification`

Runs daily and executes the FinMesh ledger verifier against the PostgreSQL

hash-chained ledger.

Airflow complements the real-time transaction pipeline rather than orchestrating

the transaction lifecycle itself.

## Observability

FinMesh exposes multiple operational interfaces.

Grafana provides analytics and monitoring visualization.

Kibana allows inspection of Elasticsearch data.

Redpanda Console exposes Kafka-compatible topics and events.

The Flink JobManager UI exposes stream-processing job state.

Airflow exposes workflow execution state.

## Development Operations

The Makefile provides a unified local interface.

Key commands include:

```text

make start

make health

make logs

make verify

make stop

```

make start:

1. starts Docker infrastructure,

2. starts host-side Python services through uv,

3. submits the Flink reconciliation job.

make stop:

1. stops host-side FinMesh services,

2. shuts down Docker Compose with a configurable timeout.

## Testing and CI

FinMesh uses GitHub Actions for continuous integration on pushes to `main` and pull requests.

The CI workflow:

1. checks out the repository,

2. configures Python 3.11,

3. installs `uv`,

4. installs project dependencies with `uv sync`,

5. validates key FinMesh Python imports,

6. runs the pytest suite,

7. validates `docker-compose.yml`,

8. compiles the Python source tree.

This provides automated regression protection for the FinMesh codebase.

## Architectural Goal

FinMesh is not intended to reproduce one specific commercial financial platform.

Its goal is to demonstrate a modern event-driven financial data architecture in

which independent networks exchange transaction events while a shared data layer

provides:

- traceability,

- reconciliation,

- tamper-evident audit history,

- analytics,

- event search,

- operational monitoring,

- and AI-assisted investigation.

---

## Distributed Historical Processing — v1.2

FinMesh v1.2 introduces an independent historical processing layer
powered by Apache Spark.

Apache Flink remains responsible for continuous, stateful reconciliation.
Apache Spark handles distributed batch processing, historical
reconciliation, analytics and performance experiments.

### Spark Cluster Architecture

The Spark environment uses Apache Spark 3.5.7 in standalone cluster mode.

```mermaid
flowchart TB
    SUBMIT[Spark Submit] --> MASTER[Spark Master]
    MASTER --> W1[Spark Worker 1]
    MASTER --> W2[Spark Worker 2]
    MASTER --> W3[Spark Worker 3]
    W1 --> DATA[(Historical Data)]
    W2 --> DATA
    W3 --> DATA
```

| Component | Configuration |
|---|---|
| Cluster manager | Spark Standalone |
| Master nodes | 1 |
| Worker nodes | 3 |
| Cores per worker | 1 |
| Memory per worker | 1 GiB |
| Default executor memory | 512 MiB |
| Default shuffle partitions | 24 |
| Deployment | Docker Compose |
| Compose profile | spark |
| Master UI | http://localhost:8083 |

All workers run in separate containers on the same physical host.

PySpark executes inside the Spark containers and does not require
a separate installation in the host Python environment.

### Historical Data Flow

```mermaid
flowchart TD
    GEN[Historical Event Generator]
    RAW[(Raw JSONL Events)]
    ETL[Distributed Spark ETL]
    PQ[(Date-Partitioned Parquet)]
    REC[Spark SQL Reconciliation]
    RECOUT[(Historical Reconciliation)]
    ANA[Spark Historical Analytics]
    ENRICHED[(Enriched Trades)]
    BENCH[Performance Benchmarks]

    GEN --> RAW
    RAW --> ETL
    ETL --> PQ
    PQ --> REC
    REC --> RECOUT
    PQ --> ANA
    RECOUT --> ANA
    ANA --> ENRICHED
    PQ --> BENCH
```

### Historical Event Generator

The historical generator creates synthetic financial transaction
lifecycles independently of the live Redpanda pipeline.

It produces six datasets:

- trade_orders
- approved_trade_orders
- rejected_trade_orders
- trade_executions
- settlement_events
- custody_movements

The generated events follow the existing FinMesh event schemas and
financial lifecycle rules.

Dataset sizes and output locations are configurable.

Existing datasets are protected against accidental overwrites.

### Historical Storage Architecture

Historical datasets are stored under:

```text
data/historical/
```

Named datasets provide isolation between experiments.

```text
data/historical/scale_1m/
├── raw/
│   ├── trade_orders.jsonl
│   ├── approved_trade_orders.jsonl
│   ├── rejected_trade_orders.jsonl
│   ├── trade_executions.jsonl
│   ├── settlement_events.jsonl
│   └── custody_movements.jsonl
└── parquet/
    ├── trade_orders/
    ├── approved_trade_orders/
    ├── rejected_trade_orders/
    ├── trade_executions/
    ├── settlement_events/
    ├── custody_movements/
    ├── historical_reconciliation/
    └── enriched_trades/
```

Raw events use JSON Lines format.

The ETL layer converts raw events into Snappy-compressed Apache
Parquet datasets partitioned by event_date.

Derived reconciliation and enriched trade datasets are currently
written as unpartitioned Parquet datasets.

Generated datasets are excluded from Git.

### Distributed Historical ETL

Implementation:

```text
spark/jobs/historical_etl.py
```

The ETL job performs:

1. Input dataset validation.
2. JSONL ingestion.
3. Schema inference.
4. Timestamp normalization.
5. Event date derivation.
6. Distributed repartitioning.
7. Partitioned Parquet persistence.
8. Output record count validation.

Spark distributes processing tasks across the available workers.

### Historical Reconciliation

Implementation:

```text
spark/jobs/historical_reconciliation.py
```

The batch reconciliation job reads approved orders, executions,
settlement events and custody movements from Parquet.

It combines lifecycle flags and aggregates records by trade_id.

The reconciliation rules follow the same status logic as the
real-time Flink implementation:

- CONSISTENT
- SETTLEMENT_FAILED
- CUSTODY_BLOCKED
- PENDING

The historical reconciliation output contains one record per
approved trade in the generated dataset.

Rejected orders do not enter the historical reconciliation workflow.

Unlike Flink, Spark computes reconciliation over a bounded dataset
rather than continuously updating transaction state.

### Historical Analytics

Implementation:

```text
spark/jobs/historical_analytics.py
```

The historical analytics job enriches approved orders using
execution, settlement and reconciliation datasets.

The resulting analytical model includes:

- order and execution prices,
- order and executed notional,
- price slippage,
- execution latency,
- settlement latency,
- settlement status,
- custody status,
- reconciliation status.

The enriched dataset supports asset-level, settlement-level and
monthly historical analytics.

Lifecycle latency values represent simulated transaction delays,
not Spark processing latency.

### Spark Performance Engineering

FinMesh includes dedicated performance experiments under:

```text
spark/jobs/join_benchmark.py
spark/jobs/parquet_benchmark.py
```

The experiments investigate:

- Broadcast Hash Join,
- Sort Merge Join,
- shuffle partition configuration,
- Adaptive Query Execution (AQE),
- executor memory configuration,
- Parquet partition pruning,
- predicate pushdown,
- column pruning.

Benchmark runs include warmups, repeated measurements and
result consistency validation.

Detailed methodology, measured results and limitations are
documented in [Spark Benchmarks](spark-benchmarks.md).

### Streaming and Batch Responsibilities

| Responsibility | Apache Flink | Apache Spark |
|---|---|---|
| Processing model | Continuous streaming | Bounded batch |
| Input | Redpanda events | Historical files |
| Reconciliation | Evolving trade state | Historical trade state |
| Output | Kafka upsert topic | Parquet |
| Execution | Continuously running | On demand |
| Primary purpose | Operational processing | Historical processing and analytics |

The two processing engines are complementary.

Spark does not replace Flink or modify the existing real-time
transaction lifecycle.

### Runtime Isolation

The historical layer is enabled through an optional Docker Compose
profile named spark.

The existing real-time startup command remains:

```bash
make start
```

The Spark environment is started separately:

```bash
make spark-up
```

Historical processing is executed through:

```bash
make spark-historical DATASET=scale_1m
```

The selected raw dataset must already exist before running this
command.

Spark can be stopped independently:

```bash
make spark-down
```

Historical outputs are not automatically published to Redpanda,
PostgreSQL, ClickHouse or Elasticsearch.

The existing FastAPI application, web interface and FinMesh
Intelligence layer continue to use the live data services.

Airflow does not currently orchestrate the Spark historical jobs.

### Testing and Continuous Integration

The v1.2 test suite contains 51 automated tests, including eight
historical generator tests.

Historical validation covers:

- event schema compatibility,
- unique event identifiers,
- lifecycle consistency,
- timestamp ordering,
- overwrite protection,
- historical ETL record counts,
- reconciliation completeness,
- analytical enrichment consistency.

An isolated 1,000-order historical integration test was completed
successfully using the distributed Spark cluster.

The real-time platform was also regression-tested after introducing
the historical layer.

GitHub Actions additionally validates the Spark generator import,
Spark Docker Compose profile and Spark Python source compilation.

### Architectural Limitations

The current historical platform is a local engineering simulation.

- Spark workers share a single physical host.
- Historical datasets are synthetic.
- Parquet storage does not currently provide transactional table semantics.
- Historical processing is manually triggered.
- Historical results are not integrated into the live application API.
- Local benchmark results do not establish production scalability.

Future versions may introduce lakehouse table formats, incremental
processing, automated backfills and stronger production guarantees.

