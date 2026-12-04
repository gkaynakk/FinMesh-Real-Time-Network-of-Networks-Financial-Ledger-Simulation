# FinMesh

**Real-Time Network-of-Networks Financial Ledger Simulation**

FinMesh is an event-driven financial transaction simulation that models a trade moving across independent financial network domains: bank, validation, exchange, settlement, custody, and reconciliation.

The platform combines real-time event streaming, stateful stream processing, a tamper-evident hash-chained ledger, analytical storage, lifecycle search, orchestration, observability, and a natural-language intelligence layer.

![FinMesh v1.1 real-time architecture](finmesh/docs/images/finmesh-architecture-v1.1.png)

*Real-time architecture retained in v1.2; the independent historical layer is shown below.*

## v1.2 — Distributed Historical Processing

FinMesh extends its real-time platform with Apache Spark batch processing. Flink remains responsible for continuous reconciliation; Spark handles independently generated historical datasets, batch ETL, reconciliation and analytics. Historical outputs are stored in Parquet and are not automatically ingested into the live databases or LLM interface.

## Architecture

```mermaid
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
    BANK -->|raw.trade_orders| RP
    RP --> VAL
    VAL -->|approved.trade_orders| RP
    VAL -->|rejected.trade_orders| RP
    RP --> EX
    EX -->|exchange.trade_executions| RP
    RP --> SET
    SET -->|settlement.events| RP
    RP --> CUST
    CUST -->|custody.asset_movements| RP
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

## Historical Processing with Apache Spark

The optional `spark` Docker Compose profile provides a Spark 3.5.7 standalone master and three workers, each configured with one core and 1 GiB worker memory. Jobs use PySpark inside containers; no host PySpark installation is required.

```mermaid
flowchart LR
    GEN[Synthetic historical generator] --> RAW[(Six JSONL datasets)]
    RAW --> ETL[Spark ETL]
    ETL --> PQ[(Date-partitioned Snappy Parquet)]
    PQ --> REC[Spark SQL reconciliation]
    REC --> R[(Historical reconciliation)]
    PQ --> ANA[Spark historical analytics]
    R --> ANA
    ANA --> E[(Enriched trades)]
    PQ --> BENCH[Join and Parquet benchmarks]
```

The historical reconciliation job follows the same lifecycle status rules as the Flink implementation. The analytics job enriches approved orders with execution, settlement and reconciliation information, including notional, slippage and synthetic lifecycle delays.

### Historical Quick Start

Run from the `finmesh/` directory after `uv sync`:

```bash
make spark-up
make spark-smoke
make spark-generate DATASET=scale_1m TRADES=1000000
make spark-historical DATASET=scale_1m
```

Spark Master UI: http://localhost:8083.

```bash
make spark-benchmark-join DATASET=scale_1m PARTITIONS=12 AQE=true
make spark-benchmark-parquet DATASET=scale_1m PARTITIONS=12
make spark-down
```

Use `make spark-help` for all options. Existing outputs are protected by default; `OVERWRITE=true` explicitly permits replacement. Generated datasets under `data/historical/` are local and excluded from Git. On memory-constrained machines, run the streaming and Spark stacks separately. `make spark-down` stops only Spark services.

### Measured Performance

One million synthetic trade orders generated 4,056,379 event records. Measurements were obtained on an ARM64 MacBook Air M5 with 16 GB RAM and three containerized Spark workers on one physical machine.

| Metric | Observed result |
|---|---:|
| Historical ETL | 55.349 s |
| ETL throughput | 73,288 records/s |
| JSONL to ETL Parquet storage | 1.3 GiB to 364 MiB (~73% reduction) |
| Reconciled trades | 728,430 |
| Reconciliation and write | 6.413 s |
| Total reconciliation job | 19.757 s |
| Enriched trades | 728,430 |
| Total analytics job | 21.875 s |
| Combined measured job time | 96.981 s |

The best observed join configuration used Sort Merge Join, 12 shuffle partitions, AQE enabled and 512 MiB executor memory: 2.690 s median versus 4.272 s for the initial broadcast baseline (~37% less time). The March date-filtered Parquet query took 0.627 s versus 1.106 s for the full-scan query. Predicate pushdown did not improve measured performance in this experiment.

These are workload-specific local benchmarks, not production scalability claims. Combined job time excludes generation and startup overhead outside job timers. Storage figures are approximate. See the detailed [Spark benchmark documentation](finmesh/docs/spark-benchmarks.md) for methodology, results and limitations.

## Transaction Lifecycle

A simulated trade flows through independent network domains using Redpanda as the Kafka-compatible event backbone.

```text
Bank
  │
  ▼
raw.trade_orders
  │
  ▼
Validator
  │
  ├── rejected.trade_orders
  │
  └── approved.trade_orders
          │
          ▼
       Exchange
          │
          ▼
exchange.trade_executions
          │
          ▼
      Settlement
          │
          ▼
 settlement.events
          │
          ▼
        Custody
          │
          ▼
custody.asset_movements
          │
          ▼
Flink Stateful Reconciliation
          │
          ▼
reconciliation.results.v2
```

Trades can finish in states such as:

- `CONSISTENT`
- `SETTLEMENT_FAILED`
- `CUSTODY_BLOCKED`
- `PENDING`

## Core Capabilities

### Event-Driven Financial Networks

FinMesh models separate bank, exchange, settlement, and custody domains communicating through event streams rather than direct service-to-service calls.

### Stateful Reconciliation with Apache Flink

Flink consumes the lifecycle streams and maintains reconciliation state by `trade_id`.

It determines whether each trade has:

- an approved order,
- an execution,
- successful or failed settlement,
- delivered or blocked custody.

The resulting state is published through the upsert Kafka topic:

```text
reconciliation.results.v2
```

### Hash-Chained Financial Ledger

Lifecycle events are persisted to PostgreSQL using a SHA-256 hash chain.

Each ledger entry incorporates the previous event hash, allowing the ledger verifier to detect:

- modified payloads,
- broken hash links,
- tampered historical records.

### Analytical Storage

ClickHouse stores trade and reconciliation data for analytical queries such as:

- reconciliation status distribution,
- settlement outcomes,
- custody outcomes,
- trades by asset,
- total traded quantity,
- notional value.

### Lifecycle Search

Elasticsearch indexes transaction events so the complete history of a specific trade can be retrieved efficiently.

### FinMesh Intelligence

FinMesh includes a natural-language CLI that routes questions to the appropriate data source.

```text
                    User Question
                         │
                         ▼
                    Query Router
                    /          \\
                   /            \\
          Trade lifecycle      Analytics
                │                 │
                ▼                 ▼
         Elasticsearch        ClickHouse
                \                 /
                 \               /
                       LLM
                        │
                        ▼
              Grounded response
```

Trade-specific questions retrieve event evidence from Elasticsearch. Aggregate questions query ClickHouse.

The LLM is used to explain retrieved results rather than acting as the system of record.

### FastAPI and Web Interface

FinMesh exposes its investigation and analytics capabilities through a FastAPI application and browser-based interface.

The web interface provides three primary views:

- ****Trade Explorer**** — retrieves the lifecycle of a specific trade from Elasticsearch.
- ****Platform Analytics**** — displays reconciliation, settlement, custody, and asset metrics backed by ClickHouse.
- ****Ask FinMesh**** — sends natural-language questions through the FinMesh Intelligence query router.

FastAPI provides the application boundary between the browser and the underlying FinMesh data services.

The interface is available at:

```text
http://localhost:8000
```

## Technology Stack

| Layer | Technology |
|---|---|
| Event streaming | Redpanda / Kafka API |
| Stream processing | Apache Flink |
| Distributed batch processing | Apache Spark / PySpark |
| Historical storage | Snappy-compressed Apache Parquet |
| Transaction ledger | PostgreSQL |
| Analytical database | ClickHouse |
| Search / retrieval | Elasticsearch |
| Search UI | Kibana |
| Orchestration | Apache Airflow |
| Observability | Grafana |
| Application services | Python 3.11 |
| Data validation | Pydantic |
| AI interface | OpenAI API |
| Dependency management | uv |
| Infrastructure | Docker Compose |
| Testing | pytest |
| CI/CD | GitHub Actions |
| Application API | FastAPI / Uvicorn |
| Web interface | HTML / CSS / JavaScript |

## Prerequisites

Install:

- Docker with Docker Compose
- Python 3.11+
- `uv`
- `make`
- `curl`

An OpenAI API key is required only for the FinMesh Intelligence natural-language interface.

The core transaction platform can run without it.

## Quick Start

### 1. Clone the repository

```bash
git clone https://github.com/gkaynakk/FinMesh-Real-Time-Network-of-Networks-Financial-Ledger-Simulation
cd FinMesh-Real-Time-Network-of-Networks-Financial-Ledger-Simulation/finmesh
```

### 2. Create local configuration

```bash
cp .env.example .env
```

For FinMesh Intelligence, edit `.env` and provide:

```env
OPENAI_API_KEY=your_openai_api_key_here
OPENAI_MODEL=gpt-5.6-sol
```

Never commit your `.env` file.

### 3. Install Python dependencies

```bash
uv sync
```

Development dependencies, including pytest, can be installed with:

```bash
uv sync --dev
```

### 4. Start FinMesh

```bash
make start
```

This starts the Docker infrastructure, launches the FinMesh application services and FastAPI web application, and submits the Flink reconciliation job.

### 5. Verify the platform

```bash
make health
```

A healthy environment should report services such as:

```text
✓ Docker Compose reachable
✓ Redpanda healthy
✓ PostgreSQL healthy
✓ ClickHouse healthy
✓ Elasticsearch healthy
✓ Flink JobManager healthy
✓ Airflow healthy
✓ Grafana healthy
✓ FinMesh API healthy
```

The application process section should show the FinMesh producers, consumers, and writers as running.

Open the FinMesh web interface:

```text
http://localhost:8000
```

## End-to-End Demo

FinMesh includes a deterministic demo trade producer.

Run:

```bash
uv run python -m demo.run_demo_trade
```

Example:

```text
Submitting demo trade: TRD-DEMO-6C3E90
Trade submitted to raw.trade_orders.
Waiting for FinMesh lifecycle processing...
Demo trade ID: TRD-DEMO-6C3E90
```

The trade enters the same event-driven pipeline used by normal simulated transactions.

Open the FinMesh web interface:

```text
http://localhost:8000
```

Use the generated trade ID in ****Trade Explorer**** to inspect its lifecycle.

The ****Platform Analytics**** panels show the current aggregate state of reconciliation, settlement, custody, and asset activity.

The same trade can be investigated through ****Ask FinMesh****:

```text
What happened to TRD-DEMO-6C3E90?
```

The command-line intelligence interface remains available:

```bash
uv run python -m intelligence.main
```

Example result from a failed settlement:

```text
TRD-DEMO-6C3E90 followed this lifecycle:
1. Order approved: BUY 25 MSFT at $250.00.
2. Executed at $248.99.
3. Settlement failed due to counterparty_timeout.
4. Reconciliation status: SETTLEMENT_FAILED.
Overall, the trade executed but did not settle because of a counterparty timeout.
```

Because settlement and custody behavior is simulated, the exact lifecycle outcome can vary between demo executions.

## Intelligence Queries

FinMesh currently supports several query categories.

Trade lifecycle:

```text
What happened to TRD-DEMO-6C3E90?
Why did TRD-C3E49666 fail?
```

Settlement analytics:

```text
How many trades have settlement failures?
```

Custody analytics:

```text
How many custody movements are blocked?
```

Reconciliation analytics:

```text
What is the reconciliation status distribution?
How many failed trades are there?
```

Asset analytics:

```text
Which asset has the most trades?
Which asset has the highest notional value?
Which asset has the highest total traded quantity?
```

## Local Interfaces

After `make start`, the platform exposes:

| Service | Address |
|---|---|
| Redpanda Console | `http://localhost:8080` |
| Flink JobManager | `http://localhost:8081` |
| Airflow | `http://localhost:8082` |
| Grafana | `http://localhost:3000` |
| Kibana | `http://localhost:5601` |
| Elasticsearch | `http://localhost:9200` |
| ClickHouse HTTP | `http://localhost:8123` |

Default local credentials configured by the development environment include:

```text
Airflow: admin / admin
Grafana: admin / admin
```

These credentials are intended for local simulation only.

## Useful Commands

Start the complete platform:

```bash
make start
```

Start only the API in development mode:

```bash
make api
```

Check health:

```bash
make health
```

The application process section should show the FinMesh producers, consumers, and writers as running.

Inspect application processes:

```bash
make pipeline-status
```

Follow application logs:

```bash
make logs
```

Verify the PostgreSQL ledger hash chain:

```bash
make verify
```

Stop FinMesh:

```bash
make stop
```

Individual components can also be started through Make targets such as:

```bash
make bank
make validator
make exchange
make settlement
make custody
make clickhouse
make ledger
make elasticsearch
make api
```

## Testing

Run the complete test suite:

```bash
uv run pytest -v
```

The current suite contains ****51 tests**** covering:

- deterministic canonical JSON and SHA-256 hashing,
- hash-chain behavior,
- ledger tamper detection,
- reconciliation logic,
- Elasticsearch lifecycle retrieval,
- RAG context construction,
- trade ID extraction,
- deterministic query routing,
- ClickHouse analytics,
- FastAPI health and trade lifecycle endpoints,
- analytics API endpoints,
- natural-language intelligence API behavior,
- API input validation and error handling,
- historical generator schemas, lifecycle rules, timestamps and overwrite protection.

Local validation passed all 51 tests (43 existing and 8 new). The isolated 1,000-order historical integration test and real-time regression checks also passed, including ledger verification, analytics, Elasticsearch retrieval, LLM and web interface. Remote CI verification is pending. A Kafka connection warning may occur during local tests when Redpanda is offline.

## Project Structure

```text
finmesh/
├── airflow/              # Airflow orchestration
├── api/                  # FastAPI application layer
├── core/
│   ├── clickhouse_writer/
│   ├── elasticsearch_writer/
│   ├── ledger_verifier/
│   ├── ledger_writer/
│   ├── reconciliation_service/
│   └── validator_service/
├── demo/                 # End-to-end demo trade
├── docs/                 # Architecture, contracts and runbook
├── flink/                # Flink runtime and reconciliation SQL
├── intelligence/         # Retrieval, analytics, routing and LLM layer
├── networks/
│   ├── bank_producer/
│   ├── custody_network/
│   ├── exchange_network/
│   └── settlement_network/
├── shared/               # Configuration, Kafka, hashing and schemas
├── spark/                # Historical generator, Dockerfile and Spark jobs
├── sql/                  # PostgreSQL and ClickHouse initialization
├── tests/                # Automated tests
├── web/                  # Browser UI
├── docker-compose.yml
├── Makefile
├── pyproject.toml
└── uv.lock
```

`core/reconciliation_service` contains the Python reconciliation implementation used for logic validation and testing. The current full runtime started by `make start` uses ****Apache Flink**** for stateful reconciliation.

## Event Topics

The primary Redpanda topics are:

```text
raw.trade_orders
approved.trade_orders
rejected.trade_orders
exchange.trade_executions
settlement.events
custody.asset_movements
reconciliation.results.v2
```

## Documentation

Additional documentation is available under `finmesh/docs/`:

- `finmesh/docs/architecture.md` — detailed architecture
- `finmesh/docs/event_contracts.md` — event definitions and contracts
- `finmesh/docs/runbook.md` — operational instructions
- [Spark benchmarks](finmesh/docs/spark-benchmarks.md) — historical processing and performance experiments

## Design Goals

FinMesh is designed as an engineering simulation rather than a production trading system.

Its purpose is to demonstrate how technologies commonly used across modern data platforms can work together around one coherent problem:

**real-time financial transaction processing across independent networks with traceability, reconciliation, analytics, and AI-assisted investigation.**

## Roadmap

- v1.1 — Application API and web interface (implemented)
- v1.2 — Distributed Spark historical processing (implementation and local validation complete; release pending)
- v1.3 — Production hardening (planned)
- v1.4 — Streaming maturity (planned)
- v1.5 — Lakehouse and data platform capabilities (planned)

## Disclaimer

FinMesh uses simulated financial transactions and is intended for engineering, learning, and demonstration purposes. It is not a brokerage, exchange, payment system, or production financial ledger.
