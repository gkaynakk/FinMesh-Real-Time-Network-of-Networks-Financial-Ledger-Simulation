diff -u ../README.md README.md
--- ../README.md        2026-09-10 16:32:01
+++ README.md   2026-12-02 15:43:00
@@ -4,83 +4,130 @@
 
 FinMesh is an event-driven financial transaction simulation that models a trade moving across independent financial network domains: bank, validation, exchange, settlement, custody, and reconciliation.
 
-The platform combines real-time event streaming, stateful stream processing, an immutable hash-chained ledger, analytical storage, lifecycle search, orchestration, observability, and a natural-language intelligence layer.
+The platform combines real-time event streaming, stateful stream processing, a tamper-evident hash-chained ledger, analytical storage, lifecycle search, orchestration, observability, and a natural-language intelligence layer.
 
-![FinMesh Architecture](finmesh/docs/images/finmesh-architecture-v1.1.png)
+![FinMesh v1.1 real-time architecture](finmesh/docs/images/finmesh-architecture-v1.1.png)
 
+*Real-time architecture retained in v1.2; the independent historical layer is shown below.*
+
+## v1.2 — Distributed Historical Processing
+
+FinMesh extends its real-time platform with Apache Spark batch processing. Flink remains responsible for continuous reconciliation; Spark handles independently generated historical datasets, batch ETL, reconciliation and analytics. Historical outputs are stored in Parquet and are not automatically ingested into the live databases or LLM interface.
+
 ## Architecture
 
 ```mermaid
 flowchart TB
-    BANK[Bank Network<br/>Trade Producer]
-    RP[(Redpanda<br/>Event Streaming)]
-
+    BANK[Bank Network\<br/>Trade Producer]
+    RP[(Redpanda\<br/>Event Streaming)]
     VAL[Validator Service]
     EX[Exchange Network]
     SET[Settlement Network]
     CUST[Custody Network]
-    FLINK[Flink<br/>Stateful Reconciliation]
-
+    FLINK[Flink\<br/>Stateful Reconciliation]
     LEDGER[Ledger Writer]
-    PG[(PostgreSQL<br/>Hash-Chained Ledger)]
+    PG[(PostgreSQL\<br/>Hash-Chained Ledger)]
     VERIFY[Ledger Verifier]
-
     CHW[ClickHouse Writer]
-    CH[(ClickHouse<br/>Analytics)]
-
+    CH[(ClickHouse\<br/>Analytics)]
     ESW[Elasticsearch Writer]
-    ES[(Elasticsearch<br/>Lifecycle Search)]
-
+    ES[(Elasticsearch\<br/>Lifecycle Search)]
     INTEL[FinMesh Intelligence]
     ROUTER{Query Router}
     LLM[LLM]
-
-    API[FastAPI<br/>Application API]
-    WEB[FinMesh Web UI<br/>Trade Explorer · Analytics · Ask FinMesh]
-
+    API[FastAPI\<br/>Application API]
+    WEB[FinMesh Web UI\<br/>Trade Explorer · Analytics · Ask FinMesh]
     BANK -->|raw.trade_orders| RP
-
     RP --> VAL
     VAL -->|approved.trade_orders| RP
     VAL -->|rejected.trade_orders| RP
-
     RP --> EX
     EX -->|exchange.trade_executions| RP
-
     RP --> SET
     SET -->|settlement.events| RP
-
     RP --> CUST
     CUST -->|custody.asset_movements| RP
-
     RP --> FLINK
     FLINK -->|reconciliation.results.v2| RP
-
     RP --> LEDGER
     LEDGER --> PG
     PG --> VERIFY
-
     RP --> CHW
     CHW --> CH
-
     RP --> ESW
     ESW --> ES
-
     WEB --> API
-
     API -->|Trade lifecycle| ES
     API -->|Platform analytics| CH
     API -->|Natural-language questions| INTEL
-
     INTEL --> ROUTER
     ROUTER -->|Trade lifecycle queries| ES
     ROUTER -->|Aggregate analytics| CH
-
     ES --> LLM
     CH --> LLM
     LLM --> INTEL
 ```
 
+## Historical Processing with Apache Spark
+
+The optional `spark` Docker Compose profile provides a Spark 3.5.7 standalone master and three workers, each configured with one core and 1 GiB worker memory. Jobs use PySpark inside containers; no host PySpark installation is required.
+
+```mermaid
+flowchart LR
+    GEN[Synthetic historical generator] --> RAW[(Six JSONL datasets)]
+    RAW --> ETL[Spark ETL]
+    ETL --> PQ[(Date-partitioned Snappy Parquet)]
+    PQ --> REC[Spark SQL reconciliation]
+    REC --> R[(Historical reconciliation)]
+    PQ --> ANA[Spark historical analytics]
+    R --> ANA
+    ANA --> E[(Enriched trades)]
+    PQ --> BENCH[Join and Parquet benchmarks]
+```
+
+The historical reconciliation job follows the same lifecycle status rules as the Flink implementation. The analytics job enriches approved orders with execution, settlement and reconciliation information, including notional, slippage and synthetic lifecycle delays.
+
+### Historical Quick Start
+
+Run from the `finmesh/` directory after `uv sync`:
+
+```bash
+make spark-up
+make spark-smoke
+make spark-generate DATASET=scale_1m TRADES=1000000
+make spark-historical DATASET=scale_1m
+```
+
+Spark Master UI: http://localhost:8083.
+
+```bash
+make spark-benchmark-join DATASET=scale_1m PARTITIONS=12 AQE=true
+make spark-benchmark-parquet DATASET=scale_1m PARTITIONS=12
+make spark-down
+```
+
+Use `make spark-help` for all options. Existing outputs are protected by default; `OVERWRITE=true` explicitly permits replacement. Generated datasets under `data/historical/` are local and excluded from Git. On memory-constrained machines, run the streaming and Spark stacks separately. `make spark-down` stops only Spark services.
+
+### Measured Performance
+
+One million synthetic trade orders generated 4,056,379 event records. Measurements were obtained on an ARM64 MacBook Air M5 with 16 GB RAM and three containerized Spark workers on one physical machine.
+
+| Metric | Observed result |
+|---|---:|
+| Historical ETL | 55.349 s |
+| ETL throughput | 73,288 records/s |
+| JSONL to ETL Parquet storage | 1.3 GiB to 364 MiB (~73% reduction) |
+| Reconciled trades | 728,430 |
+| Reconciliation and write | 6.413 s |
+| Total reconciliation job | 19.757 s |
+| Enriched trades | 728,430 |
+| Total analytics job | 21.875 s |
+| Combined measured job time | 96.981 s |
+
+The best observed join configuration used Sort Merge Join, 12 shuffle partitions, AQE enabled and 512 MiB executor memory: 2.690 s median versus 4.272 s for the initial broadcast baseline (~37% less time). The March date-filtered Parquet query took 0.627 s versus 1.106 s for the full-scan query. Predicate pushdown did not improve measured performance in this experiment.
+
+These are workload-specific local benchmarks, not production scalability claims. Combined job time excludes generation and startup overhead outside job timers. Storage figures are approximate. See the detailed [Spark benchmark documentation](finmesh/docs/spark-benchmarks.md) for methodology, results and limitations.
+
 ## Transaction Lifecycle
 
 A simulated trade flows through independent network domains using Redpanda as the Kafka-compatible event backbone.
@@ -187,8 +234,8 @@
                          │
                          ▼
                     Query Router
-                    /          \
-                   /            \
+                    /          \\
+                   /            \\
           Trade lifecycle      Analytics
                 │                 │
                 ▼                 ▼
@@ -211,9 +258,9 @@
 
 The web interface provides three primary views:
 
-- **Trade Explorer** — retrieves the lifecycle of a specific trade from Elasticsearch.
-- **Platform Analytics** — displays reconciliation, settlement, custody, and asset metrics backed by ClickHouse.
-- **Ask FinMesh** — sends natural-language questions through the FinMesh Intelligence query router.
+- ****Trade Explorer**** — retrieves the lifecycle of a specific trade from Elasticsearch.
+- ****Platform Analytics**** — displays reconciliation, settlement, custody, and asset metrics backed by ClickHouse.
+- ****Ask FinMesh**** — sends natural-language questions through the FinMesh Intelligence query router.
 
 FastAPI provides the application boundary between the browser and the underlying FinMesh data services.
 
@@ -229,6 +276,8 @@
 |---|---|
 | Event streaming | Redpanda / Kafka API |
 | Stream processing | Apache Flink |
+| Distributed batch processing | Apache Spark / PySpark |
+| Historical storage | Snappy-compressed Apache Parquet |
 | Transaction ledger | PostgreSQL |
 | Analytical database | ClickHouse |
 | Search / retrieval | Elasticsearch |
@@ -347,7 +396,6 @@
 Submitting demo trade: TRD-DEMO-6C3E90
 Trade submitted to raw.trade_orders.
 Waiting for FinMesh lifecycle processing...
-
 Demo trade ID: TRD-DEMO-6C3E90
 ```
 
@@ -359,12 +407,12 @@
 http://localhost:8000
 ```
 
-Use the generated trade ID in **Trade Explorer** to inspect its lifecycle.
+Use the generated trade ID in ****Trade Explorer**** to inspect its lifecycle.
+
+The ****Platform Analytics**** panels show the current aggregate state of reconciliation, settlement, custody, and asset activity.
 
-The **Platform Analytics** panels show the current aggregate state of reconciliation, settlement, custody, and asset activity.
+The same trade can be investigated through ****Ask FinMesh****:
 
-The same trade can be investigated through **Ask FinMesh**:
-
 ```text
 What happened to TRD-DEMO-6C3E90?
 ```
@@ -379,12 +427,10 @@
 
 ```text
 TRD-DEMO-6C3E90 followed this lifecycle:
-
 1. Order approved: BUY 25 MSFT at $250.00.
 2. Executed at $248.99.
 3. Settlement failed due to counterparty_timeout.
 4. Reconciliation status: SETTLEMENT_FAILED.
-
 Overall, the trade executed but did not settle because of a counterparty timeout.
 ```
 
@@ -519,7 +565,7 @@
 uv run pytest -v
 ```
 
-The current suite contains **43 tests** covering:
+The current suite contains ****51 tests**** covering:
 
 - deterministic canonical JSON and SHA-256 hashing,
 - hash-chain behavior,
@@ -533,8 +579,11 @@
 - FastAPI health and trade lifecycle endpoints,
 - analytics API endpoints,
 - natural-language intelligence API behavior,
-- API input validation and error handling.
+- API input validation and error handling,
+- historical generator schemas, lifecycle rules, timestamps and overwrite protection.
 
+Local validation passed all 51 tests (43 existing and 8 new). The isolated 1,000-order historical integration test and real-time regression checks also passed, including ledger verification, analytics, Elasticsearch retrieval, LLM and web interface. Remote CI verification is pending. A Kafka connection warning may occur during local tests when Redpanda is offline.
+
 ## Project Structure
 
 ```text
@@ -558,6 +607,7 @@
 │   ├── exchange_network/
 │   └── settlement_network/
 ├── shared/               # Configuration, Kafka, hashing and schemas
+├── spark/                # Historical generator, Dockerfile and Spark jobs
 ├── sql/                  # PostgreSQL and ClickHouse initialization
 ├── tests/                # Automated tests
 ├── web/                  # Browser UI
@@ -567,7 +617,7 @@
 └── uv.lock
 ```
 
-`core/reconciliation_service` contains the Python reconciliation implementation used for logic validation and testing. The current full runtime started by `make start` uses **Apache Flink** for stateful reconciliation.
+`core/reconciliation_service` contains the Python reconciliation implementation used for logic validation and testing. The current full runtime started by `make start` uses ****Apache Flink**** for stateful reconciliation.
 
 ## Event Topics
 
@@ -585,11 +635,12 @@
 
 ## Documentation
 
-Additional documentation is available under `docs/`:
+Additional documentation is available under `finmesh/docs/`:
 
-- `docs/architecture.md` — detailed architecture
-- `docs/event_contracts.md` — event definitions and contracts
-- `docs/runbook.md` — operational instructions
+- `finmesh/docs/architecture.md` — detailed architecture
+- `finmesh/docs/event_contracts.md` — event definitions and contracts
+- `finmesh/docs/runbook.md` — operational instructions
+- [Spark benchmarks](finmesh/docs/spark-benchmarks.md) — historical processing and performance experiments
 
 ## Design Goals
 
@@ -599,6 +650,14 @@
 
 **real-time financial transaction processing across independent networks with traceability, reconciliation, analytics, and AI-assisted investigation.**
 
+## Roadmap
+
+- v1.1 — Application API and web interface (implemented)
+- v1.2 — Distributed Spark historical processing (implementation and local validation complete; release pending)
+- v1.3 — Production hardening (planned)
+- v1.4 — Streaming maturity (planned)
+- v1.5 — Lakehouse and data platform capabilities (planned)
+
 ## Disclaimer
 
-FinMesh uses simulated financial transactions and is intended for engineering, learning, and demonstration purposes. It is not a brokerage, exchange, payment system, or production financial ledger.
\ No newline at end of file
+FinMesh uses simulated financial transactions and is intended for engineering, learning, and demonstration purposes. It is not a brokerage, exchange, payment system, or production financial ledger.
