# FinMesh Runbook

This runbook describes how to install, start, validate, operate, demonstrate,
test, and stop FinMesh locally.

FinMesh combines containerized infrastructure with Python application services
running on the host through `uv`.

---

## 1. Prerequisites

The local environment requires:

- Git
- Docker Desktop / Docker Engine with Docker Compose
- Python 3.11 or newer
- `uv`
- an OpenAI API key for the natural-language intelligence layer

Verify the main tools:

```bash
git --version
docker --version
docker compose version
python3 --version
uv --version
```

Docker must be running before FinMesh is started.

---

## 2. Clone the Repository

```bash
git clone https://github.com/gkaynakk/FinMesh-Real-Time-Network-of-Networks-Financial-Ledger-Simulation.git

cd FinMesh-Real-Time-Network-of-Networks-Financial-Ledger-Simulation/finmesh
```

---

## 3. Install Python Dependencies

FinMesh uses `uv` for Python dependency management.

Install the locked dependencies with:

```bash
uv sync
```

This creates the project virtual environment and installs the dependencies
defined by `pyproject.toml` and `uv.lock`.

Commands in the Makefile use `uv run`, so manually activating the virtual
environment is not required.

---

## 4. Environment Configuration

Create the local environment file from the provided template:

```bash
cp .env.example .env
```

The template contains configuration for:

- Redpanda / Kafka
- PostgreSQL
- ClickHouse
- Elasticsearch
- OpenAI

Add your own OpenAI API key to `.env`:

```text
OPENAI_API_KEY=your_api_key_here
```

Never commit the real `.env` file or API credentials to Git.

The repository should contain only:

```text
.env.example
```

with placeholder or non-sensitive values.

---

## 5. Start FinMesh

Start the complete platform with:

```bash
make start
```

The startup workflow performs three major operations.

### Step 1 — Start Infrastructure

Docker Compose starts the FinMesh infrastructure, including:

- Redpanda
- Redpanda Console
- PostgreSQL
- Elasticsearch
- Kibana
- ClickHouse
- Apache Flink
- Grafana
- Apache Airflow

### Step 2 — Start Application Services

The Makefile starts the host-side Python services using `uv run`.

These include:

```text
validator
exchange
settlement
custody
clickhouse_writer
ledger_writer
elasticsearch_writer
api
bank
```

The API process serves both the FastAPI application and the FinMesh browser interface at:

```text
http://localhost:8000
```

Process IDs are stored under:

```text
.run/
```

Application logs are written under:

```text
logs/
```

### Step 3 — Submit Flink Reconciliation

The startup process submits:

```text
flink/sql/reconciliation_to_kafka.sql
```

to the Flink cluster.

The job consumes FinMesh lifecycle topics and publishes stateful reconciliation
results to:

```text
reconciliation.results.v2
```

---

## 6. Check Platform Health

After startup, run:

```bash
make health
```

A healthy environment should report infrastructure checks similar to:

```text
FinMesh Health Check
--------------------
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

The command also reports the host-side application processes:

```text
✓ bank RUNNING
✓ clickhouse_writer RUNNING
✓ custody RUNNING
✓ elasticsearch_writer RUNNING
✓ exchange RUNNING
✓ ledger_writer RUNNING
✓ settlement RUNNING
✓ validator RUNNING
✓ api RUNNING
```

Process IDs will vary between runs.

---

## 7. Inspect Application Process State

Application processes can be checked independently with:

```bash
make pipeline-status
```

This reads the PID files under `.run/` and checks whether each process is still
running.

---

## 8. Inspect Application Logs

Follow all FinMesh application logs with:

```bash
make logs
```

Individual log files are available under:

```text
logs/
```

Examples include:

```text
logs/bank.log
logs/validator.log
logs/exchange.log
logs/settlement.log
logs/custody.log
logs/clickhouse_writer.log
logs/ledger_writer.log
logs/elasticsearch_writer.log
logs/api.log
```

Use `Ctrl+C` to stop following the logs.

---

## 9. Inspect Redpanda Topics

List the FinMesh topics with:

```bash
docker exec finmesh-redpanda rpk topic list
```

The main topics are:

```text
raw.trade_orders
approved.trade_orders
rejected.trade_orders
exchange.trade_executions
settlement.events
custody.asset_movements
reconciliation.results.v2
```

Redpanda Console is also available at:

```text
http://localhost:8080
```

---

## 10. Run a Deterministic Demo Trade

FinMesh includes a demo producer for creating a known valid trade without
waiting for the random Bank Network generator.

Run:

```bash
uv run python -m demo.run_demo_trade
```

The command prints a generated ID similar to:

```text
TRD-DEMO-6C3E90
```

The exact ID changes on every run.

The trade is submitted to:

```text
raw.trade_orders
```

and then moves through the normal FinMesh lifecycle.

Wait briefly for the asynchronous pipeline to process the transaction.

---

## 11. Use the FinMesh Web Interface

After `make start`, open:

```text
http://localhost:8000
```

The browser interface exposes three primary capabilities.

### Trade Explorer

Enter a trade ID such as:

```text
TRD-DEMO-6C3E90
```

Trade Explorer retrieves lifecycle events from Elasticsearch and presents the transaction chronologically.

Depending on the lifecycle, the view may contain:

```text
Order Approved
Trade Executed
Settlement
Custody
Reconciliation
```

Raw event payloads remain available through the event detail controls.

### Platform Analytics

The analytics dashboard queries ClickHouse and displays the current aggregate state of the FinMesh platform.

The dashboard includes:

- reconciliation status distribution,
- settlement outcomes,
- custody outcomes,
- asset-level trading activity.

Reconciliation analytics use the latest known state per trade rather than counting every intermediate reconciliation snapshot.

### Ask FinMesh

The Ask FinMesh interface accepts natural-language questions such as:

```text
What happened to TRD-DEMO-6C3E90?

How many trades failed settlement?

What is the reconciliation status distribution?

Which asset has the highest notional value?
```

Trade-specific questions are routed to Elasticsearch.

Aggregate analytics questions are routed to ClickHouse.

The retrieved data is supplied to the LLM as authoritative context. The LLM explains the retrieved results rather than generating the underlying financial facts.

### Command-Line Intelligence Interface

The original command-line interface remains available for development and direct testing:

```bash
uv run python -m intelligence.main
```

You should see:

```text
FinMesh Intelligence
Type 'exit' to quit.

FinMesh>
```

Type:

```text
exit
```

to leave the CLI.
### Trade Lifecycle Query

Using the demo trade ID:

```text
FinMesh> What happened to TRD-DEMO-6C3E90?
```

FinMesh routes transaction-specific questions to Elasticsearch.

The retrieved lifecycle evidence is supplied to the LLM, which reconstructs the
transaction in natural language.

A response may describe:

```text
Order approval
Execution
Settlement
Custody
Reconciliation
```

including concrete failure reasons when they exist.

### Aggregate Analytics Queries

Examples include:

```text
FinMesh> How many trades failed settlement?

FinMesh> What is the reconciliation status distribution?

FinMesh> Which asset has the highest notional value?

FinMesh> How many custody movements are blocked?
```

These questions are routed to ClickHouse.

The LLM explains the query results but does not generate the underlying counts.

Type:

```text
exit
```

to leave the CLI.

---

## 12. Elasticsearch Inspection

FinMesh indexes transaction lifecycle events in:

```text
finmesh-events
```

Check Elasticsearch:

```bash
curl -s http://localhost:9200
```

Inspect the index:

```bash
curl -s "http://localhost:9200/finmesh-events/_search?pretty"
```

Kibana is available at:

```text
http://localhost:5601
```

Elasticsearch is primarily used by FinMesh for transaction-specific lifecycle
retrieval.

---

## 13. ClickHouse Inspection

Open the ClickHouse client:

```bash
docker exec -it finmesh-clickhouse clickhouse-client
```

Then select the FinMesh database:

```sql
USE finmesh;
```

Example analytics query:

```sql
SELECT
    reconciliation_status,
    count() AS trades
FROM
(
    SELECT
        trade_id,
        argMax(reconciliation_status, inserted_at) AS reconciliation_status
    FROM reconciliation_results
    GROUP BY trade_id
)
GROUP BY reconciliation_status
ORDER BY trades DESC;
```

The `argMax` operation is important because reconciliation state evolves during
the transaction lifecycle.

Counting every stored snapshot directly would overcount trades.

Exit the ClickHouse client with:

```text
exit
```

---

## 14. Verify the Hash-Chained Ledger

Run:

```bash
make verify
```

The ledger verifier checks the PostgreSQL audit chain.

For each ledger record it verifies:

```text
stored previous_hash == previous record's event_hash
```

and:

```text
recalculated event_hash == stored event_hash
```

A valid ledger should report a successful chain verification.

The exact number of verified events depends on how long FinMesh has been
running.

---

## 15. Run Automated Tests

Run the complete test suite with:

```bash
uv run pytest -v
```

The suite covers areas including:

- deterministic canonical JSON
- SHA-256 event hashing
- payload tamper detection
- broken ledger-chain detection
- reconciliation behavior
- ClickHouse analytics
- Elasticsearch lifecycle retrieval
- RAG context construction
- normal trade ID extraction
- demo trade ID extraction
- query classification and routing
- FastAPI health and trade lifecycle endpoints
- analytics API endpoints
- natural-language intelligence API behavior
- API input validation and error handling

The v1.2 test suite currently contains **51 tests**. A successful run should finish with all tests passing.

The exact test count may increase as the project evolves.

---

## 16. GitHub Actions CI

FinMesh uses GitHub Actions for continuous integration.

The workflow is intended to validate changes pushed to the repository and pull
requests.

CI checks include project installation/testing and repository-level validation
defined by the workflow under:

```text
.github/workflows/
```

The local pytest suite should be run before pushing changes:

```bash
uv run pytest -v
```

---

## 17. Flink Monitoring

The Flink JobManager interface is available at:

```text
http://localhost:8081
```

Use it to inspect the reconciliation streaming job and its runtime state.

The reconciliation SQL definition is stored at:

```text
flink/sql/reconciliation_to_kafka.sql
```

The job can also be submitted manually with:

```bash
make flink-reconciliation
```

---

## 18. Grafana

Grafana is available at:

```text
http://localhost:3000
```

Default local credentials are configured by Docker Compose:

```text
username: admin
password: admin
```

These credentials are intended only for local development.

Grafana is connected to the analytical/observability side of the FinMesh
environment.

---

## 19. Airflow

The Airflow web interface is available at:

```text
http://localhost:8082
```

Default local credentials are:

```text
username: admin
password: admin
```

FinMesh currently defines three operational DAGs:

| DAG | Schedule | Purpose |
|---|---|---|
| `finmesh_health_audit` | Every 15 minutes | Infrastructure health checks |
| `finmesh_reconciliation_audit` | Hourly | Reconciliation data-quality audit |
| `finmesh_ledger_verification` | Daily | Hash-chain ledger verification |

Airflow provides scheduled operational validation around the streaming platform.
It does not control the core Bank → Validator → Exchange → Settlement → Custody
transaction flow.

---

## 20. Stop FinMesh

Stop the complete environment with:

```bash
make stop
```

The shutdown workflow:

1. terminates host-side FinMesh application processes, including the FastAPI server,
2. removes their PID files,
3. stops and removes the Docker Compose stack.

Docker Compose uses an extended shutdown timeout so services such as
Elasticsearch, Airflow, Flink, and Grafana have enough time to terminate
cleanly.

---

## 21. Verify Shutdown

After stopping FinMesh:

```bash
docker compose ps -a
```

After the real-time stack is removed, no real-time Compose services should remain. Optional Spark containers may still be present. Check them separately with make spark-status.

You can also check:

```bash
make pipeline-status
```

There should be no active FinMesh application processes managed by the
Makefile.

---

# Troubleshooting

## Docker Is Not Running

Check:

```bash
docker info
```

If Docker is unavailable, start Docker Desktop or the Docker daemon before
running:

```bash
make start
```

---

## A Python Service Does Not Start

Check the corresponding log:

```bash
cat logs/<service>.log
```

For example:

```bash
cat logs/elasticsearch_writer.log
```

For the FastAPI application:

```bash
cat logs/api.log
```

Check whether port 8000 is already in use:

```bash
lsof -i :8000
```

Also verify the environment:

```bash
uv sync
```

and test imports:

```bash
uv run python -c "import intelligence; import core; import shared"
```

---

## Intelligence Reports Missing OpenAI Credentials

If the intelligence layer reports a missing API key, verify that `.env`
contains:

```text
OPENAI_API_KEY=your_api_key_here
```

Do not place the real key in `.env.example`.

Restart the intelligence CLI after changing the environment.

---

## A Trade Cannot Be Found

FinMesh processing is asynchronous.

After submitting a demo trade, wait briefly before querying it.

Make sure Elasticsearch is healthy:

```bash
curl -s http://localhost:9200
```

Then verify that lifecycle documents exist:

```bash
curl -s "http://localhost:9200/finmesh-events/_search?pretty"
```

Also confirm that the Elasticsearch Writer is running:

```bash
make pipeline-status
```

---

## Flink Reconciliation Is Missing

Check the Flink JobManager:

```text
http://localhost:8081
```

The job can be submitted manually with:

```bash
make flink-reconciliation
```

Also confirm that Redpanda is running and that the expected topics exist:

```bash
docker exec finmesh-redpanda rpk topic list
```

---

## ClickHouse Analytics Look Too Large

Do not interpret the raw number of rows in:

```text
reconciliation_results
```

as the number of unique trades.

FinMesh stores reconciliation snapshots as lifecycle state evolves.

Use the latest state per trade with:

```sql
argMax(reconciliation_status, inserted_at)
```

grouped by:

```text
trade_id
```

for final-state analytics.

---

## `make stop` Reports Container Shutdown Errors

Some infrastructure services require additional time to terminate.

The FinMesh Makefile uses an extended Docker Compose timeout for this reason.

If manual cleanup is ever required, run:

```bash
docker compose down --timeout 30
```

Then verify:

```bash
docker compose ps -a
```

---

# Recommended Validation Sequence

For a complete local validation of FinMesh:

```bash
uv sync

make start

make health

uv run python -m demo.run_demo_trade

uv run python -m intelligence.main

make verify

uv run pytest -v

make stop

docker compose ps -a
```

This validates:

```text
environment
    ↓
infrastructure
    ↓
application services
    ↓
stream processing
    ↓
end-to-end transaction lifecycle
    ↓
search and analytics
    ↓
intelligence layer
    ↓
ledger integrity
    ↓
automated tests
    ↓
clean shutdown
```

---

# Operational Interfaces

| Component | Local Interface |
|---|---|
| Redpanda Console | `http://localhost:8080` |
| Flink JobManager | `http://localhost:8081` |
| Airflow | `http://localhost:8082` |
| Grafana | `http://localhost:3000` |
| Kibana | `http://localhost:5601` |
| Elasticsearch | `http://localhost:9200` |
| ClickHouse HTTP | `http://localhost:8123` |
| PostgreSQL | `localhost:5433` |
| FinMesh API and Web UI | `http://localhost:8000` |
| Spark Master (optional) | `http://localhost:8083` |

These interfaces are configured for local development and demonstration rather
than production deployment.

---

# Summary

The normal FinMesh operating workflow is intentionally small:

```bash
make start
make health
uv run python -m demo.run_demo_trade
uv run python -m intelligence.main
make verify
uv run pytest -v
make stop
```

The surrounding infrastructure exists to demonstrate the larger architecture,
but these commands provide the main developer workflow for running and
validating the complete FinMesh system.

---

# Historical Processing Operations — v1.2

FinMesh v1.2 introduces an optional Apache Spark environment for
distributed historical processing.

The historical environment operates independently of the real-time
Redpanda and Flink pipeline.

## 22. Start the Spark Cluster

Ensure Docker is running and Python dependencies are installed:

```bash
uv sync
```

Start the Spark environment:

```bash
make spark-up
```

The environment contains:

- one Spark master,
- three Spark workers,
- one core per worker,
- 1 GiB configured worker memory per worker.

The Spark Master UI is available at:

http://localhost:8083

The Spark standalone master address inside Docker is:

```text
spark://spark-master:7077
```

PySpark is provided by the Spark containers. Installing PySpark
in the host Python environment is not required.

On memory-constrained machines, avoid running both the complete
real-time platform and Spark workloads simultaneously.

## 23. Verify Spark Cluster Health

Check container status:

```bash
make spark-status
```

Run the distributed smoke test:

```bash
make spark-smoke
```

The smoke test processes 10 million generated numeric rows
across 24 partitions.

Inspect the Spark Master UI to verify that all three workers
are registered.

The smoke test validates distributed execution without requiring
historical financial datasets.

## 24. Generate Historical Datasets

Generate a default dataset containing 100,000 trade orders:

```bash
make spark-generate
```

Generate a named one-million-order dataset:

```bash
make spark-generate DATASET=scale_1m TRADES=1000000
```

Generate a smaller integration dataset:

```bash
make spark-generate DATASET=integration_test TRADES=1000
```

The generator produces six JSONL files:

- trade_orders.jsonl
- approved_trade_orders.jsonl
- rejected_trade_orders.jsonl
- trade_executions.jsonl
- settlement_events.jsonl
- custody_movements.jsonl

Named datasets are stored under:

```text
data/historical/<dataset>/raw/
```

The generator does not require Redpanda, Flink, PostgreSQL,
ClickHouse or Elasticsearch.

Existing datasets are protected against accidental overwrites.

## 25. Execute Historical ETL

Run:

```bash
make spark-etl DATASET=scale_1m
```

The ETL job:

1. Validates the required input files.
2. Reads raw JSONL events.
3. Normalizes timestamps.
4. Derives event dates.
5. Repartitions records.
6. Writes Snappy-compressed Parquet.
7. Validates output record counts.

The output is stored under:

```text
data/historical/scale_1m/parquet/
```

The six event datasets are partitioned by event_date.

## 26. Execute Historical Reconciliation

Run:

```bash
make spark-reconcile DATASET=scale_1m
```

The reconciliation job requires successful ETL outputs.

It computes the lifecycle status of each approved trade.

Supported statuses are:

```text
CONSISTENT
SETTLEMENT_FAILED
CUSTODY_BLOCKED
PENDING
```

The output is stored under:

```text
data/historical/scale_1m/parquet/historical_reconciliation/
```

The job validates reconciliation completeness, trade uniqueness
and supported status values.

## 27. Execute Historical Analytics

Run:

```bash
make spark-analytics DATASET=scale_1m
```

The analytics job requires the ETL and historical reconciliation
outputs.

It enriches approved trades with execution, settlement and
reconciliation information.

The output is stored under:

```text
data/historical/scale_1m/parquet/enriched_trades/
```

The job reports analytical summaries, execution measurements
and data-quality validation results.

## 28. Execute the Complete Historical Workflow

After generating the selected dataset, run:

```bash
make spark-historical DATASET=scale_1m
```

This executes:

```text
Historical ETL
    |
    v
Historical Reconciliation
    |
    v
Historical Analytics
```

The workflow does not generate raw events automatically.

The selected dataset must already exist.

## 29. Run Spark Performance Benchmarks

### Join Strategy Benchmark

Compare Broadcast Hash Join and Sort Merge Join:

```bash
make spark-benchmark-join DATASET=scale_1m PARTITIONS=24
```

Run with 12 shuffle partitions and Adaptive Query Execution:

```bash
make spark-benchmark-join DATASET=scale_1m PARTITIONS=12 AQE=true
```

Test a different executor memory configuration:

```bash
make spark-benchmark-join DATASET=scale_1m PARTITIONS=12 AQE=true SPARK_EXECUTOR_MEMORY=768m
```

### Parquet Benchmark

Run:

```bash
make spark-benchmark-parquet DATASET=scale_1m PARTITIONS=12
```

The Parquet benchmark evaluates:

- full-scan aggregation,
- partition pruning,
- predicate pushdown,
- column pruning,
- combined partition and predicate filtering.

### Benchmark Logging

To preserve benchmark output locally:

```bash
mkdir -p logs/benchmarks

make spark-benchmark-join DATASET=scale_1m PARTITIONS=12 AQE=true \
  2>&1 | tee logs/benchmarks/join_1m_p12_aqe.log
```

Inspect the output for successful completion and result
consistency checks. A shell pipeline may require pipefail
to propagate failures from the benchmark command.

Benchmark logs and generated datasets are excluded from Git.

See [Spark Benchmarks](spark-benchmarks.md) for measured
results, methodology and limitations.

## 30. Spark Configuration Reference

Display available commands and current configuration:

```bash
make spark-help
```

| Parameter | Default | Purpose |
|---|---|---|
| TRADES | 100000 | Number of generated trade orders |
| DATASET | empty | Optional named dataset |
| PARTITIONS | 24 | Spark shuffle partitions |
| RUNS | 5 | Measured benchmark iterations |
| WARMUPS | 1 | Benchmark warmup iterations |
| AQE | false | Enable AQE for the join benchmark |
| OVERWRITE | false | Permit replacement of existing outputs |
| SPARK_EXECUTOR_CORES | 1 | Cores per executor |
| SPARK_EXECUTOR_MEMORY | 512m | Executor heap memory |

The Parquet benchmark enables AQE internally.

The ETL, reconciliation and analytics jobs use their own Spark
session configuration.

The AQE Makefile parameter controls the join benchmark only.

## 31. Historical Dataset Overwrite Protection

Existing raw and processed datasets are protected by default.

To intentionally regenerate an existing raw dataset:

```bash
make spark-generate DATASET=scale_1m TRADES=1000000 OVERWRITE=true
```

To intentionally replace existing processed outputs:

```bash
make spark-historical DATASET=scale_1m OVERWRITE=true
```

These commands replace existing historical data.

Regenerating raw data does not automatically refresh derived
Parquet outputs. Reprocess the dataset before using its
historical analytics.

Prefer a new dataset name when running independent experiments.

## 32. Inspect Historical Outputs

Check storage usage:

```bash
du -sh data/historical/scale_1m/raw
du -sh data/historical/scale_1m/parquet
```

Inspect Spark output completion markers:

```bash
find data/historical/scale_1m/parquet -name "_SUCCESS"
```

A complete historical workflow produces eight output datasets:

- six event datasets,
- historical reconciliation,
- enriched trades.

A _SUCCESS marker confirms completion of the corresponding
Spark write operation.

It does not independently guarantee that subsequent
data-quality checks passed.

Review the job output for successful validation.

## 33. Stop the Spark Environment

Stop only the Spark services:

```bash
make spark-down
```

Verify their status:

```bash
make spark-status
```

Stopped Spark containers may remain visible because this command
stops rather than removes them.

Historical datasets remain available in the host filesystem.

The Spark shutdown command does not stop the real-time
FinMesh application services.

Avoid destructive Docker volume cleanup commands unless
data removal is explicitly intended.

Some real-time infrastructure services do not have explicit
persistent data volumes. Removing and recreating containers
may therefore affect previously stored runtime data.

---

# Spark Troubleshooting

## Spark Workers Are Not Registered

Check:

```bash
make spark-status
```

Inspect container logs:

```bash
docker logs --tail 100 finmesh-spark-master
docker logs --tail 100 finmesh-spark-worker-1
docker logs --tail 100 finmesh-spark-worker-2
docker logs --tail 100 finmesh-spark-worker-3
```

Verify the Spark Master UI:

http://localhost:8083

Confirm that Docker has sufficient CPU and memory resources.

## Historical Input Files Are Missing

Verify the selected dataset:

```bash
ls -lh data/historical/scale_1m/raw/
```

If the dataset does not exist, generate it first:

```bash
make spark-generate DATASET=scale_1m TRADES=1000000
```

Then execute the historical workflow.

## Historical Output Already Exists

Existing outputs are protected against accidental replacement.

Use a new dataset name or explicitly enable OVERWRITE=true
when replacement is intended.

## PySpark Module Cannot Be Found

Spark jobs must be executed through spark-submit inside
the Spark environment.

Use the provided Makefile targets rather than executing
Spark job files directly with the host Python interpreter.

## Spark Job Runs Out of Memory

Inspect Spark worker logs and the Spark Master UI.

Consider:

- stopping competing workloads when operationally safe,
- reducing the historical dataset size,
- adjusting shuffle partitions,
- adjusting executor memory within available worker resources,
- using an appropriate join strategy.

Increasing executor memory does not guarantee better performance.

## Kafka Connection Warning During Tests

Some existing tests may produce a Kafka connection warning
when the real-time Redpanda environment is offline.

Inspect the pytest exit status and test summary.

The historical generator tests do not require Kafka.

---

# Historical Integration Validation

Use a fresh dataset name to avoid modifying existing experiments.

```bash
make spark-up

make spark-smoke

make spark-generate DATASET=integration_test TRADES=1000

make spark-historical DATASET=integration_test

find data/historical/integration_test/parquet -name "_SUCCESS"

make spark-down
```

If integration_test already exists, select a different dataset name.

Confirm that:

- all Spark jobs complete successfully,
- all data-quality checks pass,
- eight output datasets are produced,
- reconciliation contains one record per approved trade,
- enriched trade counts match approved trade counts.

# Local CI Validation

Run the following checks before submitting changes:

```bash
uv run python -c "import spark.generate_historical_events"

docker compose config --quiet

docker compose --profile spark config --quiet

uv run python -m compileall -q core networks shared airflow/dags spark api intelligence demo tests

uv run pytest -q
```

The v1.2 test suite contains 51 automated tests.

The full distributed Spark integration workflow is validated
locally and is not currently executed by GitHub Actions.

# Historical Processing Summary

The normal historical workflow is:

```bash
make spark-up
make spark-generate DATASET=scale_1m TRADES=1000000
make spark-historical DATASET=scale_1m
make spark-down
```

The existing real-time workflow remains unchanged.

Historical Spark outputs are not automatically ingested into
the real-time analytical databases or intelligence layer.

