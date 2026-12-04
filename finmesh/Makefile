DOCKER_STOP_TIMEOUT ?= 30

.PHONY: up down bank validator exchange settlement custody reconciliation clickhouse ledger verify elasticsearch \
	pipeline pipeline-stop pipeline-status logs flink-reconciliation start stop health api
up:
	docker compose up -d

down:
	docker compose down --timeout $(DOCKER_STOP_TIMEOUT)

bank:
	uv run python -m networks.bank_producer.main

validator:
	uv run python -m core.validator_service.main

exchange:
	uv run python -m networks.exchange_network.main

settlement:
	uv run python -m networks.settlement_network.main

custody:
	uv run python -m networks.custody_network.main

reconciliation:
	uv run python -m core.reconciliation_service.main

clickhouse:
	uv run python -m core.clickhouse_writer.main

ledger:
	uv run python -m core.ledger_writer.main

verify:
	uv run python -m core.ledger_verifier.main

elasticsearch:
	uv run python -m core.elasticsearch_writer.main
api:
	uv run uvicorn api.main:app --reload --port 8000


# --------------------------------------------------
# FinMesh application pipeline
# --------------------------------------------------

pipeline:
	@echo "Starting FinMesh application pipeline..."
	@mkdir -p .run logs

	@uv run python -m core.validator_service.main > logs/validator.log 2>&1 & echo $$! > .run/validator.pid
	@uv run python -m networks.exchange_network.main > logs/exchange.log 2>&1 & echo $$! > .run/exchange.pid
	@uv run python -m networks.settlement_network.main > logs/settlement.log 2>&1 & echo $$! > .run/settlement.pid
	@uv run python -m networks.custody_network.main > logs/custody.log 2>&1 & echo $$! > .run/custody.pid
	@uv run python -m core.clickhouse_writer.main > logs/clickhouse_writer.log 2>&1 & echo $$! > .run/clickhouse_writer.pid
	@uv run python -m core.ledger_writer.main > logs/ledger_writer.log 2>&1 & echo $$! > .run/ledger_writer.pid
	@uv run python -m core.elasticsearch_writer.main > logs/elasticsearch_writer.log 2>&1 & echo $$! > .run/elasticsearch_writer.pid

	@echo "Core consumers started. Waiting before producer..."
	@sleep 2

	@uv run python -m networks.bank_producer.main > logs/bank.log 2>&1 & echo $$! > .run/bank.pid

	@uv run uvicorn api.main:app --host 127.0.0.1 --port 8000 > logs/api.log 2>&1 & echo $$! > .run/api.pid

	@echo "FinMesh API and web UI started."
	@echo "FinMesh application pipeline started."



pipeline-stop:
	@echo "Stopping FinMesh application pipeline..."
	@for pidfile in .run/*.pid; do \
		if [ -f "$$pidfile" ]; then \
			kill $$(cat "$$pidfile") 2>/dev/null || true; \
		fi; \
	done
	@rm -f .run/*.pid
	@echo "FinMesh pipeline stopped."


pipeline-status:
	@echo "FinMesh application processes:"
	@for pidfile in .run/*.pid; do \
		if [ -f "$$pidfile" ]; then \
			name=$$(basename "$$pidfile" .pid); \
			pid=$$(cat "$$pidfile"); \
			if kill -0 $$pid 2>/dev/null; then \
				echo "  ✓ $$name (PID $$pid) RUNNING"; \
			else \
				echo "  ✗ $$name (PID $$pid) STOPPED"; \
			fi; \
		fi; \
	done


logs:
	@tail -f logs/*.log


# --------------------------------------------------
# Flink reconciliation
# --------------------------------------------------

flink-reconciliation:
	@echo "Submitting Flink reconciliation job..."
	@docker compose --profile tools run --rm flink-sql-client \
		bin/sql-client.sh -f /opt/flink/sql/reconciliation_to_kafka.sql


# --------------------------------------------------
# Full FinMesh startup
# --------------------------------------------------

start:
	@echo "Starting FinMesh infrastructure..."
	@$(MAKE) up
	@echo "Waiting for infrastructure..."
	@sleep 5
	@$(MAKE) pipeline
	@echo "Submitting Flink reconciliation..."
	@$(MAKE) flink-reconciliation
	@echo "FinMesh started."


# --------------------------------------------------
# Full FinMesh shutdown
# --------------------------------------------------

stop:
	@echo "Stopping FinMesh..."
	@$(MAKE) pipeline-stop
	@echo "Stopping Docker infrastructure..."
	@$(MAKE) down
	@echo "FinMesh stopped."


# --------------------------------------------------
# Health checks
# --------------------------------------------------

health:
	@echo ""
	@echo "FinMesh Health Check"
	@echo "--------------------"
	@docker compose ps --status running >/dev/null 2>&1 && \
		echo "✓ Docker Compose reachable" || echo "✗ Docker Compose unavailable"
	@docker exec finmesh-redpanda rpk cluster health >/dev/null 2>&1 && \
		echo "✓ Redpanda healthy" || echo "✗ Redpanda unhealthy"
	@docker exec finmesh-postgres pg_isready -U finmesh -d finmesh >/dev/null 2>&1 && \
		echo "✓ PostgreSQL healthy" || echo "✗ PostgreSQL unhealthy"
	@curl -sf http://localhost:8123/ping >/dev/null && \
		echo "✓ ClickHouse healthy" || echo "✗ ClickHouse unhealthy"
	@curl -sf http://localhost:9200 >/dev/null && \
		echo "✓ Elasticsearch healthy" || echo "✗ Elasticsearch unhealthy"
	@curl -sf http://localhost:8081/overview >/dev/null && \
		echo "✓ Flink JobManager healthy" || echo "✗ Flink JobManager unhealthy"
	@curl -sf http://localhost:8082/health >/dev/null && \
		echo "✓ Airflow healthy" || echo "✗ Airflow unhealthy"
	@curl -sf http://localhost:3000/api/health >/dev/null && \
		echo "✓ Grafana healthy" || echo "✗ Grafana unhealthy"
	@curl -sf http://localhost:8000/health >/dev/null && \
		echo "✓ FinMesh API healthy" || echo "✗ FinMesh API unhealthy"
	@echo ""
	@$(MAKE) --no-print-directory pipeline-status

# --------------------------------------------------
# Spark historical processing configuration
# --------------------------------------------------

TRADES ?= 100000
DATASET ?=
PARTITIONS ?= 24
RUNS ?= 5
WARMUPS ?= 1
AQE ?= false
OVERWRITE ?= false

SPARK_EXECUTOR_CORES ?= 1
SPARK_EXECUTOR_MEMORY ?= 512m

SPARK_SERVICES := spark-master spark-worker-1 spark-worker-2 spark-worker-3

HISTORICAL_ROOT := data/historical
HOST_DATASET_ROOT := $(HISTORICAL_ROOT)$(if $(strip $(DATASET)),/$(DATASET))
SPARK_DATASET_ROOT := /opt/finmesh/$(HOST_DATASET_ROOT)

SPARK_JOBS := /opt/finmesh/spark/jobs

AQE_FLAG := $(if $(filter true,$(AQE)),--aqe)
OVERWRITE_FLAG := $(if $(filter true,$(OVERWRITE)),--overwrite)

SPARK_SUBMIT = docker exec finmesh-spark-master \
	/opt/spark/bin/spark-submit \
	--master spark://spark-master:7077 \
	--deploy-mode client \
	--conf spark.executor.cores=$(SPARK_EXECUTOR_CORES) \
	--conf spark.executor.memory=$(SPARK_EXECUTOR_MEMORY)

.PHONY: spark-up spark-down spark-status spark-smoke \
	spark-generate spark-etl spark-reconcile spark-analytics \
	spark-benchmark-join spark-benchmark-parquet \
	spark-historical spark-help


# --------------------------------------------------
# Spark cluster management
# --------------------------------------------------

spark-up:
	@echo "Starting FinMesh distributed Spark cluster..."
	docker compose --profile spark up -d --build $(SPARK_SERVICES)
	@echo "Spark Master UI: http://localhost:8083"

spark-down:
	@echo "Stopping Spark services only..."
	docker compose --profile spark stop --timeout $(DOCKER_STOP_TIMEOUT) $(SPARK_SERVICES)

spark-status:
	docker compose --profile spark ps -a $(SPARK_SERVICES)

spark-smoke:
	$(SPARK_SUBMIT) \
		$(SPARK_JOBS)/cluster_smoke_test.py


# --------------------------------------------------
# Historical data generation
# --------------------------------------------------

spark-generate:
	@echo "Generating $(TRADES) historical trade orders..."
	@echo "Dataset: $(HOST_DATASET_ROOT)"
	uv run python -m spark.generate_historical_events \
		--trades $(TRADES) \
		--output-dir "$(HOST_DATASET_ROOT)/raw" \
		$(OVERWRITE_FLAG)


# --------------------------------------------------
# Historical batch processing
# --------------------------------------------------

spark-etl:
	@echo "Running historical ETL..."
	$(SPARK_SUBMIT) \
		$(SPARK_JOBS)/historical_etl.py \
		--dataset-root "$(SPARK_DATASET_ROOT)" \
		--partitions $(PARTITIONS) \
		$(OVERWRITE_FLAG)

spark-reconcile:
	@echo "Running historical reconciliation..."
	$(SPARK_SUBMIT) \
		$(SPARK_JOBS)/historical_reconciliation.py \
		--dataset-root "$(SPARK_DATASET_ROOT)" \
		--partitions $(PARTITIONS) \
		$(OVERWRITE_FLAG)

spark-analytics:
	@echo "Running historical analytics..."
	$(SPARK_SUBMIT) \
		$(SPARK_JOBS)/historical_analytics.py \
		--dataset-root "$(SPARK_DATASET_ROOT)" \
		--partitions $(PARTITIONS) \
		$(OVERWRITE_FLAG)


# --------------------------------------------------
# Spark performance benchmarks
# --------------------------------------------------

spark-benchmark-join:
	@echo "Running Spark join benchmark..."
	$(SPARK_SUBMIT) \
		$(SPARK_JOBS)/join_benchmark.py \
		--dataset-root "$(SPARK_DATASET_ROOT)" \
		--partitions $(PARTITIONS) \
		--runs $(RUNS) \
		--warmups $(WARMUPS) \
		$(AQE_FLAG)

spark-benchmark-parquet:
	@echo "Running Parquet optimization benchmark..."
	$(SPARK_SUBMIT) \
		$(SPARK_JOBS)/parquet_benchmark.py \
		--dataset-root "$(SPARK_DATASET_ROOT)" \
		--partitions $(PARTITIONS) \
		--runs $(RUNS) \
		--warmups $(WARMUPS)


# --------------------------------------------------
# Complete historical processing workflow
# --------------------------------------------------

spark-historical:
	@echo "Starting FinMesh historical processing workflow..."
	@$(MAKE) spark-etl
	@$(MAKE) spark-reconcile
	@$(MAKE) spark-analytics
	@echo "Historical processing completed successfully."


# --------------------------------------------------
# Spark command reference
# --------------------------------------------------

spark-help:
	@echo ""
	@echo "FinMesh Spark Historical Processing"
	@echo "----------------------------------"
	@echo "spark-up                 Start Spark cluster"
	@echo "spark-down               Stop Spark services only"
	@echo "spark-status             Show Spark service status"
	@echo "spark-smoke              Run distributed smoke test"
	@echo "spark-generate           Generate historical events"
	@echo "spark-etl                Convert JSONL to Parquet"
	@echo "spark-reconcile          Reconcile historical trades"
	@echo "spark-analytics          Enrich and analyze trades"
	@echo "spark-benchmark-join     Compare Spark join strategies"
	@echo "spark-benchmark-parquet  Benchmark Parquet optimizations"
	@echo "spark-historical         Run ETL, reconciliation, analytics"
	@echo ""
	@echo "Current configuration:"
	@echo "  Dataset:         $(HOST_DATASET_ROOT)"
	@echo "  Trades:          $(TRADES)"
	@echo "  Partitions:      $(PARTITIONS)"
	@echo "  Executor cores:  $(SPARK_EXECUTOR_CORES)"
	@echo "  Executor memory: $(SPARK_EXECUTOR_MEMORY)"
	@echo "  Benchmark runs:  $(RUNS)"
	@echo "  Warm-up runs:    $(WARMUPS)"
	@echo "  Join AQE:        $(AQE)"
	@echo "  Overwrite:       $(OVERWRITE)"
	@echo ""

