# FinMesh — Spark Performance Benchmarks

## 1. Overview

This document presents the distributed historical processing
benchmarks conducted for FinMesh v1.2.0.

The experiments evaluate:

- Distributed batch processing performance
- JSONL to Parquet storage efficiency
- Broadcast Hash Join versus Sort Merge Join
- Shuffle partition configuration
- Adaptive Query Execution (AQE)
- Executor memory configuration
- Parquet partition pruning
- Predicate pushdown and column pruning

## 2. Test Environment

| Component | Configuration |
|---|---|
| Hardware | Apple MacBook Air M5 |
| Host memory | 16 GB |
| Architecture | ARM64 |
| Apache Spark | 3.5.7 |
| Deployment mode | Spark Standalone |
| Infrastructure | Docker Compose |
| Spark Master | 1 |
| Spark Workers | 3 |
| Worker CPU | 1 core each |
| Worker memory | 1 GiB each |
| Default executor memory | 512 MiB |
| Default shuffle partitions | 24 |
| Storage format | Snappy-compressed Parquet |

All Spark workers operate on a single physical machine.
The environment demonstrates distributed execution across
multiple worker processes, not multi-server scalability.

## 3. Historical Dataset

The historical event generator produces synthetic financial
transactions across the FinMesh network.

### One-million-order dataset

| Event type | Records |
|---|---:|
| Trade orders | 1,000,000 |
| Approved orders | 728,430 |
| Rejected orders | 271,570 |
| Trade executions | 714,096 |
| Settlement events | 714,096 |
| Custody movements | 628,187 |
| **Total events** | **4,056,379** |

## 4. Distributed Processing Performance

| Processing stage | Duration |
|---|---:|
| Historical ETL | 55.349 s |
| Historical reconciliation | 19.757 s |
| Historical analytics | 21.875 s |
| **Combined processing time** | **96.981 s** |

### Processing throughput

| Stage | Input records per second |
|---|---:|
| Historical ETL | 73,288 |
| Historical reconciliation | 140,953 |
| Historical analytics | 131,886 |

These measurements represent individual job-level timings.
Dataset generation and infrastructure startup are excluded.

## 5. Storage Efficiency

Historical JSONL events are transformed into date-partitioned,
Snappy-compressed Parquet datasets.

| Dataset | Raw JSONL | Parquet |
|---|---:|---:|
| 100,000 trade orders | 138 MB | 56 MB |
| 1,000,000 trade orders | 1.3 GB | 364 MB |

The one-million-order dataset achieved approximately
73% storage reduction.

The reported storage sizes are rounded filesystem measurements.
Derived reconciliation and analytics datasets are excluded
from the raw-to-Parquet comparison.

## 6. Join Strategy Benchmark

The benchmark compares Broadcast Hash Join and Sort Merge Join
between approved trade orders and trade executions.

Each configuration uses one warm-up run and five measured runs.
Reported execution times are medians.

### Results: 100,000 trade orders

| Partitions | AQE | Executor memory | Broadcast | Merge |
|---:|---|---|---:|---:|
| 24 | Disabled | 512 MiB | 2.157 s | 2.386 s |

### Results: 1,000,000 trade orders

| Partitions | AQE | Executor memory | Broadcast | Merge |
|---:|---|---|---:|---:|
| 6 | Disabled | 512 MiB | 4.293 s | 3.084 s |
| 12 | Disabled | 512 MiB | 4.317 s | 2.854 s |
| 24 | Disabled | 512 MiB | 4.272 s | 3.145 s |
| 48 | Disabled | 512 MiB | 4.222 s | 2.900 s |
| 12 | Enabled | 512 MiB | 3.778 s | 2.690 s |
| 12 | Enabled | 768 MiB | 3.691 s | 3.377 s |

### Key observations

- Broadcast Hash Join performed better on the smaller dataset.
- Sort Merge Join performed better across the tested
  one-million-order configurations.
- Twelve shuffle partitions produced the best observed
  Sort Merge Join runtime.
- Increasing executor memory did not consistently improve
  performance.
- The best observed configuration used Sort Merge Join,
  12 partitions, AQE enabled and 512 MiB executor memory.

### Baseline comparison

| Configuration | Median duration |
|---|---:|
| Broadcast, 24 partitions, AQE disabled | 4.272 s |
| Merge, 12 partitions, AQE disabled | 2.854 s |
| Merge, 12 partitions, AQE enabled | 2.690 s |

The best observed configuration reduced execution time
by approximately 37% compared with the selected baseline,
equivalent to approximately 1.59x speedup.

Multiple configuration parameters changed between the baseline
and the best result. The improvement cannot be attributed
exclusively to AQE or partition tuning.

## 7. Parquet Optimization Benchmark

The benchmark evaluates partition pruning, predicate pushdown
and column pruning.

All measurements are median execution times in seconds.

| Experiment | 100K orders | 1M orders |
|---|---:|---:|
| Full scan | 0.928 | 1.106 |
| Date partition pruning | 0.556 | 0.627 |
| Predicate pushdown enabled | 1.072 | 1.103 |
| Predicate pushdown disabled | 0.974 | 1.071 |
| Column pruning | 0.963 | 1.019 |
| Combined partition and predicate filtering | 0.560 | 0.755 |

### Partition pruning

The historical dataset contains 365 date partitions.

Filtering for March 2025 restricts the query to 31 partitions,
excluding 334 partitions (approximately 91.5%).

### Predicate pushdown

Predicate pushdown did not demonstrate a measurable performance
improvement in the tested configurations.

Its effectiveness depends on factors including data distribution,
Parquet row-group statistics and predicate selectivity.

### Column pruning

Parquet supports reading only the columns required by a query.

The measured results do not establish a significant independent
performance improvement from column pruning in this environment.

Most experiments use different query expressions and should not
be interpreted as controlled comparisons of individual
optimization techniques.

## 8. Reproducing the Benchmarks

Run the following commands from the finmesh directory.

Start the Spark cluster:

```bash
make spark-up
make spark-smoke
```

Generate and process the historical dataset:

```bash
make spark-generate DATASET=scale_1m TRADES=1000000
make spark-historical DATASET=scale_1m
```

Run the baseline join benchmark:

```bash
make spark-benchmark-join DATASET=scale_1m PARTITIONS=24 AQE=false
```

Run the optimized join configuration:

```bash
make spark-benchmark-join DATASET=scale_1m PARTITIONS=12 AQE=true
```

Evaluate executor memory:

```bash
make spark-benchmark-join DATASET=scale_1m PARTITIONS=12 AQE=true SPARK_EXECUTOR_MEMORY=768m
```

Run the Parquet benchmark:

```bash
make spark-benchmark-parquet DATASET=scale_1m PARTITIONS=12
```

Stop the Spark cluster:

```bash
make spark-down
```

Existing datasets are protected against accidental overwrite.
Use OVERWRITE=true only when intentionally regenerating or
reprocessing an existing dataset.

## 9. Experimental Limitations

- All workers share one physical host.
- CPU, memory and disk resources are shared.
- The dataset is synthetic rather than production financial data.
- Benchmark timings may be affected by filesystem caching,
  JVM warm-up and background workloads.
- Join benchmark timings include input reads, planning,
  execution and aggregation.
- Final adaptive execution plans were not captured.
- The results do not establish linear horizontal scalability.
- The best observed configuration is workload-specific and
  should not be treated as a universal Spark configuration.

## 10. Conclusion

FinMesh v1.2.0 demonstrates distributed historical processing
of more than four million financial lifecycle events using
Apache Spark.

The experiments demonstrate practical experience with:

- Distributed Spark execution
- Historical batch ETL
- Financial lifecycle reconciliation
- Parquet-based analytical storage
- Join strategy selection
- Shuffle partition tuning
- Adaptive Query Execution
- Performance measurement and reproducibility

The historical processing layer complements the existing
real-time Flink pipeline without replacing it.

Future releases may extend this architecture with object
storage, Apache Iceberg, catalog services and Kubernetes-based
deployment.

