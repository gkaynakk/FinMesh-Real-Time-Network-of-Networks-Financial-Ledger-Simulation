
import argparse
import math
from pathlib import Path
from statistics import mean, median
from time import perf_counter

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, count, sum as spark_sum


BASE_PATH = "/opt/finmesh/data/historical"

STRATEGIES = ("broadcast", "merge")


def parse_args():
    parser = argparse.ArgumentParser(
        description="FinMesh Spark Join Performance Benchmark"
    )

    parser.add_argument(
        "--dataset-root",
        type=Path,
        default=Path(BASE_PATH),
    )

    parser.add_argument(
        "--partitions",
        type=int,
        default=24,
    )

    parser.add_argument(
        "--runs",
        type=int,
        default=5,
    )

    parser.add_argument(
        "--warmups",
        type=int,
        default=1,
    )

    parser.add_argument(
        "--aqe",
        action="store_true",
    )

    args = parser.parse_args()

    if args.partitions < 1:
        parser.error("--partitions must be positive")

    if args.runs < 1:
        parser.error("--runs must be positive")

    if args.warmups < 0:
        parser.error("--warmups cannot be negative")

    return args


def build_query(spark, parquet_path, strategy):
    orders = spark.read.parquet(
        str(parquet_path / "approved_trade_orders")
    ).select(
        "trade_id",
        "quantity",
        "price",
    )

    executions = spark.read.parquet(
        str(parquet_path / "trade_executions")
    ).select(
        "trade_id",
        "execution_price",
    )

    right = executions.hint(strategy)

    joined = orders.join(
        right,
        on="trade_id",
        how="left",
    )

    return joined.agg(
        count("*").alias("joined_rows"),
        count("execution_price").alias("executed_rows"),
        spark_sum(
            col("quantity") * col("execution_price")
        ).alias("executed_notional"),
    )


def execute_query(spark, parquet_path, strategy):
    start = perf_counter()

    query = build_query(
        spark,
        parquet_path,
        strategy,
    )

    result = query.collect()[0].asDict()

    elapsed = perf_counter() - start

    return elapsed, result


def validate_result(reference, result):
    assert (
        reference["joined_rows"]
        == result["joined_rows"]
    ), "Joined row counts differ"

    assert (
        reference["executed_rows"]
        == result["executed_rows"]
    ), "Executed row counts differ"

    assert math.isclose(
        reference["executed_notional"],
        result["executed_notional"],
        rel_tol=0.0,
        abs_tol=0.01,
    ), "Executed notional values differ"


def print_statistics(strategy, timings):
    stats = {
        "median": median(timings),
        "average": mean(timings),
        "minimum": min(timings),
        "maximum": max(timings),
    }

    print(f"\n===== {strategy.upper()} STATISTICS =====\n")

    print(f"Median:  {stats['median']:.3f}s")
    print(f"Average: {stats['average']:.3f}s")
    print(f"Minimum: {stats['minimum']:.3f}s")
    print(f"Maximum: {stats['maximum']:.3f}s")

    return stats


def main():
    args = parse_args()

    parquet_path = args.dataset_root / "parquet"

    for dataset in (
        "approved_trade_orders",
        "trade_executions",
    ):
        path = parquet_path / dataset

        if not (path / "_SUCCESS").exists():
            raise FileNotFoundError(
                f"Missing completed dataset: {path}"
            )

    spark = (
        SparkSession.builder
        .appName("FinMesh Join Benchmark")
        .config(
            "spark.sql.shuffle.partitions",
            str(args.partitions),
        )
        .config(
            "spark.sql.adaptive.enabled",
            str(args.aqe).lower(),
        )
        .config(
            "spark.sql.autoBroadcastJoinThreshold",
            "-1",
        )
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    try:
        print("\n===== BENCHMARK CONFIGURATION =====\n")

        print(f"Dataset root: {args.dataset_root}")
        print(f"Spark master: {spark.sparkContext.master}")
        print(f"Shuffle partitions: {args.partitions}")
        print(f"AQE enabled: {args.aqe}")
        print(f"Measured runs: {args.runs}")
        print(f"Warm-up runs: {args.warmups}")

        approved_count = spark.read.parquet(
            str(parquet_path / "approved_trade_orders")
        ).count()

        execution_count = spark.read.parquet(
            str(parquet_path / "trade_executions")
        ).count()

        print(f"Approved trades: {approved_count:,}")
        print(f"Execution records: {execution_count:,}")

        timings = {
            strategy: []
            for strategy in STRATEGIES
        }

        reference = None

        # Inspect the initial physical plans.
        for strategy in STRATEGIES:
            print(
                f"\n===== {strategy.upper()} EXECUTION PLAN =====\n"
            )

            query = build_query(
                spark,
                parquet_path,
                strategy,
            )

            query.explain(mode="formatted")

        # Warm up both strategies.
        print("\n===== WARM-UP RUNS =====\n")

        for i in range(args.warmups):
            order = (
                STRATEGIES
                if i % 2 == 0
                else STRATEGIES[::-1]
            )

            for strategy in order:
                elapsed, result = execute_query(
                    spark,
                    parquet_path,
                    strategy,
                )

                print(
                    f"{strategy}: "
                    f"warm-up {i + 1}: "
                    f"{elapsed:.3f}s"
                )

        # Alternate execution order to reduce ordering bias.
        print("\n===== MEASURED RUNS =====\n")

        for i in range(args.runs):
            order = (
                STRATEGIES
                if i % 2 == 0
                else STRATEGIES[::-1]
            )

            for strategy in order:
                elapsed, result = execute_query(
                    spark,
                    parquet_path,
                    strategy,
                )

                if reference is None:
                    reference = result

                validate_result(reference, result)

                timings[strategy].append(elapsed)

                print(
                    f"Run {i + 1} | "
                    f"{strategy:10s} | "
                    f"{elapsed:.3f}s"
                )

        assert (
            reference["joined_rows"] == approved_count
        ), "Unexpected joined row count"

        assert (
            reference["executed_rows"] == execution_count
        ), "Unexpected executed row count"

        broadcast_stats = print_statistics(
            "broadcast",
            timings["broadcast"],
        )

        merge_stats = print_statistics(
            "merge",
            timings["merge"],
        )

        broadcast_time = broadcast_stats["median"]
        merge_time = merge_stats["median"]

        print("\n===== BENCHMARK SUMMARY =====\n")

        print(f"Dataset: {args.dataset_root}")
        print(f"Approved trades: {approved_count:,}")
        print(f"Execution records: {execution_count:,}")
        print(f"Shuffle partitions: {args.partitions}")
        print(f"AQE enabled: {args.aqe}")

        print(f"Broadcast median: {broadcast_time:.3f}s")
        print(f"Sort merge median: {merge_time:.3f}s")

        print(
            f"Merge / Broadcast ratio: "
            f"{merge_time / broadcast_time:.2f}x"
        )

        winner = (
            "Broadcast Hash Join"
            if broadcast_time < merge_time
            else "Sort Merge Join"
        )

        print(f"Faster strategy: {winner}")

        print(
            f"Joined rows: "
            f"{reference['joined_rows']:,}"
        )

        print(
            f"Executed rows: "
            f"{reference['executed_rows']:,}"
        )

        print(
            f"Executed notional: "
            f"{reference['executed_notional']:,.2f}"
        )

        print("Result consistency: PASSED")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
