
import argparse
import math
from pathlib import Path
from statistics import mean, median
from time import perf_counter

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, sum as spark_sum


BASE_PATH = "/opt/finmesh/data/historical"

EXPERIMENTS = (
    "full_scan",
    "partition_pruning",
    "predicate_pushdown",
    "predicate_no_pushdown",
    "column_pruning",
    "combined",
)


def parse_args():
    parser = argparse.ArgumentParser(
        description="FinMesh Parquet Optimization Benchmark"
    )

    parser.add_argument(
        "--dataset-root",
        type=Path,
        default=Path(BASE_PATH),
    )

    parser.add_argument(
        "--partitions",
        type=int,
        default=12,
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

    args = parser.parse_args()

    if args.partitions < 1:
        parser.error("--partitions must be positive")

    if args.runs < 1:
        parser.error("--runs must be positive")

    if args.warmups < 0:
        parser.error("--warmups cannot be negative")

    return args


def build_query(spark, orders_path, experiment):

    pushdown_enabled = (
        experiment != "predicate_no_pushdown"
    )

    spark.conf.set(
        "spark.sql.parquet.filterPushdown",
        str(pushdown_enabled).lower(),
    )

    orders = spark.read.parquet(str(orders_path))

    date_filter = (
        (col("event_date") >= "2025-03-01")
        & (col("event_date") < "2025-04-01")
    )

    predicate_filter = (
        (col("price") > 400)
        & (col("asset") == "NVDA")
    )

    if experiment == "partition_pruning":
        orders = orders.filter(date_filter)

    elif experiment in (
        "predicate_pushdown",
        "predicate_no_pushdown",
    ):
        orders = orders.filter(predicate_filter)

    elif experiment == "combined":
        orders = orders.filter(
            date_filter & predicate_filter
        )

    if experiment == "column_pruning":
        return orders.agg(
            spark_sum("quantity").alias("result")
        )

    return orders.agg(
        spark_sum(
            col("quantity") * col("price")
        ).alias("result")
    )


def execute_query(spark, orders_path, experiment):

    start = perf_counter()

    query = build_query(
        spark,
        orders_path,
        experiment,
    )

    result = query.collect()[0]["result"]

    elapsed = perf_counter() - start

    return elapsed, result


def validate_result(expected, actual):

    if expected is None or actual is None:
        assert expected == actual, "Null result mismatch"
        return

    assert math.isclose(
        expected,
        actual,
        rel_tol=0.0,
        abs_tol=0.01,
    ), "Query results differ"


def print_statistics(experiment, timings):

    stats = {
        "median": median(timings),
        "average": mean(timings),
        "minimum": min(timings),
        "maximum": max(timings),
    }

    print(f"\n===== {experiment.upper()} STATISTICS =====\n")

    print(f"Median:  {stats['median']:.3f}s")
    print(f"Average: {stats['average']:.3f}s")
    print(f"Minimum: {stats['minimum']:.3f}s")
    print(f"Maximum: {stats['maximum']:.3f}s")

    return stats


def main():

    args = parse_args()

    orders_path = (
        args.dataset_root
        / "parquet"
        / "trade_orders"
    )

    if not (orders_path / "_SUCCESS").exists():
        raise FileNotFoundError(
            f"Missing completed dataset: {orders_path}"
        )

    spark = (
        SparkSession.builder
        .appName("FinMesh Parquet Optimization Benchmark")
        .config("spark.sql.session.timeZone", "UTC")
        .config(
            "spark.sql.shuffle.partitions",
            str(args.partitions),
        )
        .config(
            "spark.sql.adaptive.enabled",
            "true",
        )
        .config(
            "spark.sql.parquet.aggregatePushdown",
            "false",
        )
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    try:

        print("\n===== BENCHMARK CONFIGURATION =====\n")

        print(f"Dataset root: {args.dataset_root}")
        print(f"Spark master: {spark.sparkContext.master}")
        print(f"Shuffle partitions: {args.partitions}")
        print("AQE enabled: True")
        print(f"Measured runs: {args.runs}")
        print(f"Warm-up runs: {args.warmups}")

        orders = spark.read.parquet(str(orders_path))

        total_orders = orders.count()

        partition_count = (
            orders.select("event_date")
            .distinct()
            .count()
        )

        march_partition_count = (
            orders.filter(
                (col("event_date") >= "2025-03-01")
                & (col("event_date") < "2025-04-01")
            )
            .select("event_date")
            .distinct()
            .count()
        )

        print(f"Total orders: {total_orders:,}")
        print(f"Total date partitions: {partition_count}")
        print(f"March date partitions: {march_partition_count}")

        timings = {
            experiment: []
            for experiment in EXPERIMENTS
        }

        references = {}

        # Inspect physical execution plans.
        for experiment in EXPERIMENTS:

            print(
                f"\n===== "
                f"{experiment.upper()} EXECUTION PLAN "
                f"=====\n"
            )

            query = build_query(
                spark,
                orders_path,
                experiment,
            )

            query.explain(mode="formatted")

        # Warm-up executions.
        print("\n===== WARM-UP RUNS =====\n")

        for i in range(args.warmups):

            sequence = (
                EXPERIMENTS
                if i % 2 == 0
                else EXPERIMENTS[::-1]
            )

            for experiment in sequence:

                elapsed, result = execute_query(
                    spark,
                    orders_path,
                    experiment,
                )

                print(
                    f"{experiment:25s} | "
                    f"warm-up {i + 1} | "
                    f"{elapsed:.3f}s"
                )

        # Measured executions.
        print("\n===== MEASURED RUNS =====\n")

        for i in range(args.runs):

            sequence = (
                EXPERIMENTS
                if i % 2 == 0
                else EXPERIMENTS[::-1]
            )

            for experiment in sequence:

                elapsed, result = execute_query(
                    spark,
                    orders_path,
                    experiment,
                )

                if experiment not in references:
                    references[experiment] = result

                validate_result(
                    references[experiment],
                    result,
                )

                timings[experiment].append(elapsed)

                print(
                    f"Run {i + 1} | "
                    f"{experiment:25s} | "
                    f"{elapsed:.3f}s"
                )

        # Identical predicate query must return
        # the same result with pushdown on or off.
        validate_result(
            references["predicate_pushdown"],
            references["predicate_no_pushdown"],
        )

        statistics = {}

        for experiment in EXPERIMENTS:

            statistics[experiment] = print_statistics(
                experiment,
                timings[experiment],
            )

        print("\n===== QUERY RESULTS =====\n")

        for experiment in EXPERIMENTS:

            print(
                f"{experiment:25s}: "
                f"{references[experiment]}"
            )

        print("\n===== BENCHMARK SUMMARY =====\n")

        print(f"Dataset: {args.dataset_root}")
        print(f"Total orders: {total_orders:,}")
        print(f"Shuffle partitions: {args.partitions}")
        print("AQE enabled: True")
        print(f"Total date partitions: {partition_count}")
        print(f"March date partitions: {march_partition_count}")

        excluded_pct = (
            1 - march_partition_count / partition_count
        ) * 100

        print(
            f"Date partitions excluded: "
            f"{excluded_pct:.2f}%"
        )

        for experiment in EXPERIMENTS:

            elapsed = statistics[experiment]["median"]

            print(
                f"{experiment:25s}: "
                f"{elapsed:.3f}s"
            )

        full_time = statistics["full_scan"]["median"]

        combined_time = statistics["combined"]["median"]

        pushdown_time = statistics[
            "predicate_pushdown"
        ]["median"]

        no_pushdown_time = statistics[
            "predicate_no_pushdown"
        ]["median"]

        print(
            f"Full / Combined time ratio: "
            f"{full_time / combined_time:.2f}x"
        )

        print(
            f"Pushdown OFF / ON ratio: "
            f"{no_pushdown_time / pushdown_time:.2f}x"
        )

        print("Repeated result consistency: PASSED")
        print("Predicate result consistency: PASSED")

        print("\nParquet benchmark completed successfully.")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
