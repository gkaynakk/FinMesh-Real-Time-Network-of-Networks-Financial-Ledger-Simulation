import argparse

from pathlib import Path
from time import perf_counter

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, to_timestamp, to_date


BASE_PATH = "/opt/finmesh/data/historical"

DATASETS = {
    "trade_orders": "event_timestamp",
    "approved_trade_orders": "event_timestamp",
    "rejected_trade_orders": "event_timestamp",
    "trade_executions": "execution_timestamp",
    "settlement_events": "settlement_timestamp",
    "custody_movements": "custody_timestamp",
}


def process_dataset(
    spark,
    dataset,
    timestamp_column,
    raw_path,
    parquet_path,
    partitions,
    overwrite,
):
    start = perf_counter()

    print(f"\nProcessing dataset: {dataset}")

    source = raw_path / f"{dataset}.jsonl"
    destination = parquet_path / dataset

    df = spark.read.json(str(source))

    df = (
        df.withColumn(
            timestamp_column,
            to_timestamp(col(timestamp_column)),
        )
        .withColumn(
            "event_date",
            to_date(col(timestamp_column)),
        )
    )

    df.printSchema()

    input_partitions = df.rdd.getNumPartitions()
    input_count = df.count()

    print(f"Input partitions: {input_partitions}")
    print(f"Input records: {input_count:,}")

    if df.filter(col("event_date").isNull()).limit(1).count():
        raise ValueError(
            f"Invalid timestamps in {dataset}"
        )

    (
        df.repartition(partitions, col("event_date"))
        .write
        .mode("overwrite" if overwrite else "errorifexists")
        .option("compression", "snappy")
        .partitionBy("event_date")
        .parquet(str(destination))
    )

    result = spark.read.parquet(str(destination))

    output_count = result.count()

    if input_count != output_count:
        raise ValueError(
            f"Record count mismatch in {dataset}: "
            f"input={input_count}, output={output_count}"
        )

    elapsed = perf_counter() - start

    print(f"Written records: {output_count:,}")
    print("Record count validation: PASSED")
    print(f"Execution time: {elapsed:.3f}s")
    print(f"Completed: {dataset}")

    return {
        "dataset": dataset,
        "records": output_count,
        "seconds": elapsed,
    }


def main():
    parser = argparse.ArgumentParser(
        description="FinMesh Historical Spark ETL"
    )

    parser.add_argument(
        "--dataset-root",
        type=Path,
        default=Path(BASE_PATH),
        help="Root directory containing raw and parquet datasets",
    )

    parser.add_argument(
        "--partitions",
        type=int,
        default=24,
        help="Number of Spark shuffle partitions",
    )

    parser.add_argument(
        "--overwrite",
        action="store_true",
        help="Allow replacing existing Parquet datasets",
    )

    args = parser.parse_args()

    if args.partitions <= 0:
        parser.error("--partitions must be positive")

    dataset_root = args.dataset_root.resolve()

    raw_path = dataset_root / "raw"
    parquet_path = dataset_root / "parquet"

    missing_files = [
        raw_path / f"{dataset}.jsonl"
        for dataset in DATASETS
        if not (raw_path / f"{dataset}.jsonl").is_file()
    ]

    if missing_files:
        parser.error(f"Missing input files: {missing_files}")

    existing_outputs = [
        parquet_path / dataset
        for dataset in DATASETS
        if (parquet_path / dataset).exists()
    ]

    if existing_outputs and not args.overwrite:
        parser.error(
            "Parquet datasets already exist. "
            "Use another dataset root or explicitly "
            "provide --overwrite."
        )

    spark = (
        SparkSession.builder
        .appName("FinMesh Historical ETL")
        .config("spark.sql.session.timeZone", "UTC")
        .config(
            "spark.sql.shuffle.partitions",
            str(args.partitions),
        )
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    print("\n===== FINMESH HISTORICAL ETL =====\n")

    print(f"Spark master: {spark.sparkContext.master}")
    print(f"Dataset root: {dataset_root}")
    print(f"Raw path: {raw_path}")
    print(f"Parquet path: {parquet_path}")
    print(f"Shuffle partitions: {args.partitions}")
    print(f"Overwrite enabled: {args.overwrite}")

    results = []
    total_start = perf_counter()

    try:
        for dataset, timestamp_column in DATASETS.items():
            result = process_dataset(
                spark=spark,
                dataset=dataset,
                timestamp_column=timestamp_column,
                raw_path=raw_path,
                parquet_path=parquet_path,
                partitions=args.partitions,
                overwrite=args.overwrite,
            )

            results.append(result)

        total_elapsed = perf_counter() - total_start

        total_records = sum(
            result["records"] for result in results
        )

        print("\n===== ETL BENCHMARK SUMMARY =====\n")

        for result in results:
            print(
                f"{result['dataset']:<25} "
                f"{result['records']:>12,} records | "
                f"{result['seconds']:>8.3f}s"
            )

        print(f"\nTotal records: {total_records:,}")
        print(f"Total execution time: {total_elapsed:.3f}s")

        print(
            f"Effective throughput: "
            f"{total_records / total_elapsed:,.0f} records/sec"
        )

        print("Data quality checks: PASSED")

        print(
            "\nFinMesh Historical ETL completed successfully."
        )

    finally:
        spark.stop()


if __name__ == "__main__":
    main()