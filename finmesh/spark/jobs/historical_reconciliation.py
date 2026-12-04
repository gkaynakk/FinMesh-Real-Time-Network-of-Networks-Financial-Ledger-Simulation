
import argparse

from pathlib import Path
from time import perf_counter

from pyspark.sql import SparkSession
from pyspark.sql.functions import col


BASE_PATH = "/opt/finmesh/data/historical"

DATASETS = [
    "approved_trade_orders",
    "trade_executions",
    "settlement_events",
    "custody_movements",
]

VALID_STATUSES = {
    "CONSISTENT",
    "SETTLEMENT_FAILED",
    "CUSTODY_BLOCKED",
    "PENDING",
}


def main():
    parser = argparse.ArgumentParser(
        description="FinMesh Historical Reconciliation"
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
        "--overwrite",
        action="store_true",
    )

    args = parser.parse_args()

    if args.partitions <= 0:
        parser.error("--partitions must be positive")

    dataset_root = args.dataset_root.resolve()
    parquet_path = dataset_root / "parquet"

    output_path = parquet_path / "historical_reconciliation"

    missing_inputs = [
        parquet_path / dataset
        for dataset in DATASETS
        if not (parquet_path / dataset / "_SUCCESS").is_file()
    ]

    if missing_inputs:
        parser.error(
            f"Missing or incomplete input datasets: {missing_inputs}"
        )

    if output_path.exists() and not args.overwrite:
        parser.error(
            "Reconciliation output already exists. "
            "Use --overwrite to replace it."
        )

    spark = (
        SparkSession.builder
        .appName("FinMesh Historical Reconciliation")
        .config("spark.sql.session.timeZone", "UTC")
        .config(
            "spark.sql.shuffle.partitions",
            str(args.partitions),
        )
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    print("\n===== FINMESH HISTORICAL RECONCILIATION =====\n")

    print(f"Spark master: {spark.sparkContext.master}")
    print(f"Dataset root: {dataset_root}")
    print(f"Shuffle partitions: {args.partitions}")
    print(f"Output path: {output_path}")
    print(f"Overwrite enabled: {args.overwrite}")

    total_start = perf_counter()

    try:
        input_counts = {}

        for dataset in DATASETS:
            df = spark.read.parquet(
                str(parquet_path / dataset)
            )

            df.createOrReplaceTempView(dataset)

            input_counts[dataset] = df.count()

            print(
                f"{dataset}: "
                f"{input_counts[dataset]:,} records"
            )

        reconciliation = spark.sql("""
            WITH lifecycle_events AS (

                SELECT
                    trade_id,
                    1 AS approved_flag,
                    0 AS execution_flag,
                    0 AS settlement_settled,
                    0 AS settlement_failed,
                    0 AS custody_delivered,
                    0 AS custody_blocked
                FROM approved_trade_orders

                UNION ALL

                SELECT
                    trade_id,
                    0, 1, 0, 0, 0, 0
                FROM trade_executions

                UNION ALL

                SELECT
                    trade_id,
                    0,
                    0,
                    CASE WHEN status = 'SETTLED'
                        THEN 1 ELSE 0 END,
                    CASE WHEN status = 'FAILED'
                        THEN 1 ELSE 0 END,
                    0,
                    0
                FROM settlement_events

                UNION ALL

                SELECT
                    trade_id,
                    0,
                    0,
                    0,
                    0,
                    CASE WHEN status = 'DELIVERED'
                        THEN 1 ELSE 0 END,
                    CASE WHEN status = 'BLOCKED'
                        THEN 1 ELSE 0 END
                FROM custody_movements
            )

            SELECT
                trade_id,

                MAX(approved_flag)
                    AS has_approved_order,

                MAX(execution_flag)
                    AS has_execution,

                CASE
                    WHEN MAX(settlement_failed) = 1
                        THEN 'FAILED'
                    WHEN MAX(settlement_settled) = 1
                        THEN 'SETTLED'
                    ELSE NULL
                END AS settlement_status,

                CASE
                    WHEN MAX(custody_blocked) = 1
                        THEN 'BLOCKED'
                    WHEN MAX(custody_delivered) = 1
                        THEN 'DELIVERED'
                    ELSE NULL
                END AS custody_status,

                CASE
                    WHEN MAX(settlement_failed) = 1
                        THEN 'SETTLEMENT_FAILED'

                    WHEN MAX(custody_blocked) = 1
                        THEN 'CUSTODY_BLOCKED'

                    WHEN MAX(approved_flag) = 1
                        AND MAX(execution_flag) = 1
                        AND MAX(settlement_settled) = 1
                        AND MAX(custody_delivered) = 1
                        THEN 'CONSISTENT'

                    ELSE 'PENDING'
                END AS reconciliation_status

            FROM lifecycle_events

            GROUP BY trade_id
        """)

        print("\n===== SPARK EXECUTION PLAN =====\n")

        reconciliation.explain(mode="formatted")

        print("\n===== WRITING RECONCILIATION =====\n")

        write_start = perf_counter()

        (
            reconciliation.write
            .mode(
                "overwrite"
                if args.overwrite
                else "errorifexists"
            )
            .option("compression", "snappy")
            .parquet(str(output_path))
        )

        write_elapsed = perf_counter() - write_start

        result = spark.read.parquet(str(output_path))

        print("\n===== RECONCILIATION SUMMARY =====\n")

        summary = (
            result
            .groupBy("reconciliation_status")
            .count()
            .orderBy("count", ascending=False)
            .collect()
        )

        status_counts = {
            row["reconciliation_status"]: row["count"]
            for row in summary
        }

        total_trades = sum(status_counts.values())

        for status, count in status_counts.items():
            percentage = (
                count / total_trades * 100
                if total_trades
                else 0
            )

            print(
                f"{status:<25} "
                f"{count:>12,} | "
                f"{percentage:>6.2f}%"
            )

        print(
            f"\nTotal reconciled trades: {total_trades:,}"
        )

        print("\n===== DATA QUALITY VALIDATION =====\n")

        approved_count = input_counts[
            "approved_trade_orders"
        ]

        if total_trades != approved_count:
            raise ValueError(
                f"Trade count mismatch: "
                f"approved={approved_count}, "
                f"reconciled={total_trades}"
            )

        print("Approved/reconciled count: PASSED")

        unique_trades = (
            result.select("trade_id")
            .distinct()
            .count()
        )

        if unique_trades != total_trades:
            raise ValueError(
                "Duplicate trade IDs detected"
            )

        print("Unique trade IDs: PASSED")

        invalid_trade_ids = (
            result.filter(col("trade_id").isNull())
            .limit(1)
            .count()
        )

        if invalid_trade_ids:
            raise ValueError("Null trade IDs detected")

        print("Trade ID completeness: PASSED")

        orphan_trades = (
            result
            .filter(
                col("has_approved_order").isNull()
                | (col("has_approved_order") != 1)
            )
            .count()
        )

        if orphan_trades:
            raise ValueError(
                f"Orphan trades detected: {orphan_trades}"
            )

        print("Approved order integrity: PASSED")

        invalid_statuses = (
            set(status_counts) - VALID_STATUSES
        )

        if invalid_statuses:
            raise ValueError(
                f"Invalid statuses: {invalid_statuses}"
            )

        print("Reconciliation status validation: PASSED")

        print("\n===== SAMPLE RECORDS =====\n")

        result.show(10, truncate=False)

        total_elapsed = perf_counter() - total_start

        total_input_records = sum(input_counts.values())

        print("\n===== RECONCILIATION BENCHMARK =====\n")

        print(
            f"Input lifecycle records: "
            f"{total_input_records:,}"
        )

        print(
            f"Reconciled trades: {total_trades:,}"
        )

        print(
            f"Reconciliation and write time: "
            f"{write_elapsed:.3f}s"
        )

        print(
            f"Total execution time: "
            f"{total_elapsed:.3f}s"
        )

        print(
            f"Effective input throughput: "
            f"{total_input_records / total_elapsed:,.0f} "
            f"records/sec"
        )

        print(
            f"Effective reconciliation throughput: "
            f"{total_trades / total_elapsed:,.0f} "
            f"trades/sec"
        )

        print("Data quality checks: PASSED")

        print(
            "\nHistorical reconciliation "
            "completed successfully."
        )

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
