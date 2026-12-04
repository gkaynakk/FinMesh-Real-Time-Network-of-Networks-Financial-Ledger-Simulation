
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
    "historical_reconciliation",
]

VALID_STATUSES = {
    "CONSISTENT",
    "SETTLEMENT_FAILED",
    "CUSTODY_BLOCKED",
    "PENDING",
}


def main():
    parser = argparse.ArgumentParser(
        description="FinMesh Historical Analytics"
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
    output_path = parquet_path / "enriched_trades"

    missing_inputs = [
        parquet_path / dataset
        for dataset in DATASETS
        if not (
            parquet_path / dataset / "_SUCCESS"
        ).is_file()
    ]

    if missing_inputs:
        parser.error(
            f"Missing or incomplete datasets: {missing_inputs}"
        )

    if output_path.exists() and not args.overwrite:
        parser.error(
            "Enriched trades output already exists. "
            "Use --overwrite to replace it."
        )

    spark = (
        SparkSession.builder
        .appName("FinMesh Historical Analytics")
        .config("spark.sql.session.timeZone", "UTC")
        .config(
            "spark.sql.shuffle.partitions",
            str(args.partitions),
        )
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    print("\n===== FINMESH HISTORICAL ANALYTICS =====\n")

    print(f"Spark master: {spark.sparkContext.master}")
    print(f"Dataset root: {dataset_root}")
    print(f"Shuffle partitions: {args.partitions}")
    print(f"Output path: {output_path}")
    print(f"Overwrite enabled: {args.overwrite}")

    print(
        "AQE enabled: "
        f"{spark.conf.get('spark.sql.adaptive.enabled')}"
    )

    print(
        "Auto broadcast threshold: "
        f"{spark.conf.get('spark.sql.autoBroadcastJoinThreshold')}"
    )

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

        enriched = spark.sql("""
            SELECT
                o.trade_id,
                o.customer_id,
                o.asset,
                o.side,
                o.quantity,
                o.price AS order_price,
                o.currency,
                o.event_timestamp AS order_timestamp,
                o.event_date,

                e.execution_price,
                e.execution_timestamp,

                s.settlement_timestamp,

                r.settlement_status,
                r.custody_status,
                r.reconciliation_status,

                o.quantity * o.price
                    AS order_notional,

                e.quantity * e.execution_price
                    AS executed_notional,

                CASE
                    WHEN o.side = 'BUY'
                        THEN e.execution_price - o.price
                    WHEN o.side = 'SELL'
                        THEN o.price - e.execution_price
                END AS price_slippage,

                unix_timestamp(e.execution_timestamp)
                    - unix_timestamp(o.event_timestamp)
                    AS execution_latency_seconds,

                unix_timestamp(s.settlement_timestamp)
                    - unix_timestamp(e.execution_timestamp)
                    AS settlement_latency_seconds

            FROM approved_trade_orders o

            LEFT JOIN trade_executions e
                ON o.trade_id = e.trade_id

            LEFT JOIN settlement_events s
                ON o.trade_id = s.trade_id

            LEFT JOIN historical_reconciliation r
                ON o.trade_id = r.trade_id
        """)

        print("\n===== JOIN EXECUTION PLAN =====\n")

        enriched.explain(mode="formatted")

        print("\n===== WRITING ENRICHED TRADES =====\n")

        write_start = perf_counter()

        (
            enriched.write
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

        result.createOrReplaceTempView("enriched_trades")

        print("\n===== DATA QUALITY CHECKS =====\n")

        validation_start = perf_counter()

        approved_count = input_counts[
            "approved_trade_orders"
        ]

        enriched_count = result.count()

        unique_count = (
            result.select("trade_id")
            .distinct()
            .count()
        )

        missing_reconciliation = result.filter(
            "reconciliation_status IS NULL"
        ).count()

        invalid_trade_ids = result.filter(
            col("trade_id").isNull()
        ).count()

        invalid_statuses = result.filter(
            col("reconciliation_status").isNull()
            | ~col("reconciliation_status").isin(
                *VALID_STATUSES
            )
        ).count()

        invalid_notional = result.filter(
            col("order_notional").isNull()
            | (col("order_notional") <= 0)
        ).count()

        negative_latency = result.filter(
            (col("execution_latency_seconds") < 0)
            | (col("settlement_latency_seconds") < 0)
        ).count()

        executed_count = result.filter(
            col("execution_price").isNotNull()
        ).count()

        print(f"Approved trades: {approved_count:,}")
        print(f"Enriched trades: {enriched_count:,}")
        print(f"Unique trade IDs: {unique_count:,}")

        print(
            f"Missing reconciliation: "
            f"{missing_reconciliation:,}"
        )

        print(
            f"Null trade IDs: "
            f"{invalid_trade_ids:,}"
        )

        print(
            f"Invalid reconciliation statuses: "
            f"{invalid_statuses:,}"
        )

        print(
            f"Invalid order notional: "
            f"{invalid_notional:,}"
        )

        print(
            f"Negative latency records: "
            f"{negative_latency:,}"
        )

        print(
            f"Executed trades: {executed_count:,}"
        )

        if not (
            approved_count
            == enriched_count
            == unique_count
        ):
            raise ValueError(
                "Trade count mismatch detected"
            )

        if missing_reconciliation:
            raise ValueError(
                "Missing reconciliation records"
            )

        if invalid_trade_ids:
            raise ValueError(
                "Null trade IDs detected"
            )

        if invalid_statuses:
            raise ValueError(
                "Invalid reconciliation statuses"
            )

        if invalid_notional:
            raise ValueError(
                "Invalid order notional detected"
            )

        if negative_latency:
            raise ValueError(
                "Negative lifecycle latency detected"
            )

        if executed_count != input_counts["trade_executions"]:
            raise ValueError(
                "Execution count mismatch detected"
            )

        validation_elapsed = (
            perf_counter() - validation_start
        )

        print("\nData quality checks PASSED.")

        analytics_start = perf_counter()

        print("\n===== ASSET ANALYTICS =====\n")

        spark.sql("""
            SELECT
                asset,
                COUNT(*) AS total_orders,
                COUNT(execution_price) AS executed_trades,
                SUM(quantity) AS ordered_quantity,
                ROUND(SUM(order_notional), 2)
                    AS total_order_notional,
                ROUND(SUM(executed_notional), 2)
                    AS total_executed_notional,
                ROUND(AVG(price_slippage), 4)
                    AS avg_price_slippage,
                ROUND(AVG(execution_latency_seconds), 2)
                    AS avg_execution_seconds
            FROM enriched_trades
            GROUP BY asset
            ORDER BY total_executed_notional DESC
        """).show(truncate=False)

        print("\n===== SETTLEMENT ANALYTICS =====\n")

        spark.sql("""
            SELECT
                asset,

                COUNT(settlement_status)
                    AS settlement_attempts,

                SUM(
                    CASE WHEN settlement_status = 'SETTLED'
                    THEN 1 ELSE 0 END
                ) AS successful_settlements,

                SUM(
                    CASE WHEN settlement_status = 'FAILED'
                    THEN 1 ELSE 0 END
                ) AS failed_settlements,

                ROUND(
                    100.0 * SUM(
                        CASE
                            WHEN settlement_status = 'SETTLED'
                            THEN 1 ELSE 0
                        END
                    ) / NULLIF(COUNT(settlement_status), 0),
                    2
                ) AS settlement_success_pct,

                ROUND(
                    AVG(settlement_latency_seconds), 2
                ) AS avg_settlement_seconds

            FROM enriched_trades
            GROUP BY asset
            ORDER BY settlement_success_pct DESC
        """).show(truncate=False)

        print("\n===== MONTHLY TRADING ACTIVITY =====\n")

        spark.sql("""
            SELECT
                date_format(event_date, 'yyyy-MM')
                    AS trading_month,

                COUNT(*) AS total_orders,

                COUNT(execution_price)
                    AS executed_trades,

                ROUND(SUM(executed_notional), 2)
                    AS executed_notional,

                SUM(
                    CASE
                        WHEN reconciliation_status = 'CONSISTENT'
                        THEN 1 ELSE 0
                    END
                ) AS consistent_trades

            FROM enriched_trades
            GROUP BY date_format(event_date, 'yyyy-MM')
            ORDER BY trading_month
        """).show(20, truncate=False)

        print("\n===== GLOBAL FINANCIAL SUMMARY =====\n")

        spark.sql("""
            SELECT
                COUNT(*) AS total_orders,

                COUNT(execution_price)
                    AS executed_trades,

                ROUND(
                    100.0 * COUNT(execution_price)
                    / NULLIF(COUNT(*), 0),
                    2
                ) AS execution_success_pct,

                ROUND(SUM(order_notional), 2)
                    AS total_order_notional,

                ROUND(SUM(executed_notional), 2)
                    AS total_executed_notional,

                ROUND(AVG(price_slippage), 4)
                    AS avg_price_slippage,

                ROUND(AVG(execution_latency_seconds), 2)
                    AS avg_execution_seconds,

                ROUND(AVG(settlement_latency_seconds), 2)
                    AS avg_settlement_seconds

            FROM enriched_trades
        """).show(truncate=False)

        analytics_elapsed = (
            perf_counter() - analytics_start
        )

        total_elapsed = perf_counter() - total_start

        total_input_records = sum(input_counts.values())

        print("\n===== HISTORICAL ANALYTICS BENCHMARK =====\n")

        print(
            f"Input records: {total_input_records:,}"
        )

        print(
            f"Enriched trades: {enriched_count:,}"
        )

        print(
            f"Join and write time: {write_elapsed:.3f}s"
        )

        print(
            f"Data quality validation time: "
            f"{validation_elapsed:.3f}s"
        )

        print(
            f"Analytics query time: "
            f"{analytics_elapsed:.3f}s"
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
            f"Effective enrichment throughput: "
            f"{enriched_count / total_elapsed:,.0f} "
            f"trades/sec"
        )

        print("Data quality checks: PASSED")

        print(
            "\nHistorical analytics "
            "completed successfully."
        )

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
