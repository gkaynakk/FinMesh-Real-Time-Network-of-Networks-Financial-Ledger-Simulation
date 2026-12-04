import argparse
import json
import random

from contextlib import ExitStack
from datetime import datetime, timedelta, timezone
from pathlib import Path
from uuid import uuid4

from shared.schemas.trade_order import (
    TradeOrderCreated,
    TradeSide,
)
from shared.schemas.trade_execution import TradeExecutionCreated
from shared.schemas.settlement_event import (
    SettlementEventCreated,
    SettlementStatus,
)
from shared.schemas.custody_event import (
    CustodyEventCreated,
    CustodyStatus,
)


ROOT = Path(__file__).resolve().parents[1]
OUTPUT_DIR = ROOT / "data" / "historical" / "raw"

ASSETS = ["AAPL", "MSFT", "TSLA", "NVDA", "BTC"]
CUSTOMERS = [f"CUST-{i:03d}" for i in range(1, 51)]

FAILURE_REASONS = [
    "insufficient_liquidity",
    "counterparty_timeout",
    "custody_mismatch",
    "compliance_hold",
]

BLOCK_REASONS = [
    "asset_freeze",
    "custody_account_mismatch",
    "manual_review_required",
]


def write_event(file, event):
    file.write(json.dumps(event) + "\n")


def generate_events(
    num_trades: int,
    output_dir: Path = OUTPUT_DIR,
    overwrite: bool = False,
):
    output_dir = output_dir.resolve()

    datasets = [
        "trade_orders",
        "approved_trade_orders",
        "rejected_trade_orders",
        "trade_executions",
        "settlement_events",
        "custody_movements",
    ]

    # Protect existing historical datasets.
    existing_files = [
        output_dir / f"{name}.jsonl"
        for name in datasets
        if (output_dir / f"{name}.jsonl").exists()
    ]

    if existing_files and not overwrite:
        raise FileExistsError(
            f"Historical files already exist in {output_dir}. "
            "Choose another --output-dir or explicitly "
            "provide --overwrite."
        )

    output_dir.mkdir(parents=True, exist_ok=True)

    random.seed(42)

    start_date = datetime(
        2025, 1, 1, tzinfo=timezone.utc
    )

    counts = {name: 0 for name in datasets}

    print(f"Generating {num_trades:,} historical trades.")
    print(f"Output directory: {output_dir}\n")

    with ExitStack() as stack:
        files = {
            name: stack.enter_context(
                (output_dir / f"{name}.jsonl").open(
                    "w" if overwrite else "x",
                    encoding="utf-8",
                )
            )
            for name in datasets
        }

        def emit(dataset, event):
            write_event(files[dataset], event)
            counts[dataset] += 1

        for i in range(num_trades):

            if i > 0 and i % 100_000 == 0:
                print(
                    f"Processed {i:,}/{num_trades:,} trades "
                    f"({i / num_trades * 100:.1f}%)",
                    flush=True,
                )

            timestamp = start_date + timedelta(
                seconds=random.randint(0, 31_535_999)
            )

            trade_id = f"TRD-HIST-{uuid4().hex.upper()}"

            quantity = random.randint(1, 100)
            price = round(random.uniform(50, 500), 2)
            asset = random.choice(ASSETS)

            if random.random() < 0.10:
                quantity = random.choice([0, -5])

            if random.random() < 0.10:
                price = random.choice([0, -100])

            if random.random() < 0.10:
                asset = "UNKNOWN"

            order = TradeOrderCreated(
                trade_id=trade_id,
                customer_id=random.choice(CUSTOMERS),
                asset=asset,
                side=random.choice(list(TradeSide)),
                quantity=quantity,
                price=price,
                event_timestamp=timestamp.isoformat(),
            )

            payload = order.model_dump(mode="json")

            emit("trade_orders", payload)

            rejection_reason = None

            if quantity <= 0:
                rejection_reason = "quantity_must_be_positive"
            elif price <= 0:
                rejection_reason = "price_must_be_positive"
            elif asset not in ASSETS:
                rejection_reason = "asset_not_allowed"

            if rejection_reason:
                emit(
                    "rejected_trade_orders",
                    {
                        **payload,
                        "validation_status": "REJECTED",
                        "rejection_reason": rejection_reason,
                    },
                )
                continue

            emit(
                "approved_trade_orders",
                {
                    **payload,
                    "validation_status": "APPROVED",
                },
            )

            # Simulate incomplete historical lifecycles.
            if random.random() < 0.02:
                continue

            execution_time = timestamp + timedelta(
                seconds=random.randint(1, 30)
            )

            execution = TradeExecutionCreated(
                execution_id=f"EXE-HIST-{i:09d}",
                trade_id=trade_id,
                asset=asset,
                quantity=quantity,
                execution_price=round(
                    price + random.uniform(-1.5, 1.5), 2
                ),
                execution_timestamp=execution_time.isoformat(),
            )

            emit(
                "trade_executions",
                execution.model_dump(mode="json"),
            )

            settlement_time = execution_time + timedelta(
                seconds=random.randint(30, 300)
            )

            failed = random.random() < 0.12

            settlement = SettlementEventCreated(
                settlement_id=f"SET-HIST-{i:09d}",
                execution_id=execution.execution_id,
                trade_id=trade_id,
                status=(
                    SettlementStatus.FAILED
                    if failed
                    else SettlementStatus.SETTLED
                ),
                reason=(
                    random.choice(FAILURE_REASONS)
                    if failed
                    else None
                ),
                settlement_timestamp=settlement_time.isoformat(),
            )

            emit(
                "settlement_events",
                settlement.model_dump(mode="json"),
            )

            if failed:
                continue

            custody_time = settlement_time + timedelta(
                seconds=random.randint(1, 120)
            )

            blocked = random.random() < 0.08

            custody = CustodyEventCreated(
                custody_event_id=f"CUS-HIST-{i:09d}",
                settlement_id=settlement.settlement_id,
                trade_id=trade_id,
                status=(
                    CustodyStatus.BLOCKED
                    if blocked
                    else CustodyStatus.DELIVERED
                ),
                reason=(
                    random.choice(BLOCK_REASONS)
                    if blocked
                    else None
                ),
                custody_timestamp=custody_time.isoformat(),
            )

            emit(
                "custody_movements",
                custody.model_dump(mode="json"),
            )

    print(f"\nProcessed {num_trades:,}/{num_trades:,} trades (100%)")
    print("\nHistorical generation completed.\n")

    for dataset, count in counts.items():
        print(f"{dataset}: {count:,}")

    print(f"\nTotal events: {sum(counts.values()):,}")
    print(f"Output directory: {output_dir}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(
        description="FinMesh historical event generator"
    )

    parser.add_argument(
        "--trades",
        type=int,
        default=100_000,
    )

    parser.add_argument(
        "--output-dir",
        type=Path,
        default=OUTPUT_DIR,
        help="Directory for generated JSONL datasets",
    )

    parser.add_argument(
        "--overwrite",
        action="store_true",
        help="Explicitly allow replacing existing JSONL files",
    )

    args = parser.parse_args()

    if args.trades <= 0:
        parser.error("--trades must be positive")

    try:
        generate_events(
            num_trades=args.trades,
            output_dir=args.output_dir,
            overwrite=args.overwrite,
        )
    except FileExistsError as exc:
        parser.error(str(exc))