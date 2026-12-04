import json
from datetime import datetime

import pytest

from spark.generate_historical_events import (
    generate_events,
    ASSETS,
    FAILURE_REASONS,
    BLOCK_REASONS,
)

from shared.schemas.trade_order import TradeOrderCreated
from shared.schemas.trade_execution import TradeExecutionCreated
from shared.schemas.settlement_event import SettlementEventCreated
from shared.schemas.custody_event import CustodyEventCreated


DATASETS = [
    "trade_orders",
    "approved_trade_orders",
    "rejected_trade_orders",
    "trade_executions",
    "settlement_events",
    "custody_movements",
]


def read_jsonl(path):
    with path.open(encoding="utf-8") as file:
        return [json.loads(line) for line in file]


@pytest.fixture(scope="module")
def historical_data(tmp_path_factory):
    output_dir = tmp_path_factory.mktemp("historical")

    generate_events(
        num_trades=1000,
        output_dir=output_dir,
    )

    return {
        name: read_jsonl(output_dir / f"{name}.jsonl")
        for name in DATASETS
    }


def test_dataset_creation(historical_data):
    assert set(historical_data) == set(DATASETS)
    assert len(historical_data["trade_orders"]) == 1000

    for dataset in DATASETS:
        assert len(historical_data[dataset]) > 0


def test_unique_identifiers(historical_data):
    for dataset, records in historical_data.items():
        trade_ids = [record["trade_id"] for record in records]
        event_ids = [record["event_id"] for record in records]

        assert len(trade_ids) == len(set(trade_ids))
        assert len(event_ids) == len(set(event_ids))

        assert all(
            trade_id.startswith("TRD-HIST-")
            for trade_id in trade_ids
        )


def test_event_schemas(historical_data):
    schemas = {
        "trade_orders": TradeOrderCreated,
        "approved_trade_orders": TradeOrderCreated,
        "rejected_trade_orders": TradeOrderCreated,
        "trade_executions": TradeExecutionCreated,
        "settlement_events": SettlementEventCreated,
        "custody_movements": CustodyEventCreated,
    }

    for dataset, schema in schemas.items():
        for record in historical_data[dataset]:
            payload = {
                key: value
                for key, value in record.items()
                if key not in {
                    "validation_status",
                    "rejection_reason",
                }
            }

            schema.model_validate(payload)


def test_approval_and_rejection(historical_data):
    orders = {
        row["trade_id"]: row
        for row in historical_data["trade_orders"]
    }

    approved = {
        row["trade_id"]: row
        for row in historical_data["approved_trade_orders"]
    }

    rejected = {
        row["trade_id"]: row
        for row in historical_data["rejected_trade_orders"]
    }

    assert set(approved).isdisjoint(rejected)
    assert set(approved) | set(rejected) == set(orders)

    for trade_id, row in approved.items():
        assert row["validation_status"] == "APPROVED"
        assert row["quantity"] > 0
        assert row["price"] > 0
        assert row["asset"] in ASSETS

        assert all(
            row[key] == value
            for key, value in orders[trade_id].items()
        )

    for trade_id, row in rejected.items():
        assert row["validation_status"] == "REJECTED"

        if row["quantity"] <= 0:
            expected = "quantity_must_be_positive"
        elif row["price"] <= 0:
            expected = "price_must_be_positive"
        elif row["asset"] not in ASSETS:
            expected = "asset_not_allowed"
        else:
            pytest.fail("Valid order was rejected")

        assert row["rejection_reason"] == expected

        assert all(
            row[key] == value
            for key, value in orders[trade_id].items()
        )


def test_lifecycle_consistency(historical_data):
    approved = {
        row["trade_id"]: row
        for row in historical_data["approved_trade_orders"]
    }

    executions = {
        row["trade_id"]: row
        for row in historical_data["trade_executions"]
    }

    settlements = {
        row["trade_id"]: row
        for row in historical_data["settlement_events"]
    }

    custody = {
        row["trade_id"]: row
        for row in historical_data["custody_movements"]
    }

    assert set(executions) <= set(approved)
    assert set(executions) == set(settlements)

    settled_ids = {
        trade_id
        for trade_id, row in settlements.items()
        if row["status"] == "SETTLED"
    }

    assert set(custody) == settled_ids

    for trade_id, execution in executions.items():
        order = approved[trade_id]

        assert execution["asset"] == order["asset"]
        assert execution["quantity"] == order["quantity"]
        assert execution["execution_price"] > 0

        assert abs(
            execution["execution_price"] - order["price"]
        ) <= 1.500001

    for trade_id, settlement in settlements.items():
        assert (
            settlement["execution_id"]
            == executions[trade_id]["execution_id"]
        )

        assert settlement["status"] in {"SETTLED", "FAILED"}

        if settlement["status"] == "FAILED":
            assert settlement["reason"] in FAILURE_REASONS
            assert trade_id not in custody
        else:
            assert settlement["reason"] is None

    for trade_id, movement in custody.items():
        assert (
            movement["settlement_id"]
            == settlements[trade_id]["settlement_id"]
        )

        assert movement["status"] in {"DELIVERED", "BLOCKED"}

        if movement["status"] == "BLOCKED":
            assert movement["reason"] in BLOCK_REASONS
        else:
            assert movement["reason"] is None


def test_timestamp_consistency(historical_data):
    orders = {
        row["trade_id"]: datetime.fromisoformat(
            row["event_timestamp"]
        )
        for row in historical_data["trade_orders"]
    }

    executions = {
        row["trade_id"]: datetime.fromisoformat(
            row["execution_timestamp"]
        )
        for row in historical_data["trade_executions"]
    }

    settlements = {
        row["trade_id"]: datetime.fromisoformat(
            row["settlement_timestamp"]
        )
        for row in historical_data["settlement_events"]
    }

    for timestamp in orders.values():
        assert timestamp.year == 2025
        assert timestamp.tzinfo is not None

    for trade_id, timestamp in executions.items():
        delay = (
            timestamp - orders[trade_id]
        ).total_seconds()

        assert 1 <= delay <= 30

    for trade_id, timestamp in settlements.items():
        delay = (
            timestamp - executions[trade_id]
        ).total_seconds()

        assert 30 <= delay <= 300

    for movement in historical_data["custody_movements"]:
        timestamp = datetime.fromisoformat(
            movement["custody_timestamp"]
        )

        delay = (
            timestamp - settlements[movement["trade_id"]]
        ).total_seconds()

        assert 1 <= delay <= 120


def test_overwrite_protection(tmp_path):
    generate_events(10, output_dir=tmp_path)

    original = {
        path.name: path.read_bytes()
        for path in tmp_path.glob("*.jsonl")
    }

    with pytest.raises(FileExistsError):
        generate_events(20, output_dir=tmp_path)

    current = {
        path.name: path.read_bytes()
        for path in tmp_path.glob("*.jsonl")
    }

    assert original == current


def test_explicit_overwrite(tmp_path):
    generate_events(10, output_dir=tmp_path)

    generate_events(
        20,
        output_dir=tmp_path,
        overwrite=True,
    )

    orders = read_jsonl(
        tmp_path / "trade_orders.jsonl"
    )

    assert len(orders) == 20

    assert len(list(tmp_path.glob("*.jsonl"))) == 6
