from datetime import datetime

import pytest

from simulation.runtime import SimulationRuntime
from networks.bank_producer.main import create_trade_order
from core.validator_service.main import process_trade_order
from networks.exchange_network.main import execute_trade


def simulate_trades(seed: int, count: int = 100):
    runtime = SimulationRuntime(seed=seed)
    trace = []

    for _ in range(count):
        order = create_trade_order(runtime).model_dump()

        topic, validated = process_trade_order(order)

        trace.append({
            "topic": "raw.trade_orders",
            "event": order,
        })

        trace.append({
            "topic": topic,
            "event": validated,
        })

        if topic == "approved.trade_orders":
            runtime.advance(1)

            execution = execute_trade(
                validated, runtime
            ).model_dump()

            trace.append({
                "topic": "exchange.trade_executions",
                "event": execution,
            })

        runtime.advance(2)

    return trace


def test_same_seed_reproduces_entire_trace():
    assert simulate_trades(42) == simulate_trades(42)


def test_different_seeds_change_trace():
    assert simulate_trades(42) != simulate_trades(43)


def test_validator_does_not_mutate_original_event():
    runtime = SimulationRuntime(seed=42)
    order = create_trade_order(runtime).model_dump()
    original = order.copy()

    process_trade_order(order)

    assert order == original


def test_approved_and_rejected_orders_are_generated():
    trace = simulate_trades(42, 1000)

    topics = {entry["topic"] for entry in trace}

    assert "approved.trade_orders" in topics
    assert "rejected.trade_orders" in topics


def test_every_order_receives_one_validation_result():
    trace = simulate_trades(42, 1000)

    raw = [
        e for e in trace
        if e["topic"] == "raw.trade_orders"
    ]

    validated = [
        e for e in trace
        if e["topic"] in {
            "approved.trade_orders",
            "rejected.trade_orders",
        }
    ]

    assert len(raw) == len(validated) == 1000

    assert sorted(
        e["event"]["trade_id"] for e in raw
    ) == sorted(
        e["event"]["trade_id"] for e in validated
    )


def test_rejected_orders_are_never_executed():
    trace = simulate_trades(42, 1000)

    rejected = {
        e["event"]["trade_id"]
        for e in trace
        if e["topic"] == "rejected.trade_orders"
    }

    executed = {
        e["event"]["trade_id"]
        for e in trace
        if e["topic"] == "exchange.trade_executions"
    }

    assert rejected.isdisjoint(executed)


def test_every_approved_order_is_executed_once():
    trace = simulate_trades(42, 1000)

    approved = [
        e["event"]["trade_id"]
        for e in trace
        if e["topic"] == "approved.trade_orders"
    ]

    executed = [
        e["event"]["trade_id"]
        for e in trace
        if e["topic"] == "exchange.trade_executions"
    ]

    assert sorted(approved) == sorted(executed)


def test_execution_preserves_trade_attributes():
    trace = simulate_trades(42)

    approved = {
        e["event"]["trade_id"]: e["event"]
        for e in trace
        if e["topic"] == "approved.trade_orders"
    }

    for entry in trace:
        if entry["topic"] != "exchange.trade_executions":
            continue

        execution = entry["event"]
        order = approved[execution["trade_id"]]

        assert execution["asset"] == order["asset"]
        assert execution["quantity"] == order["quantity"]

        assert abs(
            execution["execution_price"] - order["price"]
        ) <= 1.500001


def test_execution_occurs_after_order_creation():
    trace = simulate_trades(42)

    approved = {
        e["event"]["trade_id"]: e["event"]
        for e in trace
        if e["topic"] == "approved.trade_orders"
    }

    for entry in trace:
        if entry["topic"] != "exchange.trade_executions":
            continue

        execution = entry["event"]
        order = approved[execution["trade_id"]]

        order_time = datetime.fromisoformat(
            order["event_timestamp"]
        )

        execution_time = datetime.fromisoformat(
            execution["execution_timestamp"]
        )

        assert execution_time > order_time


@pytest.mark.parametrize("seed", range(10))
def test_lifecycle_is_reproducible_across_seeds(seed):
    assert simulate_trades(seed) == simulate_trades(seed)
