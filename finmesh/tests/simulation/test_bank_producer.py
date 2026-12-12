from datetime import datetime, timezone

from networks.bank_producer.main import create_trade_order
from simulation.runtime import SimulationRuntime


def generate_orders(seed: int, count: int = 100):
    runtime = SimulationRuntime(seed=seed)
    events = []

    for _ in range(count):
        events.append(
            create_trade_order(runtime).model_dump()
        )
        runtime.advance(2)

    return events


def test_same_seed_produces_identical_orders():
    assert generate_orders(42) == generate_orders(42)


def test_different_seeds_produce_different_orders():
    assert generate_orders(42) != generate_orders(43)


def test_event_ids_are_reproducible():
    first = generate_orders(42)
    second = generate_orders(42)

    assert [e["event_id"] for e in first] == [
        e["event_id"] for e in second
    ]


def test_trade_ids_are_reproducible():
    first = generate_orders(42)
    second = generate_orders(42)

    assert [e["trade_id"] for e in first] == [
        e["trade_id"] for e in second
    ]


def test_event_ids_are_unique():
    events = generate_orders(42, 1000)

    assert len({e["event_id"] for e in events}) == 1000


def test_trade_ids_are_unique_in_sample():
    events = generate_orders(42, 1000)

    assert len({e["trade_id"] for e in events}) == 1000


def test_event_timestamp_uses_virtual_clock():
    runtime = SimulationRuntime(seed=42)

    event = create_trade_order(runtime)

    assert event.event_timestamp == (
        "2025-01-01T00:00:00+00:00"
    )


def test_event_timestamp_advances_with_virtual_clock():
    runtime = SimulationRuntime(seed=42)

    first = create_trade_order(runtime)

    runtime.advance(2)

    second = create_trade_order(runtime)

    first_time = datetime.fromisoformat(
        first.event_timestamp
    )
    second_time = datetime.fromisoformat(
        second.event_timestamp
    )

    assert (second_time - first_time).total_seconds() == 2


def test_intentional_invalid_data_is_preserved():
    events = generate_orders(42, 1000)

    assert any(e["quantity"] <= 0 for e in events)
    assert any(e["price"] <= 0 for e in events)
    assert any(e["asset"] == "UNKNOWN" for e in events)


def test_production_runtime_remains_supported():
    event = create_trade_order()

    timestamp = datetime.fromisoformat(
        event.event_timestamp
    )

    assert timestamp.tzinfo is not None
    assert timestamp <= datetime.now(timezone.utc)
    assert event.trade_id.startswith("TRD-")
