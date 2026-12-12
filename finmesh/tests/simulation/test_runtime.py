from datetime import datetime, timezone
from uuid import UUID

import pytest

from shared.runtime import ProductionRuntime
from simulation.runtime import SimulationRuntime


def test_same_seed_produces_same_random_sequence():
    first = SimulationRuntime(seed=42)
    second = SimulationRuntime(seed=42)

    assert [first.rng.random() for _ in range(100)] == [
        second.rng.random() for _ in range(100)
    ]


def test_different_seeds_produce_different_sequences():
    first = SimulationRuntime(seed=42)
    second = SimulationRuntime(seed=43)

    assert [first.rng.random() for _ in range(100)] != [
        second.rng.random() for _ in range(100)
    ]


def test_deterministic_uuid_generation():
    first = SimulationRuntime(seed=42)
    second = SimulationRuntime(seed=42)

    assert [first.new_uuid() for _ in range(100)] == [
        second.new_uuid() for _ in range(100)
    ]


def test_generated_uuids_are_unique():
    runtime = SimulationRuntime(seed=42)

    ids = {runtime.new_uuid() for _ in range(1000)}

    assert len(ids) == 1000


def test_uuid_generation_does_not_change_business_rng():
    first = SimulationRuntime(seed=42)
    second = SimulationRuntime(seed=42)

    for _ in range(100):
        first.new_uuid()

    assert first.rng.random() == second.rng.random()


def test_virtual_clock_initialization():
    runtime = SimulationRuntime(seed=42)

    assert runtime.now() == datetime(
        2025, 1, 1, tzinfo=timezone.utc
    )


def test_virtual_clock_advance():
    runtime = SimulationRuntime(seed=42)

    runtime.advance(30)

    assert runtime.now() == datetime(
        2025, 1, 1, 0, 0, 30,
        tzinfo=timezone.utc,
    )


def test_virtual_clock_cannot_move_backwards():
    runtime = SimulationRuntime(seed=42)

    with pytest.raises(ValueError):
        runtime.advance(-1)


def test_virtual_clock_does_not_advance_automatically():
    runtime = SimulationRuntime(seed=42)

    first = runtime.now()

    for _ in range(100):
        runtime.rng.random()
        runtime.new_uuid()

    assert runtime.now() == first


def test_naive_start_time_is_rejected():
    with pytest.raises(ValueError):
        SimulationRuntime(
            seed=42,
            start_time=datetime(2025, 1, 1),
        )


def test_production_runtime():
    runtime = ProductionRuntime()

    assert runtime.now().utcoffset().total_seconds() == 0
    assert isinstance(runtime.new_uuid(), UUID)
    assert runtime.new_uuid() != runtime.new_uuid()
