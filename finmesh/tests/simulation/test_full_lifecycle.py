from collections import Counter
from datetime import datetime

import pytest

from simulation.lifecycle import simulate_lifecycle
from simulation.runtime import SimulationRuntime
from networks.settlement_network.main import FAILURE_REASONS
from networks.custody_network.main import (
    BLOCK_REASONS,
    process_custody,
)


@pytest.fixture(scope="module")
def trace():
    return simulate_lifecycle(seed=42, count=1000)


def events_for(trace, topic):
    return [
        entry["event"]
        for entry in trace
        if entry["topic"] == topic
    ]


def test_full_lifecycle_reproducibility():
    assert simulate_lifecycle(42) == simulate_lifecycle(42)


def test_different_seeds_change_full_lifecycle():
    assert simulate_lifecycle(42) != simulate_lifecycle(43)


def test_every_execution_has_one_settlement(trace):
    executions = events_for(
        trace, "exchange.trade_executions"
    )
    settlements = events_for(trace, "settlement.events")

    assert Counter(
        e["trade_id"] for e in executions
    ) == Counter(
        e["trade_id"] for e in settlements
    )


def test_failed_settlements_never_reach_custody(trace):
    failed = {
        e["trade_id"]
        for e in events_for(trace, "settlement.events")
        if e["status"] == "FAILED"
    }

    custody = {
        e["trade_id"]
        for e in events_for(trace, "custody.asset_movements")
    }

    assert failed
    assert failed.isdisjoint(custody)


def test_settled_trades_receive_one_custody_event(trace):
    settled = [
        e["trade_id"]
        for e in events_for(trace, "settlement.events")
        if e["status"] == "SETTLED"
    ]

    custody = [
        e["trade_id"]
        for e in events_for(trace, "custody.asset_movements")
    ]

    assert Counter(settled) == Counter(custody)


def test_custody_directly_rejects_failed_settlement():
    runtime = SimulationRuntime(seed=42)

    settlement = {
        "trade_id": "TRD-TEST",
        "settlement_id": "SET-TEST",
        "status": "FAILED",
    }

    rng_state = runtime.rng.getstate()

    assert process_custody(settlement, runtime) is None
    assert runtime.rng.getstate() == rng_state


def test_settlement_failure_reasons(trace):
    for event in events_for(trace, "settlement.events"):
        if event["status"] == "FAILED":
            assert event["reason"] in FAILURE_REASONS
        else:
            assert event["status"] == "SETTLED"
            assert event["reason"] is None


def test_custody_block_reasons(trace):
    for event in events_for(trace, "custody.asset_movements"):
        if event["status"] == "BLOCKED":
            assert event["reason"] in BLOCK_REASONS
        else:
            assert event["status"] == "DELIVERED"
            assert event["reason"] is None


def test_all_financial_outcomes_are_represented(trace):
    settlement_statuses = {
        e["status"]
        for e in events_for(trace, "settlement.events")
    }

    custody_statuses = {
        e["status"]
        for e in events_for(trace, "custody.asset_movements")
    }

    assert settlement_statuses == {"SETTLED", "FAILED"}
    assert custody_statuses == {"DELIVERED", "BLOCKED"}


def test_settlement_preserves_execution_link(trace):
    executions = {
        e["trade_id"]: e
        for e in events_for(trace, "exchange.trade_executions")
    }

    for event in events_for(trace, "settlement.events"):
        execution = executions[event["trade_id"]]

        assert event["execution_id"] == execution["execution_id"]


def test_custody_preserves_settlement_link(trace):
    settlements = {
        e["trade_id"]: e
        for e in events_for(trace, "settlement.events")
    }

    for event in events_for(trace, "custody.asset_movements"):
        settlement = settlements[event["trade_id"]]

        assert event["settlement_id"] == settlement["settlement_id"]


def test_lifecycle_timestamp_ordering(trace):
    executions = {
        e["trade_id"]: e
        for e in events_for(trace, "exchange.trade_executions")
    }

    settlements = {
        e["trade_id"]: e
        for e in events_for(trace, "settlement.events")
    }

    for trade_id, settlement in settlements.items():
        execution = executions[trade_id]

        execution_time = datetime.fromisoformat(
            execution["execution_timestamp"]
        )

        settlement_time = datetime.fromisoformat(
            settlement["settlement_timestamp"]
        )

        assert (settlement_time - execution_time).total_seconds() == 5

    for custody in events_for(trace, "custody.asset_movements"):
        settlement = settlements[custody["trade_id"]]

        settlement_time = datetime.fromisoformat(
            settlement["settlement_timestamp"]
        )

        custody_time = datetime.fromisoformat(
            custody["custody_timestamp"]
        )

        assert (custody_time - settlement_time).total_seconds() == 3


@pytest.mark.parametrize("seed", range(10))
def test_full_lifecycle_across_seeds(seed):
    assert simulate_lifecycle(seed) == simulate_lifecycle(seed)
