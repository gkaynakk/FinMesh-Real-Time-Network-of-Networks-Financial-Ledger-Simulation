from simulation.runtime import SimulationRuntime

from networks.bank_producer.main import create_trade_order
from core.validator_service.main import process_trade_order
from networks.exchange_network.main import execute_trade
from networks.settlement_network.main import settle_trade
from networks.custody_network.main import process_custody


def simulate_lifecycle(seed: int, count: int = 100):
    runtime = SimulationRuntime(seed=seed)
    trace = []

    def record(topic, event):
        trace.append({
            "topic": topic,
            "event": event,
        })

    for _ in range(count):
        order = create_trade_order(runtime).model_dump()

        record("raw.trade_orders", order)

        topic, validated = process_trade_order(order)

        record(topic, validated)

        if topic == "rejected.trade_orders":
            runtime.advance(2)
            continue

        runtime.advance(1)

        execution = execute_trade(
            validated, runtime
        ).model_dump()

        record("exchange.trade_executions", execution)

        runtime.advance(5)

        settlement = settle_trade(
            execution, runtime
        ).model_dump()

        record("settlement.events", settlement)

        runtime.advance(3)

        custody = process_custody(settlement, runtime)

        if custody is not None:
            record(
                "custody.asset_movements",
                custody.model_dump(),
            )

        runtime.advance(2)

    return trace
