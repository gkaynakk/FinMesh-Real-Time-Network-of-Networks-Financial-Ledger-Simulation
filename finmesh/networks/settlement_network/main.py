import json
import logging
from typing import Any

from shared.kafka import create_consumer, create_producer
from shared.logging_config import configure_logging
from shared.runtime import ProductionRuntime, Runtime
from shared.schemas.settlement_event import (
    SettlementEventCreated,
    SettlementStatus,
)


logger = logging.getLogger(__name__)

FAILURE_REASONS = [
    "insufficient_liquidity",
    "counterparty_timeout",
    "custody_mismatch",
    "compliance_hold",
]


def settle_trade(
    execution: dict[str, Any],
    runtime: Runtime | None = None,
) -> SettlementEventCreated:
    if runtime is None:
        runtime = ProductionRuntime()

    rng = runtime.rng

    is_failed = rng.random() < 0.12

    status = (
        SettlementStatus.FAILED
        if is_failed
        else SettlementStatus.SETTLED
    )

    reason = (
        rng.choice(FAILURE_REASONS)
        if is_failed
        else None
    )

    return SettlementEventCreated(
        event_id=str(runtime.new_uuid()),
        settlement_id=f"SET-{rng.randint(10000, 99999)}",
        execution_id=execution["execution_id"],
        trade_id=execution["trade_id"],
        status=status,
        reason=reason,
        settlement_timestamp=runtime.now().isoformat(),
    )


def main():
    configure_logging()

    consumer = create_consumer("settlement-network")
    producer = create_producer()
    runtime = ProductionRuntime()

    consumer.subscribe(["exchange.trade_executions"])

    logger.info(
        "Settlement Network started. Listening to exchange.trade_executions"
    )

    try:
        while True:
            msg = consumer.poll(1.0)

            if msg is None:
                continue

            if msg.error():
                logger.error("Consumer error: %s", msg.error())
                continue

            execution = json.loads(msg.value().decode("utf-8"))

            settlement_event = settle_trade(execution, runtime)

            producer.produce(
                topic="settlement.events",
                key=execution["trade_id"],
                value=json.dumps(settlement_event.model_dump()),
            )

            producer.flush()

            if settlement_event.status == SettlementStatus.SETTLED:
                logger.info(
                    "SETTLED trade_id=%s settlement_id=%s",
                    execution["trade_id"],
                    settlement_event.settlement_id,
                )
            else:
                logger.warning(
                    "SETTLEMENT_FAILED trade_id=%s reason=%s",
                    execution["trade_id"],
                    settlement_event.reason,
                )

    except KeyboardInterrupt:
        logger.info("Stopping Settlement Network")

    finally:
        consumer.close()


if __name__ == "__main__":
    main()
