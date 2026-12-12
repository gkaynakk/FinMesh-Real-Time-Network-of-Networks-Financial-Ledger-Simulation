import json
import logging
from typing import Any

from shared.kafka import create_consumer, create_producer
from shared.logging_config import configure_logging
from shared.runtime import ProductionRuntime, Runtime
from shared.schemas.custody_event import (
    CustodyEventCreated,
    CustodyStatus,
)


logger = logging.getLogger(__name__)

BLOCK_REASONS = [
    "asset_freeze",
    "custody_account_mismatch",
    "manual_review_required",
]


def process_custody(
    settlement: dict[str, Any],
    runtime: Runtime | None = None,
) -> CustodyEventCreated | None:
    # Custody only processes successfully settled trades.
    if settlement["status"] != "SETTLED":
        return None

    if runtime is None:
        runtime = ProductionRuntime()

    rng = runtime.rng

    is_blocked = rng.random() < 0.08

    status = (
        CustodyStatus.BLOCKED
        if is_blocked
        else CustodyStatus.DELIVERED
    )

    reason = (
        rng.choice(BLOCK_REASONS)
        if is_blocked
        else None
    )

    return CustodyEventCreated(
        event_id=str(runtime.new_uuid()),
        custody_event_id=f"CUS-{rng.randint(10000, 99999)}",
        settlement_id=settlement["settlement_id"],
        trade_id=settlement["trade_id"],
        status=status,
        reason=reason,
        custody_timestamp=runtime.now().isoformat(),
    )


def main():
    configure_logging()

    consumer = create_consumer("custody-network")
    producer = create_producer()
    runtime = ProductionRuntime()

    consumer.subscribe(["settlement.events"])

    logger.info(
        "Custody Network started. Listening to settlement.events"
    )

    try:
        while True:
            msg = consumer.poll(1.0)

            if msg is None:
                continue

            if msg.error():
                logger.error("Consumer error: %s", msg.error())
                continue

            settlement = json.loads(msg.value().decode("utf-8"))

            custody_event = process_custody(settlement, runtime)

            if custody_event is None:
                logger.info(
                    "SKIPPED custody trade_id=%s settlement_status=%s",
                    settlement["trade_id"],
                    settlement["status"],
                )
                continue

            producer.produce(
                topic="custody.asset_movements",
                key=settlement["trade_id"],
                value=json.dumps(custody_event.model_dump()),
            )

            producer.flush()

            if custody_event.status == CustodyStatus.DELIVERED:
                logger.info(
                    "CUSTODY_DELIVERED trade_id=%s custody_event_id=%s",
                    settlement["trade_id"],
                    custody_event.custody_event_id,
                )
            else:
                logger.warning(
                    "CUSTODY_BLOCKED trade_id=%s reason=%s",
                    settlement["trade_id"],
                    custody_event.reason,
                )

    except KeyboardInterrupt:
        logger.info("Stopping Custody Network")

    finally:
        consumer.close()


if __name__ == "__main__":
    main()
