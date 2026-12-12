import json
import logging
import time

from shared.kafka import create_producer
from shared.logging_config import configure_logging
from shared.runtime import ProductionRuntime, Runtime
from shared.schemas.trade_order import TradeOrderCreated, TradeSide


logger = logging.getLogger(__name__)

ASSETS = ["AAPL", "MSFT", "TSLA", "NVDA", "BTC"]
CUSTOMERS = [f"CUST-{i:03d}" for i in range(1, 51)]


def create_trade_order(
    runtime: Runtime | None = None,
) -> TradeOrderCreated:
    if runtime is None:
        runtime = ProductionRuntime()

    rng = runtime.rng

    quantity = rng.randint(1, 100)
    price = round(rng.uniform(50, 500), 2)
    asset = rng.choice(ASSETS)

    # Intentionally create bad data sometimes
    if rng.random() < 0.10:
        quantity = rng.choice([0, -5])

    if rng.random() < 0.10:
        price = rng.choice([0, -100])

    if rng.random() < 0.10:
        asset = "UNKNOWN"

    return TradeOrderCreated(
        event_id=str(runtime.new_uuid()),
        trade_id=f"TRD-{runtime.new_uuid().hex[:8].upper()}",
        customer_id=rng.choice(CUSTOMERS),
        asset=asset,
        side=rng.choice([TradeSide.BUY, TradeSide.SELL]),
        quantity=quantity,
        price=price,
        event_timestamp=runtime.now().isoformat(),
    )


def delivery_report(err, msg):
    if err is not None:
        logger.error("Delivery failed: %s", err)
    else:
        logger.info(
            "Produced trade_id=%s topic=%s",
            msg.key().decode(),
            msg.topic(),
        )


def main():
    configure_logging()

    producer = create_producer()
    runtime = ProductionRuntime()

    logger.info("Bank Producer started")

    try:
        while True:
            event = create_trade_order(runtime)
            payload = event.model_dump()

            producer.produce(
                topic="raw.trade_orders",
                key=event.trade_id,
                value=json.dumps(payload),
                callback=delivery_report,
            )

            producer.poll(0)
            time.sleep(2)

    except KeyboardInterrupt:
        logger.info("Stopping Bank Producer")


if __name__ == "__main__":
    main()
