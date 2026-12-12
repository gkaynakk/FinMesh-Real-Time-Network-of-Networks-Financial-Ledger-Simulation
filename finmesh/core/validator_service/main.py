import json
import logging
from typing import Any

from shared.logging_config import configure_logging
from shared.kafka import create_consumer, create_producer
from shared.schemas.trade_order import TradeOrderCreated


logger = logging.getLogger(__name__)

ALLOWED_ASSETS = {"AAPL", "MSFT", "TSLA", "NVDA", "BTC"}


def validate_trade_order(
    event: dict[str, Any],
) -> tuple[bool, str | None]:
    try:
        trade = TradeOrderCreated(**event)
    except Exception as e:
        return False, f"schema_validation_failed: {str(e)}"

    if not trade.trade_id:
        return False, "missing_trade_id"

    if trade.quantity <= 0:
        return False, "quantity_must_be_positive"

    if trade.price <= 0:
        return False, "price_must_be_positive"

    if trade.asset not in ALLOWED_ASSETS:
        return False, "asset_not_allowed"

    return True, None


def process_trade_order(
    event: dict[str, Any],
) -> tuple[str, dict[str, Any]]:
    result = event.copy()

    is_valid, rejection_reason = validate_trade_order(result)

    if is_valid:
        result["validation_status"] = "APPROVED"
        return "approved.trade_orders", result

    result["validation_status"] = "REJECTED"
    result["rejection_reason"] = rejection_reason

    return "rejected.trade_orders", result


def publish(
    producer,
    topic: str,
    key: str,
    value: dict[str, Any],
) -> None:
    producer.produce(
        topic=topic,
        key=key,
        value=json.dumps(value),
    )
    producer.flush()


def main() -> None:
    configure_logging()

    consumer = create_consumer("validator-service")
    producer = create_producer()

    consumer.subscribe(["raw.trade_orders"])

    logger.info(
        "Validator service started. Listening to raw.trade_orders"
    )

    try:
        while True:
            msg = consumer.poll(1.0)

            if msg is None:
                continue

            if msg.error():
                logger.error("Consumer error: %s", msg.error())
                continue

            event = json.loads(msg.value().decode("utf-8"))

            topic, result = process_trade_order(event)

            publish(
                producer,
                topic,
                result.get("trade_id", "unknown"),
                result,
            )

            if result["validation_status"] == "APPROVED":
                logger.info(
                    "APPROVED trade_id=%s",
                    result["trade_id"],
                )
            else:
                logger.warning(
                    "REJECTED trade_id=%s reason=%s",
                    result.get("trade_id"),
                    result.get("rejection_reason"),
                )

    except KeyboardInterrupt:
        logger.info("Stopping validator service...")

    finally:
        consumer.close()


if __name__ == "__main__":
    main()
