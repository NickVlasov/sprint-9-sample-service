import logging
from datetime import datetime, timezone
from typing import Optional

from lib.kafka_connect.kafka_connectors import KafkaConsumer
from cdm_loader.repository.cdm_repository import CdmRepository


def utc_now() -> datetime:
    return datetime.now(timezone.utc)


class CdmMessageProcessor:
    def __init__(self,
                 consumer: KafkaConsumer,
                 cdm_repository: CdmRepository,
                 batch_size: int,
                 logger: Optional[logging.Logger]) -> None:
        self._consumer = consumer
        self._cdm_repository = cdm_repository
        self._batch_size = batch_size
        self._logger = logger

    def run(self) -> None:
        self._logger.info(f"{utc_now()}: START")

        for _ in range(self._batch_size):
            msg = self._consumer.consume()
            if msg is None:
                break

            self._logger.info(f"{utc_now()}: Message received: {msg}")

            if not isinstance(msg, dict) or "payload" not in msg:
                self._logger.warning(f"{utc_now()}: Skip non-order message: {msg}")
                continue

            payload = msg["payload"]
            self._logger.info(f"{utc_now()}: Processing order: {payload['id']}")

            self._cdm_repository.order_counters_update(payload)

        self._logger.info(f"{utc_now()}: FINISH")
