import json
from datetime import datetime, timezone
from logging import Logger

from lib.kafka_connect import KafkaConsumer, KafkaProducer
from dds_loader.repository.dds_repository import DdsRepository


def utc_now() -> datetime:
    return datetime.now(timezone.utc)


class DdsMessageProcessor:
    def __init__(self,
                 consumer: KafkaConsumer,
                 producer: KafkaProducer,
                 dds_repository: DdsRepository,
                 batch_size: int,
                 logger: Logger) -> None:
        self._consumer = consumer
        self._producer = producer
        self._dds_repository = dds_repository
        self._batch_size = batch_size
        self._logger = logger

    def run(self) -> None:
        self._logger.info(f"{utc_now()}: START")

        for _ in range(self._batch_size):
            msg = self._consumer.consume()

            if msg is None:
                break

            if not isinstance(msg, dict) or "object_id" not in msg:
                self._logger.info(f"{utc_now()}: Skip non-order message")
                continue

            payload = msg["payload"]
            order_id = str(payload["id"])
            order_dt = datetime.strptime(payload["date"], "%Y-%m-%d %H:%M:%S")

            # 1. Хаб пользователя
            user_pk = self._dds_repository.user_insert(
                user_id=str(payload["user"]["id"]),
                username=payload["user"]["name"],
                userlogin=payload["user"].get("login", "")
            )

            # 2. Хаб ресторана
            restaurant_pk = self._dds_repository.restaurant_insert(
                restaurant_id=str(payload["restaurant"]["id"]),
                restaurant_name=payload["restaurant"]["name"]
            )

            # 3. Хабы продуктов + категории + линки
            product_pks = [
                self._dds_repository.product_insert(
                    product_id=str(item["id"]),
                    product_name=item["name"],
                    category_name=item["category"],
                    restaurant_id=str(payload["restaurant"]["id"])
                )
                for item in payload["products"]
            ]

            # 4. Заказ: хаб + сателлиты + линки
            self._dds_repository.order_insert(
                order_id=order_id,
                order_dt=order_dt,
                status=payload["status"],
                cost=payload["cost"],
                payment=payload["payment"],
                user_pk=user_pk,
                restaurant_pk=restaurant_pk,
                product_pks=product_pks
            )

            # 5. Пересылаем сообщение дальше — для CDM
            self._producer.produce(msg)

        self._logger.info(f"{utc_now()}: FINISH")
