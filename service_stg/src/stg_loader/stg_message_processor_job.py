import json
from datetime import datetime, timezone
from logging import Logger

from lib.kafka_connect import KafkaConsumer, KafkaProducer
from lib.redis import RedisClient
from stg_loader.repository.stg_repository import StgRepository


def utc_now() -> datetime:
    return datetime.now(timezone.utc)


class StgMessageProcessor:
    def __init__(self,
                 consumer: KafkaConsumer,
                 producer: KafkaProducer,
                 redis_client: RedisClient,
                 stg_repository: StgRepository,
                 batch_size: int,
                 logger: Logger) -> None:
        self._consumer = consumer
        self._producer = producer
        self._redis = redis_client
        self._stg_repository = stg_repository
        self._batch_size = batch_size
        self._logger = logger

    # функция, которая будет вызываться по расписанию.
    def run(self) -> None:
        # Пишем в лог, что джоб был запущен.
        self._logger.info(f"{utc_now()}: START")

        for _ in range(self._batch_size):
            # 1. Получаем сообщение из Kafka
            msg = self._consumer.consume()

            # Если сообщений больше нет — прекращаем обработку
            if msg is None:
                break

            # Пропускаем служебные сообщения (тестовые, без object_id)
            if not isinstance(msg, dict) or "object_id" not in msg:
                self._logger.info(f"{utc_now()}: Skip non-order message")
                continue

            # 2. Сохраняем сообщение в STG
            object_id = msg["object_id"]
            object_type = msg["object_type"]
            payload = msg["payload"]
            sent_dttm = utc_now()

            self._stg_repository.order_events_insert(
                object_id=object_id,
                object_type=object_type,
                sent_dttm=sent_dttm,
                payload=json.dumps(payload)
            )

            # 3. Обогащаем данными из Redis

            # 3.1 Получаем пользователя
            user_id = payload["user"]["id"]
            user_data = self._redis.get(user_id)

            # 3.2 Получаем ресторан
            restaurant_id = payload["restaurant"]["id"]
            restaurant_data = self._redis.get(restaurant_id)

            # 3.3 Обогащаем продукты
            enriched_products = []
            for order_item in payload["order_items"]:
                product_id = order_item["id"]

                # Ищем продукт в меню ресторана
                product_info = None
                for menu_item in restaurant_data["menu"]:
                    if menu_item["_id"] == product_id:
                        product_info = menu_item
                        break

                if product_info:
                    enriched_products.append({
                        "id": product_id,
                        "price": order_item["price"],
                        "quantity": order_item["quantity"],
                        "name": product_info["name"],
                        "category": product_info["category"]
                    })

            # 4. Формируем выходное сообщение (теперь с логином пользователя)
            enriched_message = {
                "object_id": object_id,
                "object_type": object_type,
                "payload": {
                    "id": object_id,
                    "date": payload["date"],
                    "cost": payload["cost"],
                    "payment": payload["payment"],
                    "status": payload["final_status"],
                    "restaurant": {
                        "id": restaurant_id,
                        "name": restaurant_data["name"]
                    },
                    "user": {
                        "id": user_id,
                        "name": user_data["name"],
                        "login": user_data.get("login", "")
                    },
                    "products": enriched_products
                }
            }

            # 5. Отправляем в Kafka
            self._producer.produce(enriched_message)

        # Пишем в лог, что джоб успешно завершен.
        self._logger.info(f"{utc_now()}: FINISH")
