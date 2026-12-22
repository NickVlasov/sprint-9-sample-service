import os
import logging

from lib.kafka_connect.kafka_connectors import KafkaConsumer, KafkaProducer
from lib.pg import PgConnect


class AppConfig:
    DEFAULT_JOB_INTERVAL = 15  # интервал запуска джобы, сек (сверьте с stg)

    def __init__(self) -> None:
        # Flask
        self.app_host = str(os.getenv('FLASK_HOST') or '0.0.0.0')
        self.app_port = int(str(os.getenv('FLASK_PORT') or 5000))

        # Kafka
        self.kafka_host = str(os.getenv('KAFKA_HOST'))
        self.kafka_port = int(str(os.getenv('KAFKA_PORT') or 9092))
        self.kafka_consumer_username = str(os.getenv('KAFKA_CONSUMER_USERNAME'))
        self.kafka_consumer_password = str(os.getenv('KAFKA_CONSUMER_PASSWORD'))
        self.kafka_consumer_group = str(os.getenv('KAFKA_CONSUMER_GROUP') or 'default_group')
        self.kafka_consumer_name = str(os.getenv('KAFKA_CONSUMER_NAME') or self.kafka_consumer_group)
        self.kafka_source_topic = str(os.getenv('KAFKA_SOURCE_TOPIC'))
        self.kafka_producer_username = str(os.getenv('KAFKA_PRODUCER_USERNAME') or os.getenv('KAFKA_CONSUMER_USERNAME'))
        self.kafka_producer_password = str(os.getenv('KAFKA_PRODUCER_PASSWORD') or os.getenv('KAFKA_CONSUMER_PASSWORD'))
        self.kafka_producer_name = str(os.getenv('KAFKA_PRODUCER_NAME') or self.kafka_producer_username)
        self.kafka_destination_topic = str(os.getenv('KAFKA_DESTINATION_TOPIC'))

        # PostgreSQL
        self.pg_warehouse_host = str(os.getenv('PG_WAREHOUSE_HOST'))
        self.pg_warehouse_port = int(str(os.getenv('PG_WAREHOUSE_PORT') or 6432))
        self.pg_warehouse_dbname = str(os.getenv('PG_WAREHOUSE_DBNAME'))
        self.pg_warehouse_user = str(os.getenv('PG_WAREHOUSE_USER'))
        self.pg_warehouse_password = str(os.getenv('PG_WAREHOUSE_PASSWORD'))

    def kafka_consumer(self) -> KafkaConsumer:
        return KafkaConsumer(
            self.kafka_host,
            self.kafka_port,
            self.kafka_consumer_username,
            self.kafka_consumer_password,
            self.kafka_source_topic,
            self.kafka_consumer_group,
            '/crt/YandexInternalRootCA.crt'
        )

    def kafka_producer(self) -> KafkaProducer:
        return KafkaProducer(
            self.kafka_host,
            self.kafka_port,
            self.kafka_producer_username,
            self.kafka_producer_password,
            self.kafka_destination_topic,
            '/crt/YandexInternalRootCA.crt'
        )

    def pg_warehouse_db(self) -> PgConnect:
        return PgConnect(
            self.pg_warehouse_host,
            self.pg_warehouse_port,
            self.pg_warehouse_dbname,
            self.pg_warehouse_user,
            self.pg_warehouse_password
        )
