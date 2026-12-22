from uuid import UUID, NAMESPACE_URL, uuid5

from lib.pg import PgConnect


class CdmRepository:
    """Репозиторий витрин CDM.

    Идемпотентность: каждый заказ учитывается в счётчиках ровно один раз.
    Перед инкрементом заказ «занимается» вставкой в cdm.order_processed
    с RETURNING — если вставка не вернула строку, заказ уже был учтён
    (при повторной доставке сообщения из Kafka), и счётчики не трогаем.

    Единица счёта — заказ (согласно ТЗ): каждый уникальный продукт
    увеличивает счётчик блюд на 1, каждая уникальная категория,
    присутствующая в заказе, — счётчик категорий на 1 (независимо
    от числа блюд этой категории в заказе).
    """

    def __init__(self, db: PgConnect) -> None:
        self._db = db

    @staticmethod
    def _uuid(*args) -> UUID:
        return uuid5(NAMESPACE_URL, '_'.join(map(str, args)))

    def order_counters_update(self, payload: dict) -> None:
        """Учитывает один заказ в обеих витринах."""
        order_id = str(payload['id'])
        user_id = str(payload['user']['id'])

        # Уникальные продукты заказа (дедупликация по id)
        products = {
            (str(item['id']), str(item['name']), str(item['category']))
            for item in payload['products']
        }
        # Уникальные категории заказа — отдельно от продуктов!
        # Инкремент категорий выполняется один раз на заказ,
        # а не на каждый продукт этой категории.
        categories = {str(item['category']) for item in payload['products']}

        with self._db.connection() as conn:
            with conn.cursor() as cur:
                # 1. Атомарно занимаем заказ. RETURNING вернёт строку,
                #    только если это первая обработка заказа.
                cur.execute(
                    """
                        INSERT INTO cdm.order_processed(order_id)
                        VALUES (%(order_id)s)
                        ON CONFLICT (order_id) DO NOTHING
                        RETURNING order_id
                    """,
                    {'order_id': order_id}
                )
                if cur.fetchone() is None:
                    return  # заказ уже учтён — счётчики не инкрементируем

                # 2. Витрина: счётчик заказов по блюдам
                for product_id, product_name, _ in products:
                    cur.execute(
                        """
                            INSERT INTO cdm.user_product_counters
                                (user_id, product_id, product_name, order_cnt)
                            VALUES (%(user_id)s, %(product_id)s, %(product_name)s, 1)
                            ON CONFLICT (user_id, product_id)
                            DO UPDATE SET order_cnt = cdm.user_product_counters.order_cnt + 1
                        """,
                        {'user_id': user_id, 'product_id': product_id,
                         'product_name': product_name}
                    )

                # 3. Витрина: счётчик заказов по категориям
                for category_name in categories:
                    cur.execute(
                        """
                            INSERT INTO cdm.user_category_counters
                                (user_id, category_id, category_name, order_cnt)
                            VALUES (%(user_id)s, %(category_id)s, %(category_name)s, 1)
                            ON CONFLICT (user_id, category_id)
                            DO UPDATE SET order_cnt = cdm.user_category_counters.order_cnt + 1
                        """,
                        {'user_id': user_id,
                         'category_id': str(self._uuid(category_name)),
                         'category_name': category_name}
                    )
