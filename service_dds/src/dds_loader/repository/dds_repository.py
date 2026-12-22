from uuid import UUID, NAMESPACE_URL, uuid5
from datetime import datetime

from lib.pg import PgConnect


def utc_now() -> datetime:
    return datetime.utcnow()


class DdsRepository:
    LOAD_SRC = 'kafka'

    def __init__(self, db: PgConnect) -> None:
        self._db = db

    @staticmethod
    def _uuid(*args) -> UUID:
        return uuid5(NAMESPACE_URL, '_'.join(map(str, args)))

    def user_insert(self, user_id: str, username: str, userlogin: str) -> UUID:
        h_user_pk = self._uuid(user_id)
        hk = self._uuid(h_user_pk, username, userlogin)
        load_dt = utc_now()

        with self._db.connection() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                        INSERT INTO dds.h_user(h_user_pk, user_id, load_dt, load_src)
                        VALUES (%(h_user_pk)s, %(user_id)s, %(load_dt)s, %(load_src)s)
                        ON CONFLICT DO NOTHING
                    """,
                    {'h_user_pk': h_user_pk, 'user_id': user_id,
                     'load_dt': load_dt, 'load_src': self.LOAD_SRC}
                )
                cur.execute(
                    """
                        INSERT INTO dds.s_user_names(h_user_pk, hk_user_names_hashdiff, load_dt, load_src, username, userlogin)
                        VALUES (%(h_user_pk)s, %(hk)s, %(load_dt)s, %(load_src)s, %(username)s, %(userlogin)s)
                        ON CONFLICT DO NOTHING
                    """,
                    {'h_user_pk': h_user_pk, 'hk': hk,
                     'load_dt': load_dt, 'load_src': self.LOAD_SRC,
                     'username': username, 'userlogin': userlogin}
                )
        return h_user_pk

    def restaurant_insert(self, restaurant_id: str, restaurant_name: str) -> UUID:
        h_restaurant_pk = self._uuid(restaurant_id)
        hk = self._uuid(h_restaurant_pk, restaurant_name)
        load_dt = utc_now()

        with self._db.connection() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                        INSERT INTO dds.h_restaurant(h_restaurant_pk, restaurant_id, load_dt, load_src)
                        VALUES (%(h_restaurant_pk)s, %(restaurant_id)s, %(load_dt)s, %(load_src)s)
                        ON CONFLICT DO NOTHING
                    """,
                    {'h_restaurant_pk': h_restaurant_pk, 'restaurant_id': restaurant_id,
                     'load_dt': load_dt, 'load_src': self.LOAD_SRC}
                )
                cur.execute(
                    """
                        INSERT INTO dds.s_restaurant_names(h_restaurant_pk, hk_restaurant_names_hashdiff, load_dt, load_src, name)
                        VALUES (%(h_restaurant_pk)s, %(hk)s, %(load_dt)s, %(load_src)s, %(name)s)
                        ON CONFLICT DO NOTHING
                    """,
                    {'h_restaurant_pk': h_restaurant_pk, 'hk': hk,
                     'load_dt': load_dt, 'load_src': self.LOAD_SRC,
                     'name': restaurant_name}
                )
        return h_restaurant_pk

    def category_insert(self, category_name: str) -> UUID:
        h_category_pk = self._uuid(category_name)
        load_dt = utc_now()

        with self._db.connection() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                        INSERT INTO dds.h_category(h_category_pk, category_name, load_dt, load_src)
                        VALUES (%(h_category_pk)s, %(category_name)s, %(load_dt)s, %(load_src)s)
                        ON CONFLICT DO NOTHING
                    """,
                    {'h_category_pk': h_category_pk, 'category_name': category_name,
                     'load_dt': load_dt, 'load_src': self.LOAD_SRC}
                )
        return h_category_pk

    def product_insert(self, product_id: str, product_name: str,
                       category_name: str, restaurant_id: str) -> UUID:
        h_product_pk = self._uuid(product_id)
        h_restaurant_pk = self._uuid(restaurant_id)
        load_dt = utc_now()

        with self._db.connection() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                        INSERT INTO dds.h_product(h_product_pk, product_id, load_dt, load_src)
                        VALUES (%(h_product_pk)s, %(product_id)s, %(load_dt)s, %(load_src)s)
                        ON CONFLICT DO NOTHING
                    """,
                    {'h_product_pk': h_product_pk, 'product_id': product_id,
                     'load_dt': load_dt, 'load_src': self.LOAD_SRC}
                )
                cur.execute(
                    """
                        INSERT INTO dds.s_product_names(h_product_pk, hk_product_names_hashdiff, load_dt, load_src, name)
                        VALUES (%(h_product_pk)s, %(hk)s, %(load_dt)s, %(load_src)s, %(name)s)
                        ON CONFLICT DO NOTHING
                    """,
                    {'h_product_pk': h_product_pk, 'hk': self._uuid(h_product_pk, product_name),
                     'load_dt': load_dt, 'load_src': self.LOAD_SRC,
                     'name': product_name}
                )

                # Категория + линк продукт—категория
                h_category_pk = self.category_insert(category_name)
                cur.execute(
                    """
                        INSERT INTO dds.l_product_category(hk_product_category_pk, h_product_pk, h_category_pk, load_dt, load_src)
                        VALUES (%(hk)s, %(h_product_pk)s, %(h_category_pk)s, %(load_dt)s, %(load_src)s)
                        ON CONFLICT DO NOTHING
                    """,
                    {'hk': self._uuid(h_product_pk, h_category_pk),
                     'h_product_pk': h_product_pk, 'h_category_pk': h_category_pk,
                     'load_dt': load_dt, 'load_src': self.LOAD_SRC}
                )

                # Линк продукт—ресторан
                cur.execute(
                    """
                        INSERT INTO dds.l_product_restaurant(hk_product_restaurant_pk, h_product_pk, h_restaurant_pk, load_dt, load_src)
                        VALUES (%(hk)s, %(h_product_pk)s, %(h_restaurant_pk)s, %(load_dt)s, %(load_src)s)
                        ON CONFLICT DO NOTHING
                    """,
                    {'hk': self._uuid(h_product_pk, h_restaurant_pk),
                     'h_product_pk': h_product_pk, 'h_restaurant_pk': h_restaurant_pk,
                     'load_dt': load_dt, 'load_src': self.LOAD_SRC}
                )
        return h_product_pk

    def order_insert(self, order_id: str, order_dt: datetime,
                     status: str, cost, payment,
                     user_pk: UUID, restaurant_pk: UUID,
                     product_pks: list) -> UUID:
        h_order_pk = self._uuid(order_id)
        load_dt = utc_now()

        with self._db.connection() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                        INSERT INTO dds.h_order(h_order_pk, order_id, order_dt, load_dt, load_src)
                        VALUES (%(h_order_pk)s, %(order_id)s, %(order_dt)s, %(load_dt)s, %(load_src)s)
                        ON CONFLICT DO NOTHING
                    """,
                    {'h_order_pk': h_order_pk, 'order_id': order_id,
                     'order_dt': order_dt, 'load_dt': load_dt, 'load_src': self.LOAD_SRC}
                )
                cur.execute(
                    """
                        INSERT INTO dds.s_order_status(h_order_pk, hk_order_status_hashdiff, load_dt, load_src, status)
                        VALUES (%(h_order_pk)s, %(hk)s, %(load_dt)s, %(load_src)s, %(status)s)
                        ON CONFLICT DO NOTHING
                    """,
                    {'h_order_pk': h_order_pk, 'hk': self._uuid(h_order_pk, status),
                     'load_dt': load_dt, 'load_src': self.LOAD_SRC,
                     'status': status}
                )
                cur.execute(
                    """
                        INSERT INTO dds.s_order_cost(h_order_pk, hk_order_cost_hashdiff, load_dt, load_src, cost, payment)
                        VALUES (%(h_order_pk)s, %(hk)s, %(load_dt)s, %(load_src)s, %(cost)s, %(payment)s)
                        ON CONFLICT DO NOTHING
                    """,
                    {'h_order_pk': h_order_pk, 'hk': self._uuid(h_order_pk, cost, payment),
                     'load_dt': load_dt, 'load_src': self.LOAD_SRC,
                     'cost': cost, 'payment': payment}
                )

                # Линк заказ—пользователь
                cur.execute(
                    """
                        INSERT INTO dds.l_order_user(hk_order_user_pk, h_order_pk, h_user_pk, load_dt, load_src)
                        VALUES (%(hk)s, %(h_order_pk)s, %(h_user_pk)s, %(load_dt)s, %(load_src)s)
                        ON CONFLICT DO NOTHING
                    """,
                    {'hk': self._uuid(h_order_pk, user_pk),
                     'h_order_pk': h_order_pk, 'h_user_pk': user_pk,
                     'load_dt': load_dt, 'load_src': self.LOAD_SRC}
                )

                # Линки заказ—продукт
                for product_pk in product_pks:
                    cur.execute(
                        """
                            INSERT INTO dds.l_order_product(hk_order_product_pk, h_order_pk, h_product_pk, load_dt, load_src)
                            VALUES (%(hk)s, %(h_order_pk)s, %(h_product_pk)s, %(load_dt)s, %(load_src)s)
                            ON CONFLICT DO NOTHING
                        """,
                        {'hk': self._uuid(h_order_pk, product_pk),
                         'h_order_pk': h_order_pk, 'h_product_pk': product_pk,
                         'load_dt': load_dt, 'load_src': self.LOAD_SRC}
                    )
        return h_order_pk
