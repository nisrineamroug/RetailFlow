import logging
import os
import time

import psycopg2


def connect():
    return psycopg2.connect(
        host=os.environ.get("POSTGRES_HOST", "postgres"),
        port=int(os.environ.get("POSTGRES_PORT", "5432")),
        dbname=os.environ["POSTGRES_DB"],
        user=os.environ["POSTGRES_USER"],
        password=os.environ["POSTGRES_PASSWORD"],
        connect_timeout=10,
    )


def wait_for_demo_inventory(connection) -> None:
    while True:
        with connection.cursor() as cursor:
            cursor.execute(
                "SELECT EXISTS (SELECT 1 FROM inventory WHERE store_id = 'STORE_03')"
            )
            if cursor.fetchone()[0]:
                return
        logging.info("Waiting for synthetic matching product/store inventory.")
        time.sleep(10)


def main() -> int:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(message)s",
    )
    events_per_hour = int(os.environ.get("CDC_EVENTS_PER_HOUR", "500"))
    if events_per_hour <= 0:
        raise ValueError("CDC_EVENTS_PER_HOUR must be greater than zero.")

    connection = connect()
    try:
        wait_for_demo_inventory(connection)
        logging.info(
            "Publishing synthetic PostgreSQL inventory updates at %s events/hour.",
            events_per_hour,
        )
        interval = 3600.0 / events_per_hour
        count = 0
        while True:
            with connection:
                with connection.cursor() as cursor:
                    cursor.execute(
                        """
                        WITH candidate AS (
                            SELECT product_id, store_id
                            FROM inventory
                            WHERE store_id IN ('STORE_01', 'STORE_02', 'STORE_03')
                            ORDER BY random()
                            LIMIT 1
                        )
                        UPDATE inventory AS target
                        SET stock_quantity = CASE
                                WHEN target.stock_quantity > 0 THEN target.stock_quantity - 1
                                ELSE target.stock_quantity + 1
                            END,
                            updated_at = NOW()
                        FROM candidate
                        WHERE target.product_id = candidate.product_id
                          AND target.store_id = candidate.store_id
                        RETURNING target.product_id, target.store_id
                        """
                    )
                    changed = cursor.fetchone()
                    if changed is None:
                        raise RuntimeError(
                            "No matching product/store inventory rows are available."
                        )
            count += 1
            if count % 100 == 0:
                logging.info("Published %s synthetic inventory changes.", count)
            time.sleep(interval)
    finally:
        connection.close()


if __name__ == "__main__":
    raise SystemExit(main())
