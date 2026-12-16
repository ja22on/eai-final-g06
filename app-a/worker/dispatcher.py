import asyncio
import os

import aio_pika

from database import get_connection, init_db, utc_now_iso

RABBITMQ_URL = os.getenv("RABBITMQ_URL", "amqp://guest:guest@rabbitmq/")
ORDER_QUEUE = os.getenv("ORDER_QUEUE", "campus.orders.allocate")
POLL_INTERVAL_SECONDS = float(os.getenv("OUTBOX_POLL_INTERVAL", "0.8"))


async def run_command_dispatcher(worker_status: dict | None = None) -> None:
    init_db()
    while True:
        try:
            connection = await aio_pika.connect_robust(RABBITMQ_URL)
            async with connection:
                channel = await connection.channel(publisher_confirms=True)
                queue = await channel.declare_queue(ORDER_QUEUE, durable=True)
                if worker_status is not None:
                    worker_status["rabbit_dispatcher"] = "running"
                print(f"[dispatcher-a] Terhubung ke RabbitMQ, queue={queue.name}")

                while not connection.is_closed:
                    with get_connection() as conn:
                        rows = conn.execute(
                            """
                            SELECT id, message_id, transaction_id, correlation_id, queue_name, payload
                            FROM outbox_commands
                            WHERE status = 'pending'
                            ORDER BY id ASC
                            LIMIT 25
                            """
                        ).fetchall()

                    for row in rows:
                        try:
                            await channel.default_exchange.publish(
                                aio_pika.Message(
                                    body=row["payload"].encode("utf-8"),
                                    delivery_mode=aio_pika.DeliveryMode.PERSISTENT,
                                    content_type="application/json",
                                    message_id=row["message_id"],
                                    correlation_id=row["correlation_id"],
                                ),
                                routing_key=row["queue_name"] or ORDER_QUEUE,
                            )
                            now = utc_now_iso()
                            with get_connection() as conn:
                                conn.execute(
                                    """
                                    UPDATE outbox_commands
                                    SET status = 'published', published_at = ?, last_error = ''
                                    WHERE id = ?
                                    """,
                                    (now, row["id"]),
                                )
                                cur = conn.execute(
                                    """
                                    UPDATE orders
                                    SET status = 'queued',
                                        status_reason = 'Perintah alokasi stok dikirim ke RabbitMQ',
                                        updated_at = ?
                                    WHERE transaction_id = ? AND status = 'pending'
                                    """,
                                    (now, row["transaction_id"]),
                                )
                                if cur.rowcount > 0:
                                    conn.execute(
                                        """
                                        INSERT INTO order_timeline
                                        (transaction_id, correlation_id, event_id, aggregate_version, status, note, occurred_at, source)
                                        VALUES (?, ?, ?, 0, 'queued', 'Command AllocateStock diterbitkan ke RabbitMQ (publisher confirm)', ?, 'dispatcher-a')
                                        """,
                                        (
                                            row["transaction_id"],
                                            row["correlation_id"],
                                            row["message_id"],
                                            now,
                                        ),
                                    )
                        except Exception as pub_exc:
                            with get_connection() as conn:
                                conn.execute(
                                    """
                                    UPDATE outbox_commands
                                    SET attempts = attempts + 1, last_error = ?
                                    WHERE id = ?
                                    """,
                                    (str(pub_exc)[:300], row["id"]),
                                )
                            raise

                    await asyncio.sleep(POLL_INTERVAL_SECONDS)

        except asyncio.CancelledError:
            if worker_status is not None:
                worker_status["rabbit_dispatcher"] = "stopped"
            raise
        except Exception as exc:
            if worker_status is not None:
                worker_status["rabbit_dispatcher"] = f"reconnecting: {exc}"
            print(f"[dispatcher-a] RabbitMQ belum siap / error: {exc}")
            await asyncio.sleep(3)


if __name__ == "__main__":
    asyncio.run(run_command_dispatcher())
