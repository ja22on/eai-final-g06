import asyncio
import os

from aiokafka import AIOKafkaProducer

from database import get_connection, init_db, utc_now_iso

KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
POLL_INTERVAL_SECONDS = float(os.getenv("OUTBOX_POLL_INTERVAL", "1.0"))


async def run_kafka_dispatcher(worker_status: dict | None = None) -> None:
    init_db()
    while True:
        producer: AIOKafkaProducer | None = None
        try:
            producer = AIOKafkaProducer(
                bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
                acks="all",
            )
            await producer.start()
            if worker_status is not None:
                worker_status["kafka_dispatcher"] = "running"
            print(f"[kafka-dispatcher-b] Terhubung ke Kafka {KAFKA_BOOTSTRAP_SERVERS}")

            while True:
                with get_connection() as conn:
                    rows = conn.execute(
                        """
                        SELECT id, event_id, topic, partition_key, payload, attempts
                        FROM outbox_events
                        WHERE status = 'pending'
                        ORDER BY id ASC
                        LIMIT 25
                        """
                    ).fetchall()

                for row in rows:
                    try:
                        await producer.send_and_wait(
                            row["topic"],
                            value=row["payload"].encode("utf-8"),
                            key=row["partition_key"].encode("utf-8"),
                        )
                        with get_connection() as conn:
                            conn.execute(
                                """
                                UPDATE outbox_events
                                SET status = 'published', published_at = ?, last_error = ''
                                WHERE id = ?
                                """,
                                (utc_now_iso(), row["id"]),
                            )
                    except Exception as send_exc:
                        with get_connection() as conn:
                            conn.execute(
                                """
                                UPDATE outbox_events
                                SET attempts = attempts + 1, last_error = ?
                                WHERE id = ?
                                """,
                                (str(send_exc)[:300], row["id"]),
                            )
                        raise

                await asyncio.sleep(POLL_INTERVAL_SECONDS)

        except asyncio.CancelledError:
            if worker_status is not None:
                worker_status["kafka_dispatcher"] = "stopped"
            raise
        except Exception as exc:
            if worker_status is not None:
                worker_status["kafka_dispatcher"] = f"reconnecting: {exc}"
            print(f"[kafka-dispatcher-b] Kafka belum siap / error: {exc}")
            await asyncio.sleep(3)
        finally:
            if producer is not None:
                try:
                    await producer.stop()
                except Exception:
                    pass


if __name__ == "__main__":
    asyncio.run(run_kafka_dispatcher())
