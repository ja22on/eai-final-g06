import asyncio
import json
import os

from aiokafka import AIOKafkaConsumer

from database import get_connection, init_db, utc_now_iso

KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "fulfillment.status.changed")
KAFKA_GROUP_ID = os.getenv("KAFKA_GROUP_ID", "store-fulfillment-consumer")


def apply_fulfillment_event(event: dict, db_path: str | None = None) -> dict:
    """
    Apply a fulfillment.status.changed event atomically with:
    1. Inbox deduplication via event_id
    2. Version guard (aggregate_version <= last_event_version is ignored)
    3. Gap detection note when versions are skipped
    """
    required = ["event_id", "transaction_id", "aggregate_version", "status", "occurred_at"]
    for field in required:
        if field not in event or event[field] in (None, ""):
            raise ValueError(f"Field event tidak lengkap: {field}")

    event_id = str(event["event_id"])
    transaction_id = str(event["transaction_id"])
    correlation_id = str(event.get("correlation_id") or "")
    aggregate_version = int(event["aggregate_version"])
    new_status = str(event["status"])
    reason = str(event.get("reason") or "")
    occurred_at = str(event["occurred_at"])
    updated_by = str(event.get("updated_by") or "kafka")
    now = utc_now_iso()

    with get_connection(db_path) as conn:
        dup = conn.execute(
            "SELECT event_id FROM inbox_events WHERE event_id = ?",
            (event_id,),
        ).fetchone()
        if dup is not None:
            return {
                "applied": False,
                "reason": "duplicate_event",
                "event_id": event_id,
                "transaction_id": transaction_id,
            }

        order = conn.execute(
            "SELECT transaction_id, correlation_id, last_event_version, status FROM orders WHERE transaction_id = ?",
            (transaction_id,),
        ).fetchone()
        if order is None:
            conn.execute(
                """
                INSERT INTO inbox_events (event_id, transaction_id, aggregate_version, received_at)
                VALUES (?, ?, ?, ?)
                """,
                (event_id, transaction_id, aggregate_version, now),
            )
            return {
                "applied": False,
                "reason": "unknown_transaction",
                "event_id": event_id,
                "transaction_id": transaction_id,
            }

        current_version = int(order["last_event_version"])
        if aggregate_version <= current_version:
            conn.execute(
                """
                INSERT INTO inbox_events (event_id, transaction_id, aggregate_version, received_at)
                VALUES (?, ?, ?, ?)
                """,
                (event_id, transaction_id, aggregate_version, now),
            )
            return {
                "applied": False,
                "reason": "stale_version",
                "event_id": event_id,
                "transaction_id": transaction_id,
                "current_version": current_version,
                "incoming_version": aggregate_version,
            }

        gap_note = ""
        if current_version > 0 and aggregate_version > current_version + 1:
            gap_note = f" [gap_detected: v{current_version}->v{aggregate_version}]"

        base_note = reason or f"Status berubah menjadi {new_status.replace('_', ' ')}"
        if f"oleh {updated_by}" not in base_note.lower() and "oleh " not in base_note.lower():
            base_note = f"{base_note} (oleh {updated_by})"
        note = base_note + gap_note

        conn.execute(
            """
            UPDATE orders
            SET status = ?,
                last_event_version = ?,
                status_reason = ?,
                updated_at = ?
            WHERE transaction_id = ?
            """,
            (new_status, aggregate_version, reason, now, transaction_id),
        )

        conn.execute(
            """
            INSERT INTO order_timeline
            (transaction_id, correlation_id, event_id, aggregate_version, status, note, occurred_at, source)
            VALUES (?, ?, ?, ?, ?, ?, ?, 'kafka-consumer-a')
            """,
            (
                transaction_id,
                correlation_id or order["correlation_id"],
                event_id,
                aggregate_version,
                new_status,
                note,
                occurred_at,
            ),
        )

        conn.execute(
            """
            INSERT INTO inbox_events (event_id, transaction_id, aggregate_version, received_at)
            VALUES (?, ?, ?, ?)
            """,
            (event_id, transaction_id, aggregate_version, now),
        )

    return {
        "applied": True,
        "reason": "updated",
        "event_id": event_id,
        "transaction_id": transaction_id,
        "status": new_status,
        "aggregate_version": aggregate_version,
    }


async def run_kafka_consumer(worker_status: dict | None = None) -> None:
    init_db()
    while True:
        consumer: AIOKafkaConsumer | None = None
        try:
            consumer = AIOKafkaConsumer(
                KAFKA_TOPIC,
                bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
                group_id=KAFKA_GROUP_ID,
                enable_auto_commit=False,
                auto_offset_reset="earliest",
            )
            await consumer.start()
            if worker_status is not None:
                worker_status["kafka_consumer"] = "running"
            print(
                f"[kafka-consumer-a] Aktif pada topic={KAFKA_TOPIC}, group={KAFKA_GROUP_ID}"
            )

            async for msg in consumer:
                try:
                    event = json.loads(msg.value.decode("utf-8"))
                    res = apply_fulfillment_event(event)
                    await consumer.commit()
                    print(
                        f"[kafka-consumer-a] tx={res['transaction_id']} applied={res['applied']} ({res['reason']})"
                    )
                except Exception as proc_exc:
                    print(f"[kafka-consumer-a] Gagal memproses event: {proc_exc}")
                    await asyncio.sleep(1)

        except asyncio.CancelledError:
            if worker_status is not None:
                worker_status["kafka_consumer"] = "stopped"
            raise
        except Exception as exc:
            if worker_status is not None:
                worker_status["kafka_consumer"] = f"reconnecting: {exc}"
            print(f"[kafka-consumer-a] Kafka belum siap / error: {exc}")
            await asyncio.sleep(3)
        finally:
            if consumer is not None:
                try:
                    await consumer.stop()
                except Exception:
                    pass


if __name__ == "__main__":
    asyncio.run(run_kafka_consumer())
