import asyncio
import json
import os
import sqlite3
import uuid

import aio_pika

from database import get_connection, init_db, is_worker_paused, utc_now_iso

RABBITMQ_URL = os.getenv("RABBITMQ_URL", "amqp://guest:guest@rabbitmq/")
ORDER_QUEUE = os.getenv("ORDER_QUEUE", "campus.orders.allocate")
ORDER_DLQ = os.getenv("ORDER_DLQ", "campus.orders.allocate.dlq")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "fulfillment.status.changed")
MAX_COMMAND_RETRIES = int(os.getenv("MAX_COMMAND_RETRIES", "3"))
RETRY_DELAY_SECONDS = float(os.getenv("RETRY_DELAY_SECONDS", "1.5"))


class ContractValidationError(Exception):
    pass


class TransientProcessingError(Exception):
    pass


def validate_command_payload(raw_body: bytes) -> dict:
    try:
        data = json.loads(raw_body.decode("utf-8"))
    except Exception as exc:
        raise ContractValidationError(f"Payload bukan JSON valid: {exc}") from exc

    if not isinstance(data, dict):
        raise ContractValidationError("Payload command harus berupa object JSON")

    required_fields = [
        "message_id",
        "schema_version",
        "command_type",
        "correlation_id",
        "transaction_id",
        "occurred_at",
        "product_id",
        "quantity",
    ]
    missing = [field for field in required_fields if field not in data or data[field] in (None, "")]
    if missing:
        raise ContractValidationError(f"Field wajib tidak lengkap: {', '.join(missing)}")

    if str(data["schema_version"]) != "1.0":
        raise ContractValidationError(f"schema_version tidak didukung: {data['schema_version']}")

    if data["command_type"] != "AllocateStock":
        raise ContractValidationError(f"command_type tidak dikenal: {data['command_type']}")

    try:
        product_id = int(data["product_id"])
        quantity = int(data["quantity"])
    except (TypeError, ValueError) as exc:
        raise ContractValidationError("product_id dan quantity harus berupa integer") from exc

    if product_id <= 0 or quantity <= 0 or quantity > 20:
        raise ContractValidationError("Nilai product_id atau quantity di luar batas valid (1..20)")

    return data


def record_failed_message(
    conn: sqlite3.Connection,
    message_id: str,
    transaction_id: str,
    correlation_id: str,
    raw_payload: str,
    reason: str,
    attempts: int,
) -> None:
    conn.execute(
        """
        INSERT INTO failed_messages
        (message_id, transaction_id, correlation_id, payload, reason, attempts, status, created_at)
        VALUES (?, ?, ?, ?, ?, ?, 'failed', ?)
        """,
        (
            message_id,
            transaction_id,
            correlation_id,
            raw_payload,
            reason,
            attempts,
            utc_now_iso(),
        ),
    )


def increment_retry_counter(
    message_id: str, error_msg: str, db_path: str | None = None
) -> int:
    with get_connection(db_path) as conn:
        row = conn.execute(
            "SELECT attempts FROM command_retries WHERE message_id = ?",
            (message_id,),
        ).fetchone()
        next_attempts = (row["attempts"] + 1) if row else 1
        conn.execute(
            """
            INSERT INTO command_retries (message_id, attempts, last_error, updated_at)
            VALUES (?, ?, ?, ?)
            ON CONFLICT(message_id) DO UPDATE SET
                attempts = excluded.attempts,
                last_error = excluded.last_error,
                updated_at = excluded.updated_at
            """,
            (message_id, next_attempts, error_msg[:500], utc_now_iso()),
        )
    return next_attempts


def process_allocate_command(
    raw_body: bytes, db_path: str | None = None
) -> dict:
    """
    Validate and apply AllocateStock command atomically in one SQLite transaction.
    Returns result summary dict including whether message was duplicate.
    """
    event = validate_command_payload(raw_body)

    if event.get("simulate_transient_error"):
        raise TransientProcessingError("Simulasi kegagalan sementara pada worker B")

    message_id = str(event["message_id"])
    transaction_id = str(event["transaction_id"])
    correlation_id = str(event["correlation_id"])
    product_id = int(event["product_id"])
    quantity = int(event["quantity"])
    requested_by = str(event.get("requested_by") or "mahasiswa")
    now = utc_now_iso()

    with get_connection(db_path) as conn:
        prior_inbox = conn.execute(
            "SELECT transaction_id, status FROM inbox_messages WHERE message_id = ?",
            (message_id,),
        ).fetchone()
        if prior_inbox:
            return {
                "duplicate": True,
                "message_id": message_id,
                "transaction_id": prior_inbox["transaction_id"],
                "status": prior_inbox["status"],
            }

        prior_tx = conn.execute(
            "SELECT status FROM fulfillments WHERE transaction_id = ?",
            (transaction_id,),
        ).fetchone()
        if prior_tx:
            conn.execute(
                """
                INSERT INTO inbox_messages (message_id, transaction_id, status, processed_at)
                VALUES (?, ?, ?, ?)
                """,
                (message_id, transaction_id, prior_tx["status"], now),
            )
            return {
                "duplicate": True,
                "message_id": message_id,
                "transaction_id": transaction_id,
                "status": prior_tx["status"],
            }

        product = conn.execute(
            "SELECT id, name, stock FROM products WHERE id = ?",
            (product_id,),
        ).fetchone()

        if product is None:
            result_status = "rejected"
            product_name = f"Produk #{product_id}"
            reason = "Produk tidak ditemukan di gudang"
        elif product["stock"] < quantity:
            result_status = "rejected"
            product_name = product["name"]
            reason = f"Stok tidak mencukupi (tersedia {product['stock']}, diminta {quantity})"
        else:
            cursor = conn.execute(
                "UPDATE products SET stock = stock - ? WHERE id = ? AND stock >= ?",
                (quantity, product_id, quantity),
            )
            if cursor.rowcount == 0:
                result_status = "rejected"
                product_name = product["name"]
                reason = "Stok tidak mencukupi saat alokasi atomik"
            else:
                result_status = "allocated"
                product_name = product["name"]
                reason = f"Stok berhasil dialokasikan ({quantity} unit)"

        aggregate_version = 1
        conn.execute(
            """
            INSERT INTO fulfillments
            (transaction_id, correlation_id, product_id, product_name, quantity, status, aggregate_version, reason, requested_by, created_at, updated_at)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                transaction_id,
                correlation_id,
                product_id,
                product_name,
                quantity,
                result_status,
                aggregate_version,
                reason,
                requested_by,
                now,
                now,
            ),
        )

        conn.execute(
            """
            INSERT INTO inbox_messages (message_id, transaction_id, status, processed_at)
            VALUES (?, ?, ?, ?)
            """,
            (message_id, transaction_id, result_status, now),
        )

        event_id = f"evt-{uuid.uuid4()}"
        status_event = {
            "event_id": event_id,
            "schema_version": "1.0",
            "event_type": "fulfillment.status.changed",
            "correlation_id": correlation_id,
            "transaction_id": transaction_id,
            "aggregate_version": aggregate_version,
            "occurred_at": now,
            "product_id": product_id,
            "product_name": product_name,
            "quantity": quantity,
            "status": result_status,
            "reason": reason,
            "updated_by": "warehouse-worker",
        }

        conn.execute(
            """
            INSERT INTO outbox_events
            (event_id, transaction_id, correlation_id, topic, partition_key, payload, aggregate_version, status, created_at)
            VALUES (?, ?, ?, ?, ?, ?, ?, 'pending', ?)
            """,
            (
                event_id,
                transaction_id,
                correlation_id,
                KAFKA_TOPIC,
                transaction_id,
                json.dumps(status_event),
                aggregate_version,
                now,
            ),
        )
        conn.execute("DELETE FROM command_retries WHERE message_id = ?", (message_id,))

    return {
        "duplicate": False,
        "message_id": message_id,
        "transaction_id": transaction_id,
        "status": result_status,
        "event_id": event_id,
    }


async def publish_to_dlq(
    channel: aio_pika.abc.AbstractChannel,
    raw_body: bytes,
    reason: str,
    attempts: int,
) -> None:
    dlq = await channel.declare_queue(ORDER_DLQ, durable=True)
    envelope = {
        "failed_at": utc_now_iso(),
        "reason": reason,
        "attempts": attempts,
        "raw_payload": raw_body.decode("utf-8", errors="replace"),
    }
    await channel.default_exchange.publish(
        aio_pika.Message(
            body=json.dumps(envelope).encode("utf-8"),
            delivery_mode=aio_pika.DeliveryMode.PERSISTENT,
            content_type="application/json",
        ),
        routing_key=dlq.name,
    )


async def run_rabbit_consumer(
    worker_status: dict | None = None,
    resume_event: asyncio.Event | None = None,
) -> None:
    init_db()
    if resume_event is None:
        resume_event = asyncio.Event()
        if not is_worker_paused():
            resume_event.set()

    while True:
        try:
            if is_worker_paused():
                resume_event.clear()
                if worker_status is not None:
                    worker_status["rabbit_consumer"] = "paused"
                await resume_event.wait()

            connection = await aio_pika.connect_robust(RABBITMQ_URL)
            async with connection:
                channel = await connection.channel(publisher_confirms=True)
                await channel.set_qos(prefetch_count=1)
                order_queue = await channel.declare_queue(ORDER_QUEUE, durable=True)
                await channel.declare_queue(ORDER_DLQ, durable=True)

                async def handle_message(message: aio_pika.IncomingMessage) -> None:
                    raw_body = message.body
                    parsed_meta: dict = {}
                    try:
                        parsed = json.loads(raw_body.decode("utf-8"))
                        if isinstance(parsed, dict):
                            parsed_meta = parsed
                    except Exception:
                        pass

                    msg_id = str(
                        parsed_meta.get("message_id")
                        or message.message_id
                        or f"unknown-{uuid.uuid4()}"
                    )
                    tx_id = str(parsed_meta.get("transaction_id") or "")
                    corr_id = str(parsed_meta.get("correlation_id") or "")

                    try:
                        result = process_allocate_command(raw_body)
                        await message.ack()
                        if result.get("duplicate"):
                            print(f"[worker-b] Duplikat message_id={msg_id} diabaikan (idempotent)")
                        else:
                            print(
                                f"[worker-b] Transaksi {result['transaction_id']} -> {result['status']}"
                            )
                    except ContractValidationError as exc:
                        reason = f"Kontrak invalid: {exc}"
                        await publish_to_dlq(channel, raw_body, reason, 1)
                        with get_connection() as conn:
                            record_failed_message(
                                conn,
                                msg_id,
                                tx_id,
                                corr_id,
                                raw_body.decode("utf-8", errors="replace"),
                                reason,
                                1,
                            )
                        await message.ack()
                        print(f"[worker-b] Pesan invalid dipindah ke DLQ ({msg_id}): {reason}")
                    except Exception as exc:
                        attempts = increment_retry_counter(msg_id, str(exc))
                        if attempts >= MAX_COMMAND_RETRIES:
                            reason = f"Retry habis ({attempts}/{MAX_COMMAND_RETRIES}): {exc}"
                            await publish_to_dlq(channel, raw_body, reason, attempts)
                            with get_connection() as conn:
                                record_failed_message(
                                    conn,
                                    msg_id,
                                    tx_id,
                                    corr_id,
                                    raw_body.decode("utf-8", errors="replace"),
                                    reason,
                                    attempts,
                                )
                            await message.ack()
                            print(f"[worker-b] Retry habis, dipindah ke DLQ ({msg_id})")
                        else:
                            print(
                                f"[worker-b] Error sementara ({attempts}/{MAX_COMMAND_RETRIES}) untuk {msg_id}: {exc}"
                            )
                            await asyncio.sleep(RETRY_DELAY_SECONDS)
                            await message.nack(requeue=True)

                consumer_tag = await order_queue.consume(handle_message)
                if worker_status is not None:
                    worker_status["rabbit_consumer"] = "running"
                print(f"[worker-b] RabbitMQ consumer aktif pada queue {ORDER_QUEUE}")

                while not connection.is_closed:
                    if is_worker_paused():
                        await order_queue.cancel(consumer_tag)
                        resume_event.clear()
                        if worker_status is not None:
                            worker_status["rabbit_consumer"] = "paused"
                        print("[worker-b] Consumer dijeda oleh operator (pesan mengantre di RabbitMQ)")
                        await resume_event.wait()
                        consumer_tag = await order_queue.consume(handle_message)
                        if worker_status is not None:
                            worker_status["rabbit_consumer"] = "running"
                        print("[worker-b] Consumer dilanjutkan oleh operator")
                    await asyncio.sleep(0.5)

        except asyncio.CancelledError:
            if worker_status is not None:
                worker_status["rabbit_consumer"] = "stopped"
            raise
        except Exception as exc:
            if worker_status is not None:
                worker_status["rabbit_consumer"] = f"reconnecting: {exc}"
            print(f"[worker-b] RabbitMQ belum siap / error: {exc}")
            await asyncio.sleep(3)


if __name__ == "__main__":
    asyncio.run(run_rabbit_consumer())
