"""
Kafka Replay Demo Script (Read-Only Reconstruction).
Uses a brand-new consumer group and writes into a separate SQLite read-model DB
without resetting the primary group or re-triggering business commands.
"""
import asyncio
import json
import os
import sqlite3
import time

from aiokafka import AIOKafkaConsumer


def init_replay_db(db_path: str) -> sqlite3.Connection:
    folder = os.path.dirname(db_path)
    if folder:
        os.makedirs(folder, exist_ok=True)
    conn = sqlite3.connect(db_path)
    conn.row_factory = sqlite3.Row
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS replay_orders (
            transaction_id TEXT PRIMARY KEY,
            correlation_id TEXT NOT NULL,
            product_name TEXT NOT NULL,
            quantity INTEGER NOT NULL,
            status TEXT NOT NULL,
            aggregate_version INTEGER NOT NULL,
            updated_at TEXT NOT NULL
        )
        """
    )
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS replay_events (
            event_id TEXT PRIMARY KEY,
            transaction_id TEXT NOT NULL,
            aggregate_version INTEGER NOT NULL,
            status TEXT NOT NULL,
            occurred_at TEXT NOT NULL
        )
        """
    )
    return conn


async def replay_events(
    bootstrap_servers: str,
    topic: str,
    replay_db_path: str,
    group_id: str,
    idle_timeout_ms: int = 2500,
) -> dict:
    conn = init_replay_db(replay_db_path)
    consumer = AIOKafkaConsumer(
        topic,
        bootstrap_servers=bootstrap_servers,
        group_id=group_id,
        auto_offset_reset="earliest",
        enable_auto_commit=False,
    )
    await consumer.start()
    count = 0
    try:
        first_poll = True
        while True:
            wait_sec = 5.0 if first_poll else (idle_timeout_ms / 1000.0)
            first_poll = False
            try:
                msg = await asyncio.wait_for(consumer.getone(), timeout=wait_sec)
            except asyncio.TimeoutError:
                break

            ev = json.loads(msg.value.decode("utf-8"))
            event_id = str(ev["event_id"])
            tx_id = str(ev["transaction_id"])
            ver = int(ev["aggregate_version"])

            dup = conn.execute(
                "SELECT event_id FROM replay_events WHERE event_id = ?", (event_id,)
            ).fetchone()
            if dup:
                await consumer.commit()
                continue

            conn.execute(
                """
                INSERT INTO replay_events (event_id, transaction_id, aggregate_version, status, occurred_at)
                VALUES (?, ?, ?, ?, ?)
                """,
                (event_id, tx_id, ver, ev["status"], ev["occurred_at"]),
            )

            existing = conn.execute(
                "SELECT aggregate_version FROM replay_orders WHERE transaction_id = ?",
                (tx_id,),
            ).fetchone()
            if existing is None or ver > int(existing["aggregate_version"]):
                conn.execute(
                    """
                    INSERT INTO replay_orders
                    (transaction_id, correlation_id, product_name, quantity, status, aggregate_version, updated_at)
                    VALUES (?, ?, ?, ?, ?, ?, ?)
                    ON CONFLICT(transaction_id) DO UPDATE SET
                        status = excluded.status,
                        aggregate_version = excluded.aggregate_version,
                        updated_at = excluded.updated_at
                    """,
                    (
                        tx_id,
                        ev.get("correlation_id", ""),
                        ev.get("product_name", ""),
                        int(ev.get("quantity", 0)),
                        ev["status"],
                        ver,
                        ev["occurred_at"],
                    ),
                )
            conn.commit()
            await consumer.commit()
            count += 1
    finally:
        await consumer.stop()
        rows = [dict(r) for r in conn.execute("SELECT * FROM replay_orders").fetchall()]
        conn.close()

    return {
        "group_id": group_id,
        "topic": topic,
        "replay_db_path": replay_db_path,
        "replayed_events": count,
        "reconstructed_orders": rows,
    }


if __name__ == "__main__":
    bootstrap = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
    topic = os.getenv("KAFKA_TOPIC", "fulfillment.status.changed")
    ts = int(time.time())
    group_id = os.getenv("REPLAY_GROUP_ID", f"replay-demo-{ts}")
    db_path = os.getenv("REPLAY_DB_PATH", f"/data/replay_read_model_{ts}.db")
    result = asyncio.run(replay_events(bootstrap, topic, db_path, group_id))
    print(json.dumps(result, indent=2, ensure_ascii=False))
