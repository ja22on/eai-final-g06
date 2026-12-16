import os
import sqlite3
from datetime import datetime, timezone


def get_db_path() -> str:
    return os.getenv("DB_PATH", "/data/app_a.db")


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).astimezone().isoformat(timespec="seconds")


def get_connection(db_path: str | None = None) -> sqlite3.Connection:
    path = db_path or get_db_path()
    folder = os.path.dirname(path)
    if folder:
        os.makedirs(folder, exist_ok=True)
    conn = sqlite3.connect(path, timeout=30, check_same_thread=False)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA busy_timeout = 30000")
    conn.execute("PRAGMA journal_mode = WAL")
    return conn


def init_db(db_path: str | None = None) -> None:
    with get_connection(db_path) as conn:
        existing = conn.execute(
            "SELECT name FROM sqlite_master WHERE type='table' AND name='orders'"
        ).fetchone()
        if existing:
            cols = {
                row["name"]
                for row in conn.execute("PRAGMA table_info(orders)").fetchall()
            }
            if "transaction_id" not in cols:
                conn.execute("ALTER TABLE orders RENAME TO orders_legacy")

        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS orders (
                transaction_id TEXT PRIMARY KEY,
                correlation_id TEXT NOT NULL,
                product_id INTEGER NOT NULL,
                product_name TEXT NOT NULL,
                quantity INTEGER NOT NULL,
                unit_price INTEGER NOT NULL DEFAULT 0,
                total_price INTEGER NOT NULL DEFAULT 0,
                status TEXT NOT NULL DEFAULT 'pending',
                last_event_version INTEGER NOT NULL DEFAULT 0,
                status_reason TEXT NOT NULL DEFAULT '',
                created_by TEXT NOT NULL DEFAULT 'mahasiswa',
                created_at TEXT NOT NULL,
                updated_at TEXT NOT NULL
            )
            """
        )

        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS outbox_commands (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                message_id TEXT NOT NULL UNIQUE,
                transaction_id TEXT NOT NULL,
                correlation_id TEXT NOT NULL,
                queue_name TEXT NOT NULL,
                payload TEXT NOT NULL,
                status TEXT NOT NULL DEFAULT 'pending',
                attempts INTEGER NOT NULL DEFAULT 0,
                last_error TEXT NOT NULL DEFAULT '',
                created_at TEXT NOT NULL,
                published_at TEXT
            )
            """
        )

        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS inbox_events (
                event_id TEXT PRIMARY KEY,
                transaction_id TEXT NOT NULL,
                aggregate_version INTEGER NOT NULL,
                received_at TEXT NOT NULL
            )
            """
        )

        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS order_timeline (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                transaction_id TEXT NOT NULL,
                correlation_id TEXT NOT NULL,
                event_id TEXT NOT NULL DEFAULT '',
                aggregate_version INTEGER NOT NULL DEFAULT 0,
                status TEXT NOT NULL,
                note TEXT NOT NULL DEFAULT '',
                occurred_at TEXT NOT NULL,
                source TEXT NOT NULL DEFAULT 'app-a'
            )
            """
        )
