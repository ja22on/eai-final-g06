import os
import sqlite3
from datetime import datetime, timezone

DEFAULT_PRODUCTS = [
    (1, "PRB-001", "Buku Tulis Perbanas", "Alat Tulis", 15000, 50),
    (2, "PRB-002", "Pulpen Perbanas", "Alat Tulis", 7000, 100),
    (3, "PRB-003", "Map Folder Perbanas", "Alat Tulis", 7000, 40),
    (4, "PRB-004", "Tumbler Perbanas", "Aksesoris", 10000, 35),
    (5, "PRB-005", "Lanyard Kampus", "Aksesoris", 20000, 45),
    (6, "PRB-006", "Totebag Perbanas", "Merchandise", 35000, 30),
    (7, "PRB-007", "Hoodie Perbanas", "Merchandise", 150000, 20),
    (8, "PRB-008", "Topi Perbanas", "Merchandise", 75000, 25),
    (9, "PRB-009", "Mousepad Perbanas", "Aksesoris", 25000, 40),
    (10, "PRB-010", "Stiker Perbanas", "Lainnya", 5000, 120),
    (11, "PRB-011", "Binder Perbanas B5", "Alat Tulis", 38000, 22),
    (12, "PRB-012", "Sticky Notes Perbanas", "Alat Tulis", 12000, 60),
    (13, "PRB-013", "Flashdisk 32GB Perbanas", "Lainnya", 65000, 24),
    (14, "PRB-014", "Kalkulator Ilmiah", "Lainnya", 95000, 15),
    (15, "PRB-015", "Jas Almamater Perbanas", "Merchandise", 165000, 18),
]


def get_db_path() -> str:
    return os.getenv("DB_PATH", "/data/app_b.db")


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
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS products (
                id INTEGER PRIMARY KEY,
                sku TEXT NOT NULL DEFAULT '',
                name TEXT NOT NULL,
                category TEXT NOT NULL DEFAULT 'Umum',
                price INTEGER NOT NULL,
                stock INTEGER NOT NULL
            )
            """
        )

        cols = {
            row["name"]
            for row in conn.execute("PRAGMA table_info(products)").fetchall()
        }
        if "sku" not in cols:
            conn.execute("ALTER TABLE products ADD COLUMN sku TEXT NOT NULL DEFAULT ''")
        if "category" not in cols:
            conn.execute(
                "ALTER TABLE products ADD COLUMN category TEXT NOT NULL DEFAULT 'Umum'"
            )

        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS fulfillments (
                transaction_id TEXT PRIMARY KEY,
                correlation_id TEXT NOT NULL,
                product_id INTEGER NOT NULL,
                product_name TEXT NOT NULL,
                quantity INTEGER NOT NULL,
                status TEXT NOT NULL,
                aggregate_version INTEGER NOT NULL DEFAULT 1,
                reason TEXT NOT NULL DEFAULT '',
                requested_by TEXT NOT NULL DEFAULT '',
                created_at TEXT NOT NULL,
                updated_at TEXT NOT NULL
            )
            """
        )

        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS inbox_messages (
                message_id TEXT PRIMARY KEY,
                transaction_id TEXT NOT NULL,
                status TEXT NOT NULL,
                processed_at TEXT NOT NULL
            )
            """
        )

        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS command_retries (
                message_id TEXT PRIMARY KEY,
                attempts INTEGER NOT NULL DEFAULT 0,
                last_error TEXT NOT NULL DEFAULT '',
                updated_at TEXT NOT NULL
            )
            """
        )

        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS failed_messages (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                message_id TEXT NOT NULL,
                transaction_id TEXT NOT NULL DEFAULT '',
                correlation_id TEXT NOT NULL DEFAULT '',
                payload TEXT NOT NULL,
                reason TEXT NOT NULL,
                attempts INTEGER NOT NULL DEFAULT 0,
                status TEXT NOT NULL DEFAULT 'failed',
                created_at TEXT NOT NULL,
                recovered_at TEXT
            )
            """
        )

        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS outbox_events (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                event_id TEXT NOT NULL UNIQUE,
                transaction_id TEXT NOT NULL,
                correlation_id TEXT NOT NULL,
                topic TEXT NOT NULL,
                partition_key TEXT NOT NULL,
                payload TEXT NOT NULL,
                aggregate_version INTEGER NOT NULL,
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
            CREATE TABLE IF NOT EXISTS worker_control (
                id INTEGER PRIMARY KEY CHECK (id = 1),
                paused INTEGER NOT NULL DEFAULT 0,
                updated_by TEXT NOT NULL DEFAULT 'system',
                updated_at TEXT NOT NULL
            )
            """
        )

        now = utc_now_iso()
        conn.execute(
            """
            INSERT OR IGNORE INTO worker_control (id, paused, updated_by, updated_at)
            VALUES (1, 0, 'system', ?)
            """,
            (now,),
        )

        seed_products(conn)


def seed_products(conn: sqlite3.Connection) -> None:
    existing_count = conn.execute("SELECT COUNT(*) FROM products").fetchone()[0]
    if existing_count == 0:
        conn.executemany(
            "INSERT INTO products (id, sku, name, category, price, stock) VALUES (?, ?, ?, ?, ?, ?)",
            DEFAULT_PRODUCTS,
        )
    elif existing_count < 10:
        for pid, sku, name, category, price, stock in DEFAULT_PRODUCTS:
            row = conn.execute("SELECT id, sku FROM products WHERE id = ?", (pid,)).fetchone()
            if row is None:
                conn.execute(
                    "INSERT INTO products (id, sku, name, category, price, stock) VALUES (?, ?, ?, ?, ?, ?)",
                    (pid, sku, name, category, price, stock),
                )
            elif not row["sku"]:
                conn.execute(
                    "UPDATE products SET sku = ?, name = ?, category = ?, price = ? WHERE id = ?",
                    (sku, name, category, price, pid),
                )


def is_worker_paused(db_path: str | None = None) -> bool:
    with get_connection(db_path) as conn:
        row = conn.execute("SELECT paused FROM worker_control WHERE id = 1").fetchone()
        return bool(row and row["paused"])


def set_worker_paused(paused: bool, updated_by: str, db_path: str | None = None) -> None:
    with get_connection(db_path) as conn:
        conn.execute(
            """
            UPDATE worker_control
            SET paused = ?, updated_by = ?, updated_at = ?
            WHERE id = 1
            """,
            (1 if paused else 0, updated_by, utc_now_iso()),
        )
