"""
Synthetic seed & demo reset helper for App B warehouse products.
Run inside app-b container or locally with PYTHONPATH=app-b.
"""
import os
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(ROOT, "app-b"))

from database import DEFAULT_PRODUCTS, get_connection, init_db  # noqa: E402


def reset_and_seed() -> None:
    init_db()
    with get_connection() as conn:
        conn.execute("DELETE FROM products")
        conn.executemany(
            "INSERT INTO products (id, sku, name, category, price, stock) VALUES (?, ?, ?, ?, ?, ?)",
            DEFAULT_PRODUCTS,
        )
    print(f"Seeded {len(DEFAULT_PRODUCTS)} synthetic warehouse products.")


if __name__ == "__main__":
    reset_and_seed()
