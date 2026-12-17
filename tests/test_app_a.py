import asyncio
import httpx

from conftest import load_app_modules


def _setup_app_a(tmp_path, monkeypatch):
    db_file = str(tmp_path / "app_a.db")
    monkeypatch.setenv("DB_PATH", db_file)
    monkeypatch.setenv("DISABLE_BACKGROUND_WORKERS", "1")
    mods = load_app_modules(
        "app-a",
        ["database", "auth", "grpc_client", "worker.kafka_consumer", "main"],
    )
    mods["database"].init_db(db_file)
    return db_file, mods


def test_catalog_handles_warehouse_unavailable(tmp_path, monkeypatch):
    _, mods = _setup_app_a(tmp_path, monkeypatch)

    class FailingAsyncClient:
        def __init__(self, *args, **kwargs):
            pass

        async def __aenter__(self):
            return self

        async def __aexit__(self, exc_type, exc, tb):
            return False

        async def get(self, url, **kwargs):
            raise httpx.ConnectError("Connection refused", request=httpx.Request("GET", url))

    transport = httpx.ASGITransport(app=mods["main"].app)
    real_async_client = httpx.AsyncClient

    async def run_http():
        async with real_async_client(transport=transport, base_url="http://test") as client:
            monkeypatch.setattr(mods["main"].httpx, "AsyncClient", FailingAsyncClient)
            return await client.get("/v1/catalog")

    res = asyncio.run(run_http())
    assert res.status_code == 503


def test_create_order_requires_auth_and_saves_outbox_atomically(tmp_path, monkeypatch):
    db_file, mods = _setup_app_a(tmp_path, monkeypatch)

    async def fake_grpc(**kwargs):
        return {
            "found": True,
            "available": True,
            "product_id": kwargs["product_id"],
            "product_name": "Buku Tulis Campus A5",
            "price": 8000,
            "available_stock": 50,
            "message": "Stok tersedia (50 unit)",
            "correlation_id": kwargs["correlation_id"],
        }

    monkeypatch.setattr(mods["main"], "check_stock_availability", fake_grpc)
    token = mods["auth"].create_access_token("mahasiswa", "pembeli")

    async def run_http():
        transport = httpx.ASGITransport(app=mods["main"].app)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
            r_unauth = await client.post("/v1/orders", json={"product_id": 1, "quantity": 2})
            assert r_unauth.status_code == 401

            r_ok = await client.post(
                "/v1/orders",
                json={"product_id": 1, "quantity": 2},
                headers={"Authorization": f"Bearer {token}"},
            )
            assert r_ok.status_code == 202
            body = r_ok.json()
            tx_id = body["transaction_id"]
            assert body["status"] == "pending"

            detail = await client.get(f"/v1/orders/{tx_id}")
            assert detail.status_code == 200
            assert len(detail.json()["outbox"]) == 1
            assert detail.json()["outbox"][0]["status"] == "pending"

    asyncio.run(run_http())


def test_catalog_shows_stock_and_order_queues_even_when_precheck_unavailable(tmp_path, monkeypatch):
    _, mods = _setup_app_a(tmp_path, monkeypatch)

    class CatalogAsyncClient:
        def __init__(self, *args, **kwargs):
            pass

        async def __aenter__(self):
            return self

        async def __aexit__(self, exc_type, exc, tb):
            return False

        async def get(self, url, **kwargs):
            req = httpx.Request("GET", url)
            return httpx.Response(
                200,
                json=[{"id": 5, "sku": "PRB-005", "name": "Lanyard Kampus", "category": "Aksesoris", "price": 20000, "stock": 2}],
                request=req,
            )

    async def fake_grpc_low_stock(**kwargs):
        return {
            "found": True,
            "available": False,
            "product_id": kwargs["product_id"],
            "product_name": "Lanyard Kampus",
            "price": 20000,
            "available_stock": 2,
            "message": "Stok tidak mencukupi (tersedia 2 unit)",
            "correlation_id": kwargs["correlation_id"],
        }

    monkeypatch.setattr(mods["main"], "check_stock_availability", fake_grpc_low_stock)
    token = mods["auth"].create_access_token("mahasiswa", "pembeli")
    transport = httpx.ASGITransport(app=mods["main"].app)
    real_async_client = httpx.AsyncClient

    async def run_http():
        async with real_async_client(transport=transport, base_url="http://test") as client:
            monkeypatch.setattr(mods["main"].httpx, "AsyncClient", CatalogAsyncClient)
            cat_res = await client.get("/v1/catalog")
            assert cat_res.status_code == 200
            items = cat_res.json()
            assert len(items) == 1
            assert items[0]["stock"] == 2

            ord_res = await client.post(
                "/v1/orders",
                json={"product_id": 5, "quantity": 10},
                headers={"Authorization": f"Bearer {token}"},
            )
            assert ord_res.status_code == 202
            assert ord_res.json()["status"] == "pending"

    asyncio.run(run_http())


def test_kafka_consumer_deduplication_and_version_guard(tmp_path, monkeypatch):
    db_file, mods = _setup_app_a(tmp_path, monkeypatch)
    db = mods["database"]
    kc = mods["worker.kafka_consumer"]

    now = db.utc_now_iso()
    with db.get_connection(db_file) as conn:
        conn.execute(
            """
            INSERT INTO orders
            (transaction_id, correlation_id, product_id, product_name, quantity, unit_price, total_price, status, last_event_version, status_reason, created_by, created_at, updated_at)
            VALUES ('TRX-VG-1', 'corr-vg-1', 1, 'Buku Tulis', 2, 8000, 16000, 'queued', 0, '', 'mahasiswa', ?, ?)
            """,
            (now, now),
        )

    ev_v1 = {
        "event_id": "evt-1",
        "transaction_id": "TRX-VG-1",
        "correlation_id": "corr-vg-1",
        "aggregate_version": 1,
        "status": "allocated",
        "reason": "Stok dialokasikan",
        "occurred_at": now,
        "updated_by": "warehouse-worker",
    }
    ev_v2 = {
        "event_id": "evt-2",
        "transaction_id": "TRX-VG-1",
        "correlation_id": "corr-vg-1",
        "aggregate_version": 2,
        "status": "dikemas",
        "reason": "Sedang dikemas",
        "occurred_at": now,
        "updated_by": "operator",
    }
    ev_stale = {
        "event_id": "evt-stale-v1",
        "transaction_id": "TRX-VG-1",
        "correlation_id": "corr-vg-1",
        "aggregate_version": 1,
        "status": "allocated",
        "reason": "Event lama datang terlambat",
        "occurred_at": now,
        "updated_by": "warehouse-worker",
    }

    r1 = kc.apply_fulfillment_event(ev_v1, db_path=db_file)
    r1_dup = kc.apply_fulfillment_event(ev_v1, db_path=db_file)
    r2 = kc.apply_fulfillment_event(ev_v2, db_path=db_file)
    r_stale = kc.apply_fulfillment_event(ev_stale, db_path=db_file)

    assert r1["applied"] is True
    assert r1_dup["applied"] is False and r1_dup["reason"] == "duplicate_event"
    assert r2["applied"] is True
    assert r_stale["applied"] is False and r_stale["reason"] == "stale_version"

    with db.get_connection(db_file) as conn:
        row = conn.execute(
            "SELECT status, last_event_version FROM orders WHERE transaction_id = 'TRX-VG-1'"
        ).fetchone()
    assert row["status"] == "dikemas"
    assert row["last_event_version"] == 2


def test_kafka_consumer_records_version_gap_note(tmp_path, monkeypatch):
    db_file, mods = _setup_app_a(tmp_path, monkeypatch)
    db = mods["database"]
    kc = mods["worker.kafka_consumer"]

    now = db.utc_now_iso()
    with db.get_connection(db_file) as conn:
        conn.execute(
            """
            INSERT INTO orders
            (transaction_id, correlation_id, product_id, product_name, quantity, unit_price, total_price, status, last_event_version, status_reason, created_by, created_at, updated_at)
            VALUES ('TRX-GAP-1', 'corr-gap-1', 1, 'Buku Tulis', 1, 8000, 8000, 'allocated', 1, '', 'mahasiswa', ?, ?)
            """,
            (now, now),
        )

    ev_v3 = {
        "event_id": "evt-gap-3",
        "transaction_id": "TRX-GAP-1",
        "correlation_id": "corr-gap-1",
        "aggregate_version": 3,
        "status": "siap_diambil",
        "reason": "Langsung siap diambil",
        "occurred_at": now,
        "updated_by": "operator",
    }
    res = kc.apply_fulfillment_event(ev_v3, db_path=db_file)
    assert res["applied"] is True

    with db.get_connection(db_file) as conn:
        note = conn.execute(
            "SELECT note FROM order_timeline WHERE transaction_id = 'TRX-GAP-1' ORDER BY id DESC LIMIT 1"
        ).fetchone()["note"]
    assert "gap_detected" in note
