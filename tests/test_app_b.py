
import asyncio
import json
import grpc
import httpx

from conftest import load_app_modules


def _setup_app_b(tmp_path, monkeypatch):
    db_file = str(tmp_path / "app_b.db")
    monkeypatch.setenv("DB_PATH", db_file)
    monkeypatch.setenv("DISABLE_BACKGROUND_WORKERS", "1")

    mods = load_app_modules(
        "app-b",
        [
            "database",
            "auth",
            "grpc_server",
            "stock_pb2",
            "stock_pb2_grpc",
            "worker.rabbit_consumer",
            "main",
        ],
    )

    mods["database"].init_db(db_file)
    return db_file, mods


def test_worker_b_idempotency_and_outbox_atomicity(tmp_path, monkeypatch):
    db_file, mods = _setup_app_b(tmp_path, monkeypatch)
    rc = mods["worker.rabbit_consumer"]
    db = mods["database"]

    # 1. Check seed products
    with db.get_connection(db_file) as conn:
        count = conn.execute(
            "SELECT COUNT(*) FROM products"
        ).fetchone()[0]

    assert 10 <= count <= 50

    # 2. Prepare allocation command
    cmd = json.dumps(
        {
            "message_id": "msg-dup-1",
            "schema_version": "1.0",
            "command_type": "AllocateStock",
            "correlation_id": "corr-dup-1",
            "transaction_id": "TRX-DUP-1",
            "occurred_at": "2026-12-03T01:30:00+07:00",
            "product_id": 1,
            "quantity": 5,
            "requested_by": "mahasiswa",
        }
    ).encode("utf-8")

    first = rc.process_allocate_command(cmd, db_path=db_file)
    second = rc.process_allocate_command(cmd, db_path=db_file)

    assert first["duplicate"] is False
    assert first["status"] == "allocated"
    assert second["duplicate"] is True

    # 3. Check stock deducted only once
    with db.get_connection(db_file) as conn:
        stock = conn.execute(
            "SELECT stock FROM products WHERE id = 1"
        ).fetchone()["stock"]

        outbox_count = conn.execute(
            """
            SELECT COUNT(*)
            FROM outbox_events
            WHERE transaction_id = 'TRX-DUP-1'
            """
        ).fetchone()[0]

    assert stock == 45
    assert outbox_count == 1


def test_worker_b_insufficient_stock_rejects_cleanly(tmp_path, monkeypatch):
    db_file, mods = _setup_app_b(tmp_path, monkeypatch)
    rc = mods["worker.rabbit_consumer"]
    db = mods["database"]

    # 1. Prepare insufficient stock command
    cmd = json.dumps(
        {
            "message_id": "msg-rej-1",
            "schema_version": "1.0",
            "command_type": "AllocateStock",
            "correlation_id": "corr-rej-1",
            "transaction_id": "TRX-REJ-1",
            "occurred_at": "2026-12-03T01:30:00+07:00",
            "product_id": 14,
            "quantity": 20,
            "requested_by": "mahasiswa",
        }
    ).encode("utf-8")

    res = rc.process_allocate_command(cmd, db_path=db_file)

    assert res["status"] == "rejected"

    with db.get_connection(db_file) as conn:
        stock = conn.execute(
            "SELECT stock FROM products WHERE id = 14"
        ).fetchone()["stock"]

    assert stock == 15

    # 2. Check retry counter persistence
    a1 = rc.increment_retry_counter(
        "msg-retry-1", "db timeout", db_path=db_file
    )
    a2 = rc.increment_retry_counter(
        "msg-retry-1", "db timeout", db_path=db_file
    )
    a3 = rc.increment_retry_counter(
        "msg-retry-1", "db timeout", db_path=db_file
    )

    assert (a1, a2, a3) == (1, 2, 3)


def test_operator_rbac_and_status_transition_outbox(tmp_path, monkeypatch):
    db_file, mods = _setup_app_b(tmp_path, monkeypatch)
    rc = mods["worker.rabbit_consumer"]
    auth = mods["auth"]

    cmd = json.dumps(
        {
            "message_id": "msg-op-1",
            "schema_version": "1.0",
            "command_type": "AllocateStock",
            "correlation_id": "corr-op-1",
            "transaction_id": "TRX-OP-1",
            "occurred_at": "2026-12-03T01:30:00+07:00",
            "product_id": 2,
            "quantity": 2,
            "requested_by": "mahasiswa",
        }
    ).encode("utf-8")

    rc.process_allocate_command(cmd, db_path=db_file)

    async def run_http():
        transport = httpx.ASGITransport(app=mods["main"].app)

        async with httpx.AsyncClient(
            transport=transport,
            base_url="http://test"
        ) as client:

            # Unauthenticated must fail with 401
            r_unauth = await client.post(
                "/v1/operator/worker/pause"
            )
            assert r_unauth.status_code == 401

            # Wrong role must fail with 403
            buyer_token = auth.create_access_token(
                "mahasiswa", "pembeli"
            )

            r_wrong = await client.post(
                "/v1/operator/fulfillments/TRX-OP-1/status",
                json={"status": "dikemas"},
                headers={
                    "Authorization": f"Bearer {buyer_token}"
                },
            )

            assert r_wrong.status_code == 403

            # Operator role succeeds
            op_token = auth.create_access_token(
                "operator", "operator_gudang"
            )

            r_ok = await client.post(
                "/v1/operator/fulfillments/TRX-OP-1/status",
                json={"status": "dikemas"},
                headers={
                    "Authorization": f"Bearer {op_token}"
                },
            )

            assert r_ok.status_code == 200
            assert r_ok.json()["aggregate_version"] == 2

            # Invalid transition must fail with 409
            r_bad_trans = await client.post(
                "/v1/operator/fulfillments/TRX-OP-1/status",
                json={"status": "selesai"},
                headers={
                    "Authorization": f"Bearer {op_token}"
                },
            )

            assert r_bad_trans.status_code == 409

    asyncio.run(run_http())


def test_operator_reject_restores_stock_and_emits_event(
    tmp_path, monkeypatch
):
    db_file, mods = _setup_app_b(tmp_path, monkeypatch)
    rc = mods["worker.rabbit_consumer"]
    auth = mods["auth"]
    db = mods["database"]

    cmd = json.dumps(
        {
            "message_id": "msg-op-rej-1",
            "schema_version": "1.0",
            "command_type": "AllocateStock",
            "correlation_id": "COR-REJ-1",
            "transaction_id": "TRX-REJ-OP-1",
            "occurred_at": "2026-12-04T20:30:00+07:00",
            "product_id": 2,
            "quantity": 5,
            "requested_by": "mahasiswa",
        }
    ).encode("utf-8")

    rc.process_allocate_command(cmd, db_path=db_file)

    with db.get_connection(db_file) as conn:
        stock_after_alloc = conn.execute(
            "SELECT stock FROM products WHERE id = 2"
        ).fetchone()["stock"]

    assert stock_after_alloc == 95

    async def run_reject():
        transport = httpx.ASGITransport(app=mods["main"].app)

        async with httpx.AsyncClient(
            transport=transport,
            base_url="http://test"
        ) as client:

            op_token = auth.create_access_token(
                "operator", "operator_gudang"
            )

            res = await client.post(
                "/v1/operator/fulfillments/TRX-REJ-OP-1/status",
                json={
                    "status": "rejected",
                    "reason": "Stok rusak",
                },
                headers={
                    "Authorization": f"Bearer {op_token}"
                },
            )

            assert res.status_code == 200
            assert res.json()["status"] == "rejected"
            assert res.json()["aggregate_version"] == 2

            # Already rejected order cannot be processed again
            res2 = await client.post(
                "/v1/operator/fulfillments/TRX-REJ-OP-1/status",
                json={"status": "dikemas"},
                headers={
                    "Authorization": f"Bearer {op_token}"
                },
            )

            assert res2.status_code == 409

    asyncio.run(run_reject())

    with db.get_connection(db_file) as conn:
        stock_after_reject = conn.execute(
            "SELECT stock FROM products WHERE id = 2"
        ).fetchone()["stock"]

        outbox_events = conn.execute(
            """
            SELECT aggregate_version, payload
            FROM outbox_events
            WHERE transaction_id = 'TRX-REJ-OP-1'
            ORDER BY aggregate_version ASC
            """
        ).fetchall()

    assert stock_after_reject == 100
    assert len(outbox_events) == 2

    assert json.loads(
        outbox_events[1]["payload"]
    )["status"] == "rejected"

    assert json.loads(
        outbox_events[1]["payload"]
    )["reason"] == "Stok rusak"


def test_real_grpc_server_and_deadline_exceeded(tmp_path, monkeypatch):
    _, mods = _setup_app_b(tmp_path, monkeypatch)

    gs = mods["grpc_server"]
    pb = mods["stock_pb2"]
    pb_grpc = mods["stock_pb2_grpc"]

    async def run_check():
        server = grpc.aio.server()

        pb_grpc.add_WarehouseStockServiceServicer_to_server(
            gs.WarehouseStockServicer(),
            server
        )

        port = server.add_insecure_port("127.0.0.1:0")
        await server.start()

        try:
            async with grpc.aio.insecure_channel(
                f"127.0.0.1:{port}"
            ) as ch:

                stub = pb_grpc.WarehouseStockServiceStub(ch)

                # Successful gRPC request
                ok_resp = await stub.CheckStockAvailability(
                    pb.CheckStockRequest(
                        product_id=1,
                        requested_quantity=3,
                        correlation_id="c-grpc-1",
                    ),
                    timeout=2.0,
                )

                assert ok_resp.found is True
                assert ok_resp.available is True

                # Deadline exceeded simulation
                try:
                    await stub.CheckStockAvailability(
                        pb.CheckStockRequest(
                            product_id=1,
                            requested_quantity=3,
                            correlation_id="c-grpc-2",
                        ),
                        timeout=0.08,
                        metadata=[
                            ("x-simulate-delay-ms", "400")
                        ],
                    )

                    assert False, "Expected DEADLINE_EXCEEDED"

                except grpc.aio.AioRpcError as exc:
                    assert (
                        exc.code()
                        == grpc.StatusCode.DEADLINE_EXCEEDED
                    )

        finally:
            await server.stop(grace=0)

    asyncio.run(run_check())
