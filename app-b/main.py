import asyncio
import json
import os
import uuid
from contextlib import asynccontextmanager
from pathlib import Path

import aio_pika
from fastapi import Depends, FastAPI, HTTPException, Request, status
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse, JSONResponse
from fastapi.staticfiles import StaticFiles

from auth import authenticate_user, require_operator, verify_service_identity
from database import (
    get_connection,
    init_db,
    is_worker_paused,
    set_worker_paused,
    utc_now_iso,
)
from grpc_server import start_grpc_server
from models import LoginRequest, RecoverMessageRequest, RestockRequest, StatusUpdateRequest
from worker.kafka_dispatcher import run_kafka_dispatcher
from worker.rabbit_consumer import KAFKA_TOPIC, ORDER_QUEUE, RABBITMQ_URL, run_rabbit_consumer

ALLOWED_TRANSITIONS = {
    "allocated": ["dikemas", "rejected"],
    "dikemas": ["siap_diambil", "rejected"],
    "siap_diambil": ["selesai", "rejected"],
}


def get_cors_origins() -> list[str]:
    raw = os.getenv(
        "CORS_ORIGINS",
        "http://localhost:3000,http://localhost:3001,http://localhost:8001,http://localhost:8002,http://127.0.0.1:3000,http://127.0.0.1:3001",
    )
    return [item.strip() for item in raw.split(",") if item.strip()]


@asynccontextmanager
async def lifespan(app: FastAPI):
    init_db()
    app.state.worker_status = {
        "rabbit_consumer": "starting",
        "kafka_dispatcher": "starting",
        "grpc_server": "starting",
    }
    app.state.resume_event = asyncio.Event()
    if not is_worker_paused():
        app.state.resume_event.set()

    app.state.tasks = []
    app.state.grpc_server = None

    if os.getenv("DISABLE_BACKGROUND_WORKERS", "0") != "1":
        app.state.grpc_server = await start_grpc_server()
        app.state.worker_status["grpc_server"] = "running"
        app.state.tasks.append(
            asyncio.create_task(
                run_rabbit_consumer(app.state.worker_status, app.state.resume_event)
            )
        )
        app.state.tasks.append(
            asyncio.create_task(run_kafka_dispatcher(app.state.worker_status))
        )
    else:
        app.state.worker_status = {
            "rabbit_consumer": "disabled",
            "kafka_dispatcher": "disabled",
            "grpc_server": "disabled",
        }

    yield

    for task in app.state.tasks:
        task.cancel()
    for task in app.state.tasks:
        try:
            await task
        except asyncio.CancelledError:
            pass
    if app.state.grpc_server is not None:
        await app.state.grpc_server.stop(grace=2)


app = FastAPI(
    title="Gudang Toko Kampus (App B)",
    version="2.0.0",
    lifespan=lifespan,
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=get_cors_origins(),
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)


@app.get("/health")
def health(request: Request):
    tasks = getattr(request.app.state, "tasks", [])
    crashed = [t for t in tasks if t.done() and not t.cancelled()]
    status_map = dict(getattr(request.app.state, "worker_status", {}))
    paused = is_worker_paused()
    try:
        with get_connection() as conn:
            conn.execute("SELECT 1").fetchone()
        db_ok = True
    except Exception:
        db_ok = False

    if crashed or not db_ok:
        return JSONResponse(
            status_code=503,
            content={
                "status": "degraded",
                "service": "warehouse",
                "db": "ok" if db_ok else "error",
                "worker_paused": paused,
                "workers": status_map,
            },
        )

    return {
        "status": "ok",
        "service": "warehouse",
        "db": "ok",
        "worker_paused": paused,
        "workers": status_map,
    }


@app.post("/v1/auth/login")
def login(payload: LoginRequest):
    return authenticate_user(payload.username, payload.password)


@app.get("/v1/products")
def get_products(service_caller: str = Depends(verify_service_identity)):
    with get_connection() as conn:
        rows = conn.execute("SELECT * FROM products ORDER BY id").fetchall()
    return [dict(row) for row in rows]


@app.get("/v1/products/{product_id}")
def get_product(product_id: int, service_caller: str = Depends(verify_service_identity)):
    with get_connection() as conn:
        row = conn.execute("SELECT * FROM products WHERE id = ?", (product_id,)).fetchone()
    if row is None:
        raise HTTPException(status_code=404, detail="Produk tidak ditemukan")
    return dict(row)


@app.get("/v1/fulfillments")
def list_fulfillments():
    with get_connection() as conn:
        rows = conn.execute(
            "SELECT * FROM fulfillments ORDER BY created_at DESC, rowid DESC"
        ).fetchall()
        products = conn.execute("SELECT stock FROM products").fetchall()
        failed_count = conn.execute(
            "SELECT COUNT(*) FROM failed_messages WHERE status = 'failed'"
        ).fetchone()[0]
        pending_outbox = conn.execute(
            "SELECT COUNT(*) FROM outbox_events WHERE status = 'pending'"
        ).fetchone()[0]

    items = [dict(r) for r in rows]
    summary = {
        "total_products": len(products),
        "total_stock": sum(int(p["stock"]) for p in products),
        "total_fulfillments": len(items),
        "allocated_count": sum(1 for i in items if i["status"] == "allocated"),
        "packed_count": sum(1 for i in items if i["status"] == "dikemas"),
        "ready_count": sum(1 for i in items if i["status"] == "siap_diambil"),
        "completed_count": sum(1 for i in items if i["status"] == "selesai"),
        "rejected_count": sum(1 for i in items if i["status"] == "rejected"),
        "failed_dlq_count": failed_count,
        "pending_outbox_events": pending_outbox,
        "worker_paused": is_worker_paused(),
    }
    return {"summary": summary, "fulfillments": items}


@app.get("/v1/fulfillments/{transaction_id}")
def get_fulfillment(transaction_id: str):
    with get_connection() as conn:
        row = conn.execute(
            "SELECT * FROM fulfillments WHERE transaction_id = ?",
            (transaction_id,),
        ).fetchone()
        if row is None:
            raise HTTPException(status_code=404, detail="Transaksi gudang tidak ditemukan")
        events = conn.execute(
            """
            SELECT event_id, aggregate_version, status, created_at, published_at
            FROM outbox_events
            WHERE transaction_id = ?
            ORDER BY aggregate_version ASC
            """,
            (transaction_id,),
        ).fetchall()
    return {"fulfillment": dict(row), "events": [dict(e) for e in events]}


@app.post("/v1/operator/fulfillments/{transaction_id}/status")
def update_fulfillment_status(
    transaction_id: str,
    payload: StatusUpdateRequest,
    operator: dict = Depends(require_operator),
):
    now = utc_now_iso()
    with get_connection() as conn:
        row = conn.execute(
            "SELECT * FROM fulfillments WHERE transaction_id = ?",
            (transaction_id,),
        ).fetchone()
        if row is None:
            raise HTTPException(status_code=404, detail="Transaksi gudang tidak ditemukan")

        current_status = row["status"]
        allowed = ALLOWED_TRANSITIONS.get(current_status, [])
        if payload.status not in allowed:
            raise HTTPException(
                status_code=status.HTTP_409_CONFLICT,
                detail=f"Transisi status tidak valid dari '{current_status}' ke '{payload.status}'",
            )

        next_version = int(row["aggregate_version"]) + 1
        readable_status = payload.status.replace("_", " ")
        if payload.status == "rejected":
            reason = (
                payload.reason.strip()
                or f"Pesanan ditolak oleh {operator['sub']} (stok dikembalikan)"
            )
            conn.execute(
                "UPDATE products SET stock = stock + ? WHERE id = ?",
                (row["quantity"], row["product_id"]),
            )
        else:
            reason = (
                payload.reason.strip()
                or f"Status diperbarui menjadi {readable_status} oleh {operator['sub']}"
            )
        event_id = f"evt-{uuid.uuid4()}"

        conn.execute(
            """
            UPDATE fulfillments
            SET status = ?, aggregate_version = ?, reason = ?, updated_at = ?
            WHERE transaction_id = ?
            """,
            (payload.status, next_version, reason, now, transaction_id),
        )

        event_body = {
            "event_id": event_id,
            "schema_version": "1.0",
            "event_type": "fulfillment.status.changed",
            "correlation_id": row["correlation_id"],
            "transaction_id": transaction_id,
            "aggregate_version": next_version,
            "occurred_at": now,
            "product_id": row["product_id"],
            "product_name": row["product_name"],
            "quantity": row["quantity"],
            "status": payload.status,
            "reason": reason,
            "updated_by": operator["sub"],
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
                row["correlation_id"],
                KAFKA_TOPIC,
                transaction_id,
                json.dumps(event_body),
                next_version,
                now,
            ),
        )

    return {
        "transaction_id": transaction_id,
        "status": payload.status,
        "aggregate_version": next_version,
        "event_id": event_id,
    }


@app.post("/v1/operator/worker/pause")
def pause_worker(request: Request, operator: dict = Depends(require_operator)):
    set_worker_paused(True, operator["sub"])
    resume_event = getattr(request.app.state, "resume_event", None)
    if resume_event is not None:
        resume_event.clear()
    return {"worker_paused": True, "updated_by": operator["sub"]}


@app.post("/v1/operator/worker/resume")
def resume_worker(request: Request, operator: dict = Depends(require_operator)):
    set_worker_paused(False, operator["sub"])
    resume_event = getattr(request.app.state, "resume_event", None)
    if resume_event is not None:
        resume_event.set()
    return {"worker_paused": False, "updated_by": operator["sub"]}


@app.post("/v1/operator/products/{product_id}/restock")
def restock_product(
    product_id: int,
    payload: RestockRequest,
    operator: dict = Depends(require_operator),
):
    with get_connection() as conn:
        cursor = conn.execute(
            "UPDATE products SET stock = stock + ? WHERE id = ?",
            (payload.add_stock, product_id),
        )
        if cursor.rowcount == 0:
            raise HTTPException(status_code=404, detail="Produk tidak ditemukan")
        row = conn.execute("SELECT * FROM products WHERE id = ?", (product_id,)).fetchone()
    return dict(row)


@app.get("/v1/operator/failed-messages")
def list_failed_messages(operator: dict = Depends(require_operator)):
    with get_connection() as conn:
        rows = conn.execute(
            "SELECT * FROM failed_messages ORDER BY id DESC"
        ).fetchall()
    return [dict(r) for r in rows]


@app.post("/v1/operator/failed-messages/{failed_id}/recover")
async def recover_failed_message(
    failed_id: int,
    payload: RecoverMessageRequest,
    operator: dict = Depends(require_operator),
):
    with get_connection() as conn:
        row = conn.execute(
            "SELECT * FROM failed_messages WHERE id = ?",
            (failed_id,),
        ).fetchone()
        if row is None:
            raise HTTPException(status_code=404, detail="Pesan gagal tidak ditemukan")
        if row["status"] != "failed":
            raise HTTPException(status_code=409, detail="Pesan gagal sudah dipulihkan sebelumnya")

    if payload.action == "dismiss":
        with get_connection() as conn:
            conn.execute(
                "UPDATE failed_messages SET status = 'dismissed', recovered_at = ? WHERE id = ?",
                (utc_now_iso(), failed_id),
            )
        return {"id": failed_id, "status": "dismissed"}

    try:
        cmd = json.loads(row["payload"])
    except Exception:
        raise HTTPException(
            status_code=400,
            detail="Payload tidak berupa JSON valid sehingga tidak bisa di-requeue otomatis",
        )

    cmd.pop("simulate_transient_error", None)
    if payload.quantity_override is not None:
        cmd["quantity"] = payload.quantity_override
    cmd["message_id"] = str(uuid.uuid4())

    connection = await aio_pika.connect_robust(RABBITMQ_URL)
    async with connection:
        channel = await connection.channel(publisher_confirms=True)
        queue = await channel.declare_queue(ORDER_QUEUE, durable=True)
        await channel.default_exchange.publish(
            aio_pika.Message(
                body=json.dumps(cmd).encode("utf-8"),
                delivery_mode=aio_pika.DeliveryMode.PERSISTENT,
                content_type="application/json",
                message_id=cmd["message_id"],
            ),
            routing_key=queue.name,
        )

    with get_connection() as conn:
        conn.execute(
            "UPDATE failed_messages SET status = 'requeued', recovered_at = ? WHERE id = ?",
            (utc_now_iso(), failed_id),
        )
    return {"id": failed_id, "status": "requeued", "new_message_id": cmd["message_id"]}


BASE_DIR = Path(__file__).resolve().parent
app.mount("/static", StaticFiles(directory=str(BASE_DIR / "static")), name="static")


@app.get("/", include_in_schema=False)
def home():
    return FileResponse(str(BASE_DIR / "templates" / "index.html"))


@app.get("/favicon.ico", include_in_schema=False)
def favicon():
    return FileResponse(str(BASE_DIR / "static" / "perbanas-logo.png"))
