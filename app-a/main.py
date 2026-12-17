import asyncio
import json
import os
import uuid
from contextlib import asynccontextmanager
from pathlib import Path

import httpx
from fastapi import Depends, FastAPI, Header, HTTPException, Request, status
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse, JSONResponse
from fastapi.staticfiles import StaticFiles

from auth import authenticate_user, require_authenticated
from database import get_connection, init_db, utc_now_iso
from grpc_client import GrpcWarehouseError, check_stock_availability
from models import LoginRequest, OrderRequest
from worker.dispatcher import ORDER_QUEUE, run_command_dispatcher
from worker.kafka_consumer import run_kafka_consumer

WAREHOUSE_URL = os.getenv("WAREHOUSE_URL", "http://app-b:8002")
REST_TIMEOUT_SECONDS = float(os.getenv("REST_TIMEOUT_SECONDS", "4.0"))
SERVICE_TOKEN = os.getenv("SERVICE_TOKEN", "eai-internal-service-token")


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
        "rabbit_dispatcher": "starting",
        "kafka_consumer": "starting",
    }
    app.state.tasks = []

    if os.getenv("DISABLE_BACKGROUND_WORKERS", "0") != "1":
        app.state.tasks.append(
            asyncio.create_task(run_command_dispatcher(app.state.worker_status))
        )
        app.state.tasks.append(
            asyncio.create_task(run_kafka_consumer(app.state.worker_status))
        )
    else:
        app.state.worker_status = {
            "rabbit_dispatcher": "disabled",
            "kafka_consumer": "disabled",
        }

    yield

    for task in app.state.tasks:
        task.cancel()
    for task in app.state.tasks:
        try:
            await task
        except asyncio.CancelledError:
            pass


app = FastAPI(
    title="Pesanan Toko Kampus (App A)",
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
                "service": "store",
                "db": "ok" if db_ok else "error",
                "workers": status_map,
            },
        )

    return {
        "status": "ok",
        "service": "store",
        "db": "ok",
        "workers": status_map,
    }


@app.post("/v1/auth/login")
def login(payload: LoginRequest):
    return authenticate_user(payload.username, payload.password)


@app.get("/v1/catalog")
async def catalog():
    headers = {
        "X-Service-Name": "app-a",
        "X-Service-Token": SERVICE_TOKEN,
    }
    try:
        async with httpx.AsyncClient(timeout=REST_TIMEOUT_SECONDS) as client:
            response = await client.get(f"{WAREHOUSE_URL}/v1/products", headers=headers)
            response.raise_for_status()
            data = response.json()
            if not isinstance(data, list):
                raise HTTPException(
                    status_code=502,
                    detail="Respons katalog gudang tidak valid",
                )
            return [
                {
                    "id": item["id"],
                    "sku": item.get("sku", ""),
                    "name": item["name"],
                    "category": item.get("category", "Umum"),
                    "price": item["price"],
                    "stock": item.get("stock", 0),
                }
                for item in data
            ]
    except httpx.TimeoutException:
        raise HTTPException(
            status_code=504,
            detail="Timeout menghubungi layanan gudang (App B)",
        )
    except httpx.HTTPStatusError as exc:
        raise HTTPException(
            status_code=502,
            detail=f"Layanan gudang mengembalikan status HTTP {exc.response.status_code}",
        )
    except httpx.HTTPError:
        raise HTTPException(
            status_code=503,
            detail="Layanan gudang (App B) tidak tersedia",
        )


@app.get("/v1/orders")
def get_orders():
    with get_connection() as conn:
        rows = conn.execute(
            "SELECT * FROM orders ORDER BY created_at DESC, rowid DESC"
        ).fetchall()
    return [dict(row) for row in rows]


@app.get("/v1/orders/{transaction_id}")
def get_order_detail(transaction_id: str):
    with get_connection() as conn:
        order = conn.execute(
            "SELECT * FROM orders WHERE transaction_id = ?",
            (transaction_id,),
        ).fetchone()
        if order is None:
            raise HTTPException(status_code=404, detail="Pesanan tidak ditemukan")

        timeline = conn.execute(
            """
            SELECT id, event_id, aggregate_version, status, note, occurred_at, source
            FROM order_timeline
            WHERE transaction_id = ?
            ORDER BY id ASC
            """,
            (transaction_id,),
        ).fetchall()

        outbox = conn.execute(
            """
            SELECT message_id, queue_name, status, attempts, last_error, created_at, published_at
            FROM outbox_commands
            WHERE transaction_id = ?
            ORDER BY id DESC
            """,
            (transaction_id,),
        ).fetchall()

    return {
        "order": dict(order),
        "timeline": [dict(row) for row in timeline],
        "outbox": [dict(row) for row in outbox],
    }


def generate_simple_ids() -> tuple[str, str]:
    with get_connection() as conn:
        count_seq = conn.execute("SELECT COUNT(*) FROM orders").fetchone()[0]
        max_row = conn.execute(
            """
            SELECT COALESCE(MAX(CAST(SUBSTR(transaction_id, 5) AS INTEGER)), 0)
            FROM orders
            WHERE transaction_id LIKE 'TRX-____'
              AND SUBSTR(transaction_id, 5) GLOB '[0-9][0-9][0-9][0-9]'
            """
        ).fetchone()[0]
        seq = max(count_seq, int(max_row or 0)) + 1
        while True:
            tx_id = f"TRX-{seq:04d}"
            exists = conn.execute(
                "SELECT 1 FROM orders WHERE transaction_id = ?", (tx_id,)
            ).fetchone()
            if not exists:
                break
            seq += 1
    return tx_id, f"COR-{seq:04d}"


@app.post("/v1/orders", status_code=status.HTTP_202_ACCEPTED)
async def create_order(
    request: OrderRequest,
    user: dict = Depends(require_authenticated),
    x_simulate_grpc_delay_ms: int | None = Header(default=None),
):
    transaction_id, correlation_id = generate_simple_ids()

    try:
        grpc_result = await check_stock_availability(
            product_id=request.product_id,
            requested_quantity=request.quantity,
            correlation_id=correlation_id,
            simulate_delay_ms=x_simulate_grpc_delay_ms,
        )
    except GrpcWarehouseError as exc:
        raise HTTPException(status_code=exc.status_code, detail=exc.detail)

    if not grpc_result["found"]:
        raise HTTPException(status_code=404, detail=grpc_result["message"])

    now = utc_now_iso()
    message_id = str(uuid.uuid4())
    unit_price = int(grpc_result["price"])
    total_price = unit_price * request.quantity
    product_name = grpc_result["product_name"]

    command_payload = {
        "message_id": message_id,
        "schema_version": "1.0",
        "command_type": "AllocateStock",
        "correlation_id": correlation_id,
        "transaction_id": transaction_id,
        "occurred_at": now,
        "product_id": request.product_id,
        "quantity": request.quantity,
        "requested_by": user["sub"],
    }

    with get_connection() as conn:
        conn.execute(
            """
            INSERT INTO orders
            (transaction_id, correlation_id, product_id, product_name, quantity, unit_price, total_price, status, last_event_version, status_reason, created_by, created_at, updated_at)
            VALUES (?, ?, ?, ?, ?, ?, ?, 'pending', 0, 'Menunggu dispatcher outbox mengirim ke RabbitMQ', ?, ?, ?)
            """,
            (
                transaction_id,
                correlation_id,
                request.product_id,
                product_name,
                request.quantity,
                unit_price,
                total_price,
                user["sub"],
                now,
                now,
            ),
        )
        conn.execute(
            """
            INSERT INTO outbox_commands
            (message_id, transaction_id, correlation_id, queue_name, payload, status, created_at)
            VALUES (?, ?, ?, ?, ?, 'pending', ?)
            """,
            (
                message_id,
                transaction_id,
                correlation_id,
                ORDER_QUEUE,
                json.dumps(command_payload),
                now,
            ),
        )
        conn.execute(
            """
            INSERT INTO order_timeline
            (transaction_id, correlation_id, event_id, aggregate_version, status, note, occurred_at, source)
            VALUES (?, ?, ?, 0, 'pending', ?, ?, 'app-a')
            """,
            (
                transaction_id,
                correlation_id,
                message_id,
                "Pre-check gRPC selesai (produk terverifikasi); transaksi & outbox command disimpan",
                now,
            ),
        )

    return {
        "transaction_id": transaction_id,
        "correlation_id": correlation_id,
        "message_id": message_id,
        "product_name": product_name,
        "quantity": request.quantity,
        "total_price": total_price,
        "status": "pending",
        "grpc_precheck": grpc_result,
        "message": "Pesanan diterima (202 Accepted) dan masuk antrean outbox",
    }


BASE_DIR = Path(__file__).resolve().parent
app.mount("/static", StaticFiles(directory=str(BASE_DIR / "static")), name="static")


@app.get("/", include_in_schema=False)
def home():
    return FileResponse(str(BASE_DIR / "templates" / "index.html"))


@app.get("/favicon.ico", include_in_schema=False)
def favicon():
    return FileResponse(str(BASE_DIR / "static" / "perbanas-logo.png"))
