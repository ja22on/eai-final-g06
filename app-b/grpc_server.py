import asyncio
import os
import grpc

import stock_pb2
import stock_pb2_grpc
from database import get_connection


class WarehouseStockServicer(stock_pb2_grpc.WarehouseStockServiceServicer):
    async def CheckStockAvailability(self, request, context):
        metadata = dict(context.invocation_metadata() or [])
        delay_ms_raw = metadata.get("x-simulate-delay-ms")
        if delay_ms_raw:
            try:
                delay_ms = max(0, min(int(delay_ms_raw), 15000))
                if delay_ms > 0:
                    await asyncio.sleep(delay_ms / 1000.0)
            except ValueError:
                pass

        with get_connection() as conn:
            row = conn.execute(
                "SELECT id, name, price, stock FROM products WHERE id = ?",
                (request.product_id,),
            ).fetchone()

        if row is None:
            return stock_pb2.CheckStockResponse(
                found=False,
                available=False,
                product_id=request.product_id,
                product_name="",
                price=0,
                available_stock=0,
                message="Produk tidak ditemukan di gudang",
                correlation_id=request.correlation_id,
            )

        if request.requested_quantity <= 0:
            return stock_pb2.CheckStockResponse(
                found=True,
                available=False,
                product_id=row["id"],
                product_name=row["name"],
                price=row["price"],
                available_stock=row["stock"],
                message="Jumlah permintaan harus lebih dari 0",
                correlation_id=request.correlation_id,
            )

        is_available = row["stock"] >= request.requested_quantity
        msg = (
            f"Stok tersedia ({row['stock']} unit)"
            if is_available
            else f"Stok tidak mencukupi (tersedia {row['stock']} unit)"
        )

        return stock_pb2.CheckStockResponse(
            found=True,
            available=is_available,
            product_id=row["id"],
            product_name=row["name"],
            price=row["price"],
            available_stock=row["stock"],
            message=msg,
            correlation_id=request.correlation_id,
        )


async def start_grpc_server(port: int | None = None) -> grpc.aio.Server:
    grpc_port = port or int(os.getenv("GRPC_PORT", "50051"))
    server = grpc.aio.server()
    stock_pb2_grpc.add_WarehouseStockServiceServicer_to_server(
        WarehouseStockServicer(), server
    )
    server.add_insecure_port(f"0.0.0.0:{grpc_port}")
    await server.start()
    print(f"[app-b gRPC] WarehouseStockService aktif di port {grpc_port}")
    return server
