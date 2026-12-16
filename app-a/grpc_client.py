import os
import grpc

import stock_pb2
import stock_pb2_grpc


class GrpcWarehouseError(Exception):
    def __init__(self, status_code: int, detail: str, grpc_code: str = "UNKNOWN"):
        super().__init__(detail)
        self.status_code = status_code
        self.detail = detail
        self.grpc_code = grpc_code


async def check_stock_availability(
    product_id: int,
    requested_quantity: int,
    correlation_id: str,
    timeout_seconds: float | None = None,
    simulate_delay_ms: int | None = None,
) -> dict:
    target = os.getenv("WAREHOUSE_GRPC_ADDR", "app-b:50051")
    deadline = (
        timeout_seconds
        if timeout_seconds is not None
        else float(os.getenv("GRPC_DEADLINE_SECONDS", "2.0"))
    )
    service_token = os.getenv("SERVICE_TOKEN", "eai-internal-service-token")

    metadata = [
        ("x-service-name", "app-a"),
        ("x-service-token", service_token),
        ("x-correlation-id", correlation_id),
    ]
    if simulate_delay_ms is not None and simulate_delay_ms > 0:
        metadata.append(("x-simulate-delay-ms", str(simulate_delay_ms)))

    async with grpc.aio.insecure_channel(target) as channel:
        stub = stock_pb2_grpc.WarehouseStockServiceStub(channel)
        req = stock_pb2.CheckStockRequest(
            product_id=product_id,
            requested_quantity=requested_quantity,
            correlation_id=correlation_id,
        )
        try:
            resp = await stub.CheckStockAvailability(
                req,
                timeout=deadline,
                metadata=metadata,
            )
        except grpc.aio.AioRpcError as exc:
            code = exc.code()
            if code == grpc.StatusCode.DEADLINE_EXCEEDED:
                raise GrpcWarehouseError(
                    504,
                    f"gRPC CheckStockAvailability melewati deadline ({deadline}s)",
                    "DEADLINE_EXCEEDED",
                ) from exc
            raise GrpcWarehouseError(
                503,
                f"gRPC gudang tidak tersedia ({code.name}): {exc.details()}",
                code.name,
            ) from exc

    return {
        "found": resp.found,
        "available": resp.available,
        "product_id": resp.product_id,
        "product_name": resp.product_name,
        "price": resp.price,
        "available_stock": resp.available_stock,
        "message": resp.message,
        "correlation_id": resp.correlation_id,
    }
