import json
import pytest

from conftest import load_app_modules


def test_allocate_command_contract_valid():
    mods = load_app_modules("app-b", ["worker.rabbit_consumer"])
    rc = mods["worker.rabbit_consumer"]

    payload = json.dumps(
        {
            "message_id": "msg-101",
            "schema_version": "1.0",
            "command_type": "AllocateStock",
            "correlation_id": "corr-101",
            "transaction_id": "TRX-101",
            "occurred_at": "2026-12-03T01:30:00+07:00",
            "product_id": 1,
            "quantity": 2,
            "requested_by": "mahasiswa",
        }
    ).encode("utf-8")

    parsed = rc.validate_command_payload(payload)
    assert parsed["transaction_id"] == "TRX-101"
    assert parsed["command_type"] == "AllocateStock"


@pytest.mark.parametrize(
    "bad_body",
    [
        b"not-json",
        b'{"message_id": "m1"}',
        json.dumps(
            {
                "message_id": "m1",
                "schema_version": "2.0",
                "command_type": "AllocateStock",
                "correlation_id": "c1",
                "transaction_id": "TRX-1",
                "occurred_at": "2026-12-03T01:30:00+07:00",
                "product_id": 1,
                "quantity": 2,
            }
        ).encode(),
        json.dumps(
            {
                "message_id": "m1",
                "schema_version": "1.0",
                "command_type": "AllocateStock",
                "correlation_id": "c1",
                "transaction_id": "TRX-1",
                "occurred_at": "2026-12-03T01:30:00+07:00",
                "product_id": 1,
                "quantity": 0,
            }
        ).encode(),
    ],
)
def test_allocate_command_contract_invalid_rejected(bad_body):
    mods = load_app_modules("app-b", ["worker.rabbit_consumer"])
    rc = mods["worker.rabbit_consumer"]

    with pytest.raises(rc.ContractValidationError):
        rc.validate_command_payload(bad_body)


def test_grpc_proto_contract_fields():
    mods = load_app_modules("app-b", ["stock_pb2"])
    pb = mods["stock_pb2"]

    req = pb.CheckStockRequest(product_id=1, requested_quantity=3, correlation_id="corr-xyz")
    resp = pb.CheckStockResponse(
        found=True,
        available=True,
        product_id=1,
        product_name="Buku Tulis Campus A5",
        price=8000,
        available_stock=50,
        message="Stok tersedia",
        correlation_id="corr-xyz",
    )
    assert req.product_id == 1
    assert req.requested_quantity == 3
    assert resp.available is True
    assert resp.correlation_id == "corr-xyz"


def test_fulfillment_event_contract_requires_core_fields(tmp_path):
    mods = load_app_modules("app-a", ["database", "worker.kafka_consumer"])
    db = mods["database"]
    kc = mods["worker.kafka_consumer"]

    db_file = str(tmp_path / "app_a.db")
    db.init_db(db_file)

    with pytest.raises(ValueError):
        kc.apply_fulfillment_event({"event_id": "evt-1", "status": "allocated"}, db_path=db_file)
