"""
Broker integration tests (RabbitMQ + Kafka).
Separated from unit/contract tests; run only when live brokers are up:
    RUN_BROKER_TESTS=1 python -m pytest tests/test_integration_brokers.py -v
"""
import asyncio
import json
import os
import uuid

import aio_pika
import httpx
import pytest
from aiokafka import AIOKafkaConsumer, AIOKafkaProducer

pytestmark = pytest.mark.skipif(
    os.getenv("RUN_BROKER_TESTS", "0") != "1",
    reason="Broker integration tests require live Docker services and RUN_BROKER_TESTS=1",
)


def test_end_to_end_happy_path_via_http():
    app_a = os.getenv("APP_A_URL", "http://localhost:8001")
    app_b = os.getenv("APP_B_URL", "http://localhost:8002")

    buyer_login = httpx.post(
        f"{app_a}/v1/auth/login",
        json={
            "username": os.getenv("BUYER_USERNAME", "mahasiswa"),
            "password": os.getenv("BUYER_PASSWORD", "mahasiswa123"),
        },
        timeout=5,
    )
    assert buyer_login.status_code == 200
    buyer_token = buyer_login.json()["access_token"]

    order_res = httpx.post(
        f"{app_a}/v1/orders",
        json={"product_id": 1, "quantity": 1},
        headers={"Authorization": f"Bearer {buyer_token}"},
        timeout=5,
    )
    assert order_res.status_code == 202
    tx_id = order_res.json()["transaction_id"]

    # Wait for RabbitMQ + Kafka propagation
    import time

    final_status = None
    for _ in range(25):
        detail = httpx.get(f"{app_a}/v1/orders/{tx_id}", timeout=5)
        if detail.status_code == 200:
            final_status = detail.json()["order"]["status"]
            if final_status == "allocated":
                break
        time.sleep(0.6)

    assert final_status == "allocated"

    # Verify App B received fulfillment
    ful = httpx.get(f"{app_b}/v1/fulfillments/{tx_id}", timeout=5)
    assert ful.status_code == 200
    assert ful.json()["fulfillment"]["status"] == "allocated"


def test_rabbitmq_and_kafka_direct_roundtrip():
    rabbit_url = os.getenv("RABBITMQ_URL", "amqp://guest:guest@localhost:5672/")
    kafka_bootstrap = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")

    async def roundtrip():
        conn = await aio_pika.connect_robust(rabbit_url)
        async with conn:
            ch = await conn.channel(publisher_confirms=True)
            q = await ch.declare_queue("test.integration.ping", durable=False)
            await ch.default_exchange.publish(
                aio_pika.Message(body=b"ping"), routing_key=q.name
            )
            msg = await q.get(timeout=3)
            assert msg.body == b"ping"
            await msg.ack()

        topic = f"test.integration.{uuid.uuid4().hex[:8]}"
        prod = AIOKafkaProducer(bootstrap_servers=kafka_bootstrap, acks="all")
        await prod.start()
        try:
            await prod.send_and_wait(topic, value=json.dumps({"ok": True}).encode(), key=b"k1")
        finally:
            await prod.stop()

        cons = AIOKafkaConsumer(
            topic,
            bootstrap_servers=kafka_bootstrap,
            group_id=f"test-grp-{uuid.uuid4().hex[:6]}",
            auto_offset_reset="earliest",
            enable_auto_commit=False,
        )
        await cons.start()
        try:
            rec = await asyncio.wait_for(cons.getone(), timeout=5.0)
            assert json.loads(rec.value.decode("utf-8")) == {"ok": True}
            await cons.commit()
        finally:
            await cons.stop()

    asyncio.run(roundtrip())
