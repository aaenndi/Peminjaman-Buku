import asyncio
import json
import os
import time
import uuid

import aio_pika
import httpx
import pytest
from aio_pika import DeliveryMode, Message

APP_A_URL = os.getenv("TEST_APP_A_URL", "http://app-a:8001")
APP_B_URL = os.getenv("TEST_APP_B_URL", "http://app-b:8002")
RABBITMQ_URL = os.getenv("RABBITMQ_URL", "amqp://eai_user:eai_demo_pass@rabbitmq:5672/")
COMMAND_QUEUE = os.getenv("RABBITMQ_COMMAND_QUEUE", "loan.reserve_copy.command")

USER_A = os.getenv("DEMO_USER_A_USERNAME", "mahasiswa1")
PASS_A = os.getenv("DEMO_USER_A_PASSWORD", "demo-user-a-123")
USER_B = os.getenv("DEMO_OPERATOR_B_USERNAME", "petugas1")
PASS_B = os.getenv("DEMO_OPERATOR_B_PASSWORD", "demo-operator-b-123")


def _login_a(client: httpx.Client) -> str:
    r = client.post(f"{APP_A_URL}/v1/auth/login", json={"username": USER_A, "password": PASS_A})
    assert r.status_code == 200, r.text
    return r.json()["access_token"]


def _login_b(client: httpx.Client) -> str:
    r = client.post(f"{APP_B_URL}/v1/auth/login", json={"username": USER_B, "password": PASS_B})
    assert r.status_code == 200, r.text
    return r.json()["access_token"]


def _wait_for_a_status(client: httpx.Client, tok_a: str, tx_id: str, expected: str, timeout_s: float = 20.0) -> dict:
    deadline = time.time() + timeout_s
    last = {}
    while time.time() < deadline:
        r = client.get(f"{APP_A_URL}/v1/reservations/{tx_id}", headers={"Authorization": f"Bearer {tok_a}"})
        if r.status_code == 200:
            last = r.json()
            if last["reservation"]["status"] == expected:
                return last
        time.sleep(0.75)
    raise AssertionError(f"Timeout menunggu status {expected} di App A untuk {tx_id}. Terakhir: {last}")


def test_integration_happy_path_and_correlation_trace():
    with httpx.Client(timeout=10.0) as client:
        tok_a = _login_a(client)
        tok_b = _login_b(client)

        cat = client.get(f"{APP_A_URL}/v1/books")
        assert cat.status_code == 200 and cat.json()["count"] >= 10

        pre = client.post(
            f"{APP_A_URL}/v1/reservations/precheck",
            headers={"Authorization": f"Bearer {tok_a}"},
            json={"book_id": "BK-003", "requested_copies": 1},
        )
        assert pre.status_code == 200 and pre.json()["grpc_status"] == "OK"

        cr = client.post(
            f"{APP_A_URL}/v1/reservations",
            headers={"Authorization": f"Bearer {tok_a}"},
            json={"book_id": "BK-003", "requested_copies": 1, "notes": "Integration Happy Path"},
        )
        assert cr.status_code == 202
        tx_id = cr.json()["transaction_id"]
        corr_id = cr.json()["correlation_id"]

        det1 = _wait_for_a_status(client, tok_a, tx_id, "RESERVED")
        assert det1["reservation"]["correlation_id"] == corr_id
        assert det1["reservation"]["aggregate_version"] == 1

        loans_b = client.get(
            f"{APP_B_URL}/v1/operator/loans",
            params={"correlation_id": corr_id},
            headers={"Authorization": f"Bearer {tok_b}"},
        )
        assert loans_b.status_code == 200 and len(loans_b.json()) == 1

        upd = client.post(
            f"{APP_B_URL}/v1/operator/loans/{tx_id}/status",
            headers={"Authorization": f"Bearer {tok_b}"},
            json={"status": "READY_FOR_PICKUP", "reason": "Siap di loket integration"},
        )
        assert upd.status_code == 200 and upd.json()["loan"]["aggregate_version"] == 2

        det2 = _wait_for_a_status(client, tok_a, tx_id, "READY_FOR_PICKUP")
        assert det2["reservation"]["aggregate_version"] == 2


def test_integration_rest_empty_search():
    with httpx.Client(timeout=10.0) as client:
        r = client.get(f"{APP_A_URL}/v1/books", params={"q": "TidakAdaBukuSamaSekaliXYZ999"})
        assert r.status_code == 200
        assert r.json()["count"] == 0
        assert r.json()["books"] == []


def test_integration_grpc_deadline_exceeded():
    with httpx.Client(timeout=10.0) as client:
        tok_a = _login_a(client)
        r = client.post(
            f"{APP_A_URL}/v1/reservations/precheck",
            headers={"Authorization": f"Bearer {tok_a}"},
            json={"book_id": "BK-003", "requested_copies": 1, "deadline_ms": 100, "simulate_delay_ms": 1000},
        )
        assert r.status_code == 504
        assert "DEADLINE_EXCEEDED" in r.json()["detail"]


def test_integration_pause_and_resume_worker_b():
    with httpx.Client(timeout=10.0) as client:
        tok_a = _login_a(client)
        tok_b = _login_b(client)

        p = client.post(f"{APP_B_URL}/v1/operator/worker/pause", headers={"Authorization": f"Bearer {tok_b}"})
        assert p.status_code == 200 and p.json()["worker_paused"] is True

        try:
            # REST & gRPC tetap tersedia saat worker paused
            assert client.get(f"{APP_A_URL}/v1/books").status_code == 200
            assert (
                client.post(
                    f"{APP_A_URL}/v1/reservations/precheck",
                    headers={"Authorization": f"Bearer {tok_a}"},
                    json={"book_id": "BK-003", "requested_copies": 1},
                ).status_code
                == 200
            )

            cr = client.post(
                f"{APP_A_URL}/v1/reservations",
                headers={"Authorization": f"Bearer {tok_a}"},
                json={"book_id": "BK-003", "requested_copies": 1, "notes": "Paused worker test"},
            )
            assert cr.status_code == 202
            tx_id = cr.json()["transaction_id"]

            time.sleep(2.0)
            det_pending = client.get(
                f"{APP_A_URL}/v1/reservations/{tx_id}",
                headers={"Authorization": f"Bearer {tok_a}"},
            ).json()
            assert det_pending["reservation"]["status"] == "PENDING"
        finally:
            res = client.post(f"{APP_B_URL}/v1/operator/worker/resume", headers={"Authorization": f"Bearer {tok_b}"})
            assert res.status_code == 200 and res.json()["worker_paused"] is False

        det_done = _wait_for_a_status(client, tok_a, tx_id, "RESERVED")
        assert det_done["reservation"]["aggregate_version"] == 1


def test_integration_duplicate_rabbitmq_command_idempotent():
    tx_id = f"RES-INT-DUP-{uuid.uuid4().hex[:6]}"
    corr_id = str(uuid.uuid4())
    msg_id = str(uuid.uuid4())

    payload = json.dumps(
        {
            "message_id": msg_id,
            "schema_version": "1.0",
            "correlation_id": corr_id,
            "transaction_id": tx_id,
            "occurred_at": "2026-12-09T10:15:00+07:00",
            "command_type": "ReserveCopy",
            "book_id": "BK-004",
            "user_id": USER_A,
            "username": USER_A,
            "requested_copies": 1,
            "notes": "Duplicate RMQ test",
        }
    ).encode("utf-8")

    async def publish_twice():
        conn = await aio_pika.connect_robust(RABBITMQ_URL)
        try:
            ch = await conn.channel(publisher_confirms=True)
            await ch.declare_queue(COMMAND_QUEUE, durable=True)
            for _ in range(2):
                await ch.default_exchange.publish(
                    Message(body=payload, content_type="application/json", delivery_mode=DeliveryMode.PERSISTENT, message_id=msg_id, correlation_id=corr_id),
                    routing_key=COMMAND_QUEUE,
                    mandatory=True,
                )
        finally:
            await conn.close()

    with httpx.Client(timeout=10.0) as client:
        tok_b = _login_b(client)
        books_before = {b["book_id"]: b["available_copies"] for b in client.get(f"{APP_A_URL}/v1/books").json()["books"]}
        asyncio.run(publish_twice())
        time.sleep(2.5)
        books_after = {b["book_id"]: b["available_copies"] for b in client.get(f"{APP_A_URL}/v1/books").json()["books"]}
        loans = client.get(
            f"{APP_B_URL}/v1/operator/loans",
            params={"correlation_id": corr_id},
            headers={"Authorization": f"Bearer {tok_b}"},
        ).json()
        assert len(loans) == 1
        assert books_after["BK-004"] == books_before["BK-004"] - 1


def test_integration_retry_exhausted_failed_queue_and_manual_republish():
    with httpx.Client(timeout=15.0) as client:
        tok_a = _login_a(client)
        tok_b = _login_b(client)

        cr = client.post(
            f"{APP_A_URL}/v1/reservations",
            headers={"Authorization": f"Bearer {tok_a}"},
            json={
                "book_id": "BK-008",
                "requested_copies": 1,
                "notes": "[FORCE_TRANSIENT_ERROR] Uji retry habis integrasi",
            },
        )
        assert cr.status_code == 202
        tx_id = cr.json()["transaction_id"]
        msg_id = cr.json()["message_id"]

        # Tunggu 3 retry berjeda (~3s x 3 = ~9-12s) sampai masuk failed queue
        found = None
        deadline = time.time() + 25.0
        while time.time() < deadline:
            fm = client.get(f"{APP_B_URL}/v1/operator/failed-messages", headers={"Authorization": f"Bearer {tok_b}"}).json()
            for m in fm.get("failed_messages", []):
                if m.get("message_id") == msg_id:
                    found = m
                    break
            if found:
                break
            time.sleep(1.0)

        assert found is not None, "Pesan tidak masuk ke loan.reserve_copy.failed setelah retry habis"
        assert "RETRY_EXHAUSTED" in found["failure_reason"]

        rep = client.post(
            f"{APP_B_URL}/v1/operator/failed-messages/{msg_id}/republish",
            headers={"Authorization": f"Bearer {tok_b}"},
            json={"override_notes": "Dipulihkan operator integrasi", "reset_retry_budget": True},
        )
        assert rep.status_code == 200
        assert rep.json()["proof"] == "TRANSFERRED_WITH_CONFIRM_BEFORE_ACK"

        det = _wait_for_a_status(client, tok_a, tx_id, "RESERVED")
        assert det["reservation"]["status"] == "RESERVED"


def test_integration_kafka_replay_separate_group_and_db():
    with httpx.Client(timeout=15.0) as client:
        tok_a = _login_a(client)
        tok_b = _login_b(client)

        loans_before = len(client.get(f"{APP_B_URL}/v1/operator/loans", headers={"Authorization": f"Bearer {tok_b}"}).json())
        r = client.post(f"{APP_A_URL}/v1/replay", headers={"Authorization": f"Bearer {tok_a}"})
        assert r.status_code == 200
        data = r.json()
        assert data["consumer_group"].startswith("app-a-replay-demo-")
        assert data["replay_db_path"].endswith("app_a_replay_demo.db")
        assert data["events_read"] >= 1
        assert len(data["read_model"]) >= 1

        loans_after = len(client.get(f"{APP_B_URL}/v1/operator/loans", headers={"Authorization": f"Bearer {tok_b}"}).json())
        assert loans_after == loans_before


def test_integration_unauthorized_access():
    with httpx.Client(timeout=10.0) as client:
        tok_a = _login_a(client)
        assert client.post(f"{APP_B_URL}/v1/operator/worker/pause").status_code == 401
        assert (
            client.post(
                f"{APP_B_URL}/v1/operator/worker/pause",
                headers={"Authorization": f"Bearer {tok_a}"},
            ).status_code
            in (401, 403)
        )
        assert client.get(f"{APP_A_URL}/v1/reservations").status_code == 401
