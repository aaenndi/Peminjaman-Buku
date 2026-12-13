import json
import uuid
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from app.auth import create_access_token
from app.config import get_settings
from app.db import get_connection, init_db
from app.main import app
from app.processor import process_reserve_copy_command, update_loan_status


def _cmd_json(
    message_id: str,
    transaction_id: str,
    book_id: str = "BK-001",
    requested_copies: int = 1,
    notes: str = "",
) -> str:
    return json.dumps(
        {
            "message_id": message_id,
            "schema_version": "1.0",
            "correlation_id": str(uuid.uuid4()),
            "transaction_id": transaction_id,
            "occurred_at": "2026-12-09T10:00:00+07:00",
            "command_type": "ReserveCopy",
            "book_id": book_id,
            "user_id": "mahasiswa1",
            "username": "mahasiswa1",
            "requested_copies": requested_copies,
            "notes": notes,
        }
    )


def test_worker_idempotency_duplicate_message_id(tmp_path: Path):
    db_path = str(tmp_path / "b.db")
    init_db(db_path)

    msg_id = str(uuid.uuid4())
    raw = _cmd_json(msg_id, "RES-DUP-1", book_id="BK-001", requested_copies=1)

    res1 = process_reserve_copy_command(db_path, raw, 0, 3, "reservation.status.changed")
    res2 = process_reserve_copy_command(db_path, raw, 0, 3, "reservation.status.changed")

    assert res1.outcome == "COMMITTED"
    assert res2.outcome == "DUPLICATE"

    conn = get_connection(db_path)
    try:
        book = conn.execute("SELECT total_copies, available_copies FROM books WHERE book_id = 'BK-001'").fetchone()
        assert book["available_copies"] == book["total_copies"] - 1
        loans_cnt = conn.execute("SELECT COUNT(*) FROM loans").fetchone()[0]
        events_cnt = conn.execute("SELECT COUNT(*) FROM outbox_events").fetchone()[0]
        assert loans_cnt == 1
        assert events_cnt == 1
    finally:
        conn.close()


def test_worker_transactional_stock_validation_rejects_out_of_stock(tmp_path: Path):
    db_path = str(tmp_path / "b.db")
    init_db(db_path)

    # BK-015 memiliki available_copies = 0 (simulasi pre-check dilewati / race condition)
    raw = _cmd_json(str(uuid.uuid4()), "RES-OOS-1", book_id="BK-015", requested_copies=1)
    res = process_reserve_copy_command(db_path, raw, 0, 3, "reservation.status.changed")

    assert res.outcome == "COMMITTED"
    assert "REJECTED" in res.detail

    conn = get_connection(db_path)
    try:
        loan = conn.execute("SELECT status, allocated_copy_code FROM loans WHERE transaction_id = 'RES-OOS-1'").fetchone()
        ev = conn.execute("SELECT payload_json FROM outbox_events WHERE transaction_id = 'RES-OOS-1'").fetchone()
        assert loan["status"] == "REJECTED"
        assert loan["allocated_copy_code"] is None
        assert json.loads(ev["payload_json"])["status"] == "REJECTED"
    finally:
        conn.close()


def test_persisted_retry_counter_and_exhaustion(tmp_path: Path):
    db_path = str(tmp_path / "b.db")
    init_db(db_path)

    msg_id = str(uuid.uuid4())
    raw = _cmd_json(msg_id, "RES-RETRY-1", notes="[FORCE_TRANSIENT_ERROR] uji retry")

    # Simulasikan pesan datang dengan header retry 0 berulang kali (seolah restart worker / header tidak dipercaya)
    r1 = process_reserve_copy_command(db_path, raw, 0, 3, "reservation.status.changed")
    r2 = process_reserve_copy_command(db_path, raw, 0, 3, "reservation.status.changed")
    r3 = process_reserve_copy_command(db_path, raw, 0, 3, "reservation.status.changed")
    r4 = process_reserve_copy_command(db_path, raw, 0, 3, "reservation.status.changed")

    assert (r1.outcome, r1.attempt_count) == ("RETRY", 1)
    assert (r2.outcome, r2.attempt_count) == ("RETRY", 2)
    assert (r3.outcome, r3.attempt_count) == ("RETRY", 3)
    assert r4.outcome == "FAILED_EXHAUSTED"

    conn = get_connection(db_path)
    try:
        row = conn.execute("SELECT attempt_count FROM command_retries WHERE message_id = ?", (msg_id,)).fetchone()
        assert int(row["attempt_count"]) == 4
    finally:
        conn.close()


def test_invalid_contract_payload_goes_failed_permanent(tmp_path: Path):
    db_path = str(tmp_path / "b.db")
    init_db(db_path)

    res = process_reserve_copy_command(db_path, '{"command_type": "Unknown"}', 0, 3, "reservation.status.changed")
    assert res.outcome == "FAILED_PERMANENT"
    assert "INVALID_CONTRACT" in res.detail


def test_operator_status_transitions_increment_version_and_release_on_reject(tmp_path: Path):
    db_path = str(tmp_path / "b.db")
    init_db(db_path)

    raw = _cmd_json(str(uuid.uuid4()), "RES-FLOW-1", book_id="BK-002", requested_copies=1)
    process_reserve_copy_command(db_path, raw, 0, 3, "reservation.status.changed")

    l2 = update_loan_status(db_path, "RES-FLOW-1", "READY_FOR_PICKUP", "Siap di loket", "petugas1", "reservation.status.changed")
    l3 = update_loan_status(db_path, "RES-FLOW-1", "PICKED_UP", "Sudah diambil", "petugas1", "reservation.status.changed")
    assert l2["aggregate_version"] == 2
    assert l3["aggregate_version"] == 3
    assert l3["status"] == "PICKED_UP"

    with pytest.raises(ValueError):
        update_loan_status(db_path, "RES-FLOW-1", "READY_FOR_PICKUP", "Mundur", "petugas1", "reservation.status.changed")

    # Uji penolakan setelah RESERVED mengembalikan eksemplar
    raw_rej = _cmd_json(str(uuid.uuid4()), "RES-REJ-1", book_id="BK-002", requested_copies=1)
    process_reserve_copy_command(db_path, raw_rej, 0, 3, "reservation.status.changed")
    conn = get_connection(db_path)
    avail_after_reserve = conn.execute("SELECT available_copies FROM books WHERE book_id = 'BK-002'").fetchone()[0]
    conn.close()

    update_loan_status(db_path, "RES-REJ-1", "REJECTED", "Dibatalkan", "petugas1", "reservation.status.changed")
    conn = get_connection(db_path)
    avail_after_reject = conn.execute("SELECT available_copies FROM books WHERE book_id = 'BK-002'").fetchone()[0]
    conn.close()
    assert avail_after_reject == avail_after_reserve + 1


def test_app_b_auth_and_role_enforcement(tmp_path: Path, monkeypatch):
    monkeypatch.setenv("APP_B_DB_PATH", str(tmp_path / "api_b.db"))
    get_settings.cache_clear()
    settings = get_settings()
    init_db(settings.app_b_db_path)

    client = TestClient(app)
    assert client.get("/v1/books").status_code == 401
    assert client.post("/v1/operator/worker/pause").status_code == 401

    member_token = create_access_token("mahasiswa1", "member", settings.auth_secret_key)
    resp_forbidden = client.post(
        "/v1/operator/worker/pause",
        headers={"Authorization": f"Bearer {member_token}"},
    )
    assert resp_forbidden.status_code == 403
    get_settings.cache_clear()
