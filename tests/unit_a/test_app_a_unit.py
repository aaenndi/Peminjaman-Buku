import json
import uuid
from pathlib import Path

import httpx
from fastapi.testclient import TestClient

from app.auth import create_access_token
from app.config import get_settings
from app.db import get_connection, init_db
from app.event_processor import apply_status_event
from app.main import app


def _event_json(
    event_id: str,
    tx_id: str,
    version: int,
    status: str,
    copy_code: str = "BK-001-C1",
) -> str:
    return json.dumps(
        {
            "event_id": event_id,
            "schema_version": "1.0",
            "correlation_id": str(uuid.uuid4()),
            "transaction_id": tx_id,
            "occurred_at": "2026-12-09T10:05:00+07:00",
            "aggregate_version": version,
            "event_type": "reservation.status.changed",
            "status": status,
            "book_id": "BK-001",
            "book_title": "Enterprise Integration Patterns",
            "user_id": "mahasiswa1",
            "allocated_copy_code": copy_code,
            "reason": f"Update ke {status}",
            "updated_by": "petugas1",
        }
    )


def test_version_guard_ignores_stale_event(tmp_path: Path):
    db_path = str(tmp_path / "a.db")
    init_db(db_path)

    r_v2 = apply_status_event(db_path, _event_json("ev-2", "RES-VG-1", 2, "READY_FOR_PICKUP"))
    r_v1_stale = apply_status_event(db_path, _event_json("ev-1", "RES-VG-1", 1, "RESERVED"))

    assert r_v2.outcome in ("APPLIED", "APPLIED_WITH_GAP")
    assert r_v1_stale.outcome == "STALE_IGNORED"

    conn = get_connection(db_path)
    try:
        row = conn.execute("SELECT status, aggregate_version FROM reservations WHERE transaction_id = 'RES-VG-1'").fetchone()
        assert row["status"] == "READY_FOR_PICKUP"
        assert int(row["aggregate_version"]) == 2
        tl = conn.execute("SELECT status FROM reservation_timeline WHERE transaction_id = 'RES-VG-1' ORDER BY id ASC").fetchall()
        assert [t["status"] for t in tl][-1] == "IGNORED_STALE_VERSION"
    finally:
        conn.close()


def test_version_gap_detection_and_late_arrival_guard(tmp_path: Path):
    db_path = str(tmp_path / "a.db")
    init_db(db_path)

    r1 = apply_status_event(db_path, _event_json("ev-g1", "RES-GAP-1", 1, "RESERVED"))
    r3 = apply_status_event(db_path, _event_json("ev-g3", "RES-GAP-1", 3, "PICKED_UP"))
    r2_late = apply_status_event(db_path, _event_json("ev-g2", "RES-GAP-1", 2, "READY_FOR_PICKUP"))

    assert r1.outcome == "APPLIED"
    assert r3.outcome == "APPLIED_WITH_GAP"
    assert r2_late.outcome == "STALE_IGNORED"

    conn = get_connection(db_path)
    try:
        row = conn.execute("SELECT status, aggregate_version FROM reservations WHERE transaction_id = 'RES-GAP-1'").fetchone()
        assert row["status"] == "PICKED_UP"
        assert int(row["aggregate_version"]) == 3
        tl_statuses = [
            t["status"]
            for t in conn.execute("SELECT status FROM reservation_timeline WHERE transaction_id = 'RES-GAP-1' ORDER BY id ASC").fetchall()
        ]
        assert "VERSION_GAP_DETECTED" in tl_statuses
        assert "IGNORED_STALE_VERSION" in tl_statuses
    finally:
        conn.close()


def test_event_inbox_deduplication(tmp_path: Path):
    db_path = str(tmp_path / "a.db")
    init_db(db_path)

    ev_id = str(uuid.uuid4())
    raw = _event_json(ev_id, "RES-EVDUP-1", 1, "RESERVED")
    first = apply_status_event(db_path, raw)
    second = apply_status_event(db_path, raw)

    assert first.outcome == "APPLIED"
    assert second.outcome == "DUPLICATE"


def test_rest_catalog_handles_b_unavailable_and_timeout(tmp_path: Path, monkeypatch):
    monkeypatch.setenv("APP_A_DB_PATH", str(tmp_path / "api_a.db"))
    get_settings.cache_clear()
    init_db(str(tmp_path / "api_a.db"))

    async def fake_connect_error(self, *args, **kwargs):
        raise httpx.ConnectError("Connection refused")

    async def fake_timeout(self, *args, **kwargs):
        raise httpx.ReadTimeout("Timed out")

    client = TestClient(app)

    monkeypatch.setattr(httpx.AsyncClient, "get", fake_connect_error)
    resp_down = client.get("/v1/books")
    assert resp_down.status_code == 503

    monkeypatch.setattr(httpx.AsyncClient, "get", fake_timeout)
    resp_timeout = client.get("/v1/books")
    assert resp_timeout.status_code == 504
    get_settings.cache_clear()


def test_app_a_auth_enforces_member_role(tmp_path: Path, monkeypatch):
    monkeypatch.setenv("APP_A_DB_PATH", str(tmp_path / "api_a_auth.db"))
    get_settings.cache_clear()
    settings = get_settings()
    init_db(settings.app_a_db_path)

    client = TestClient(app)
    assert client.get("/v1/reservations").status_code == 401

    operator_token = create_access_token("petugas1", "operator", settings.auth_secret_key)
    resp = client.get(
        "/v1/reservations",
        headers={"Authorization": f"Bearer {operator_token}"},
    )
    assert resp.status_code == 403
    get_settings.cache_clear()
