import json
from pathlib import Path

import pytest
from pydantic import BaseModel, Field, ValidationError, field_validator
from typing import Literal, Optional


class ContractReserveCopy(BaseModel):
    message_id: str = Field(..., min_length=1)
    schema_version: Literal["1.0"]
    correlation_id: str = Field(..., min_length=1)
    transaction_id: str = Field(..., min_length=1)
    occurred_at: str = Field(..., min_length=1)
    command_type: Literal["ReserveCopy"]
    book_id: str = Field(..., min_length=1)
    user_id: str = Field(..., min_length=1)
    username: str = Field(..., min_length=1)
    requested_copies: int = Field(..., ge=1, le=5)
    notes: str = ""

    @field_validator("occurred_at")
    @classmethod
    def check_tz(cls, v: str) -> str:
        if "Z" not in v and "+" not in v[10:] and "-" not in v[10:]:
            raise ValueError("occurred_at harus berzona waktu")
        return v


class ContractStatusEvent(BaseModel):
    event_id: str = Field(..., min_length=1)
    schema_version: Literal["1.0"]
    correlation_id: str = Field(..., min_length=1)
    transaction_id: str = Field(..., min_length=1)
    occurred_at: str = Field(..., min_length=1)
    aggregate_version: int = Field(..., ge=1)
    event_type: Literal["reservation.status.changed"]
    status: Literal["RESERVED", "READY_FOR_PICKUP", "PICKED_UP", "REJECTED", "CANCELLED"]
    book_id: str = Field(..., min_length=1)
    allocated_copy_code: Optional[str] = None

    @field_validator("occurred_at")
    @classmethod
    def check_tz(cls, v: str) -> str:
        if "Z" not in v and "+" not in v[10:] and "-" not in v[10:]:
            raise ValueError("occurred_at harus berzona waktu")
        return v


def _contracts_dir() -> Path:
    in_container = Path("/app/contracts")
    if in_container.exists():
        return in_container
    return Path(__file__).resolve().parents[2] / "contracts"


def test_reserve_copy_command_contract_valid_and_invalid():
    valid = ContractReserveCopy.model_validate(
        {
            "message_id": "m-1",
            "schema_version": "1.0",
            "correlation_id": "c-1",
            "transaction_id": "RES-1",
            "occurred_at": "2026-12-09T10:00:00+07:00",
            "command_type": "ReserveCopy",
            "book_id": "BK-001",
            "user_id": "mahasiswa1",
            "username": "mahasiswa1",
            "requested_copies": 1,
        }
    )
    assert valid.command_type == "ReserveCopy"

    with pytest.raises(ValidationError):
        ContractReserveCopy.model_validate(
            {
                "message_id": "m-2",
                "schema_version": "1.0",
                "correlation_id": "c-2",
                "transaction_id": "RES-2",
                "occurred_at": "2026-12-09T10:00:00",  # missing timezone
                "command_type": "ReserveCopy",
                "book_id": "BK-001",
                "user_id": "mahasiswa1",
                "username": "mahasiswa1",
                "requested_copies": 0,  # invalid <= 0
            }
        )


def test_reservation_status_event_contract_valid_and_invalid():
    ev = ContractStatusEvent.model_validate(
        {
            "event_id": "e-1",
            "schema_version": "1.0",
            "correlation_id": "c-1",
            "transaction_id": "RES-1",
            "occurred_at": "2026-12-09T10:00:02+07:00",
            "aggregate_version": 1,
            "event_type": "reservation.status.changed",
            "status": "RESERVED",
            "book_id": "BK-001",
            "allocated_copy_code": "BK-001-C1",
        }
    )
    assert ev.aggregate_version == 1

    with pytest.raises(ValidationError):
        ContractStatusEvent.model_validate(
            {
                "event_id": "e-2",
                "schema_version": "1.0",
                "correlation_id": "c-2",
                "transaction_id": "RES-2",
                "occurred_at": "2026-12-09T10:00:02Z",
                "aggregate_version": 0,  # invalid version < 1
                "event_type": "reservation.status.changed",
                "status": "UNKNOWN",
                "book_id": "BK-001",
            }
        )


def test_proto_and_asyncapi_contracts_exist_and_consistent():
    cdir = _contracts_dir()
    proto_text = (cdir / "books.proto").read_text(encoding="utf-8")
    assert "rpc CheckCopyAvailability" in proto_text

    asyncapi_text = (cdir / "asyncapi.yaml").read_text(encoding="utf-8")
    for name in (
        "loan.reserve_copy.command",
        "loan.reserve_copy.retry",
        "loan.reserve_copy.failed",
        "reservation.status.changed",
    ):
        assert name in asyncapi_text

    msg_doc = (cdir / "messaging.md").read_text(encoding="utf-8")
    assert "transaction_id" in msg_doc and "aggregate_version" in msg_doc


def test_openapi_contracts_match_routes():
    cdir = _contracts_dir()
    spec_a = json.loads((cdir / "openapi-app-a.json").read_text(encoding="utf-8"))
    spec_b = json.loads((cdir / "openapi-app-b.json").read_text(encoding="utf-8"))

    assert "/v1/books" in spec_a["paths"]
    assert "/v1/reservations" in spec_a["paths"]
    assert "/v1/reservations/precheck" in spec_a["paths"]
    assert "/v1/replay" in spec_a["paths"]

    assert "/v1/books" in spec_b["paths"]
    assert "/v1/operator/worker/pause" in spec_b["paths"]
    assert "/v1/operator/failed-messages/{message_id}/republish" in spec_b["paths"]
