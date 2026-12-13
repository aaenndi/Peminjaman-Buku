from typing import Literal, Optional
from pydantic import BaseModel, Field, field_validator


class LoginRequest(BaseModel):
    username: str = Field(..., min_length=1)
    password: str = Field(..., min_length=1)


class LoginResponse(BaseModel):
    access_token: str
    token_type: str = "bearer"
    username: str
    role: str


class PrecheckRequest(BaseModel):
    book_id: str = Field(..., min_length=1)
    requested_copies: int = Field(default=1, ge=1, le=5)
    deadline_ms: Optional[int] = Field(default=None, ge=1, le=15000)
    simulate_delay_ms: int = Field(default=0, ge=0, le=15000)


class CreateReservationRequest(BaseModel):
    book_id: str = Field(..., min_length=1)
    book_title: Optional[str] = Field(default=None, max_length=250)
    requested_copies: int = Field(default=1, ge=1, le=5)
    notes: str = Field(default="", max_length=300)
    bypass_precheck_block: bool = Field(
        default=False,
        description="Jika true, tetap kirim command ke queue meski pre-check gRPC melaporkan stok 0 (untuk demo validasi transaksional B).",
    )
    deadline_ms: Optional[int] = Field(default=None, ge=1, le=15000)
    simulate_delay_ms: int = Field(default=0, ge=0, le=15000)


class ReservationStatusEvent(BaseModel):
    event_id: str = Field(..., min_length=1)
    schema_version: Literal["1.0"]
    correlation_id: str = Field(..., min_length=1)
    transaction_id: str = Field(..., min_length=1)
    occurred_at: str = Field(..., min_length=1)
    aggregate_version: int = Field(..., ge=1)
    event_type: Literal["reservation.status.changed"]
    status: Literal["RESERVED", "READY_FOR_PICKUP", "PICKED_UP", "REJECTED", "CANCELLED"]
    book_id: str = Field(..., min_length=1)
    book_title: str = ""
    user_id: str = ""
    allocated_copy_code: Optional[str] = None
    reason: str = ""
    updated_by: str = ""

    @field_validator("occurred_at")
    @classmethod
    def check_timezone_aware(cls, val: str) -> str:
        if "Z" not in val and "+" not in val[10:] and "-" not in val[10:]:
            raise ValueError("occurred_at wajib berzona waktu ISO-8601")
        return val
