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


class BookOut(BaseModel):
    book_id: str
    isbn: str
    title: str
    author: str
    category: str
    shelf_location: str
    total_copies: int
    available_copies: int
    updated_at: str


class ReserveCopyCommand(BaseModel):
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
    def check_timezone_aware(cls, val: str) -> str:
        if "Z" not in val and "+" not in val[10:] and "-" not in val[10:]:
            raise ValueError("occurred_at wajib berzona waktu ISO-8601")
        return val


class UpdateLoanStatusRequest(BaseModel):
    status: Literal["READY_FOR_PICKUP", "PICKED_UP", "REJECTED"]
    reason: str = Field(default="", max_length=300)


class RepublishFailedRequest(BaseModel):
    override_notes: Optional[str] = Field(default=None, max_length=300)
    reset_retry_budget: bool = True
