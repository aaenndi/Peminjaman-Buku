import sys
from pathlib import Path

import grpc
from fastapi import HTTPException

PROTO_DIR = Path(__file__).resolve().parent / "proto"
if str(PROTO_DIR) not in sys.path:
    sys.path.insert(0, str(PROTO_DIR))

import books_pb2  # type: ignore  # noqa: E402
import books_pb2_grpc  # type: ignore  # noqa: E402


async def check_copy_availability_grpc(
    target: str,
    service_auth_token: str,
    book_id: str,
    requested_copies: int,
    correlation_id: str,
    deadline_seconds: float,
    simulate_delay_ms: int = 0,
) -> dict:
    async with grpc.aio.insecure_channel(target) as channel:
        stub = books_pb2_grpc.BookAvailabilityServiceStub(channel)
        request = books_pb2.CheckCopyAvailabilityRequest(
            book_id=book_id,
            requested_copies=requested_copies,
            correlation_id=correlation_id,
            simulate_delay_ms=simulate_delay_ms,
        )
        metadata = (
            ("x-service-token", service_auth_token),
            ("x-correlation-id", correlation_id),
        )
        try:
            resp = await stub.CheckCopyAvailability(
                request,
                timeout=deadline_seconds,
                metadata=metadata,
            )
            return {
                "book_id": resp.book_id,
                "title": resp.title,
                "total_copies": resp.total_copies,
                "available_copies": resp.available_copies,
                "is_available": resp.is_available,
                "message": resp.message,
                "checked_at": resp.checked_at,
                "correlation_id": resp.correlation_id,
                "grpc_status": "OK",
            }
        except grpc.aio.AioRpcError as exc:
            code = exc.code()
            detail = exc.details() or str(code)
            if code == grpc.StatusCode.DEADLINE_EXCEEDED:
                raise HTTPException(
                    status_code=504,
                    detail=f"gRPC DEADLINE_EXCEEDED ({deadline_seconds:.2f}s): {detail}",
                ) from exc
            if code == grpc.StatusCode.NOT_FOUND:
                raise HTTPException(
                    status_code=404,
                    detail=f"gRPC NOT_FOUND: {detail}",
                ) from exc
            if code == grpc.StatusCode.INVALID_ARGUMENT:
                raise HTTPException(
                    status_code=400,
                    detail=f"gRPC INVALID_ARGUMENT: {detail}",
                ) from exc
            if code == grpc.StatusCode.UNAUTHENTICATED:
                raise HTTPException(
                    status_code=502,
                    detail=f"gRPC UNAUTHENTICATED: {detail}",
                ) from exc
            raise HTTPException(
                status_code=503,
                detail=f"gRPC {code.name}: Layanan pre-check Aplikasi B tidak tersedia ({detail})",
            ) from exc
