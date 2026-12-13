import asyncio
import hmac
import sys
from pathlib import Path

import grpc

PROTO_DIR = Path(__file__).resolve().parent / "proto"
if str(PROTO_DIR) not in sys.path:
    sys.path.insert(0, str(PROTO_DIR))

import books_pb2  # type: ignore  # noqa: E402
import books_pb2_grpc  # type: ignore  # noqa: E402
from app.db import get_connection, now_iso  # noqa: E402


class BookAvailabilityServicer(books_pb2_grpc.BookAvailabilityServiceServicer):
    def __init__(self, db_path: str, service_auth_token: str) -> None:
        self.db_path = db_path
        self.service_auth_token = service_auth_token

    async def CheckCopyAvailability(
        self,
        request: books_pb2.CheckCopyAvailabilityRequest,
        context: grpc.aio.ServicerContext,
    ) -> books_pb2.CheckCopyAvailabilityResponse:
        metadata = dict(context.invocation_metadata())
        token = metadata.get("x-service-token", "")
        if not hmac.compare_digest(token, self.service_auth_token):
            await context.abort(
                grpc.StatusCode.UNAUTHENTICATED,
                "x-service-token tidak valid untuk pemanggilan gRPC internal",
            )

        if request.requested_copies <= 0:
            await context.abort(
                grpc.StatusCode.INVALID_ARGUMENT,
                "requested_copies harus lebih besar dari 0",
            )

        delay_ms = min(max(int(request.simulate_delay_ms), 0), 15000)
        if delay_ms > 0:
            await asyncio.sleep(delay_ms / 1000.0)

        conn = get_connection(self.db_path)
        try:
            row = conn.execute(
                "SELECT book_id, title, total_copies, available_copies FROM books WHERE book_id = ?",
                (request.book_id,),
            ).fetchone()
        finally:
            conn.close()

        if row is None:
            await context.abort(
                grpc.StatusCode.NOT_FOUND,
                f"Buku {request.book_id} tidak ditemukan di Aplikasi B",
            )

        available = int(row["available_copies"])
        is_avail = available >= int(request.requested_copies)
        msg = (
            f"Tersedia {available} dari {row['total_copies']} eksemplar (pre-check sesaat)"
            if is_avail
            else f"Eksemplar tidak mencukupi (tersedia {available}, diminta {request.requested_copies})"
        )
        return books_pb2.CheckCopyAvailabilityResponse(
            book_id=row["book_id"],
            title=row["title"],
            total_copies=int(row["total_copies"]),
            available_copies=available,
            is_available=is_avail,
            message=msg,
            checked_at=now_iso(),
            correlation_id=request.correlation_id,
        )


async def start_grpc_server(bind_addr: str, db_path: str, service_auth_token: str) -> grpc.aio.Server:
    server = grpc.aio.server()
    books_pb2_grpc.add_BookAvailabilityServiceServicer_to_server(
        BookAvailabilityServicer(db_path=db_path, service_auth_token=service_auth_token),
        server,
    )
    server.add_insecure_port(bind_addr)
    await server.start()
    return server
