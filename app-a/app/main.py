import asyncio
import hmac
import json
import logging
import uuid
from contextlib import asynccontextmanager
from datetime import datetime
from typing import Optional

import aio_pika
import httpx
from aiokafka.admin import AIOKafkaAdminClient
from fastapi import Depends, FastAPI, HTTPException, Query, status
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse

from app.auth import create_access_token, require_member
from app.config import Settings, get_settings
from app.db import WIB, get_connection, immediate_tx, init_db, init_replay_db, now_iso
from app.grpc_client import check_copy_availability_grpc
from app.replay import run_kafka_replay
from app.runtime import AppARuntime
from app.schemas import CreateReservationRequest, LoginRequest, LoginResponse, PrecheckRequest

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(name)s: %(message)s")

runtime: Optional[AppARuntime] = None


@asynccontextmanager
async def lifespan(app: FastAPI):
    global runtime
    settings = get_settings()
    init_db(settings.app_a_db_path)
    init_replay_db(settings.app_a_replay_db_path)

    runtime = AppARuntime(settings=settings)
    await runtime.start()
    app.state.runtime = runtime
    try:
        yield
    finally:
        await runtime.stop()


app = FastAPI(
    title="Aplikasi A - Reservasi Buku",
    version="1.0.0",
    description="Backend portal reservasi buku mahasiswa (REST ke B, gRPC pre-check ke B, Outbox RabbitMQ, Kafka consumer read model).",
    lifespan=lifespan,
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=[
        "http://localhost:3000",
        "http://127.0.0.1:3000",
    ],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)


@app.get("/health")
async def health(settings: Settings = Depends(get_settings)):
    checks = {"sqlite": False, "rabbitmq": False, "kafka": False, "background": False}
    errors: dict[str, str] = {}

    try:
        conn = get_connection(settings.app_a_db_path)
        conn.execute("SELECT 1").fetchone()
        conn.close()
        checks["sqlite"] = True
    except Exception as exc:
        errors["sqlite"] = str(exc)

    try:
        rmq = await asyncio.wait_for(aio_pika.connect_robust(settings.rabbitmq_url), timeout=3.0)
        await rmq.close()
        checks["rabbitmq"] = True
    except Exception as exc:
        errors["rabbitmq"] = str(exc)

    try:
        admin = AIOKafkaAdminClient(bootstrap_servers=settings.kafka_bootstrap_servers)
        await asyncio.wait_for(admin.start(), timeout=5.0)
        await asyncio.wait_for(admin.list_topics(), timeout=5.0)
        await admin.close()
        checks["kafka"] = True
    except Exception as exc:
        errors["kafka"] = str(exc)

    checks["background"] = runtime.is_healthy() if runtime else False
    if not checks["background"] and runtime:
        if runtime.last_dispatcher_error:
            errors["dispatcher"] = runtime.last_dispatcher_error
        if runtime.last_consumer_error:
            errors["consumer"] = runtime.last_consumer_error

    all_ok = all(checks.values())
    return JSONResponse(
        status_code=200 if all_ok else 503,
        content={
            "service": "app-a",
            "status": "healthy" if all_ok else "degraded",
            "dispatcher_state": runtime.dispatcher_state if runtime else "not_initialized",
            "consumer_state": runtime.consumer_state if runtime else "not_initialized",
            "checks": checks,
            "errors": errors,
        },
    )


@app.post("/v1/auth/login", response_model=LoginResponse)
async def login(body: LoginRequest, settings: Settings = Depends(get_settings)):
    user_ok = hmac.compare_digest(body.username, settings.demo_user_a_username)
    pass_ok = hmac.compare_digest(body.password, settings.demo_user_a_password)
    if not (user_ok and pass_ok):
        raise HTTPException(status_code=status.HTTP_401_UNAUTHORIZED, detail="Username atau password pengguna salah")

    token = create_access_token(
        username=settings.demo_user_a_username,
        role="member",
        secret_key=settings.auth_secret_key,
    )
    return LoginResponse(access_token=token, username=settings.demo_user_a_username, role="member")


@app.get("/v1/books")
async def get_catalog_books(
    q: Optional[str] = Query(default=None),
    timeout_ms: Optional[int] = Query(default=None, ge=50, le=15000),
    settings: Settings = Depends(get_settings),
):
    correlation_id = str(uuid.uuid4())
    timeout_sec = (timeout_ms / 1000.0) if timeout_ms is not None else settings.rest_timeout_seconds
    params = {"q": q} if q else {}
    headers = {
        "X-Service-Token": settings.service_auth_token,
        "X-Correlation-Id": correlation_id,
    }
    url = f"{settings.app_b_base_url.rstrip('/')}/v1/books"
    try:
        async with httpx.AsyncClient(timeout=timeout_sec) as client:
            resp = await client.get(url, params=params, headers=headers)
    except httpx.TimeoutException as exc:
        raise HTTPException(
            status_code=504,
            detail=f"REST timeout ({timeout_sec:.2f}s) saat mengambil katalog dari Aplikasi B",
        ) from exc
    except httpx.RequestError as exc:
        raise HTTPException(
            status_code=503,
            detail=f"Aplikasi B tidak tersedia saat mengambil katalog REST: {exc}",
        ) from exc

    if resp.status_code != 200:
        raise HTTPException(
            status_code=502,
            detail=f"Respons tidak valid dari REST Aplikasi B (HTTP {resp.status_code}): {resp.text[:200]}",
        )

    try:
        books = resp.json()
    except ValueError as exc:
        raise HTTPException(status_code=502, detail="Payload JSON katalog dari Aplikasi B tidak valid") from exc

    if not isinstance(books, list):
        raise HTTPException(status_code=502, detail="Format daftar buku dari Aplikasi B harus berupa array JSON")

    return {"correlation_id": correlation_id, "count": len(books), "books": books}


@app.post("/v1/reservations/precheck")
async def precheck_book_availability(
    body: PrecheckRequest,
    _user: dict = Depends(require_member),
    settings: Settings = Depends(get_settings),
):
    correlation_id = str(uuid.uuid4())
    deadline_sec = (
        (body.deadline_ms / 1000.0) if body.deadline_ms is not None else settings.grpc_deadline_seconds
    )
    return await check_copy_availability_grpc(
        target=settings.app_b_grpc_target,
        service_auth_token=settings.service_auth_token,
        book_id=body.book_id,
        requested_copies=body.requested_copies,
        correlation_id=correlation_id,
        deadline_seconds=deadline_sec,
        simulate_delay_ms=body.simulate_delay_ms,
    )


@app.post("/v1/reservations", status_code=status.HTTP_202_ACCEPTED)
async def create_reservation(
    body: CreateReservationRequest,
    user: dict = Depends(require_member),
    settings: Settings = Depends(get_settings),
):
    correlation_id = str(uuid.uuid4())
    deadline_sec = (
        (body.deadline_ms / 1000.0) if body.deadline_ms is not None else settings.grpc_deadline_seconds
    )

    # Langkah 2: Pre-check unary gRPC ke Aplikasi B (memakai deadline)
    precheck = await check_copy_availability_grpc(
        target=settings.app_b_grpc_target,
        service_auth_token=settings.service_auth_token,
        book_id=body.book_id,
        requested_copies=body.requested_copies,
        correlation_id=correlation_id,
        deadline_seconds=deadline_sec,
        simulate_delay_ms=body.simulate_delay_ms,
    )

    if not precheck["is_available"] and not body.bypass_precheck_block:
        raise HTTPException(
            status_code=409,
            detail=f"Pre-check gRPC: {precheck['message']} (centang 'Lewati blok pre-check' hanya jika ingin menguji penolakan transaksional di B)",
        )

    tx_id = f"RES-{datetime.now(WIB).strftime('%Y%m%d-%H%M%S')}-{uuid.uuid4().hex[:6].upper()}"
    msg_id = str(uuid.uuid4())
    ts = now_iso()
    book_title = body.book_title or precheck["title"]

    command_payload = {
        "message_id": msg_id,
        "schema_version": "1.0",
        "correlation_id": correlation_id,
        "transaction_id": tx_id,
        "occurred_at": ts,
        "command_type": "ReserveCopy",
        "book_id": body.book_id,
        "user_id": user["sub"],
        "username": user["sub"],
        "requested_copies": body.requested_copies,
        "notes": body.notes,
    }

    # Langkah 3: Simpan transaksi PENDING + outbox command dalam 1 transaksi DB A
    conn = get_connection(settings.app_a_db_path)
    try:
        with immediate_tx(conn):
            conn.execute(
                """
                INSERT INTO reservations (
                    transaction_id, correlation_id, user_id, username, book_id, book_title,
                    requested_copies, allocated_copy_code, status, reason, aggregate_version,
                    notes, created_at, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, NULL, 'PENDING', ?, 0, ?, ?, ?)
                """,
                (
                    tx_id,
                    correlation_id,
                    user["sub"],
                    user["sub"],
                    body.book_id,
                    book_title,
                    body.requested_copies,
                    "Menunggu pemrosesan command ReserveCopy oleh Layanan Peminjaman (Aplikasi B)",
                    body.notes,
                    ts,
                    ts,
                ),
            )
            conn.execute(
                """
                INSERT INTO reservation_timeline (
                    transaction_id, correlation_id, event_id, aggregate_version, status, note, occurred_at
                ) VALUES (?, ?, NULL, 0, 'PENDING', ?, ?)
                """,
                (
                    tx_id,
                    correlation_id,
                    f"Permintaan disimpan (pre-check gRPC: {precheck['available_copies']} tersedia). Menunggu worker B.",
                    ts,
                ),
            )
            conn.execute(
                """
                INSERT INTO outbox_commands (
                    message_id, transaction_id, correlation_id, command_type, payload_json, status, created_at
                ) VALUES (?, ?, ?, 'ReserveCopy', ?, 'PENDING', ?)
                """,
                (msg_id, tx_id, correlation_id, json.dumps(command_payload), ts),
            )
    finally:
        conn.close()

    return {
        "transaction_id": tx_id,
        "correlation_id": correlation_id,
        "message_id": msg_id,
        "status": "PENDING",
        "precheck": precheck,
        "message": "Permintaan reservasi diterima (202 Accepted) dan command masuk ke outbox.",
    }


@app.get("/v1/reservations")
async def list_reservations(
    user: dict = Depends(require_member),
    settings: Settings = Depends(get_settings),
):
    conn = get_connection(settings.app_a_db_path)
    try:
        rows = conn.execute(
            """
            SELECT r.*,
                   (SELECT o.status FROM outbox_commands o WHERE o.transaction_id = r.transaction_id ORDER BY o.created_at DESC LIMIT 1) AS outbox_status
            FROM reservations r
            WHERE r.user_id = ?
            ORDER BY r.created_at DESC
            """,
            (user["sub"],),
        ).fetchall()
        return [dict(r) for r in rows]
    finally:
        conn.close()


@app.get("/v1/reservations/{transaction_id}")
async def get_reservation_detail(
    transaction_id: str,
    user: dict = Depends(require_member),
    settings: Settings = Depends(get_settings),
):
    conn = get_connection(settings.app_a_db_path)
    try:
        res = conn.execute(
            "SELECT * FROM reservations WHERE transaction_id = ? AND user_id = ?",
            (transaction_id, user["sub"]),
        ).fetchone()
        if res is None:
            raise HTTPException(status_code=404, detail="Transaksi reservasi tidak ditemukan")
        timeline = conn.execute(
            """
            SELECT id, event_id, aggregate_version, status, note, occurred_at
            FROM reservation_timeline
            WHERE transaction_id = ?
            ORDER BY id ASC
            """,
            (transaction_id,),
        ).fetchall()
        outbox = conn.execute(
            """
            SELECT message_id, command_type, status, attempts, last_error, created_at, sent_at
            FROM outbox_commands
            WHERE transaction_id = ?
            """,
            (transaction_id,),
        ).fetchall()
        return {
            "reservation": dict(res),
            "timeline": [dict(t) for t in timeline],
            "outbox_commands": [dict(o) for o in outbox],
        }
    finally:
        conn.close()


@app.post("/v1/replay")
async def trigger_kafka_replay(
    _user: dict = Depends(require_member),
    settings: Settings = Depends(get_settings),
):
    return await run_kafka_replay(
        bootstrap_servers=settings.kafka_bootstrap_servers,
        topic=settings.kafka_topic_reservation_status,
        replay_db_path=settings.app_a_replay_db_path,
    )


@app.get("/v1/replay/latest")
async def get_latest_replay(
    _user: dict = Depends(require_member),
    settings: Settings = Depends(get_settings),
):
    init_replay_db(settings.app_a_replay_db_path)
    conn = get_connection(settings.app_a_replay_db_path)
    try:
        run = conn.execute("SELECT * FROM replay_runs ORDER BY created_at DESC LIMIT 1").fetchone()
        if run is None:
            return {"last_run": None, "read_model": [], "timeline": []}
        rm = conn.execute("SELECT * FROM replay_read_model ORDER BY updated_at DESC").fetchall()
        tl = conn.execute(
            "SELECT * FROM replay_timeline WHERE run_id = ? ORDER BY id ASC",
            (run["run_id"],),
        ).fetchall()
        return {
            "last_run": dict(run),
            "read_model": [dict(r) for r in rm],
            "timeline": [dict(t) for t in tl],
        }
    finally:
        conn.close()
