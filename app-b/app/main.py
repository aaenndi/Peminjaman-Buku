import asyncio
import hmac
import json
import logging
from contextlib import asynccontextmanager
from typing import Optional
from urllib.parse import quote

import aio_pika
import httpx
from aiokafka.admin import AIOKafkaAdminClient
from fastapi import Depends, FastAPI, HTTPException, Query, status
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse

from app.auth import create_access_token, require_operator, require_service_or_operator
from app.config import Settings, get_settings
from app.db import get_connection, init_db
from app.grpc_server import start_grpc_server
from app.processor import update_loan_status
from app.schemas import (
    BookOut,
    LoginRequest,
    LoginResponse,
    RepublishFailedRequest,
    UpdateLoanStatusRequest,
)
from app.worker import AppBRuntime

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(name)s: %(message)s")

runtime: Optional[AppBRuntime] = None


@asynccontextmanager
async def lifespan(app: FastAPI):
    global runtime
    settings = get_settings()
    init_db(settings.app_b_db_path)

    grpc_server = await start_grpc_server(
        bind_addr=settings.grpc_bind_addr,
        db_path=settings.app_b_db_path,
        service_auth_token=settings.service_auth_token,
    )
    runtime = AppBRuntime(settings=settings)
    await runtime.start()
    app.state.runtime = runtime
    try:
        yield
    finally:
        await runtime.stop()
        await grpc_server.stop(grace=2)


app = FastAPI(
    title="Aplikasi B - Layanan Peminjaman",
    version="1.0.0",
    description="Backend layanan peminjaman buku (REST katalog, gRPC pre-check, RabbitMQ worker, Kafka outbox event).",
    lifespan=lifespan,
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=[
        "http://localhost:3001",
        "http://127.0.0.1:3001",
    ],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)


@app.get("/health")
async def health(settings: Settings = Depends(get_settings)):
    checks = {"sqlite": False, "rabbitmq": False, "kafka": False, "worker": False}
    errors: dict[str, str] = {}

    try:
        conn = get_connection(settings.app_b_db_path)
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

    worker_state = runtime.worker_state if runtime else "not_initialized"
    dispatcher_state = runtime.dispatcher_state if runtime else "not_initialized"
    checks["worker"] = runtime.is_worker_healthy() if runtime else False
    if not checks["worker"] and runtime:
        if runtime.last_worker_error:
            errors["worker"] = runtime.last_worker_error
        if runtime.last_dispatcher_error:
            errors["dispatcher"] = runtime.last_dispatcher_error

    all_ok = all(checks.values())
    status_label = "paused" if (all_ok and worker_state == "paused") else ("healthy" if all_ok else "degraded")
    return JSONResponse(
        status_code=200 if all_ok else 503,
        content={
            "service": "app-b",
            "status": status_label,
            "api_status": "healthy" if checks["sqlite"] else "degraded",
            "worker_state": worker_state,
            "dispatcher_state": dispatcher_state,
            "checks": checks,
            "errors": errors,
        },
    )


@app.post("/v1/auth/login", response_model=LoginResponse)
async def login(body: LoginRequest, settings: Settings = Depends(get_settings)):
    user_ok = hmac.compare_digest(body.username, settings.demo_operator_b_username)
    pass_ok = hmac.compare_digest(body.password, settings.demo_operator_b_password)
    if not (user_ok and pass_ok):
        raise HTTPException(status_code=status.HTTP_401_UNAUTHORIZED, detail="Username atau password operator salah")

    token = create_access_token(
        username=settings.demo_operator_b_username,
        role="operator",
        secret_key=settings.auth_secret_key,
    )
    return LoginResponse(access_token=token, username=settings.demo_operator_b_username, role="operator")


@app.get("/v1/books", response_model=list[BookOut])
async def list_books(
    q: Optional[str] = Query(default=None),
    _caller: dict = Depends(require_service_or_operator),
    settings: Settings = Depends(get_settings),
):
    conn = get_connection(settings.app_b_db_path)
    try:
        if q:
            like_q = f"%{q.strip()}%"
            rows = conn.execute(
                """
                SELECT book_id, isbn, title, author, category, shelf_location, total_copies, available_copies, updated_at
                FROM books
                WHERE title LIKE ? OR author LIKE ? OR book_id LIKE ? OR category LIKE ?
                ORDER BY book_id ASC
                """,
                (like_q, like_q, like_q, like_q),
            ).fetchall()
        else:
            rows = conn.execute(
                """
                SELECT book_id, isbn, title, author, category, shelf_location, total_copies, available_copies, updated_at
                FROM books
                ORDER BY book_id ASC
                """
            ).fetchall()
        return [dict(r) for r in rows]
    finally:
        conn.close()


@app.get("/v1/operator/summary")
async def operator_summary(
    _op: dict = Depends(require_operator),
    settings: Settings = Depends(get_settings),
):
    conn = get_connection(settings.app_b_db_path)
    try:
        book_stats = conn.execute(
            "SELECT COUNT(*) AS total_titles, COALESCE(SUM(total_copies), 0) AS total_copies, COALESCE(SUM(available_copies), 0) AS available_copies FROM books"
        ).fetchone()
        loan_rows = conn.execute(
            "SELECT status, COUNT(*) AS cnt FROM loans GROUP BY status"
        ).fetchall()
        outbox_pending = conn.execute(
            "SELECT COUNT(*) FROM outbox_events WHERE status = 'PENDING'"
        ).fetchone()[0]
    finally:
        conn.close()

    queue_depths = await runtime.get_queue_depths() if runtime else {}
    return {
        "worker_state": runtime.worker_state if runtime else "unknown",
        "worker_paused": runtime.paused if runtime else False,
        "dispatcher_state": runtime.dispatcher_state if runtime else "unknown",
        "books": dict(book_stats),
        "loans_by_status": {row["status"]: row["cnt"] for row in loan_rows},
        "outbox_pending": outbox_pending,
        "queues": queue_depths,
    }


@app.get("/v1/operator/loans")
async def list_loans(
    status_filter: Optional[str] = Query(default=None, alias="status"),
    correlation_id: Optional[str] = Query(default=None),
    _op: dict = Depends(require_operator),
    settings: Settings = Depends(get_settings),
):
    conn = get_connection(settings.app_b_db_path)
    try:
        query = "SELECT * FROM loans WHERE 1=1"
        params: list[str] = []
        if status_filter:
            query += " AND status = ?"
            params.append(status_filter)
        if correlation_id:
            query += " AND correlation_id = ?"
            params.append(correlation_id)
        query += " ORDER BY created_at DESC"
        rows = conn.execute(query, tuple(params)).fetchall()
        return [dict(r) for r in rows]
    finally:
        conn.close()


@app.get("/v1/operator/loans/{transaction_id}")
async def get_loan_detail(
    transaction_id: str,
    _op: dict = Depends(require_operator),
    settings: Settings = Depends(get_settings),
):
    conn = get_connection(settings.app_b_db_path)
    try:
        loan = conn.execute("SELECT * FROM loans WHERE transaction_id = ?", (transaction_id,)).fetchone()
        if loan is None:
            raise HTTPException(status_code=404, detail="Transaksi tidak ditemukan di Aplikasi B")
        events = conn.execute(
            """
            SELECT event_id, aggregate_version, status, created_at, sent_at
            FROM outbox_events
            WHERE transaction_id = ?
            ORDER BY aggregate_version ASC
            """,
            (transaction_id,),
        ).fetchall()
        return {"loan": dict(loan), "outbox_events": [dict(e) for e in events]}
    finally:
        conn.close()


@app.post("/v1/operator/loans/{transaction_id}/status")
async def operator_update_status(
    transaction_id: str,
    body: UpdateLoanStatusRequest,
    operator: dict = Depends(require_operator),
    settings: Settings = Depends(get_settings),
):
    try:
        updated = update_loan_status(
            db_path=settings.app_b_db_path,
            transaction_id=transaction_id,
            new_status=body.status,
            reason=body.reason,
            operator_username=operator["sub"],
            kafka_topic=settings.kafka_topic_reservation_status,
        )
        return {"message": "Status peminjaman diperbarui dan event dimasukkan ke outbox", "loan": updated}
    except KeyError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    except ValueError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc


@app.post("/v1/operator/worker/pause")
async def pause_worker(operator: dict = Depends(require_operator)):
    assert runtime is not None
    await runtime.pause_worker(operator["sub"])
    return {
        "worker_state": runtime.worker_state,
        "worker_paused": runtime.paused,
        "message": "Worker B dijeda. API REST & gRPC tetap aktif, command baru akan mengantre di RabbitMQ.",
    }


@app.post("/v1/operator/worker/resume")
async def resume_worker(operator: dict = Depends(require_operator)):
    assert runtime is not None
    await runtime.resume_worker(operator["sub"])
    return {
        "worker_state": runtime.worker_state,
        "worker_paused": runtime.paused,
        "message": "Worker B diaktifkan kembali dan memproses antrean command.",
    }


@app.get("/v1/operator/failed-messages")
async def list_failed_messages(
    _op: dict = Depends(require_operator),
    settings: Settings = Depends(get_settings),
):
    queue_name = quote(settings.rabbitmq_failed_queue, safe="")
    url = f"{settings.rabbitmq_mgmt_url}/api/queues/%2F/{queue_name}/get"
    messages: list[dict] = []
    try:
        async with httpx.AsyncClient(timeout=3.0) as client:
            resp = await client.post(
                url,
                auth=(settings.rabbitmq_default_user, settings.rabbitmq_default_pass),
                json={
                    "count": 20,
                    "ackmode": "ack_requeue_true",
                    "encoding": "auto",
                    "truncate": 50000,
                },
            )
            if resp.status_code == 200:
                for item in resp.json():
                    payload_raw = item.get("payload", "")
                    try:
                        parsed = json.loads(payload_raw)
                    except Exception:
                        parsed = {"raw_payload": payload_raw}
                    messages.append(parsed)
    except Exception as exc:
        raise HTTPException(status_code=503, detail=f"Gagal membaca failed queue RabbitMQ: {exc}") from exc

    conn = get_connection(settings.app_b_db_path)
    try:
        audit_rows = conn.execute(
            "SELECT * FROM failed_transfers ORDER BY id DESC LIMIT 20"
        ).fetchall()
    finally:
        conn.close()

    return {"failed_messages": messages, "audit_transfers": [dict(r) for r in audit_rows]}


@app.post("/v1/operator/failed-messages/{message_id}/republish")
async def republish_failed_message(
    message_id: str,
    body: RepublishFailedRequest,
    operator: dict = Depends(require_operator),
):
    assert runtime is not None
    target = None if message_id == "next" else message_id
    try:
        result = await runtime.republish_failed_message(
            target_message_id=target,
            override_notes=body.override_notes,
            reset_budget=body.reset_retry_budget,
            operator_username=operator["sub"],
        )
        return result
    except KeyError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
