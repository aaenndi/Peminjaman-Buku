import json
import uuid
from dataclasses import dataclass
from typing import Optional

from pydantic import ValidationError

from app.db import get_connection, immediate_tx, now_iso
from app.schemas import ReserveCopyCommand


@dataclass
class ProcessResult:
    outcome: str  # COMMITTED | DUPLICATE | RETRY | FAILED_PERMANENT | FAILED_EXHAUSTED
    detail: str
    attempt_count: int = 0
    transaction_id: str = ""
    correlation_id: str = ""
    message_id: str = ""


ALLOWED_TRANSITIONS = {
    "RESERVED": {"READY_FOR_PICKUP", "REJECTED"},
    "READY_FOR_PICKUP": {"PICKED_UP", "REJECTED"},
}


def _record_retry_attempt(db_path: str, message_id: str, transaction_id: str, correlation_id: str, header_retry: int, error_msg: str) -> int:
    conn = get_connection(db_path)
    try:
        with immediate_tx(conn):
            row = conn.execute(
                "SELECT attempt_count FROM command_retries WHERE message_id = ?",
                (message_id,),
            ).fetchone()
            prev = int(row["attempt_count"]) if row else 0
            new_attempt = max(prev, header_retry) + 1
            conn.execute(
                """
                INSERT INTO command_retries (message_id, transaction_id, correlation_id, attempt_count, last_error, updated_at)
                VALUES (?, ?, ?, ?, ?, ?)
                ON CONFLICT(message_id) DO UPDATE SET
                    attempt_count = excluded.attempt_count,
                    last_error = excluded.last_error,
                    updated_at = excluded.updated_at
                """,
                (message_id, transaction_id, correlation_id, new_attempt, error_msg[:500], now_iso()),
            )
            return new_attempt
    finally:
        conn.close()


def reset_retry_counter(db_path: str, message_id: str) -> None:
    conn = get_connection(db_path)
    try:
        with immediate_tx(conn):
            conn.execute("DELETE FROM command_retries WHERE message_id = ?", (message_id,))
    finally:
        conn.close()


def record_failed_transfer_audit(
    db_path: str,
    message_id: str,
    transaction_id: str,
    correlation_id: str,
    action: str,
    detail: str,
) -> None:
    conn = get_connection(db_path)
    try:
        with immediate_tx(conn):
            conn.execute(
                """
                INSERT INTO failed_transfers (message_id, transaction_id, correlation_id, action, detail, created_at)
                VALUES (?, ?, ?, ?, ?, ?)
                """,
                (message_id, transaction_id, correlation_id, action, detail[:500], now_iso()),
            )
    finally:
        conn.close()


def process_reserve_copy_command(
    db_path: str,
    raw_body: str,
    header_retry_count: int,
    max_retries: int,
    kafka_topic: str,
) -> ProcessResult:
    try:
        payload = json.loads(raw_body)
        if not isinstance(payload, dict):
            raise ValueError("Payload command harus berupa JSON object")
        cmd = ReserveCopyCommand.model_validate(payload)
    except (json.JSONDecodeError, ValidationError, ValueError) as exc:
        msg_id = ""
        tx_id = ""
        corr_id = ""
        try:
            maybe = json.loads(raw_body)
            if isinstance(maybe, dict):
                msg_id = str(maybe.get("message_id", ""))
                tx_id = str(maybe.get("transaction_id", ""))
                corr_id = str(maybe.get("correlation_id", ""))
        except Exception:
            pass
        return ProcessResult(
            outcome="FAILED_PERMANENT",
            detail=f"INVALID_CONTRACT: {exc}",
            attempt_count=header_retry_count,
            transaction_id=tx_id,
            correlation_id=corr_id,
            message_id=msg_id,
        )

    if "[FORCE_TRANSIENT_ERROR]" in (cmd.notes or ""):
        attempt = _record_retry_attempt(
            db_path,
            cmd.message_id,
            cmd.transaction_id,
            cmd.correlation_id,
            header_retry_count,
            "Simulasi kegagalan sementara worker B ([FORCE_TRANSIENT_ERROR])",
        )
        if attempt <= max_retries:
            return ProcessResult(
                outcome="RETRY",
                detail=f"TRANSIENT_ERROR: percobaan ke-{attempt} dari batas {max_retries}",
                attempt_count=attempt,
                transaction_id=cmd.transaction_id,
                correlation_id=cmd.correlation_id,
                message_id=cmd.message_id,
            )
        return ProcessResult(
            outcome="FAILED_EXHAUSTED",
            detail=f"RETRY_EXHAUSTED: gagal melebihi batas {max_retries} percobaan",
            attempt_count=max_retries,
            transaction_id=cmd.transaction_id,
            correlation_id=cmd.correlation_id,
            message_id=cmd.message_id,
        )

    conn = get_connection(db_path)
    try:
        with immediate_tx(conn):
            existing_inbox = conn.execute(
                "SELECT outcome FROM inbox_commands WHERE message_id = ?",
                (cmd.message_id,),
            ).fetchone()
            if existing_inbox is not None:
                return ProcessResult(
                    outcome="DUPLICATE",
                    detail=f"Pesan duplikat diabaikan (message_id={cmd.message_id}, outcome sebelumnya={existing_inbox['outcome']})",
                    transaction_id=cmd.transaction_id,
                    correlation_id=cmd.correlation_id,
                    message_id=cmd.message_id,
                )

            existing_loan = conn.execute(
                "SELECT status FROM loans WHERE transaction_id = ?",
                (cmd.transaction_id,),
            ).fetchone()
            if existing_loan is not None:
                conn.execute(
                    """
                    INSERT INTO inbox_commands (message_id, transaction_id, correlation_id, command_type, outcome, processed_at)
                    VALUES (?, ?, ?, ?, ?, ?)
                    """,
                    (cmd.message_id, cmd.transaction_id, cmd.correlation_id, cmd.command_type, "DUPLICATE_TX", now_iso()),
                )
                return ProcessResult(
                    outcome="DUPLICATE",
                    detail=f"Transaksi {cmd.transaction_id} sudah diproses sebelumnya",
                    transaction_id=cmd.transaction_id,
                    correlation_id=cmd.correlation_id,
                    message_id=cmd.message_id,
                )

            book = conn.execute(
                "SELECT book_id, title, available_copies FROM books WHERE book_id = ?",
                (cmd.book_id,),
            ).fetchone()

            ts = now_iso()
            allocated_copy_code: Optional[str] = None

            if book is None:
                book_title = "(Buku tidak ditemukan)"
                loan_status = "REJECTED"
                reason = f"Buku {cmd.book_id} tidak ditemukan di layanan peminjaman"
            elif int(book["available_copies"]) < cmd.requested_copies:
                book_title = book["title"]
                loan_status = "REJECTED"
                reason = (
                    f"Eksemplar tidak mencukupi (tersedia {book['available_copies']}, "
                    f"diminta {cmd.requested_copies})"
                )
            else:
                book_title = book["title"]
                copy_rows = conn.execute(
                    """
                    SELECT copy_code FROM book_copies
                    WHERE book_id = ? AND status = 'AVAILABLE'
                    ORDER BY copy_code ASC
                    LIMIT ?
                    """,
                    (cmd.book_id, cmd.requested_copies),
                ).fetchall()
                if len(copy_rows) < cmd.requested_copies:
                    loan_status = "REJECTED"
                    reason = "Eksemplar fisik tersedia tidak mencukupi saat transaksi dikunci"
                else:
                    codes = [row["copy_code"] for row in copy_rows]
                    allocated_copy_code = ", ".join(codes)
                    for code in codes:
                        conn.execute(
                            """
                            UPDATE book_copies
                            SET status = 'RESERVED', loan_transaction_id = ?
                            WHERE copy_code = ?
                            """,
                            (cmd.transaction_id, code),
                        )
                    conn.execute(
                        """
                        UPDATE books
                        SET available_copies = available_copies - ?, updated_at = ?
                        WHERE book_id = ?
                        """,
                        (cmd.requested_copies, ts, cmd.book_id),
                    )
                    loan_status = "RESERVED"
                    reason = f"Eksemplar {allocated_copy_code} dialokasikan otomatis"

            conn.execute(
                """
                INSERT INTO loans (
                    transaction_id, correlation_id, book_id, book_title, user_id, username,
                    requested_copies, allocated_copy_code, status, reason, aggregate_version,
                    notes, created_at, updated_at, updated_by
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 1, ?, ?, ?, 'worker-b')
                """,
                (
                    cmd.transaction_id,
                    cmd.correlation_id,
                    cmd.book_id,
                    book_title,
                    cmd.user_id,
                    cmd.username,
                    cmd.requested_copies,
                    allocated_copy_code,
                    loan_status,
                    reason,
                    cmd.notes,
                    ts,
                    ts,
                ),
            )

            conn.execute(
                """
                INSERT INTO inbox_commands (message_id, transaction_id, correlation_id, command_type, outcome, processed_at)
                VALUES (?, ?, ?, ?, ?, ?)
                """,
                (cmd.message_id, cmd.transaction_id, cmd.correlation_id, cmd.command_type, loan_status, ts),
            )

            event_id = str(uuid.uuid4())
            event_payload = {
                "event_id": event_id,
                "schema_version": "1.0",
                "correlation_id": cmd.correlation_id,
                "transaction_id": cmd.transaction_id,
                "occurred_at": ts,
                "aggregate_version": 1,
                "event_type": "reservation.status.changed",
                "status": loan_status,
                "book_id": cmd.book_id,
                "book_title": book_title,
                "user_id": cmd.user_id,
                "allocated_copy_code": allocated_copy_code,
                "reason": reason,
                "updated_by": "worker-b",
            }
            conn.execute(
                """
                INSERT INTO outbox_events (
                    event_id, transaction_id, correlation_id, aggregate_version,
                    topic, partition_key, payload_json, status, created_at
                ) VALUES (?, ?, ?, 1, ?, ?, ?, 'PENDING', ?)
                """,
                (
                    event_id,
                    cmd.transaction_id,
                    cmd.correlation_id,
                    kafka_topic,
                    cmd.transaction_id,
                    json.dumps(event_payload),
                    ts,
                ),
            )

            return ProcessResult(
                outcome="COMMITTED",
                detail=f"{loan_status} ({reason})",
                transaction_id=cmd.transaction_id,
                correlation_id=cmd.correlation_id,
                message_id=cmd.message_id,
            )
    except Exception as exc:
        attempt = _record_retry_attempt(
            db_path,
            cmd.message_id,
            cmd.transaction_id,
            cmd.correlation_id,
            header_retry_count,
            str(exc),
        )
        if attempt <= max_retries:
            return ProcessResult(
                outcome="RETRY",
                detail=f"TRANSIENT_DB_ERROR: {exc} (attempt {attempt}/{max_retries})",
                attempt_count=attempt,
                transaction_id=cmd.transaction_id,
                correlation_id=cmd.correlation_id,
                message_id=cmd.message_id,
            )
        return ProcessResult(
            outcome="FAILED_EXHAUSTED",
            detail=f"RETRY_EXHAUSTED: {exc}",
            attempt_count=max_retries,
            transaction_id=cmd.transaction_id,
            correlation_id=cmd.correlation_id,
            message_id=cmd.message_id,
        )
    finally:
        conn.close()


def update_loan_status(
    db_path: str,
    transaction_id: str,
    new_status: str,
    reason: str,
    operator_username: str,
    kafka_topic: str,
) -> dict:
    conn = get_connection(db_path)
    try:
        with immediate_tx(conn):
            loan = conn.execute(
                "SELECT * FROM loans WHERE transaction_id = ?",
                (transaction_id,),
            ).fetchone()
            if loan is None:
                raise KeyError(f"Transaksi {transaction_id} tidak ditemukan")

            current_status = loan["status"]
            allowed = ALLOWED_TRANSITIONS.get(current_status, set())
            if new_status not in allowed:
                raise ValueError(
                    f"Transisi status dari {current_status} ke {new_status} tidak diizinkan"
                )

            ts = now_iso()
            new_version = int(loan["aggregate_version"]) + 1
            allocated_copy_code = loan["allocated_copy_code"]

            if new_status == "PICKED_UP":
                conn.execute(
                    """
                    UPDATE book_copies SET status = 'PICKED_UP'
                    WHERE loan_transaction_id = ?
                    """,
                    (transaction_id,),
                )
                effective_reason = reason.strip() or "Buku telah diambil oleh peminjam"
            elif new_status == "READY_FOR_PICKUP":
                effective_reason = reason.strip() or f"Eksemplar {allocated_copy_code} siap diambil di loket"
            elif new_status == "REJECTED":
                released = conn.execute(
                    """
                    UPDATE book_copies
                    SET status = 'AVAILABLE', loan_transaction_id = NULL
                    WHERE loan_transaction_id = ?
                    """,
                    (transaction_id,),
                ).rowcount
                if released > 0:
                    conn.execute(
                        """
                        UPDATE books
                        SET available_copies = available_copies + ?, updated_at = ?
                        WHERE book_id = ?
                        """,
                        (released, ts, loan["book_id"]),
                    )
                allocated_copy_code = None
                effective_reason = reason.strip() or "Reservasi ditolak oleh petugas layanan peminjaman"
            else:
                effective_reason = reason.strip() or new_status

            conn.execute(
                """
                UPDATE loans
                SET status = ?, reason = ?, allocated_copy_code = ?, aggregate_version = ?,
                    updated_at = ?, updated_by = ?
                WHERE transaction_id = ?
                """,
                (
                    new_status,
                    effective_reason,
                    allocated_copy_code,
                    new_version,
                    ts,
                    operator_username,
                    transaction_id,
                ),
            )

            event_id = str(uuid.uuid4())
            event_payload = {
                "event_id": event_id,
                "schema_version": "1.0",
                "correlation_id": loan["correlation_id"],
                "transaction_id": transaction_id,
                "occurred_at": ts,
                "aggregate_version": new_version,
                "event_type": "reservation.status.changed",
                "status": new_status,
                "book_id": loan["book_id"],
                "book_title": loan["book_title"],
                "user_id": loan["user_id"],
                "allocated_copy_code": allocated_copy_code,
                "reason": effective_reason,
                "updated_by": operator_username,
            }
            conn.execute(
                """
                INSERT INTO outbox_events (
                    event_id, transaction_id, correlation_id, aggregate_version,
                    topic, partition_key, payload_json, status, created_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, 'PENDING', ?)
                """,
                (
                    event_id,
                    transaction_id,
                    loan["correlation_id"],
                    new_version,
                    kafka_topic,
                    transaction_id,
                    json.dumps(event_payload),
                    ts,
                ),
            )

            updated = conn.execute(
                "SELECT * FROM loans WHERE transaction_id = ?",
                (transaction_id,),
            ).fetchone()
            return dict(updated)
    finally:
        conn.close()
