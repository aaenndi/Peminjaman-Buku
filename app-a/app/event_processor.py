import json
from dataclasses import dataclass

from pydantic import ValidationError

from app.db import get_connection, immediate_tx, now_iso
from app.schemas import ReservationStatusEvent


@dataclass
class EventApplyResult:
    outcome: str  # APPLIED | APPLIED_WITH_GAP | DUPLICATE | STALE_IGNORED | INVALID
    detail: str
    event_id: str = ""
    transaction_id: str = ""
    aggregate_version: int = 0


def apply_status_event(db_path: str, raw_value: str) -> EventApplyResult:
    try:
        data = json.loads(raw_value)
        event = ReservationStatusEvent.model_validate(data)
    except (json.JSONDecodeError, ValidationError, ValueError) as exc:
        return EventApplyResult(outcome="INVALID", detail=f"Kontrak event tidak valid: {exc}")

    conn = get_connection(db_path)
    try:
        with immediate_tx(conn):
            seen = conn.execute(
                "SELECT applied, note FROM inbox_events WHERE event_id = ?",
                (event.event_id,),
            ).fetchone()
            if seen is not None:
                return EventApplyResult(
                    outcome="DUPLICATE",
                    detail=f"Event duplikat diabaikan (event_id={event.event_id})",
                    event_id=event.event_id,
                    transaction_id=event.transaction_id,
                    aggregate_version=event.aggregate_version,
                )

            existing = conn.execute(
                "SELECT aggregate_version, status FROM reservations WHERE transaction_id = ?",
                (event.transaction_id,),
            ).fetchone()

            ts = now_iso()
            if existing is None:
                # Jika read model belum punya baris (misal event dari skenario test langsung), buat entri awal.
                conn.execute(
                    """
                    INSERT INTO reservations (
                        transaction_id, correlation_id, user_id, username, book_id, book_title,
                        requested_copies, allocated_copy_code, status, reason, aggregate_version,
                        notes, created_at, updated_at
                    ) VALUES (?, ?, ?, ?, ?, ?, 1, ?, ?, ?, ?, '', ?, ?)
                    """,
                    (
                        event.transaction_id,
                        event.correlation_id,
                        event.user_id or "mahasiswa1",
                        event.user_id or "mahasiswa1",
                        event.book_id,
                        event.book_title or event.book_id,
                        event.allocated_copy_code,
                        event.status,
                        event.reason,
                        event.aggregate_version,
                        event.occurred_at,
                        event.occurred_at,
                    ),
                )
                gap_detected = event.aggregate_version > 1
                note_msg = (
                    f"VERSION_GAP_DETECTED: menerima v{event.aggregate_version} langsung tanpa v1; state disinkronkan ke versi terbaru."
                    if gap_detected
                    else event.reason
                )
                conn.execute(
                    """
                    INSERT INTO inbox_events (
                        event_id, transaction_id, correlation_id, aggregate_version, status, applied, note, processed_at
                    ) VALUES (?, ?, ?, ?, ?, 1, ?, ?)
                    """,
                    (
                        event.event_id,
                        event.transaction_id,
                        event.correlation_id,
                        event.aggregate_version,
                        event.status,
                        "VERSION_GAP_APPLIED" if gap_detected else "APPLIED",
                        ts,
                    ),
                )
                conn.execute(
                    """
                    INSERT INTO reservation_timeline (
                        transaction_id, correlation_id, event_id, aggregate_version, status, note, occurred_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        event.transaction_id,
                        event.correlation_id,
                        event.event_id,
                        event.aggregate_version,
                        event.status,
                        note_msg,
                        event.occurred_at,
                    ),
                )
                return EventApplyResult(
                    outcome="APPLIED_WITH_GAP" if gap_detected else "APPLIED",
                    detail=note_msg,
                    event_id=event.event_id,
                    transaction_id=event.transaction_id,
                    aggregate_version=event.aggregate_version,
                )

            current_version = int(existing["aggregate_version"])

            # Version Guard: versi lama atau sama tidak boleh menimpa versi lebih baru
            if event.aggregate_version <= current_version:
                stale_note = (
                    f"IGNORED_STALE_VERSION: event v{event.aggregate_version} ({event.status}) diabaikan "
                    f"karena read model sudah berada pada v{current_version} ({existing['status']})."
                )
                conn.execute(
                    """
                    INSERT INTO inbox_events (
                        event_id, transaction_id, correlation_id, aggregate_version, status, applied, note, processed_at
                    ) VALUES (?, ?, ?, ?, ?, 0, 'IGNORED_STALE_VERSION', ?)
                    """,
                    (
                        event.event_id,
                        event.transaction_id,
                        event.correlation_id,
                        event.aggregate_version,
                        event.status,
                        ts,
                    ),
                )
                conn.execute(
                    """
                    INSERT INTO reservation_timeline (
                        transaction_id, correlation_id, event_id, aggregate_version, status, note, occurred_at
                    ) VALUES (?, ?, ?, ?, 'IGNORED_STALE_VERSION', ?, ?)
                    """,
                    (
                        event.transaction_id,
                        event.correlation_id,
                        event.event_id,
                        event.aggregate_version,
                        stale_note,
                        event.occurred_at,
                    ),
                )
                return EventApplyResult(
                    outcome="STALE_IGNORED",
                    detail=stale_note,
                    event_id=event.event_id,
                    transaction_id=event.transaction_id,
                    aggregate_version=event.aggregate_version,
                )

            # Deteksi versi terlewat (gap): misal current_version=1 lalu tiba-tiba datang v3 (v2 terlewat)
            gap_detected = event.aggregate_version > (current_version + 1)
            if gap_detected:
                gap_note = (
                    f"VERSION_GAP_DETECTED: versi sebelumnya v{current_version}, menerima v{event.aggregate_version} "
                    f"(terlewat v{current_version + 1}..v{event.aggregate_version - 1}). "
                    f"Read model tetap diperbarui ke status terbaru ({event.status}); event versi lama yang datang terlambat akan ditolak version guard."
                )
                conn.execute(
                    """
                    INSERT INTO reservation_timeline (
                        transaction_id, correlation_id, event_id, aggregate_version, status, note, occurred_at
                    ) VALUES (?, ?, ?, ?, 'VERSION_GAP_DETECTED', ?, ?)
                    """,
                    (
                        event.transaction_id,
                        event.correlation_id,
                        event.event_id,
                        event.aggregate_version,
                        gap_note,
                        event.occurred_at,
                    ),
                )

            conn.execute(
                """
                UPDATE reservations
                SET status = ?,
                    reason = ?,
                    allocated_copy_code = ?,
                    aggregate_version = ?,
                    book_title = CASE WHEN ? != '' THEN ? ELSE book_title END,
                    updated_at = ?
                WHERE transaction_id = ?
                """,
                (
                    event.status,
                    event.reason,
                    event.allocated_copy_code,
                    event.aggregate_version,
                    event.book_title,
                    event.book_title,
                    event.occurred_at,
                    event.transaction_id,
                ),
            )
            conn.execute(
                """
                INSERT INTO inbox_events (
                    event_id, transaction_id, correlation_id, aggregate_version, status, applied, note, processed_at
                ) VALUES (?, ?, ?, ?, ?, 1, ?, ?)
                """,
                (
                    event.event_id,
                    event.transaction_id,
                    event.correlation_id,
                    event.aggregate_version,
                    event.status,
                    "VERSION_GAP_APPLIED" if gap_detected else "APPLIED",
                    ts,
                ),
            )
            conn.execute(
                """
                INSERT INTO reservation_timeline (
                    transaction_id, correlation_id, event_id, aggregate_version, status, note, occurred_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    event.transaction_id,
                    event.correlation_id,
                    event.event_id,
                    event.aggregate_version,
                    event.status,
                    event.reason or event.status,
                    event.occurred_at,
                ),
            )
            return EventApplyResult(
                outcome="APPLIED_WITH_GAP" if gap_detected else "APPLIED",
                detail=event.reason or event.status,
                event_id=event.event_id,
                transaction_id=event.transaction_id,
                aggregate_version=event.aggregate_version,
            )
    finally:
        conn.close()
