import os
import sqlite3
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from typing import Iterator

WIB = timezone(timedelta(hours=7))


def now_iso() -> str:
    return datetime.now(WIB).isoformat(timespec="seconds")


SEED_BOOKS = [
    ("BK-001", "978-0-321-20068-6", "Enterprise Integration Patterns", "Gregor Hohpe & Bobby Woolf", "Arsitektur", "Rak A1", 4),
    ("BK-002", "978-1-492-04034-7", "Designing Data-Intensive Applications", "Martin Kleppmann", "Sistem Terdistribusi", "Rak A2", 3),
    ("BK-003", "978-1-492-07800-5", "Building Microservices", "Sam Newman", "Arsitektur", "Rak A3", 5),
    ("BK-004", "978-0-134-49416-6", "Clean Architecture", "Robert C. Martin", "Rekayasa Perangkat Lunak", "Rak B1", 3),
    ("BK-005", "978-1-492-08538-6", "Kafka: The Definitive Guide", "Neha Narkhede et al.", "Messaging", "Rak B2", 2),
    ("BK-006", "978-1-935-18257-3", "RabbitMQ in Depth", "Gavin M. Roy", "Messaging", "Rak B3", 3),
    ("BK-007", "978-1-492-04747-6", "gRPC: Up and Running", "Kasun Indrasiri & Danesh Kuruppu", "API & RPC", "Rak C1", 2),
    ("BK-008", "978-0-135-95705-9", "The Pragmatic Programmer", "David Thomas & Andrew Hunt", "Rekayasa Perangkat Lunak", "Rak C2", 4),
    ("BK-009", "978-1-491-95035-7", "Site Reliability Engineering", "Betsy Beyer et al.", "Operasional", "Rak C3", 3),
    ("BK-010", "978-0-321-12521-7", "Domain-Driven Design", "Eric Evans", "Arsitektur", "Rak D1", 2),
    ("BK-011", "978-1-492-05490-0", "Fundamentals of Software Architecture", "Mark Richards & Neal Ford", "Arsitektur", "Rak D2", 4),
    ("BK-012", "978-1-617-29454-9", "Microservices Patterns", "Chris Richardson", "Arsitektur", "Rak D3", 2),
    ("BK-013", "978-1-492-07621-6", "Building Event-Driven Microservices", "Adam Bellemare", "Event-Driven", "Rak E1", 3),
    ("BK-014", "978-1-098-10359-0", "Software Engineering at Google", "Titus Winters et al.", "Rekayasa Perangkat Lunak", "Rak E2", 1),
    ("BK-015", "978-0-201-63361-0", "Design Patterns (Edisi Stok Habis Uji Demo)", "Erich Gamma et al.", "Referensi", "Rak E3", 0),
]


def get_connection(db_path: str) -> sqlite3.Connection:
    os.makedirs(os.path.dirname(db_path) or "/data", exist_ok=True)
    conn = sqlite3.connect(db_path, timeout=10.0, isolation_level=None, check_same_thread=False)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode=WAL;")
    conn.execute("PRAGMA busy_timeout=5000;")
    conn.execute("PRAGMA foreign_keys=ON;")
    return conn


@contextmanager
def immediate_tx(conn: sqlite3.Connection) -> Iterator[sqlite3.Connection]:
    conn.execute("BEGIN IMMEDIATE")
    try:
        yield conn
        conn.execute("COMMIT")
    except Exception:
        conn.execute("ROLLBACK")
        raise


def init_db(db_path: str) -> None:
    conn = get_connection(db_path)
    try:
        conn.executescript(
            """
            CREATE TABLE IF NOT EXISTS books (
                book_id TEXT PRIMARY KEY,
                isbn TEXT NOT NULL,
                title TEXT NOT NULL,
                author TEXT NOT NULL,
                category TEXT NOT NULL,
                shelf_location TEXT NOT NULL,
                total_copies INTEGER NOT NULL,
                available_copies INTEGER NOT NULL,
                updated_at TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS book_copies (
                copy_code TEXT PRIMARY KEY,
                book_id TEXT NOT NULL REFERENCES books(book_id) ON DELETE CASCADE,
                status TEXT NOT NULL,
                loan_transaction_id TEXT
            );

            CREATE TABLE IF NOT EXISTS loans (
                transaction_id TEXT PRIMARY KEY,
                correlation_id TEXT NOT NULL,
                book_id TEXT NOT NULL,
                book_title TEXT NOT NULL,
                user_id TEXT NOT NULL,
                username TEXT NOT NULL,
                requested_copies INTEGER NOT NULL,
                allocated_copy_code TEXT,
                status TEXT NOT NULL,
                reason TEXT NOT NULL,
                aggregate_version INTEGER NOT NULL,
                notes TEXT NOT NULL DEFAULT '',
                created_at TEXT NOT NULL,
                updated_at TEXT NOT NULL,
                updated_by TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS inbox_commands (
                message_id TEXT PRIMARY KEY,
                transaction_id TEXT NOT NULL,
                correlation_id TEXT NOT NULL,
                command_type TEXT NOT NULL,
                outcome TEXT NOT NULL,
                processed_at TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS command_retries (
                message_id TEXT PRIMARY KEY,
                transaction_id TEXT NOT NULL,
                correlation_id TEXT NOT NULL,
                attempt_count INTEGER NOT NULL DEFAULT 0,
                last_error TEXT NOT NULL DEFAULT '',
                updated_at TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS outbox_events (
                event_id TEXT PRIMARY KEY,
                transaction_id TEXT NOT NULL,
                correlation_id TEXT NOT NULL,
                aggregate_version INTEGER NOT NULL,
                topic TEXT NOT NULL,
                partition_key TEXT NOT NULL,
                payload_json TEXT NOT NULL,
                status TEXT NOT NULL DEFAULT 'PENDING',
                created_at TEXT NOT NULL,
                sent_at TEXT
            );

            CREATE TABLE IF NOT EXISTS failed_transfers (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                message_id TEXT NOT NULL,
                transaction_id TEXT NOT NULL,
                correlation_id TEXT NOT NULL,
                action TEXT NOT NULL,
                detail TEXT NOT NULL,
                created_at TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS worker_control (
                id INTEGER PRIMARY KEY CHECK (id = 1),
                is_paused INTEGER NOT NULL DEFAULT 0,
                updated_by TEXT NOT NULL,
                updated_at TEXT NOT NULL
            );

            CREATE INDEX IF NOT EXISTS idx_outbox_events_status ON outbox_events(status, created_at);
            CREATE INDEX IF NOT EXISTS idx_loans_correlation ON loans(correlation_id);
            """
        )

        with immediate_tx(conn):
            conn.execute(
                """
                INSERT OR IGNORE INTO worker_control (id, is_paused, updated_by, updated_at)
                VALUES (1, 0, 'system-init', ?)
                """,
                (now_iso(),),
            )
            count = conn.execute("SELECT COUNT(*) FROM books").fetchone()[0]
            if count == 0:
                seed_books(conn, reset=False)
    finally:
        conn.close()


def seed_books(conn: sqlite3.Connection, reset: bool = False) -> int:
    ts = now_iso()
    if reset:
        conn.execute("DELETE FROM outbox_events")
        conn.execute("DELETE FROM failed_transfers")
        conn.execute("DELETE FROM command_retries")
        conn.execute("DELETE FROM inbox_commands")
        conn.execute("DELETE FROM loans")
        conn.execute("DELETE FROM book_copies")
        conn.execute("DELETE FROM books")

    for book_id, isbn, title, author, category, shelf, copies in SEED_BOOKS:
        total = max(copies, 1) if book_id == "BK-015" else copies
        avail = 0 if book_id == "BK-015" else copies
        conn.execute(
            """
            INSERT OR IGNORE INTO books
            (book_id, isbn, title, author, category, shelf_location, total_copies, available_copies, updated_at)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (book_id, isbn, title, author, category, shelf, total, avail, ts),
        )
        for idx in range(1, total + 1):
            copy_code = f"{book_id}-C{idx}"
            copy_status = "PICKED_UP" if book_id == "BK-015" else "AVAILABLE"
            conn.execute(
                """
                INSERT OR IGNORE INTO book_copies (copy_code, book_id, status, loan_transaction_id)
                VALUES (?, ?, ?, NULL)
                """,
                (copy_code, book_id, copy_status),
            )
    return len(SEED_BOOKS)
