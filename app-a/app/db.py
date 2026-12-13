import os
import sqlite3
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from typing import Iterator

WIB = timezone(timedelta(hours=7))


def now_iso() -> str:
    return datetime.now(WIB).isoformat(timespec="seconds")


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
            CREATE TABLE IF NOT EXISTS reservations (
                transaction_id TEXT PRIMARY KEY,
                correlation_id TEXT NOT NULL,
                user_id TEXT NOT NULL,
                username TEXT NOT NULL,
                book_id TEXT NOT NULL,
                book_title TEXT NOT NULL,
                requested_copies INTEGER NOT NULL,
                allocated_copy_code TEXT,
                status TEXT NOT NULL,
                reason TEXT NOT NULL,
                aggregate_version INTEGER NOT NULL DEFAULT 0,
                notes TEXT NOT NULL DEFAULT '',
                created_at TEXT NOT NULL,
                updated_at TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS reservation_timeline (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                transaction_id TEXT NOT NULL,
                correlation_id TEXT NOT NULL,
                event_id TEXT,
                aggregate_version INTEGER NOT NULL,
                status TEXT NOT NULL,
                note TEXT NOT NULL,
                occurred_at TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS outbox_commands (
                message_id TEXT PRIMARY KEY,
                transaction_id TEXT NOT NULL,
                correlation_id TEXT NOT NULL,
                command_type TEXT NOT NULL,
                payload_json TEXT NOT NULL,
                status TEXT NOT NULL DEFAULT 'PENDING',
                attempts INTEGER NOT NULL DEFAULT 0,
                last_error TEXT NOT NULL DEFAULT '',
                created_at TEXT NOT NULL,
                sent_at TEXT
            );

            CREATE TABLE IF NOT EXISTS inbox_events (
                event_id TEXT PRIMARY KEY,
                transaction_id TEXT NOT NULL,
                correlation_id TEXT NOT NULL,
                aggregate_version INTEGER NOT NULL,
                status TEXT NOT NULL,
                applied INTEGER NOT NULL,
                note TEXT NOT NULL,
                processed_at TEXT NOT NULL
            );

            CREATE INDEX IF NOT EXISTS idx_outbox_cmd_status ON outbox_commands(status, created_at);
            CREATE INDEX IF NOT EXISTS idx_res_timeline_tx ON reservation_timeline(transaction_id, id);
            CREATE INDEX IF NOT EXISTS idx_res_corr ON reservations(correlation_id);
            """
        )
    finally:
        conn.close()


def init_replay_db(replay_db_path: str) -> None:
    conn = get_connection(replay_db_path)
    try:
        conn.executescript(
            """
            CREATE TABLE IF NOT EXISTS replay_runs (
                run_id TEXT PRIMARY KEY,
                consumer_group TEXT NOT NULL,
                topic TEXT NOT NULL,
                events_read INTEGER NOT NULL,
                events_applied INTEGER NOT NULL,
                stale_ignored INTEGER NOT NULL,
                gaps_detected INTEGER NOT NULL,
                created_at TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS replay_read_model (
                transaction_id TEXT PRIMARY KEY,
                correlation_id TEXT NOT NULL,
                book_id TEXT NOT NULL,
                book_title TEXT NOT NULL,
                user_id TEXT NOT NULL,
                allocated_copy_code TEXT,
                status TEXT NOT NULL,
                reason TEXT NOT NULL,
                aggregate_version INTEGER NOT NULL,
                updated_at TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS replay_timeline (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                run_id TEXT NOT NULL,
                event_id TEXT NOT NULL,
                transaction_id TEXT NOT NULL,
                correlation_id TEXT NOT NULL,
                aggregate_version INTEGER NOT NULL,
                status TEXT NOT NULL,
                note TEXT NOT NULL,
                occurred_at TEXT NOT NULL
            );
            """
        )
    finally:
        conn.close()
