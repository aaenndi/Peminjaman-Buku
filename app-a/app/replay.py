import asyncio
import json
import uuid

from aiokafka import AIOKafkaConsumer, TopicPartition
from pydantic import ValidationError

from app.config import get_settings
from app.db import get_connection, immediate_tx, init_replay_db, now_iso
from app.schemas import ReservationStatusEvent


async def run_kafka_replay(bootstrap_servers: str, topic: str, replay_db_path: str) -> dict:
    init_replay_db(replay_db_path)
    run_id = f"RPL-{uuid.uuid4().hex[:8]}"
    consumer_group = f"app-a-replay-demo-{uuid.uuid4().hex[:8]}"

    consumer = AIOKafkaConsumer(
        bootstrap_servers=bootstrap_servers,
        group_id=consumer_group,
        enable_auto_commit=False,
        auto_offset_reset="earliest",
    )
    await consumer.start()
    events_read = 0
    events_applied = 0
    stale_ignored = 0
    gaps_detected = 0

    try:
        partitions = consumer.partitions_for_topic(topic)
        if not partitions:
            # Topic mungkin belum pernah dibuat jika belum ada event sama sekali
            await asyncio.sleep(0.5)
            partitions = consumer.partitions_for_topic(topic)

        records: list[dict] = []
        if partitions:
            tps = [TopicPartition(topic, p) for p in sorted(partitions)]
            consumer.assign(tps)
            await consumer.seek_to_beginning(*tps)
            end_offsets = await consumer.end_offsets(tps)

            remaining = {tp for tp in tps if end_offsets.get(tp, 0) > 0}
            idle_rounds = 0
            while remaining and idle_rounds < 5:
                batch = await consumer.getmany(timeout_ms=1000, max_records=200)
                if not batch:
                    idle_rounds += 1
                    continue
                idle_rounds = 0
                for tp, msgs in batch.items():
                    for msg in msgs:
                        raw = msg.value.decode("utf-8", errors="replace") if msg.value else ""
                        records.append({"offset": msg.offset, "partition": tp.partition, "raw": raw})
                    pos = await consumer.position(tp)
                    if pos >= end_offsets.get(tp, 0):
                        remaining.discard(tp)

        # Bangun ulang read model demo pada DB terpisah (tanpa menyentuh app_a.db atau RabbitMQ)
        conn = get_connection(replay_db_path)
        try:
            with immediate_tx(conn):
                conn.execute("DELETE FROM replay_read_model")
                conn.execute("DELETE FROM replay_timeline")
                seen_event_ids: set[str] = set()

                for rec in records:
                    events_read += 1
                    try:
                        event = ReservationStatusEvent.model_validate(json.loads(rec["raw"]))
                    except (json.JSONDecodeError, ValidationError, ValueError):
                        continue

                    if event.event_id in seen_event_ids:
                        continue
                    seen_event_ids.add(event.event_id)

                    existing = conn.execute(
                        "SELECT aggregate_version, status FROM replay_read_model WHERE transaction_id = ?",
                        (event.transaction_id,),
                    ).fetchone()

                    if existing is None:
                        gap = event.aggregate_version > 1
                        if gap:
                            gaps_detected += 1
                        conn.execute(
                            """
                            INSERT INTO replay_read_model (
                                transaction_id, correlation_id, book_id, book_title, user_id,
                                allocated_copy_code, status, reason, aggregate_version, updated_at
                            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                            """,
                            (
                                event.transaction_id,
                                event.correlation_id,
                                event.book_id,
                                event.book_title or event.book_id,
                                event.user_id,
                                event.allocated_copy_code,
                                event.status,
                                event.reason,
                                event.aggregate_version,
                                event.occurred_at,
                            ),
                        )
                        events_applied += 1
                        conn.execute(
                            """
                            INSERT INTO replay_timeline (
                                run_id, event_id, transaction_id, correlation_id,
                                aggregate_version, status, note, occurred_at
                            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                            """,
                            (
                                run_id,
                                event.event_id,
                                event.transaction_id,
                                event.correlation_id,
                                event.aggregate_version,
                                event.status,
                                event.reason or event.status,
                                event.occurred_at,
                            ),
                        )
                    else:
                        cur_ver = int(existing["aggregate_version"])
                        if event.aggregate_version <= cur_ver:
                            stale_ignored += 1
                            conn.execute(
                                """
                                INSERT INTO replay_timeline (
                                    run_id, event_id, transaction_id, correlation_id,
                                    aggregate_version, status, note, occurred_at
                                ) VALUES (?, ?, ?, ?, ?, 'IGNORED_STALE_VERSION', ?, ?)
                                """,
                                (
                                    run_id,
                                    event.event_id,
                                    event.transaction_id,
                                    event.correlation_id,
                                    event.aggregate_version,
                                    f"Diabaikan version guard (v{event.aggregate_version} <= v{cur_ver})",
                                    event.occurred_at,
                                ),
                            )
                            continue

                        if event.aggregate_version > cur_ver + 1:
                            gaps_detected += 1

                        conn.execute(
                            """
                            UPDATE replay_read_model
                            SET status = ?, reason = ?, allocated_copy_code = ?,
                                aggregate_version = ?, updated_at = ?
                            WHERE transaction_id = ?
                            """,
                            (
                                event.status,
                                event.reason,
                                event.allocated_copy_code,
                                event.aggregate_version,
                                event.occurred_at,
                                event.transaction_id,
                            ),
                        )
                        events_applied += 1
                        conn.execute(
                            """
                            INSERT INTO replay_timeline (
                                run_id, event_id, transaction_id, correlation_id,
                                aggregate_version, status, note, occurred_at
                            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                            """,
                            (
                                run_id,
                                event.event_id,
                                event.transaction_id,
                                event.correlation_id,
                                event.aggregate_version,
                                event.status,
                                event.reason or event.status,
                                event.occurred_at,
                            ),
                        )

                conn.execute(
                    """
                    INSERT INTO replay_runs (
                        run_id, consumer_group, topic, events_read, events_applied,
                        stale_ignored, gaps_detected, created_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        run_id,
                        consumer_group,
                        topic,
                        events_read,
                        events_applied,
                        stale_ignored,
                        gaps_detected,
                        now_iso(),
                    ),
                )

                read_model_rows = [
                    dict(r)
                    for r in conn.execute(
                        "SELECT * FROM replay_read_model ORDER BY updated_at DESC"
                    ).fetchall()
                ]
        finally:
            conn.close()

        return {
            "run_id": run_id,
            "consumer_group": consumer_group,
            "topic": topic,
            "replay_db_path": replay_db_path,
            "events_read": events_read,
            "events_applied": events_applied,
            "stale_ignored": stale_ignored,
            "gaps_detected": gaps_detected,
            "read_model": read_model_rows,
        }
    finally:
        await consumer.stop()


def main() -> None:
    settings = get_settings()
    summary = asyncio.run(
        run_kafka_replay(
            bootstrap_servers=settings.kafka_bootstrap_servers,
            topic=settings.kafka_topic_reservation_status,
            replay_db_path=settings.app_a_replay_db_path,
        )
    )
    print(json.dumps(summary, indent=2))


if __name__ == "__main__":
    main()
