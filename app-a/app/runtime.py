import asyncio
import logging
from typing import Optional

import aio_pika
from aio_pika import DeliveryMode, Message
from aiokafka import AIOKafkaConsumer

from app.config import Settings
from app.db import get_connection, immediate_tx, now_iso
from app.event_processor import apply_status_event

logger = logging.getLogger("app_a.runtime")


class AppARuntime:
    def __init__(self, settings: Settings) -> None:
        self.settings = settings
        self.dispatcher_state = "starting"
        self.consumer_state = "starting"
        self.last_dispatcher_error: Optional[str] = None
        self.last_consumer_error: Optional[str] = None

        self._stop_event = asyncio.Event()
        self._dispatcher_task: Optional[asyncio.Task] = None
        self._consumer_task: Optional[asyncio.Task] = None

    async def start(self) -> None:
        self._stop_event.clear()
        self._dispatcher_task = asyncio.create_task(self._run_outbox_dispatcher(), name="app-a-rmq-dispatcher")
        self._consumer_task = asyncio.create_task(self._run_kafka_consumer(), name="app-a-kafka-consumer")

    async def stop(self) -> None:
        self._stop_event.set()
        for task in (self._dispatcher_task, self._consumer_task):
            if task and not task.done():
                task.cancel()
                try:
                    await task
                except asyncio.CancelledError:
                    pass
        self.dispatcher_state = "stopped"
        self.consumer_state = "stopped"

    def is_healthy(self) -> bool:
        if self._dispatcher_task is not None and self._dispatcher_task.done() and not self._dispatcher_task.cancelled():
            return False
        if self._consumer_task is not None and self._consumer_task.done() and not self._consumer_task.cancelled():
            return False
        return self.dispatcher_state == "running" and self.consumer_state == "running"

    async def _run_outbox_dispatcher(self) -> None:
        rmq_conn: Optional[aio_pika.abc.AbstractRobustConnection] = None
        rmq_channel: Optional[aio_pika.abc.AbstractChannel] = None
        try:
            while not self._stop_event.is_set():
                try:
                    if rmq_conn is None or rmq_conn.is_closed:
                        rmq_conn = await aio_pika.connect_robust(self.settings.rabbitmq_url)
                        rmq_channel = await rmq_conn.channel(publisher_confirms=True)
                        await rmq_channel.declare_queue(self.settings.rabbitmq_command_queue, durable=True)
                        self.dispatcher_state = "running"
                        self.last_dispatcher_error = None

                    rows = await asyncio.to_thread(self._fetch_pending_commands)
                    for row in rows:
                        assert rmq_channel is not None
                        try:
                            await rmq_channel.default_exchange.publish(
                                Message(
                                    body=row["payload_json"].encode("utf-8"),
                                    content_type="application/json",
                                    delivery_mode=DeliveryMode.PERSISTENT,
                                    message_id=row["message_id"],
                                    correlation_id=row["correlation_id"],
                                ),
                                routing_key=self.settings.rabbitmq_command_queue,
                                mandatory=True,
                            )
                            await asyncio.to_thread(self._mark_command_sent, row["message_id"])
                            logger.info(
                                "Command ReserveCopy dikirim dengan publisher confirm msg=%s tx=%s",
                                row["message_id"],
                                row["transaction_id"],
                            )
                        except Exception as pub_exc:
                            await asyncio.to_thread(self._record_publish_error, row["message_id"], str(pub_exc))
                            logger.warning(
                                "Publish command gagal (tetap PENDING di outbox) msg=%s: %s",
                                row["message_id"],
                                pub_exc,
                            )
                            raise

                    await asyncio.sleep(self.settings.outbox_poll_interval_seconds)
                except asyncio.CancelledError:
                    raise
                except Exception as exc:
                    self.last_dispatcher_error = str(exc)
                    logger.warning("Outbox dispatcher A mencoba reconnect: %s", exc)
                    if rmq_conn is not None and not rmq_conn.is_closed:
                        try:
                            await rmq_conn.close()
                        except Exception:
                            pass
                    rmq_conn = None
                    rmq_channel = None
                    await asyncio.sleep(2.0)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            self.dispatcher_state = "crashed"
            self.last_dispatcher_error = str(exc)
            logger.exception("Outbox dispatcher A berhenti tidak terduga")
        finally:
            if rmq_conn is not None and not rmq_conn.is_closed:
                await rmq_conn.close()

    def _fetch_pending_commands(self) -> list[dict]:
        conn = get_connection(self.settings.app_a_db_path)
        try:
            rows = conn.execute(
                """
                SELECT message_id, transaction_id, correlation_id, payload_json
                FROM outbox_commands
                WHERE status = 'PENDING'
                ORDER BY created_at ASC
                LIMIT 20
                """
            ).fetchall()
            return [dict(r) for r in rows]
        finally:
            conn.close()

    def _mark_command_sent(self, message_id: str) -> None:
        conn = get_connection(self.settings.app_a_db_path)
        try:
            with immediate_tx(conn):
                conn.execute(
                    """
                    UPDATE outbox_commands
                    SET status = 'SENT', attempts = attempts + 1, last_error = '', sent_at = ?
                    WHERE message_id = ?
                    """,
                    (now_iso(), message_id),
                )
        finally:
            conn.close()

    def _record_publish_error(self, message_id: str, error_msg: str) -> None:
        conn = get_connection(self.settings.app_a_db_path)
        try:
            with immediate_tx(conn):
                conn.execute(
                    """
                    UPDATE outbox_commands
                    SET attempts = attempts + 1, last_error = ?
                    WHERE message_id = ?
                    """,
                    (error_msg[:500], message_id),
                )
        finally:
            conn.close()

    async def _run_kafka_consumer(self) -> None:
        consumer: Optional[AIOKafkaConsumer] = None
        try:
            while not self._stop_event.is_set():
                try:
                    consumer = AIOKafkaConsumer(
                        self.settings.kafka_topic_reservation_status,
                        bootstrap_servers=self.settings.kafka_bootstrap_servers,
                        group_id=self.settings.kafka_consumer_group_a,
                        enable_auto_commit=False,
                        auto_offset_reset="earliest",
                    )
                    await consumer.start()
                    self.consumer_state = "running"
                    self.last_consumer_error = None

                    async for msg in consumer:
                        if self._stop_event.is_set():
                            break
                        raw_val = msg.value.decode("utf-8", errors="replace") if msg.value else ""
                        res = await asyncio.to_thread(
                            apply_status_event,
                            self.settings.app_a_db_path,
                            raw_val,
                        )
                        # Commit offset Kafka HANYA setelah transaksi DB lokal selesai commit
                        await consumer.commit()
                        logger.info(
                            "Kafka event diproses [%s] tx=%s v=%s offset=%s",
                            res.outcome,
                            res.transaction_id,
                            res.aggregate_version,
                            msg.offset,
                        )
                except asyncio.CancelledError:
                    raise
                except Exception as exc:
                    self.last_consumer_error = str(exc)
                    logger.warning("Kafka consumer A mencoba reconnect: %s", exc)
                    if consumer is not None:
                        try:
                            await consumer.stop()
                        except Exception:
                            pass
                        consumer = None
                    await asyncio.sleep(2.0)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            self.consumer_state = "crashed"
            self.last_consumer_error = str(exc)
            logger.exception("Kafka consumer A berhenti tidak terduga")
        finally:
            if consumer is not None:
                await consumer.stop()
