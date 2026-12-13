import asyncio
import json
import logging
from typing import Optional

import aio_pika
from aio_pika import DeliveryMode, Message
from aiokafka import AIOKafkaProducer

from app.config import Settings
from app.db import get_connection, immediate_tx, now_iso
from app.processor import (
    process_reserve_copy_command,
    record_failed_transfer_audit,
    reset_retry_counter,
)

logger = logging.getLogger("app_b.worker")


class AppBRuntime:
    def __init__(self, settings: Settings) -> None:
        self.settings = settings
        self.paused = False
        self.worker_state = "starting"  # starting | running | paused | crashed | stopped
        self.dispatcher_state = "starting"
        self.last_worker_error: Optional[str] = None
        self.last_dispatcher_error: Optional[str] = None

        self._stop_event = asyncio.Event()
        self._pause_lock = asyncio.Lock()
        self._rmq_conn: Optional[aio_pika.abc.AbstractRobustConnection] = None
        self._rmq_channel: Optional[aio_pika.abc.AbstractChannel] = None
        self._command_queue: Optional[aio_pika.abc.AbstractQueue] = None
        self._consumer_tag: Optional[str] = None

        self._worker_task: Optional[asyncio.Task] = None
        self._dispatcher_task: Optional[asyncio.Task] = None

    def _load_initial_pause_state(self) -> bool:
        conn = get_connection(self.settings.app_b_db_path)
        try:
            row = conn.execute("SELECT is_paused FROM worker_control WHERE id = 1").fetchone()
            return bool(row and int(row["is_paused"]) == 1)
        finally:
            conn.close()

    def _save_pause_state(self, paused: bool, updated_by: str) -> None:
        conn = get_connection(self.settings.app_b_db_path)
        try:
            with immediate_tx(conn):
                conn.execute(
                    """
                    UPDATE worker_control
                    SET is_paused = ?, updated_by = ?, updated_at = ?
                    WHERE id = 1
                    """,
                    (1 if paused else 0, updated_by, now_iso()),
                )
        finally:
            conn.close()

    async def start(self) -> None:
        self.paused = self._load_initial_pause_state()
        self._stop_event.clear()
        self._worker_task = asyncio.create_task(self._run_worker_supervisor(), name="app-b-rmq-worker")
        self._dispatcher_task = asyncio.create_task(self._run_kafka_dispatcher(), name="app-b-kafka-dispatcher")

    async def stop(self) -> None:
        self._stop_event.set()
        for task in (self._worker_task, self._dispatcher_task):
            if task and not task.done():
                task.cancel()
                try:
                    await task
                except asyncio.CancelledError:
                    pass
        if self._rmq_conn and not self._rmq_conn.is_closed:
            await self._rmq_conn.close()
        self.worker_state = "stopped"
        self.dispatcher_state = "stopped"

    async def pause_worker(self, operator_username: str) -> None:
        async with self._pause_lock:
            self.paused = True
            self._save_pause_state(True, operator_username)
            if self._command_queue is not None and self._consumer_tag is not None:
                try:
                    await self._command_queue.cancel(self._consumer_tag)
                except Exception as exc:
                    logger.warning("Gagal cancel consumer tag saat pause: %s", exc)
                finally:
                    self._consumer_tag = None
            if self.worker_state != "crashed":
                self.worker_state = "paused"

    async def resume_worker(self, operator_username: str) -> None:
        async with self._pause_lock:
            self.paused = False
            self._save_pause_state(False, operator_username)
            if self._command_queue is not None and self._consumer_tag is None:
                self._consumer_tag = await self._command_queue.consume(self._on_message, no_ack=False)
            if self.worker_state != "crashed":
                self.worker_state = "running"

    def is_worker_healthy(self) -> bool:
        if self._worker_task is not None and self._worker_task.done() and not self._worker_task.cancelled():
            return False
        if self._dispatcher_task is not None and self._dispatcher_task.done() and not self._dispatcher_task.cancelled():
            return False
        return self.worker_state in ("running", "paused") and self.dispatcher_state == "running"

    async def _declare_queues(self, channel: aio_pika.abc.AbstractChannel) -> aio_pika.abc.AbstractQueue:
        cmd_queue = await channel.declare_queue(self.settings.rabbitmq_command_queue, durable=True)
        await channel.declare_queue(
            self.settings.rabbitmq_retry_queue,
            durable=True,
            arguments={
                "x-message-ttl": self.settings.rabbitmq_retry_delay_ms,
                "x-dead-letter-exchange": "",
                "x-dead-letter-routing-key": self.settings.rabbitmq_command_queue,
            },
        )
        await channel.declare_queue(self.settings.rabbitmq_failed_queue, durable=True)
        return cmd_queue

    async def _run_worker_supervisor(self) -> None:
        try:
            while not self._stop_event.is_set():
                try:
                    self._rmq_conn = await aio_pika.connect_robust(self.settings.rabbitmq_url)
                    self._rmq_channel = await self._rmq_conn.channel(publisher_confirms=True)
                    await self._rmq_channel.set_qos(prefetch_count=1)
                    self._command_queue = await self._declare_queues(self._rmq_channel)

                    async with self._pause_lock:
                        if self.paused:
                            self._consumer_tag = None
                            self.worker_state = "paused"
                        else:
                            self._consumer_tag = await self._command_queue.consume(self._on_message, no_ack=False)
                            self.worker_state = "running"
                    self.last_worker_error = None

                    while not self._stop_event.is_set():
                        if self._rmq_conn.is_closed:
                            raise ConnectionError("Koneksi RabbitMQ terputus")
                        await asyncio.sleep(1.0)
                except asyncio.CancelledError:
                    raise
                except Exception as exc:
                    self.last_worker_error = str(exc)
                    logger.warning("Worker RabbitMQ mencoba reconnect setelah error: %s", exc)
                    self._consumer_tag = None
                    await asyncio.sleep(2.0)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            self.worker_state = "crashed"
            self.last_worker_error = str(exc)
            logger.exception("Worker RabbitMQ berhenti tidak terduga")

    async def _on_message(self, message: aio_pika.abc.AbstractIncomingMessage) -> None:
        if self.paused:
            await message.nack(requeue=True)
            return

        raw_body = message.body.decode("utf-8", errors="replace")
        headers = dict(message.headers or {})
        header_retry = int(headers.get("x-retry-count", 0))

        result = await asyncio.to_thread(
            process_reserve_copy_command,
            self.settings.app_b_db_path,
            raw_body,
            header_retry,
            self.settings.rabbitmq_max_retries,
            self.settings.kafka_topic_reservation_status,
        )

        if result.outcome in ("COMMITTED", "DUPLICATE"):
            await message.ack()
            logger.info("Command selesai [%s] tx=%s msg=%s", result.outcome, result.transaction_id, result.message_id)
            return

        assert self._rmq_channel is not None

        if result.outcome == "RETRY":
            retry_headers = dict(headers)
            retry_headers["x-retry-count"] = result.attempt_count
            retry_headers["x-last-error"] = result.detail
            await self._rmq_channel.default_exchange.publish(
                Message(
                    body=message.body,
                    content_type="application/json",
                    delivery_mode=DeliveryMode.PERSISTENT,
                    headers=retry_headers,
                    message_id=message.message_id,
                    correlation_id=message.correlation_id,
                ),
                routing_key=self.settings.rabbitmq_retry_queue,
                mandatory=True,
            )
            await message.ack()
            logger.warning(
                "Command dijadwalkan retry attempt=%s tx=%s: %s",
                result.attempt_count,
                result.transaction_id,
                result.detail,
            )
            return

        # FAILED_PERMANENT or FAILED_EXHAUSTED -> transfer to failed queue with publisher confirm BEFORE ACK
        failed_envelope = {
            "failed_at": now_iso(),
            "failure_reason": result.detail,
            "failure_type": result.outcome,
            "attempt_count": result.attempt_count,
            "message_id": result.message_id or (message.message_id or ""),
            "correlation_id": result.correlation_id or (message.correlation_id or ""),
            "transaction_id": result.transaction_id,
            "original_body": raw_body,
        }
        await self._rmq_channel.default_exchange.publish(
            Message(
                body=json.dumps(failed_envelope).encode("utf-8"),
                content_type="application/json",
                delivery_mode=DeliveryMode.PERSISTENT,
                headers={"x-failure-type": result.outcome, "x-attempt-count": result.attempt_count},
                message_id=failed_envelope["message_id"] or None,
                correlation_id=failed_envelope["correlation_id"] or None,
            ),
            routing_key=self.settings.rabbitmq_failed_queue,
            mandatory=True,
        )
        await asyncio.to_thread(
            record_failed_transfer_audit,
            self.settings.app_b_db_path,
            failed_envelope["message_id"],
            failed_envelope["transaction_id"],
            failed_envelope["correlation_id"],
            "MOVED_TO_FAILED_QUEUE_BEFORE_ACK",
            result.detail,
        )
        await message.ack()
        logger.error("Command dipindahkan ke failed queue tx=%s: %s", result.transaction_id, result.detail)

    async def get_queue_depths(self) -> dict[str, int]:
        if self._rmq_conn is None or self._rmq_conn.is_closed:
            return {"command_ready": -1, "retry_ready": -1, "failed_ready": -1}
        ch = await self._rmq_conn.channel()
        try:
            q_cmd = await ch.declare_queue(self.settings.rabbitmq_command_queue, passive=True)
            q_retry = await ch.declare_queue(self.settings.rabbitmq_retry_queue, passive=True)
            q_failed = await ch.declare_queue(self.settings.rabbitmq_failed_queue, passive=True)
            return {
                "command_ready": q_cmd.declaration_result.message_count,
                "retry_ready": q_retry.declaration_result.message_count,
                "failed_ready": q_failed.declaration_result.message_count,
            }
        finally:
            await ch.close()

    async def republish_failed_message(
        self,
        target_message_id: Optional[str],
        override_notes: Optional[str],
        reset_budget: bool,
        operator_username: str,
    ) -> dict:
        conn = await aio_pika.connect_robust(self.settings.rabbitmq_url)
        try:
            ch = await conn.channel(publisher_confirms=True)
            failed_q = await ch.declare_queue(self.settings.rabbitmq_failed_queue, durable=True)
            command_q = await ch.declare_queue(self.settings.rabbitmq_command_queue, durable=True)
            _ = command_q

            fetched: list[aio_pika.abc.AbstractIncomingMessage] = []
            target_msg: Optional[aio_pika.abc.AbstractIncomingMessage] = None
            target_envelope: Optional[dict] = None

            for _ in range(50):
                msg = await failed_q.get(fail=False)
                if msg is None:
                    break
                try:
                    env = json.loads(msg.body.decode("utf-8"))
                except Exception:
                    env = {"original_body": msg.body.decode("utf-8", errors="replace"), "message_id": msg.message_id or ""}

                msg_id = str(env.get("message_id") or msg.message_id or "")
                if target_msg is None and (not target_message_id or msg_id == target_message_id):
                    target_msg = msg
                    target_envelope = env
                else:
                    fetched.append(msg)

            # Requeue non-target messages immediately
            for other in fetched:
                await other.nack(requeue=True)

            if target_msg is None or target_envelope is None:
                raise KeyError("Pesan gagal tidak ditemukan di queue gagal")

            orig_raw = target_envelope.get("original_body", "")
            try:
                cmd_payload = json.loads(orig_raw)
                if not isinstance(cmd_payload, dict):
                    raise ValueError("Not a dict")
            except Exception as exc:
                await target_msg.nack(requeue=True)
                raise ValueError(f"Body pesan di failed queue bukan JSON valid dan perlu perbaikan manual: {exc}") from exc

            if override_notes is not None:
                cmd_payload["notes"] = override_notes
            elif isinstance(cmd_payload.get("notes"), str):
                cmd_payload["notes"] = cmd_payload["notes"].replace("[FORCE_TRANSIENT_ERROR]", "").strip()

            msg_id = str(cmd_payload.get("message_id") or target_envelope.get("message_id") or "")
            tx_id = str(cmd_payload.get("transaction_id") or target_envelope.get("transaction_id") or "")
            corr_id = str(cmd_payload.get("correlation_id") or target_envelope.get("correlation_id") or "")

            if reset_budget and msg_id:
                await asyncio.to_thread(reset_retry_counter, self.settings.app_b_db_path, msg_id)

            # 1) Publish back to main command queue and await broker publisher confirm
            await ch.default_exchange.publish(
                Message(
                    body=json.dumps(cmd_payload).encode("utf-8"),
                    content_type="application/json",
                    delivery_mode=DeliveryMode.PERSISTENT,
                    headers={"x-retry-count": 0, "x-republished-by": operator_username},
                    message_id=msg_id or None,
                    correlation_id=corr_id or None,
                ),
                routing_key=self.settings.rabbitmq_command_queue,
                mandatory=True,
            )

            # 2) Record proof of transfer BEFORE ACKing the failed-queue message
            await asyncio.to_thread(
                record_failed_transfer_audit,
                self.settings.app_b_db_path,
                msg_id,
                tx_id,
                corr_id,
                "REPUBLISHED_TO_COMMAND_BEFORE_ACK",
                f"Republished oleh {operator_username} dengan publisher confirm sebelum ACK failed queue",
            )

            # 3) ACK the original failed-queue message
            await target_msg.ack()
            return {
                "status": "republished",
                "message_id": msg_id,
                "transaction_id": tx_id,
                "correlation_id": corr_id,
                "proof": "TRANSFERRED_WITH_CONFIRM_BEFORE_ACK",
            }
        finally:
            await conn.close()

    async def _run_kafka_dispatcher(self) -> None:
        producer: Optional[AIOKafkaProducer] = None
        try:
            while not self._stop_event.is_set():
                try:
                    if producer is None:
                        producer = AIOKafkaProducer(
                            bootstrap_servers=self.settings.kafka_bootstrap_servers,
                            acks="all",
                            enable_idempotence=True,
                        )
                        await producer.start()
                        self.dispatcher_state = "running"
                        self.last_dispatcher_error = None

                    rows = await asyncio.to_thread(self._fetch_pending_outbox_events)
                    for row in rows:
                        await producer.send_and_wait(
                            row["topic"],
                            value=row["payload_json"].encode("utf-8"),
                            key=row["partition_key"].encode("utf-8"),
                        )
                        await asyncio.to_thread(self._mark_outbox_event_sent, row["event_id"])

                    await asyncio.sleep(self.settings.outbox_poll_interval_seconds)
                except asyncio.CancelledError:
                    raise
                except Exception as exc:
                    self.last_dispatcher_error = str(exc)
                    logger.warning("Dispatcher Kafka B mencoba ulang: %s", exc)
                    if producer is not None:
                        try:
                            await producer.stop()
                        except Exception:
                            pass
                        producer = None
                    await asyncio.sleep(2.0)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            self.dispatcher_state = "crashed"
            self.last_dispatcher_error = str(exc)
            logger.exception("Dispatcher Kafka B berhenti tidak terduga")
        finally:
            if producer is not None:
                await producer.stop()

    def _fetch_pending_outbox_events(self) -> list[dict]:
        conn = get_connection(self.settings.app_b_db_path)
        try:
            rows = conn.execute(
                """
                SELECT event_id, topic, partition_key, payload_json
                FROM outbox_events
                WHERE status = 'PENDING'
                ORDER BY created_at ASC
                LIMIT 20
                """
            ).fetchall()
            return [dict(r) for r in rows]
        finally:
            conn.close()

    def _mark_outbox_event_sent(self, event_id: str) -> None:
        conn = get_connection(self.settings.app_b_db_path)
        try:
            with immediate_tx(conn):
                conn.execute(
                    """
                    UPDATE outbox_events
                    SET status = 'SENT', sent_at = ?
                    WHERE event_id = ?
                    """,
                    (now_iso(), event_id),
                )
        finally:
            conn.close()
