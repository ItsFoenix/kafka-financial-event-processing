import json
import os
import signal
import socket
import threading
import time
from abc import ABC, abstractmethod
from collections.abc import Callable
from contextlib import contextmanager
from typing import Any
from uuid import uuid4

import psycopg2
from confluent_kafka import Consumer, KafkaError, KafkaException, Producer, TopicPartition
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel, ValidationError

from common.logging_utils import get_logger
from common.schemas import DLQEnvelope, FinancialEvent


class NonRetryableError(Exception):
    """Raised when an event is malformed or violates schema rules and must go to DLQ."""


class RetryableError(Exception):
    """Raised for transient processing failures that should be retried up to MAX_RETRIES."""


class RecoverDLQRequest(BaseModel):
    corrected_payload: dict[str, Any] | None = None


class BaseFinancialConsumer(ABC):
    """Shared Kafka consumer lifecycle with manual commits, idempotency, retries, and DLQ."""

    def __init__(self, service_name: str, consumer_group: str) -> None:
        self.service_name = service_name
        self.consumer_group = consumer_group
        self.pod_name = os.getenv("POD_NAME", socket.gethostname())

        self.bootstrap_servers = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
        self.source_topic = os.getenv("KAFKA_TOPIC", "financial-transactions")
        self.dlq_topic = os.getenv("KAFKA_DLQ_TOPIC", "financial-transactions-dlq")

        self.max_retries = int(os.getenv("MAX_RETRIES", "3"))
        self.retry_backoff_ms = int(os.getenv("RETRY_BACKOFF_MS", "300"))
        self.auto_offset_reset = os.getenv("AUTO_OFFSET_RESET", "earliest")
        self.processing_delay_ms = int(os.getenv("PROCESSING_DELAY_MS", "0"))

        self.db_host = os.getenv("DB_HOST", "postgres")
        self.db_port = int(os.getenv("DB_PORT", "5432"))
        self.db_name = os.getenv("DB_NAME", "financial_db")
        self.db_user = os.getenv("DB_USER", "postgres")
        self.db_password = os.getenv("DB_PASSWORD", "postgres")

        self.logger = get_logger(service_name, consumer_group)
        self.stop_event = threading.Event()
        self.ready_flag = False
        self.assigned_partitions: list[int] = []
        self._lock = threading.Lock()
        self._transient_attempts: dict[str, int] = {}

        self.metrics: dict[str, int] = {
            "messages_consumed_total": 0,
            "events_processed_total": 0,
            "deduplicated_events_total": 0,
            "retries_total": 0,
            "dlq_routed_total": 0,
            "dlq_recovered_total": 0,
            "rebalances_total": 0,
        }

        self._dlq_producer: Producer | None = None
        self._consumer: Consumer | None = None
        self._worker_thread: threading.Thread | None = None

    def get_db_connection(self):
        return psycopg2.connect(
            host=self.db_host,
            port=self.db_port,
            dbname=self.db_name,
            user=self.db_user,
            password=self.db_password,
            connect_timeout=5,
        )

    @contextmanager
    def db_cursor(self):
        conn = self.get_db_connection()
        try:
            with conn:
                with conn.cursor() as cur:
                    yield conn, cur
        finally:
            conn.close()

    def ensure_base_tables(self) -> None:
        ddl = """
        CREATE TABLE IF NOT EXISTS dlq_records (
            id SERIAL PRIMARY KEY,
            dlq_id VARCHAR(64) UNIQUE NOT NULL,
            consumer_group VARCHAR(128) NOT NULL,
            source_topic VARCHAR(128) NOT NULL,
            dlq_topic VARCHAR(128) NOT NULL,
            kafka_partition INT NOT NULL,
            kafka_offset BIGINT NOT NULL,
            message_key VARCHAR(128),
            error_type VARCHAR(128) NOT NULL,
            error_message TEXT NOT NULL,
            retry_count INT NOT NULL DEFAULT 0,
            raw_payload TEXT NOT NULL,
            pod_name VARCHAR(128) NOT NULL,
            status VARCHAR(32) NOT NULL DEFAULT 'PENDING',
            recovered_event_id VARCHAR(64),
            recovered_at TIMESTAMPTZ,
            created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
        );
        """
        with self.db_cursor() as (_conn, cur):
            cur.execute(ddl)

    def init_database(self) -> None:
        """Retry DB connection until PostgreSQL is ready and initialize tables."""
        while not self.stop_event.is_set():
            try:
                self.ensure_base_tables()
                self.ensure_service_tables()
                self.logger.info("Database schema initialized successfully")
                return
            except Exception as exc:
                self.logger.warning(
                    "Waiting for PostgreSQL to become ready",
                    extra={"error": str(exc)},
                )
                time.sleep(2)

    @abstractmethod
    def ensure_service_tables(self) -> None:
        """Create service-specific PostgreSQL tables."""

    @abstractmethod
    def handle_valid_event(
        self,
        cur,
        event: FinancialEvent,
        partition: int,
        offset: int,
    ) -> bool:
        """
        Process a validated event inside an active DB transaction.
        Returns True if newly processed, False if deduplicated (already seen event_id).
        """

    def get_dlq_producer(self) -> Producer:
        if self._dlq_producer is None:
            self._dlq_producer = Producer(
                {
                    "bootstrap.servers": self.bootstrap_servers,
                    "acks": "all",
                    "enable.idempotence": True,
                    "partitioner": "murmur2_random",
                    "client.id": f"{self.service_name}-{self.pod_name}-dlq",
                }
            )
        return self._dlq_producer

    def _on_assign(self, _consumer: Consumer, partitions: list[TopicPartition]) -> None:
        part_ids = sorted(p.partition for p in partitions)
        with self._lock:
            self.assigned_partitions = part_ids
            self.metrics["rebalances_total"] += 1
        self.logger.info(
            "Consumer partitions assigned",
            extra={
                "assigned_partitions": part_ids,
                "partition_count": len(part_ids),
                "rebalances_total": self.metrics["rebalances_total"],
            },
        )

    def _on_revoke(self, _consumer: Consumer, partitions: list[TopicPartition]) -> None:
        revoked_ids = sorted(p.partition for p in partitions)
        with self._lock:
            self.assigned_partitions = []
        self.logger.info(
            "Consumer partitions revoked (rebalance starting)",
            extra={"revoked_partitions": revoked_ids},
        )

    def _create_consumer(self) -> Consumer:
        conf = {
            "bootstrap.servers": self.bootstrap_servers,
            "group.id": self.consumer_group,
            "enable.auto.commit": False,
            "auto.offset.reset": self.auto_offset_reset,
            "session.timeout.ms": 10000,
            "heartbeat.interval.ms": 3000,
            "max.poll.interval.ms": 60000,
            "client.id": f"{self.service_name}-{self.pod_name}",
        }
        c = Consumer(conf)
        c.subscribe([self.source_topic], on_assign=self._on_assign, on_revoke=self._on_revoke)
        return c

    def _parse_and_validate(self, raw_payload: str) -> FinancialEvent:
        try:
            data = json.loads(raw_payload)
        except json.JSONDecodeError as exc:
            raise NonRetryableError(f"Invalid JSON payload: {exc}") from exc

        if not isinstance(data, dict):
            raise NonRetryableError("Payload must be a JSON object")

        try:
            return FinancialEvent.model_validate(data)
        except ValidationError as exc:
            raise NonRetryableError(f"Schema validation failed: {exc}") from exc

    def _route_to_dlq(
        self,
        key: str | None,
        raw_payload: str,
        partition: int,
        offset: int,
        error_type: str,
        error_message: str,
        retry_count: int,
    ) -> None:
        envelope = DLQEnvelope(
            source_topic=self.source_topic,
            partition=partition,
            offset=offset,
            consumer_group=self.consumer_group,
            pod_name=self.pod_name,
            key=key,
            error_type=error_type,
            error_message=error_message,
            retry_count=retry_count,
            raw_payload=raw_payload,
        )
        delivery_err: dict[str, str] = {}

        def on_delivery(err, _msg) -> None:
            if err is not None:
                delivery_err["error"] = str(err)

        p = self.get_dlq_producer()
        p.produce(
            topic=self.dlq_topic,
            key=key.encode("utf-8") if key is not None else None,
            value=envelope.model_dump_json().encode("utf-8"),
            on_delivery=on_delivery,
        )
        p.flush(timeout=10.0)

        if "error" in delivery_err:
            raise RuntimeError(f"Failed to produce to DLQ: {delivery_err['error']}")

        try:
            with self.db_cursor() as (_conn, cur):
                cur.execute(
                    """
                    INSERT INTO dlq_records (
                        dlq_id, consumer_group, source_topic, dlq_topic,
                        kafka_partition, kafka_offset, message_key,
                        error_type, error_message, retry_count, raw_payload, pod_name
                    )
                    VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                    ON CONFLICT (dlq_id) DO NOTHING
                    """,
                    (
                        envelope.dlq_id,
                        self.consumer_group,
                        self.source_topic,
                        self.dlq_topic,
                        partition,
                        offset,
                        key,
                        error_type,
                        error_message,
                        retry_count,
                        raw_payload,
                        self.pod_name,
                    ),
                )
        except Exception as db_exc:
            self.logger.error(
                "DLQ record published to Kafka but DB audit insert failed",
                extra={"dlq_id": envelope.dlq_id, "error": str(db_exc)},
            )

        with self._lock:
            self.metrics["dlq_routed_total"] += 1

        self.logger.error(
            "Event routed to Dead Letter Queue",
            extra={
                "dlq_id": envelope.dlq_id,
                "dlq_topic": self.dlq_topic,
                "account_id": key,
                "partition": partition,
                "offset": offset,
                "retry_count": retry_count,
                "error_type": error_type,
                "error_message": error_message,
            },
        )

    def _process_message(self, msg) -> None:
        partition = msg.partition()
        offset = msg.offset()
        key = msg.key().decode("utf-8", errors="replace") if msg.key() is not None else None
        raw_payload = msg.value().decode("utf-8", errors="replace") if msg.value() is not None else ""

        with self._lock:
            self.metrics["messages_consumed_total"] += 1

        if self.processing_delay_ms > 0:
            time.sleep(self.processing_delay_ms / 1000.0)

        try:
            event = self._parse_and_validate(raw_payload)
        except NonRetryableError as exc:
            self._route_to_dlq(
                key=key,
                raw_payload=raw_payload,
                partition=partition,
                offset=offset,
                error_type="NonRetryableValidationError",
                error_message=str(exc),
                retry_count=0,
            )
            return

        attempt = 0
        while True:
            try:
                # Optional transient error simulation hook for verifying bounded retries
                sim_fails = int(event.metadata.get("simulate_fail_times", 0))
                if sim_fails > 0:
                    seen = self._transient_attempts.get(event.event_id, 0) + 1
                    self._transient_attempts[event.event_id] = seen
                    if seen <= sim_fails:
                        raise RetryableError(
                            f"Simulated transient failure {seen}/{sim_fails} for event {event.event_id}"
                        )

                with self.db_cursor() as (_conn, cur):
                    newly_processed = self.handle_valid_event(cur, event, partition, offset)

                if newly_processed:
                    with self._lock:
                        self.metrics["events_processed_total"] += 1
                    self.logger.info(
                        "Event processed and persisted",
                        extra={
                            "event_id": event.event_id,
                            "transaction_id": event.transaction_id,
                            "account_id": event.account_id,
                            "event_type": event.event_type.value,
                            "amount": str(event.amount),
                            "sequence_number": event.sequence_number,
                            "partition": partition,
                            "offset": offset,
                            "deduplication_hit": False,
                            "retries": attempt,
                        },
                    )
                else:
                    with self._lock:
                        self.metrics["deduplicated_events_total"] += 1
                    self.logger.warning(
                        "Duplicate event skipped via idempotency check",
                        extra={
                            "event_id": event.event_id,
                            "transaction_id": event.transaction_id,
                            "account_id": event.account_id,
                            "sequence_number": event.sequence_number,
                            "partition": partition,
                            "offset": offset,
                            "deduplication_hit": True,
                        },
                    )
                return

            except NonRetryableError as exc:
                self._route_to_dlq(
                    key=key,
                    raw_payload=raw_payload,
                    partition=partition,
                    offset=offset,
                    error_type="NonRetryableError",
                    error_message=str(exc),
                    retry_count=attempt,
                )
                return
            except Exception as exc:
                if attempt < self.max_retries:
                    attempt += 1
                    with self._lock:
                        self.metrics["retries_total"] += 1
                    backoff_sec = (self.retry_backoff_ms / 1000.0) * attempt
                    self.logger.warning(
                        "Transient processing error; retrying",
                        extra={
                            "event_id": event.event_id,
                            "account_id": event.account_id,
                            "partition": partition,
                            "offset": offset,
                            "retry_attempt": attempt,
                            "max_retries": self.max_retries,
                            "backoff_sec": backoff_sec,
                            "error": str(exc),
                        },
                    )
                    time.sleep(backoff_sec)
                else:
                    self._route_to_dlq(
                        key=key,
                        raw_payload=raw_payload,
                        partition=partition,
                        offset=offset,
                        error_type=type(exc).__name__,
                        error_message=f"Exhausted {self.max_retries} retries: {exc}",
                        retry_count=attempt,
                    )
                    return

    def run_consumer_loop(self) -> None:
        self.init_database()
        while not self.stop_event.is_set():
            try:
                self._consumer = self._create_consumer()
                self.ready_flag = True
                self.logger.info(
                    "Kafka consumer loop started",
                    extra={
                        "bootstrap_servers": self.bootstrap_servers,
                        "source_topic": self.source_topic,
                        "dlq_topic": self.dlq_topic,
                    },
                )
                while not self.stop_event.is_set():
                    msg = self._consumer.poll(timeout=1.0)
                    if msg is None:
                        continue
                    if msg.error():
                        if msg.error().code() == KafkaError._PARTITION_EOF:
                            continue
                        self.logger.error(
                            "Kafka poll error",
                            extra={"error": str(msg.error())},
                        )
                        time.sleep(1.0)
                        continue

                    self._process_message(msg)
                    # Explicit synchronous offset commit AFTER DB persistence or DLQ routing.
                    self._consumer.commit(message=msg, asynchronous=False)
            except KafkaException as exc:
                self.ready_flag = False
                self.logger.error("Kafka consumer exception; reconnecting", extra={"error": str(exc)})
                time.sleep(2.0)
            except Exception as exc:
                self.ready_flag = False
                self.logger.error("Unexpected consumer loop error", extra={"error": str(exc)}, exc_info=True)
                time.sleep(2.0)
            finally:
                if self._consumer is not None:
                    try:
                        self._consumer.close()
                    except Exception:
                        pass
                    self._consumer = None

    def start(self) -> None:
        self._worker_thread = threading.Thread(target=self.run_consumer_loop, daemon=True)
        self._worker_thread.start()

    def stop(self) -> None:
        self.stop_event.set()
        if self._worker_thread is not None:
            self._worker_thread.join(timeout=10.0)
        if self._dlq_producer is not None:
            self._dlq_producer.flush(timeout=5.0)

    def recover_dlq_record(self, dlq_id: str, corrected_payload: dict[str, Any] | None = None) -> dict[str, Any]:
        """Inspect a DLQ record by dlq_id and replay a corrected event back to source_topic."""
        with self.db_cursor() as (_conn, cur):
            cur.execute(
                """
                SELECT dlq_id, raw_payload, message_key, status
                FROM dlq_records
                WHERE dlq_id = %s
                """,
                (dlq_id,),
            )
            row = cur.fetchone()
            if row is None:
                raise HTTPException(status_code=404, detail=f"DLQ record {dlq_id} not found")

            _, raw_payload, msg_key, status = row
            if status == "RECOVERED":
                raise HTTPException(status_code=409, detail=f"DLQ record {dlq_id} already recovered")

            if corrected_payload is not None:
                candidate = dict(corrected_payload)
            else:
                try:
                    candidate = json.loads(raw_payload)
                except json.JSONDecodeError as exc:
                    raise HTTPException(
                        status_code=400,
                        detail=f"Raw payload is not valid JSON; provide corrected_payload: {exc}",
                    ) from exc

            # Ensure recovered event gets a clean metadata & valid schema
            if "event_id" not in candidate or not candidate["event_id"]:
                candidate["event_id"] = str(uuid4())
            if "metadata" in candidate and isinstance(candidate["metadata"], dict):
                candidate["metadata"].pop("simulate_fail_times", None)

            try:
                event = FinancialEvent.model_validate(candidate)
            except ValidationError as exc:
                raise HTTPException(status_code=422, detail=f"Corrected event still invalid: {exc}") from exc

            delivery_meta: dict[str, Any] = {}

            def on_delivery(err, msg) -> None:
                if err is not None:
                    delivery_meta["error"] = str(err)
                else:
                    delivery_meta["partition"] = msg.partition()
                    delivery_meta["offset"] = msg.offset()

            p = self.get_dlq_producer()
            p.produce(
                topic=self.source_topic,
                key=event.account_id.encode("utf-8"),
                value=json.dumps(event.model_dump(mode="json")).encode("utf-8"),
                headers=[("x-dlq-recovered-from", dlq_id.encode("utf-8"))],
                on_delivery=on_delivery,
            )
            p.flush(timeout=10.0)
            if "error" in delivery_meta:
                raise HTTPException(status_code=500, detail=delivery_meta["error"])

            cur.execute(
                """
                UPDATE dlq_records
                SET status = 'RECOVERED', recovered_event_id = %s, recovered_at = NOW()
                WHERE dlq_id = %s
                """,
                (event.event_id, dlq_id),
            )

        with self._lock:
            self.metrics["dlq_recovered_total"] += 1

        self.logger.info(
            "DLQ record recovered and replayed to main topic",
            extra={
                "dlq_id": dlq_id,
                "recovered_event_id": event.event_id,
                "account_id": event.account_id,
                "partition": delivery_meta["partition"],
                "offset": delivery_meta["offset"],
            },
        )
        return {
            "status": "RECOVERED",
            "dlq_id": dlq_id,
            "recovered_event_id": event.event_id,
            "topic": self.source_topic,
            "partition": delivery_meta["partition"],
            "offset": delivery_meta["offset"],
        }


def build_consumer_app(
    consumer: BaseFinancialConsumer,
    title: str,
    register_routes: Callable[[FastAPI, BaseFinancialConsumer], None] | None = None,
) -> FastAPI:
    from contextlib import asynccontextmanager

    @asynccontextmanager
    async def lifespan(_app: FastAPI):
        def handle_sig(_signum, _frame):
            consumer.stop()

        signal.signal(signal.SIGTERM, handle_sig)
        consumer.start()
        yield
        consumer.stop()

    app = FastAPI(title=title, lifespan=lifespan)

    @app.get("/health")
    def health() -> dict[str, Any]:
        return {
            "status": "healthy",
            "service": consumer.service_name,
            "consumer_group": consumer.consumer_group,
            "pod_name": consumer.pod_name,
        }

    @app.get("/ready")
    def ready() -> dict[str, Any]:
        if not consumer.ready_flag:
            raise HTTPException(status_code=503, detail="Consumer not yet subscribed")
        return {
            "status": "ready",
            "pod_name": consumer.pod_name,
            "assigned_partitions": consumer.assigned_partitions,
        }

    @app.get("/metrics")
    def metrics() -> dict[str, Any]:
        with consumer._lock:
            return {
                "service": consumer.service_name,
                "consumer_group": consumer.consumer_group,
                "pod_name": consumer.pod_name,
                "assigned_partitions": list(consumer.assigned_partitions),
                "metrics": dict(consumer.metrics),
            }

    @app.get("/dlq")
    def list_dlq(limit: int = 50) -> dict[str, Any]:
        with consumer.db_cursor() as (_conn, cur):
            cur.execute(
                """
                SELECT dlq_id, consumer_group, kafka_partition, kafka_offset,
                       message_key, error_type, error_message, retry_count,
                       raw_payload, pod_name, status, recovered_event_id, created_at
                FROM dlq_records
                WHERE consumer_group = %s
                ORDER BY id DESC
                LIMIT %s
                """,
                (consumer.consumer_group, limit),
            )
            cols = [d[0] for d in cur.description]
            rows = [dict(zip(cols, r)) for r in cur.fetchall()]
        return {"consumer_group": consumer.consumer_group, "count": len(rows), "records": rows}

    @app.post("/dlq/{dlq_id}/recover")
    def recover_dlq(dlq_id: str, req: RecoverDLQRequest | None = None) -> dict[str, Any]:
        return consumer.recover_dlq_record(
            dlq_id,
            corrected_payload=req.corrected_payload if req else None,
        )

    if register_routes is not None:
        register_routes(app, consumer)

    return app
