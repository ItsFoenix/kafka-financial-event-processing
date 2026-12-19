import argparse
import json
import os
import random
import sys
import time
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from decimal import Decimal
from typing import Any
from uuid import uuid4

import uvicorn
from confluent_kafka import KafkaException, Producer
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel, Field

from common.logging_utils import get_logger
from common.schemas import EventType, FinancialEvent

KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "financial-transactions")
PRODUCER_ACKS = os.getenv("KAFKA_PRODUCER_ACKS", "all")

logger = get_logger("transaction-producer")

METRICS: dict[str, int] = {
    "events_published_total": 0,
    "events_duplicate_sent_total": 0,
    "events_invalid_sent_total": 0,
    "produce_errors_total": 0,
}


def create_kafka_producer() -> Producer:
    conf = {
        "bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS,
        "acks": PRODUCER_ACKS,
        "enable.idempotence": True,
        "retries": 20,
        "retry.backoff.ms": 250,
        "request.timeout.ms": 10000,
        "message.timeout.ms": 30000,
        "partitioner": "murmur2_random",
        "client.id": os.getenv("POD_NAME", "transaction-producer"),
    }
    return Producer(conf)


producer: Producer | None = None


def get_producer() -> Producer:
    global producer
    if producer is None:
        producer = create_kafka_producer()
    return producer


def publish_raw(key: str | None, value: str, headers: dict[str, str] | None = None) -> dict[str, Any]:
    """Synchronously produce a single message and return partition/offset metadata."""
    p = get_producer()
    delivery_result: dict[str, Any] = {}

    def on_delivery(err, msg) -> None:
        if err is not None:
            delivery_result["error"] = str(err)
        else:
            delivery_result["topic"] = msg.topic()
            delivery_result["partition"] = msg.partition()
            delivery_result["offset"] = msg.offset()
            delivery_result["key"] = msg.key().decode("utf-8") if msg.key() else None

    kafka_headers = [(k, v.encode("utf-8")) for k, v in (headers or {}).items()]
    try:
        p.produce(
            topic=KAFKA_TOPIC,
            key=key.encode("utf-8") if key is not None else None,
            value=value.encode("utf-8"),
            headers=kafka_headers or None,
            on_delivery=on_delivery,
        )
        p.flush(timeout=20.0)
    except KafkaException as exc:
        METRICS["produce_errors_total"] += 1
        raise RuntimeError(f"Kafka produce failed: {exc}") from exc

    if not delivery_result:
        METRICS["produce_errors_total"] += 1
        raise RuntimeError("Kafka delivery timed out before broker acknowledgement")

    if "error" in delivery_result:
        METRICS["produce_errors_total"] += 1
        raise RuntimeError(f"Kafka delivery failed: {delivery_result['error']}")

    return delivery_result


def publish_event(event: FinancialEvent, is_duplicate: bool = False) -> dict[str, Any]:
    payload = event.model_dump(mode="json")
    result = publish_raw(key=event.account_id, value=json.dumps(payload))
    METRICS["events_published_total"] += 1
    if is_duplicate:
        METRICS["events_duplicate_sent_total"] += 1

    logger.info(
        "Event published to Kafka",
        extra={
            "event_id": event.event_id,
            "transaction_id": event.transaction_id,
            "account_id": event.account_id,
            "event_type": event.event_type.value,
            "amount": str(event.amount),
            "sequence_number": event.sequence_number,
            "partition": result["partition"],
            "offset": result["offset"],
            "topic": result["topic"],
            "is_duplicate": is_duplicate,
        },
    )
    return {**result, "event": payload}


class SingleEventRequest(BaseModel):
    event_id: str | None = None
    transaction_id: str | None = None
    account_id: str
    event_type: EventType = EventType.DEPOSIT
    amount: Decimal = Decimal("100.00")
    sequence_number: int = 1
    target_account_id: str | None = None
    account_status: str | None = None
    currency: str = "USD"
    metadata: dict[str, Any] = Field(default_factory=dict)


class BatchRequest(BaseModel):
    accounts: list[str] = Field(default_factory=lambda: ["ACC-1001", "ACC-1002", "ACC-1003", "ACC-1004", "ACC-1005", "ACC-1006"])
    events_per_account: int = Field(default=5, ge=1, le=500)
    start_sequence: int = Field(default=1, ge=1)
    delay_ms: int = Field(default=0, ge=0, le=5000)
    base_amount: Decimal = Field(default=Decimal("100.00"), gt=Decimal("0"))
    event_type: EventType | None = None


class InvalidEventRequest(BaseModel):
    mode: str = Field(
        default="negative_amount",
        description="One of: malformed_json, negative_amount, missing_fields, invalid_event_type, transient_fail_exhaust",
    )
    account_id: str = "ACC-INVALID-1"
    sequence_number: int = 1


@asynccontextmanager
async def lifespan(_app: FastAPI):
    get_producer()
    logger.info(
        "Producer service started",
        extra={"bootstrap_servers": KAFKA_BOOTSTRAP_SERVERS, "topic": KAFKA_TOPIC},
    )
    yield
    if producer is not None:
        producer.flush(timeout=5.0)


app = FastAPI(title="Financial Transaction Event Producer", lifespan=lifespan)


@app.get("/health")
def health() -> dict[str, str]:
    return {"status": "healthy", "service": "transaction-producer"}


@app.get("/ready")
def ready() -> dict[str, Any]:
    try:
        md = get_producer().list_topics(timeout=3.0)
        return {
            "status": "ready",
            "brokers": len(md.brokers),
            "topic_exists": KAFKA_TOPIC in md.topics,
        }
    except Exception as exc:
        raise HTTPException(status_code=503, detail=f"Kafka not ready: {exc}") from exc


@app.get("/metrics")
def metrics() -> dict[str, Any]:
    return {
        "service": "transaction-producer",
        "topic": KAFKA_TOPIC,
        "acks": PRODUCER_ACKS,
        "idempotence": True,
        "bootstrap_servers": KAFKA_BOOTSTRAP_SERVERS,
        "metrics": METRICS,
    }


@app.post("/events")
def create_event(req: SingleEventRequest) -> dict[str, Any]:
    try:
        event = FinancialEvent(
            event_id=req.event_id or str(uuid4()),
            transaction_id=req.transaction_id or str(uuid4()),
            account_id=req.account_id,
            event_type=req.event_type,
            amount=req.amount,
            timestamp=datetime.now(timezone.utc).isoformat(),
            sequence_number=req.sequence_number,
            currency=req.currency,
            target_account_id=req.target_account_id,
            account_status=req.account_status,
            metadata=req.metadata,
        )
    except Exception as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc

    return publish_event(event)


@app.post("/events/duplicate")
def replay_event(event: FinancialEvent) -> dict[str, Any]:
    """Re-emit an existing FinancialEvent with the exact same event_id."""
    return publish_event(event, is_duplicate=True)


@app.post("/events/ordered-batch")
def send_ordered_batch(req: BatchRequest) -> dict[str, Any]:
    """Emit sequential per-account events (sequence_number = start_sequence..N)."""
    results: list[dict[str, Any]] = []
    partition_map: dict[str, set[int]] = {acc: set() for acc in req.accounts}

    for seq in range(req.start_sequence, req.start_sequence + req.events_per_account):
        for idx, acc in enumerate(req.accounts):
            etype = req.event_type or (EventType.DEPOSIT if seq % 2 == 1 else EventType.WITHDRAWAL)
            amount = req.base_amount + Decimal(seq * 10 + idx)
            if etype == EventType.WITHDRAWAL and seq == req.start_sequence:
                # Start with a deposit so balances stay positive during mixed tests unless forced.
                etype = EventType.DEPOSIT
            event = FinancialEvent(
                account_id=acc,
                event_type=etype,
                amount=amount if etype != EventType.STATUS_CHANGE else Decimal("0.00"),
                sequence_number=seq,
                target_account_id=req.accounts[(idx + 1) % len(req.accounts)] if etype == EventType.TRANSFER else None,
                account_status="ACTIVE" if etype == EventType.STATUS_CHANGE else None,
                metadata={"batch_mode": "ordered"},
            )
            res = publish_event(event)
            partition_map[acc].add(res["partition"])
            results.append(
                {
                    "account_id": acc,
                    "sequence_number": seq,
                    "event_id": event.event_id,
                    "event_type": etype.value,
                    "amount": str(event.amount),
                    "partition": res["partition"],
                    "offset": res["offset"],
                }
            )
            if req.delay_ms > 0:
                time.sleep(req.delay_ms / 1000.0)

    return {
        "published_count": len(results),
        "account_partitions": {acc: sorted(parts) for acc, parts in partition_map.items()},
        "records": results,
    }


@app.post("/events/batch")
def send_random_batch(req: BatchRequest) -> dict[str, Any]:
    """Emit events distributed across multiple accounts (ideal for parallel/failover tests)."""
    results: list[dict[str, Any]] = []
    event_choices = [EventType.DEPOSIT, EventType.WITHDRAWAL, EventType.TRANSFER, EventType.STATUS_CHANGE]

    for seq in range(req.start_sequence, req.start_sequence + req.events_per_account):
        for idx, acc in enumerate(req.accounts):
            etype = req.event_type or random.choice(event_choices)
            amount = Decimal(str(round(random.uniform(25.0, 15000.0), 2)))
            event = FinancialEvent(
                account_id=acc,
                event_type=etype,
                amount=Decimal("0.00") if etype == EventType.STATUS_CHANGE else amount,
                sequence_number=seq,
                target_account_id=req.accounts[(idx + 1) % len(req.accounts)] if etype == EventType.TRANSFER else None,
                account_status="VERIFIED" if etype == EventType.STATUS_CHANGE else None,
                metadata={"batch_mode": "stream"},
            )
            res = publish_event(event)
            results.append(
                {
                    "account_id": acc,
                    "sequence_number": seq,
                    "event_id": event.event_id,
                    "event_type": etype.value,
                    "amount": str(event.amount),
                    "partition": res["partition"],
                    "offset": res["offset"],
                }
            )
            if req.delay_ms > 0:
                time.sleep(req.delay_ms / 1000.0)

    return {"published_count": len(results), "records": results}


@app.post("/events/invalid")
def send_invalid_event(req: InvalidEventRequest) -> dict[str, Any]:
    """Send an intentionally invalid or malformed event for DLQ testing."""
    event_id = str(uuid4())
    if req.mode == "malformed_json":
        raw_value = '{"event_id": "broken-json", "account_id": "' + req.account_id + '", "amount": '
    elif req.mode == "negative_amount":
        raw_value = json.dumps(
            {
                "event_id": event_id,
                "transaction_id": str(uuid4()),
                "account_id": req.account_id,
                "event_type": "deposit",
                "amount": "-500.00",
                "timestamp": datetime.now(timezone.utc).isoformat(),
                "sequence_number": req.sequence_number,
            }
        )
    elif req.mode == "missing_fields":
        raw_value = json.dumps({"event_id": event_id, "event_type": "deposit"})
    elif req.mode == "invalid_event_type":
        raw_value = json.dumps(
            {
                "event_id": event_id,
                "transaction_id": str(uuid4()),
                "account_id": req.account_id,
                "event_type": "crypto_rugpull",
                "amount": "100.00",
                "timestamp": datetime.now(timezone.utc).isoformat(),
                "sequence_number": req.sequence_number,
            }
        )
    elif req.mode == "transient_fail_exhaust":
        raw_value = json.dumps(
            {
                "event_id": event_id,
                "transaction_id": str(uuid4()),
                "account_id": req.account_id,
                "event_type": "deposit",
                "amount": "250.00",
                "timestamp": datetime.now(timezone.utc).isoformat(),
                "sequence_number": req.sequence_number,
                "metadata": {"simulate_fail_times": 99},
            }
        )
    else:
        raise HTTPException(status_code=400, detail=f"Unknown invalid mode: {req.mode}")

    res = publish_raw(key=req.account_id, value=raw_value, headers={"x-invalid-mode": req.mode})
    METRICS["events_invalid_sent_total"] += 1
    logger.warning(
        "Invalid test event published to Kafka",
        extra={
            "event_id": event_id,
            "account_id": req.account_id,
            "mode": req.mode,
            "partition": res["partition"],
            "offset": res["offset"],
        },
    )
    return {**res, "mode": req.mode, "raw_payload": raw_value}


def run_cli(argv: list[str]) -> int:
    parser = argparse.ArgumentParser(description="Financial Transaction Producer CLI")
    sub = parser.add_subparsers(dest="cmd", required=True)

    p_send = sub.add_parser("send", help="Send one valid transaction event")
    p_send.add_argument("--account-id", required=True)
    p_send.add_argument("--event-type", default="deposit", choices=[e.value for e in EventType])
    p_send.add_argument("--amount", default="100.00")
    p_send.add_argument("--sequence", type=int, default=1)
    p_send.add_argument("--event-id", default=None)
    p_send.add_argument("--target-account-id", default=None)
    p_send.add_argument("--account-status", default=None)

    p_batch = sub.add_parser("ordered-batch", help="Send ordered events per account")
    p_batch.add_argument("--accounts", nargs="+", default=["ACC-1001", "ACC-1002", "ACC-1003"])
    p_batch.add_argument("--count", type=int, default=5)
    p_batch.add_argument("--delay-ms", type=int, default=0)

    p_inv = sub.add_parser("invalid", help="Send invalid event for DLQ verification")
    p_inv.add_argument("--mode", default="negative_amount")
    p_inv.add_argument("--account-id", default="ACC-INVALID-1")

    args = parser.parse_args(argv)
    if args.cmd == "send":
        out = create_event(
            SingleEventRequest(
                event_id=args.event_id,
                account_id=args.account_id,
                event_type=EventType(args.event_type),
                amount=Decimal(args.amount),
                sequence_number=args.sequence,
                target_account_id=args.target_account_id,
                account_status=args.account_status,
            )
        )
    elif args.cmd == "ordered-batch":
        out = send_ordered_batch(
            BatchRequest(accounts=args.accounts, events_per_account=args.count, delay_ms=args.delay_ms)
        )
    else:
        out = send_invalid_event(InvalidEventRequest(mode=args.mode, account_id=args.account_id))

    print(json.dumps(out, indent=2, default=str))
    return 0


if __name__ == "__main__":
    if len(sys.argv) > 1 and sys.argv[1] == "cli":
        sys.exit(run_cli(sys.argv[2:]))
    port = int(os.getenv("PORT", "8000"))
    uvicorn.run(app, host="0.0.0.0", port=port, log_level="warning")
