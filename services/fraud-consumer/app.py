import json
import os
from decimal import Decimal

import uvicorn
from fastapi import FastAPI

from common.consumer_base import BaseFinancialConsumer, build_consumer_app
from common.schemas import EventType, FinancialEvent

HIGH_VALUE_THRESHOLD = Decimal(os.getenv("HIGH_VALUE_THRESHOLD", "10000.00"))
LARGE_OUTFLOW_THRESHOLD = Decimal(os.getenv("LARGE_OUTFLOW_THRESHOLD", "5000.00"))


class FraudDetectionConsumer(BaseFinancialConsumer):
    """Independently inspects transaction events for fraud rules and maintains an audit statement."""

    def __init__(self) -> None:
        group_id = os.getenv("KAFKA_CONSUMER_GROUP", "fraud-detection-group")
        super().__init__(service_name="fraud-detection-service", consumer_group=group_id)

    def ensure_service_tables(self) -> None:
        ddl = """
        CREATE TABLE IF NOT EXISTS fraud_processed_events (
            id BIGSERIAL PRIMARY KEY,
            event_id VARCHAR(64) UNIQUE NOT NULL,
            transaction_id VARCHAR(64) NOT NULL,
            account_id VARCHAR(64) NOT NULL,
            kafka_partition INT NOT NULL,
            kafka_offset BIGINT NOT NULL,
            pod_name VARCHAR(128) NOT NULL,
            processed_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
        );

        CREATE TABLE IF NOT EXISTS transaction_audit_log (
            id BIGSERIAL PRIMARY KEY,
            event_id VARCHAR(64) UNIQUE NOT NULL,
            transaction_id VARCHAR(64) NOT NULL,
            account_id VARCHAR(64) NOT NULL,
            event_type VARCHAR(32) NOT NULL,
            amount NUMERIC(18, 2) NOT NULL,
            sequence_number INT NOT NULL,
            risk_status VARCHAR(32) NOT NULL,
            kafka_partition INT NOT NULL,
            kafka_offset BIGINT NOT NULL,
            created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
        );

        CREATE TABLE IF NOT EXISTS fraud_alerts (
            id BIGSERIAL PRIMARY KEY,
            event_id VARCHAR(64) UNIQUE NOT NULL,
            transaction_id VARCHAR(64) NOT NULL,
            account_id VARCHAR(64) NOT NULL,
            event_type VARCHAR(32) NOT NULL,
            amount NUMERIC(18, 2) NOT NULL,
            rule_triggered VARCHAR(64) NOT NULL,
            severity VARCHAR(16) NOT NULL,
            details JSONB NOT NULL,
            created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
        );
        """
        with self.db_cursor() as (_conn, cur):
            cur.execute(ddl)

    def _evaluate_fraud_rules(self, event: FinancialEvent) -> tuple[str, str, dict] | None:
        if event.amount >= HIGH_VALUE_THRESHOLD:
            return (
                "HIGH_VALUE_TRANSACTION",
                "HIGH",
                {"amount": str(event.amount), "threshold": str(HIGH_VALUE_THRESHOLD)},
            )
        if event.event_type in (EventType.WITHDRAWAL, EventType.TRANSFER) and event.amount >= LARGE_OUTFLOW_THRESHOLD:
            return (
                "LARGE_OUTFLOW",
                "MEDIUM",
                {
                    "event_type": event.event_type.value,
                    "amount": str(event.amount),
                    "threshold": str(LARGE_OUTFLOW_THRESHOLD),
                },
            )
        if event.event_type == EventType.TRANSFER and event.target_account_id == event.account_id:
            return (
                "SELF_TRANSFER",
                "MEDIUM",
                {"account_id": event.account_id, "target_account_id": event.target_account_id},
            )
        if event.event_type == EventType.STATUS_CHANGE and (event.account_status or "").upper() in {
            "FROZEN",
            "SUSPENDED",
            "FLAGGED",
        }:
            return (
                "SUSPICIOUS_STATUS_CHANGE",
                "HIGH",
                {"account_status": event.account_status},
            )
        return None

    def handle_valid_event(
        self,
        cur,
        event: FinancialEvent,
        partition: int,
        offset: int,
    ) -> bool:
        cur.execute(
            """
            INSERT INTO fraud_processed_events (
                event_id, transaction_id, account_id, kafka_partition, kafka_offset, pod_name
            )
            VALUES (%s, %s, %s, %s, %s, %s)
            ON CONFLICT (event_id) DO NOTHING
            RETURNING event_id
            """,
            (event.event_id, event.transaction_id, event.account_id, partition, offset, self.pod_name),
        )
        if cur.fetchone() is None:
            return False

        alert = self._evaluate_fraud_rules(event)
        risk_status = "FLAGGED" if alert else "CLEAR"

        cur.execute(
            """
            INSERT INTO transaction_audit_log (
                event_id, transaction_id, account_id, event_type, amount,
                sequence_number, risk_status, kafka_partition, kafka_offset
            )
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (event_id) DO NOTHING
            """,
            (
                event.event_id,
                event.transaction_id,
                event.account_id,
                event.event_type.value,
                event.amount,
                event.sequence_number,
                risk_status,
                partition,
                offset,
            ),
        )

        if alert:
            rule_name, severity, details = alert
            cur.execute(
                """
                INSERT INTO fraud_alerts (
                    event_id, transaction_id, account_id, event_type, amount,
                    rule_triggered, severity, details
                )
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s::jsonb)
                ON CONFLICT (event_id) DO NOTHING
                """,
                (
                    event.event_id,
                    event.transaction_id,
                    event.account_id,
                    event.event_type.value,
                    event.amount,
                    rule_name,
                    severity,
                    json.dumps(details),
                ),
            )
            self.logger.warning(
                "Fraud alert triggered",
                extra={
                    "event_id": event.event_id,
                    "account_id": event.account_id,
                    "rule_triggered": rule_name,
                    "severity": severity,
                    "amount": str(event.amount),
                    "partition": partition,
                    "offset": offset,
                },
            )

        return True


def register_fraud_routes(app: FastAPI, consumer: BaseFinancialConsumer) -> None:
    @app.get("/alerts")
    def get_alerts(limit: int = 50) -> dict:
        with consumer.db_cursor() as (_conn, cur):
            cur.execute(
                """
                SELECT id, event_id, transaction_id, account_id, event_type,
                       amount, rule_triggered, severity, details, created_at
                FROM fraud_alerts
                ORDER BY id DESC
                LIMIT %s
                """,
                (limit,),
            )
            cols = [d[0] for d in cur.description]
            rows = [dict(zip(cols, r)) for r in cur.fetchall()]
        return {"count": len(rows), "alerts": rows}

    @app.get("/statements/{account_id}")
    def get_statement(account_id: str) -> dict:
        with consumer.db_cursor() as (_conn, cur):
            cur.execute(
                """
                SELECT event_id, transaction_id, event_type, amount, sequence_number,
                       risk_status, kafka_partition, kafka_offset, created_at
                FROM transaction_audit_log
                WHERE account_id = %s
                ORDER BY kafka_offset ASC
                """,
                (account_id,),
            )
            cols = [d[0] for d in cur.description]
            rows = [dict(zip(cols, r)) for r in cur.fetchall()]
        return {"account_id": account_id, "count": len(rows), "statement": rows}


consumer_instance = FraudDetectionConsumer()
app = build_consumer_app(
    consumer_instance,
    title="Fraud Detection & Audit Consumer Service",
    register_routes=register_fraud_routes,
)

if __name__ == "__main__":
    port = int(os.getenv("PORT", "8000"))
    uvicorn.run(app, host="0.0.0.0", port=port, log_level="warning")
