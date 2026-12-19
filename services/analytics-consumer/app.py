import os
from decimal import Decimal

import uvicorn
from fastapi import FastAPI

from common.consumer_base import BaseFinancialConsumer, build_consumer_app
from common.schemas import EventType, FinancialEvent


class FinancialAnalyticsConsumer(BaseFinancialConsumer):
    """Computes real-time account balances and stores ordered per-account event history."""

    def __init__(self) -> None:
        group_id = os.getenv("KAFKA_CONSUMER_GROUP", "financial-analytics-group")
        super().__init__(service_name="financial-analytics-service", consumer_group=group_id)

    def ensure_service_tables(self) -> None:
        ddl = """
        CREATE TABLE IF NOT EXISTS analytics_processed_events (
            id BIGSERIAL PRIMARY KEY,
            event_id VARCHAR(64) UNIQUE NOT NULL,
            transaction_id VARCHAR(64) NOT NULL,
            account_id VARCHAR(64) NOT NULL,
            event_type VARCHAR(32) NOT NULL,
            amount NUMERIC(18, 2) NOT NULL,
            target_account_id VARCHAR(64),
            sequence_number INT NOT NULL,
            event_timestamp TIMESTAMPTZ NOT NULL,
            kafka_partition INT NOT NULL,
            kafka_offset BIGINT NOT NULL,
            pod_name VARCHAR(128) NOT NULL,
            processed_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
        );

        CREATE INDEX IF NOT EXISTS idx_analytics_events_account_seq
            ON analytics_processed_events (account_id, kafka_partition, kafka_offset);

        CREATE TABLE IF NOT EXISTS account_balances (
            account_id VARCHAR(64) PRIMARY KEY,
            balance NUMERIC(18, 2) NOT NULL DEFAULT 0.00,
            total_deposits NUMERIC(18, 2) NOT NULL DEFAULT 0.00,
            total_withdrawals NUMERIC(18, 2) NOT NULL DEFAULT 0.00,
            total_transfers_out NUMERIC(18, 2) NOT NULL DEFAULT 0.00,
            total_transfers_in NUMERIC(18, 2) NOT NULL DEFAULT 0.00,
            tx_count INT NOT NULL DEFAULT 0,
            last_sequence_number INT NOT NULL DEFAULT 0,
            account_status VARCHAR(32) NOT NULL DEFAULT 'ACTIVE',
            updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
        );
        """
        with self.db_cursor() as (_conn, cur):
            cur.execute(ddl)

    def _upsert_balance(
        self,
        cur,
        account_id: str,
        balance_delta: Decimal = Decimal("0.00"),
        deposit_delta: Decimal = Decimal("0.00"),
        withdrawal_delta: Decimal = Decimal("0.00"),
        transfer_out_delta: Decimal = Decimal("0.00"),
        transfer_in_delta: Decimal = Decimal("0.00"),
        tx_delta: int = 0,
        seq_number: int = 0,
        account_status: str | None = None,
    ) -> None:
        cur.execute(
            """
            INSERT INTO account_balances (
                account_id, balance, total_deposits, total_withdrawals,
                total_transfers_out, total_transfers_in, tx_count,
                last_sequence_number, account_status, updated_at
            )
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, COALESCE(%s, 'ACTIVE'), NOW())
            ON CONFLICT (account_id) DO UPDATE SET
                balance = account_balances.balance + EXCLUDED.balance,
                total_deposits = account_balances.total_deposits + EXCLUDED.total_deposits,
                total_withdrawals = account_balances.total_withdrawals + EXCLUDED.total_withdrawals,
                total_transfers_out = account_balances.total_transfers_out + EXCLUDED.total_transfers_out,
                total_transfers_in = account_balances.total_transfers_in + EXCLUDED.total_transfers_in,
                tx_count = account_balances.tx_count + EXCLUDED.tx_count,
                last_sequence_number = GREATEST(account_balances.last_sequence_number, EXCLUDED.last_sequence_number),
                account_status = COALESCE(%s, account_balances.account_status),
                updated_at = NOW()
            """,
            (
                account_id,
                balance_delta,
                deposit_delta,
                withdrawal_delta,
                transfer_out_delta,
                transfer_in_delta,
                tx_delta,
                seq_number,
                account_status,
                account_status,
            ),
        )

    def handle_valid_event(
        self,
        cur,
        event: FinancialEvent,
        partition: int,
        offset: int,
    ) -> bool:
        # Idempotent insert: UNIQUE constraint on event_id ensures exact-once financial effect.
        cur.execute(
            """
            INSERT INTO analytics_processed_events (
                event_id, transaction_id, account_id, event_type, amount,
                target_account_id, sequence_number, event_timestamp,
                kafka_partition, kafka_offset, pod_name
            )
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (event_id) DO NOTHING
            RETURNING event_id
            """,
            (
                event.event_id,
                event.transaction_id,
                event.account_id,
                event.event_type.value,
                event.amount,
                event.target_account_id,
                event.sequence_number,
                event.timestamp,
                partition,
                offset,
                self.pod_name,
            ),
        )
        if cur.fetchone() is None:
            return False

        if event.event_type == EventType.DEPOSIT:
            self._upsert_balance(
                cur,
                account_id=event.account_id,
                balance_delta=event.amount,
                deposit_delta=event.amount,
                tx_delta=1,
                seq_number=event.sequence_number,
            )
        elif event.event_type == EventType.WITHDRAWAL:
            self._upsert_balance(
                cur,
                account_id=event.account_id,
                balance_delta=-event.amount,
                withdrawal_delta=event.amount,
                tx_delta=1,
                seq_number=event.sequence_number,
            )
        elif event.event_type == EventType.TRANSFER:
            target = event.target_account_id
            if target and target != event.account_id:
                # Deterministic lock ordering prevents PostgreSQL deadlocks under parallel pods.
                for acc in sorted([event.account_id, target]):
                    if acc == event.account_id:
                        self._upsert_balance(
                            cur,
                            account_id=acc,
                            balance_delta=-event.amount,
                            transfer_out_delta=event.amount,
                            tx_delta=1,
                            seq_number=event.sequence_number,
                        )
                    else:
                        self._upsert_balance(
                            cur,
                            account_id=acc,
                            balance_delta=event.amount,
                            transfer_in_delta=event.amount,
                            tx_delta=0,
                            seq_number=0,
                        )
            else:
                self._upsert_balance(
                    cur,
                    account_id=event.account_id,
                    balance_delta=Decimal("0.00"),
                    transfer_out_delta=event.amount,
                    transfer_in_delta=event.amount,
                    tx_delta=1,
                    seq_number=event.sequence_number,
                )
        elif event.event_type == EventType.STATUS_CHANGE:
            self._upsert_balance(
                cur,
                account_id=event.account_id,
                tx_delta=1,
                seq_number=event.sequence_number,
                account_status=event.account_status,
            )

        return True


def register_analytics_routes(app: FastAPI, consumer: BaseFinancialConsumer) -> None:
    @app.get("/balances")
    def get_balances() -> dict:
        with consumer.db_cursor() as (_conn, cur):
            cur.execute(
                """
                SELECT account_id, balance, total_deposits, total_withdrawals,
                       total_transfers_out, total_transfers_in, tx_count,
                       last_sequence_number, account_status, updated_at
                FROM account_balances
                ORDER BY account_id
                """
            )
            cols = [d[0] for d in cur.description]
            rows = [dict(zip(cols, r)) for r in cur.fetchall()]
        return {"count": len(rows), "balances": rows}

    @app.get("/accounts/{account_id}/history")
    def get_account_history(account_id: str) -> dict:
        with consumer.db_cursor() as (_conn, cur):
            cur.execute(
                """
                SELECT event_id, transaction_id, event_type, amount, sequence_number,
                       kafka_partition, kafka_offset, pod_name, processed_at
                FROM analytics_processed_events
                WHERE account_id = %s
                ORDER BY kafka_offset ASC
                """,
                (account_id,),
            )
            cols = [d[0] for d in cur.description]
            rows = [dict(zip(cols, r)) for r in cur.fetchall()]
        return {"account_id": account_id, "count": len(rows), "events": rows}


consumer_instance = FinancialAnalyticsConsumer()
app = build_consumer_app(
    consumer_instance,
    title="Financial Analytics Consumer Service",
    register_routes=register_analytics_routes,
)

if __name__ == "__main__":
    port = int(os.getenv("PORT", "8000"))
    uvicorn.run(app, host="0.0.0.0", port=port, log_level="warning")
