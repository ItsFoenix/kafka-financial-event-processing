from datetime import datetime, timezone
from decimal import Decimal
from enum import Enum
from typing import Any
from uuid import UUID, uuid4

from pydantic import BaseModel, Field, model_validator


class EventType(str, Enum):
    DEPOSIT = "deposit"
    WITHDRAWAL = "withdrawal"
    TRANSFER = "transfer"
    STATUS_CHANGE = "status_change"


class FinancialEvent(BaseModel):
    """Canonical schema for banking transaction events published to Kafka."""

    event_id: str = Field(default_factory=lambda: str(uuid4()))
    transaction_id: str = Field(default_factory=lambda: str(uuid4()))
    account_id: str = Field(..., min_length=1, max_length=64)
    event_type: EventType
    amount: Decimal = Field(..., ge=Decimal("0"))
    timestamp: str = Field(default_factory=lambda: datetime.now(timezone.utc).isoformat())
    sequence_number: int = Field(..., ge=1)
    currency: str = Field(default="USD", min_length=3, max_length=8)
    target_account_id: str | None = Field(default=None, max_length=64)
    account_status: str | None = Field(default=None, max_length=32)
    metadata: dict[str, Any] = Field(default_factory=dict)

    @model_validator(mode="after")
    def validate_business_rules(self) -> "FinancialEvent":
        # Validate UUID format for event_id so malformed IDs are rejected cleanly.
        UUID(self.event_id)
        # Validate ISO-8601 timestamp
        datetime.fromisoformat(self.timestamp.replace("Z", "+00:00"))

        if self.event_type in (EventType.DEPOSIT, EventType.WITHDRAWAL, EventType.TRANSFER):
            if self.amount <= Decimal("0"):
                raise ValueError(f"amount must be > 0 for event_type={self.event_type.value}")

        if self.event_type == EventType.TRANSFER and not self.target_account_id:
            raise ValueError("target_account_id is required for transfer events")

        if self.event_type == EventType.STATUS_CHANGE and not self.account_status:
            raise ValueError("account_status is required for status_change events")

        return self


class DLQEnvelope(BaseModel):
    """Metadata wrapper written to the Dead Letter Queue topic."""

    dlq_id: str = Field(default_factory=lambda: str(uuid4()))
    source_topic: str
    partition: int
    offset: int
    consumer_group: str
    pod_name: str
    key: str | None = None
    error_type: str
    error_message: str
    retry_count: int = 0
    failed_at: str = Field(default_factory=lambda: datetime.now(timezone.utc).isoformat())
    raw_payload: str
