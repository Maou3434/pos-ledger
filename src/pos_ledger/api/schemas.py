"""Strict Pydantic v2 schemas for pos-ledger HTTP endpoints."""

from datetime import date, datetime
from typing import Any
from uuid import UUID

from pydantic import BaseModel, Field, StrictBool, StrictInt, field_validator

from pos_ledger.domain.models import EventType


def _reject_floats(value: Any) -> None:
    """Recursively reject float values to enforce integer minor-unit money."""
    if isinstance(value, float):
        raise ValueError("Monetary and point values must be integers, not float")
    if isinstance(value, dict):
        for item in value.values():
            _reject_floats(item)
    elif isinstance(value, list):
        for item in value:
            _reject_floats(item)


def _require_aware_datetime(value: datetime, field_name: str = "occurred_at") -> datetime:
    """Reject naive datetimes lacking timezone offset information."""
    if value.tzinfo is None or value.utcoffset() is None:
        raise ValueError(f"{field_name} must be timezone-aware")
    return value


class EventIn(BaseModel):
    """Single POS event submitted inside a terminal batch upload."""

    event_id: UUID
    event_type: EventType
    store_id: str = Field(min_length=1, max_length=64)
    terminal_id: str = Field(min_length=1, max_length=64)
    occurred_at: datetime
    business_day: date | None = None
    payload: dict[str, Any] = Field(default_factory=dict)
    schema_version: StrictInt = Field(default=1, ge=1)
    terminal_seq: StrictInt | None = Field(default=None, ge=0)

    @field_validator("occurred_at")
    @classmethod
    def validate_aware_occurred_at(cls, value: datetime) -> datetime:
        """Reject naive occurred_at timestamps even when business_day is supplied."""
        return _require_aware_datetime(value, "occurred_at")

    @field_validator("payload")
    @classmethod
    def validate_no_floats(cls, value: dict[str, Any]) -> dict[str, Any]:
        """Reject floating-point numbers anywhere in event payloads."""
        _reject_floats(value)
        return value


class EventBatchIn(BaseModel):
    """Batch upload payload from a store/terminal."""

    batch_id: UUID | None = None
    events: list[EventIn] = Field(max_length=5000)


class BatchIngestOut(BaseModel):
    """Batch upload acknowledgement."""

    accepted: int
    duplicates: int
    quarantined: int = 0
    deferred_quarantined: int = 0
    max_ingest_seq: int


class BatchRollbackErrorOut(BaseModel):
    """Structured batch rollback error contract for atomic /events/batch failures."""

    detail: str
    error_code: str
    event_id: UUID | None = None
    batch_rolled_back: bool = True


class DayCloseIn(BaseModel):
    """Idempotent day-close request."""

    store_id: str = Field(min_length=1, max_length=64)
    business_day: date


class DayCloseOut(BaseModel):
    """Day-close acknowledgement."""

    store_id: str
    business_day: date
    newly_closed: bool


class StoreDayTotalOut(BaseModel):
    """Store-day financial read model response."""

    store_id: str
    business_day: date
    gross_sales_minor: int
    returns_minor: int
    voids_minor: int
    adjustments_minor: int
    net_total_minor: int
    is_closed: bool
    closed_at_seq: int | None = None


class TotalsListOut(BaseModel):
    """Paginated store-day totals collection with optional cursor and checksum."""

    totals: list[StoreDayTotalOut]
    totals_sha256: str | None = None
    next_cursor: str | None = None


class TotalsChecksumOut(BaseModel):
    """Canonical SHA-256 checksum over all store_daily_totals rows."""

    totals_sha256: str


class DayAdjustmentOut(BaseModel):
    """Post-close adjustment entry linked to original_business_day."""

    store_id: str
    effective_business_day: date
    original_business_day: date
    source_event_id: UUID
    delta_minor: int


class ParkedReturnOut(BaseModel):
    """Parked orphan return awaiting parent sale."""

    return_id: UUID
    sale_id: UUID
    store_id: str
    business_day: date
    amount_minor: int
    resolved: bool


class GiftCardCreateIn(BaseModel):
    """Issue or top up a gift card in minor units."""

    card_id: str = Field(min_length=1, max_length=64)
    balance_minor: StrictInt = Field(ge=0)
    max_offline_overspend_minor: StrictInt | None = Field(default=None, ge=0)
    per_store_offline_cap_minor: StrictInt | None = Field(default=None, ge=0)


class GiftCardLeaseIn(BaseModel):
    """Grant a store-level offline escrow lease."""

    store_id: str = Field(min_length=1, max_length=64)
    leased_minor: StrictInt = Field(gt=0)


class GiftCardOnlineRedeemIn(BaseModel):
    """Exact online gift-card redemption request."""

    event_id: UUID
    store_id: str = Field(min_length=1, max_length=64)
    terminal_id: str = Field(min_length=1, max_length=64)
    amount_minor: StrictInt = Field(gt=0)
    occurred_at: datetime | None = None

    @field_validator("occurred_at")
    @classmethod
    def validate_optional_aware_occurred_at(cls, value: datetime | None) -> datetime | None:
        """Reject naive occurred_at timestamps when explicitly provided."""
        if value is not None:
            return _require_aware_datetime(value, "occurred_at")
        return None


class GiftCardOut(BaseModel):
    """Gift card state response."""

    card_id: str
    balance_minor: int
    leased_total_minor: int
    max_offline_overspend_minor: int
    per_store_offline_cap_minor: int
    flagged_overspend: bool
    overspend_minor: int


class OfflinePolicyOut(BaseModel):
    """Resolved offline allowance for a (card_id, store_id) pair."""

    card_id: str
    store_id: str
    allowance_minor: int
    leased_remaining_minor: int
    fallback_cap_minor: int
    max_offline_overspend_minor: int
    lease_id: UUID | None = None
    auth_epoch: int = 0


class GiftCardOverspendOut(BaseModel):
    """Audit record for an offline gift-card overspend."""

    card_id: str
    store_id: str
    event_id: UUID
    overspend_minor: int
    detected_at: datetime


class LoyaltyNegativeEventOut(BaseModel):
    """Audit record for a negative-balance loyalty burn."""

    account_id: str
    store_id: str
    event_id: UUID
    resulting_balance: int
    fraud_flagged: bool
    occurred_at: datetime


class LoyaltyAccountOut(BaseModel):
    """Convergent loyalty PN-counter state and negative-balance audit history."""

    account_id: str
    earned_total: int
    burned_total: int
    balance: int
    burn_frozen: bool
    fraud_flagged: bool
    negative_events: list[LoyaltyNegativeEventOut]


class QuarantinedEventOut(BaseModel):
    """Non-mutating audit record for a quarantined reconciliation event."""

    quarantine_id: UUID
    event_id: UUID
    event_type: str
    store_id: str
    entity_id: str
    reason_code: str
    detail: str
    amount_minor: int
    detected_at: datetime
    resolved: bool


class SnapshotOut(BaseModel):
    """Projection snapshot creation response."""

    snapshot_seq: int
    totals_sha256: str
    blob_bytes: int
    aggregate_sha256: str = ""
    projection_hashes: dict[str, str] = Field(default_factory=dict)


class RebuildIn(BaseModel):
    """Read-model rebuild trigger options."""

    use_snapshots: StrictBool = True


class RebuildOut(BaseModel):
    """Read-model rebuild summary."""

    events_replayed: int
    snapshot_used_seq: int
    target_seq: int
    elapsed_ms: float
    totals_sha256: str
    aggregate_sha256: str = ""
    projection_hashes: dict[str, str] = Field(default_factory=dict)


class SchedulerStateIn(BaseModel):
    """Update request for durable scheduler checkpoint state."""

    job_name: str = Field(default="daily_close", min_length=1, max_length=64)
    last_closed_day: date | None = None


class SchedulerStateOut(BaseModel):
    """Durable scheduler checkpoint response."""

    job_name: str
    last_closed_day: date | None = None
    updated_at: datetime | None = None
