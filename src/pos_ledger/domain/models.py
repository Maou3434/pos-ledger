"""Pure domain models, read-model containers, and exceptions for pos-ledger."""

from dataclasses import dataclass, field
from datetime import date, datetime
from enum import StrEnum
from typing import Any
from uuid import NAMESPACE_DNS, UUID, uuid5


class DomainError(Exception):
    """Base error raised by pure domain rules."""


class InsufficientFundsError(DomainError):
    """Raised when an online gift-card or loyalty redemption exceeds available balance."""


class LeaseLimitExceededError(DomainError):
    """Raised when a requested store lease exceeds unallocated card balance."""


class EntityNotFoundError(DomainError):
    """Raised when a referenced gift card or account does not exist."""


class InvalidEventError(DomainError):
    """Raised when an event payload violates domain invariants."""


class EventConflictError(DomainError):
    """Raised when an event_id is reused with a differing canonical payload hash."""


class QuarantineReason(StrEnum):
    """Structured reason codes for non-mutating quarantined reconciliation events."""

    GC_UNKNOWN_CARD = "GC_UNKNOWN_CARD"
    GC_INVALID_AUTH_EVIDENCE = "GC_INVALID_AUTH_EVIDENCE"
    GC_EXCEEDS_LEASE_ALLOWANCE = "GC_EXCEEDS_LEASE_ALLOWANCE"
    GC_EXCEEDS_FALLBACK_ALLOWANCE = "GC_EXCEEDS_FALLBACK_ALLOWANCE"
    GC_EXCEEDS_HARD_OVERSPEND_BOUND = "GC_EXCEEDS_HARD_OVERSPEND_BOUND"
    RETURN_EXCEEDS_SALE = "RETURN_EXCEEDS_SALE"
    RETURN_ON_VOIDED_SALE = "RETURN_ON_VOIDED_SALE"


def deterministic_quarantine_id(event_id: UUID) -> UUID:
    """Return a deterministic UUIDv5 quarantine identifier for a given event_id."""
    return uuid5(NAMESPACE_DNS, f"pos-ledger:quarantine:{event_id}")


def deterministic_lease_id(card_id: str, store_id: str, lease_epoch: int = 1) -> UUID:
    """Return a deterministic UUIDv5 lease identifier for a (card_id, store_id, epoch)."""
    return uuid5(NAMESPACE_DNS, f"pos-ledger:lease:{card_id}:{store_id}:{lease_epoch}")


class EventType(StrEnum):
    """Supported immutable event types in the append-only POS event log."""

    SALE = "sale"
    RETURN = "return"
    VOID = "void"
    GIFTCARD_ISSUED = "giftcard_issued"
    GIFTCARD_LEASE_GRANTED = "giftcard_lease_granted"
    GIFTCARD_REDEEM = "giftcard_redeem"
    LOYALTY_EARN = "loyalty_earn"
    LOYALTY_BURN = "loyalty_burn"
    DAY_CLOSED = "day_closed"


@dataclass(frozen=True, slots=True)
class LedgerEvent:
    """Canonical immutable ledger event."""

    event_id: UUID
    event_type: EventType
    store_id: str
    terminal_id: str
    occurred_at: datetime
    business_day: date
    payload: dict[str, Any]
    ingest_seq: int = 0
    schema_version: int = 1
    batch_id: UUID | None = None
    terminal_seq: int | None = None
    payload_hash: str = ""
    received_at: datetime | None = None
    include_timestamps_in_hash: bool = True


@dataclass(slots=True)
class StoreDayTotal:
    """Store-day financial read model in integer minor units."""

    store_id: str
    business_day: date
    gross_sales_minor: int = 0
    returns_minor: int = 0
    voids_minor: int = 0
    adjustments_minor: int = 0
    net_total_minor: int = 0
    is_closed: bool = False
    closed_at_seq: int | None = None


@dataclass(frozen=True, slots=True)
class DayAdjustment:
    """Adjustment entry booked on an open day for a late closed-day event."""

    store_id: str
    effective_business_day: date
    original_business_day: date
    source_event_id: UUID
    delta_minor: int


@dataclass(slots=True)
class SaleRecord:
    """Index record for a sale or pre-arrival void tombstone."""

    sale_id: UUID
    store_id: str
    business_day: date
    amount_minor: int | None = None
    is_seen: bool = False
    is_voided: bool = False
    returned_minor: int = 0


@dataclass(slots=True)
class ParkedReturn:
    """Orphan return waiting for its referenced sale event to arrive."""

    return_id: UUID
    sale_id: UUID
    store_id: str
    business_day: date
    amount_minor: int
    resolved: bool = False


@dataclass(slots=True)
class GiftCardState:
    """Gift card balance, lease reservation, and overspend status."""

    card_id: str
    balance_minor: int
    leased_total_minor: int = 0
    max_offline_overspend_minor: int = 2000
    per_store_offline_cap_minor: int = 2500
    flagged_overspend: bool = False
    overspend_minor: int = 0
    fallback_epoch: int = 0


@dataclass(slots=True)
class GiftCardLease:
    """Store-level escrow lease for offline gift-card redemption."""

    card_id: str
    store_id: str
    leased_minor: int
    spent_minor: int = 0
    lease_id: UUID | None = None
    lease_epoch: int = 1


@dataclass(slots=True)
class GiftCardOfflineUsage:
    """Cumulative offline fallback spend per (card_id, store_id, fallback_epoch)."""

    card_id: str
    store_id: str
    fallback_epoch: int
    spent_minor: int = 0


@dataclass(frozen=True, slots=True)
class GiftCardOverspend:
    """Audit record emitted when an offline spend pushes balance negative."""

    card_id: str
    store_id: str
    event_id: UUID
    overspend_minor: int
    detected_at: datetime


@dataclass(frozen=True, slots=True)
class OfflineAuthDecision:
    """Result of an offline terminal gift-card authorization check."""

    approved: bool
    allowance_minor: int
    reason: str


@dataclass(slots=True)
class LoyaltyAccount:
    """Convergent PN-counter loyalty balance and negative-balance policy state."""

    account_id: str
    earned_total: int = 0
    burned_total: int = 0
    balance: int = 0
    burn_frozen: bool = False
    fraud_flagged: bool = False


@dataclass(frozen=True, slots=True)
class LoyaltyNegativeEvent:
    """Audit entry logged when a burn leaves a loyalty balance negative."""

    account_id: str
    store_id: str
    event_id: UUID
    resulting_balance: int
    fraud_flagged: bool
    occurred_at: datetime


@dataclass(slots=True)
class QuarantinedEvent:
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
    resolved: bool = False


@dataclass(frozen=True, slots=True)
class ProjectionChecksums:
    """Per-projection and aggregate SHA-256 digests across all read models."""

    store_totals_sha256: str
    adjustments_sha256: str
    sales_index_sha256: str
    parked_returns_sha256: str
    gift_cards_sha256: str
    loyalty_sha256: str
    quarantine_sha256: str
    aggregate_sha256: str

    def as_dict(self) -> dict[str, str]:
        """Return all projection checksums as a flat string mapping."""
        return {
            "store_totals_sha256": self.store_totals_sha256,
            "adjustments_sha256": self.adjustments_sha256,
            "sales_index_sha256": self.sales_index_sha256,
            "parked_returns_sha256": self.parked_returns_sha256,
            "gift_cards_sha256": self.gift_cards_sha256,
            "loyalty_sha256": self.loyalty_sha256,
            "quarantine_sha256": self.quarantine_sha256,
            "aggregate_sha256": self.aggregate_sha256,
        }


@dataclass(slots=True)
class LedgerState:
    """Complete deterministic projection state rebuilt from the event log."""

    store_totals: dict[tuple[str, date], StoreDayTotal] = field(default_factory=dict)
    day_adjustments: list[DayAdjustment] = field(default_factory=list)
    sales_index: dict[UUID, SaleRecord] = field(default_factory=dict)
    parked_returns: dict[UUID, ParkedReturn] = field(default_factory=dict)
    gift_cards: dict[str, GiftCardState] = field(default_factory=dict)
    gift_card_leases: dict[tuple[str, str], GiftCardLease] = field(default_factory=dict)
    offline_usage: dict[tuple[str, str, int], GiftCardOfflineUsage] = field(default_factory=dict)
    gift_card_overspends: list[GiftCardOverspend] = field(default_factory=list)
    loyalty_accounts: dict[str, LoyaltyAccount] = field(default_factory=dict)
    loyalty_negative_events: list[LoyaltyNegativeEvent] = field(default_factory=list)
    quarantined_events: dict[UUID, QuarantinedEvent] = field(default_factory=dict)
    seen_event_ids: set[UUID] = field(default_factory=set)
    event_payload_hashes: dict[UUID, str] = field(default_factory=dict)
    max_ingest_seq: int = 0
