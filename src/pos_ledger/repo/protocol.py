"""Repository protocol and typed result DTOs shared by HTTP routes and adapters."""

from dataclasses import dataclass, field
from datetime import date, datetime
from typing import Protocol
from uuid import UUID

from pos_ledger.domain.models import (
    DayAdjustment,
    GiftCardOverspend,
    GiftCardState,
    LedgerEvent,
    LoyaltyAccount,
    LoyaltyNegativeEvent,
    ParkedReturn,
    QuarantinedEvent,
    StoreDayTotal,
)


@dataclass(frozen=True, slots=True)
class BatchIngestResult:
    """Summary returned after ingesting a batch of events."""

    accepted: int
    duplicates: int
    max_ingest_seq: int
    quarantined: int = 0
    deferred_quarantined: int = 0


@dataclass(frozen=True, slots=True)
class OfflinePolicyView:
    """Offline redemption policy resolved for a (card_id, store_id) pair."""

    card_id: str
    store_id: str
    allowance_minor: int
    leased_remaining_minor: int
    fallback_cap_minor: int
    max_offline_overspend_minor: int
    lease_id: UUID | None = None
    auth_epoch: int = 0


@dataclass(frozen=True, slots=True)
class RebuildResult:
    """Summary returned after rebuilding read models from the event log."""

    events_replayed: int
    snapshot_used_seq: int
    target_seq: int
    elapsed_ms: float
    totals_sha256: str
    aggregate_sha256: str = ""
    projection_hashes: dict[str, str] = field(default_factory=dict)


@dataclass(frozen=True, slots=True)
class SnapshotResult:
    """Summary returned after persisting a projection snapshot."""

    snapshot_seq: int
    totals_sha256: str
    blob_bytes: int
    aggregate_sha256: str = ""
    projection_hashes: dict[str, str] = field(default_factory=dict)


@dataclass(frozen=True, slots=True)
class OnlineRedeemRequest:
    """Parameters for an exact online gift-card redemption."""

    event_id: UUID
    card_id: str
    store_id: str
    terminal_id: str
    amount_minor: int
    occurred_at: datetime | None = None


@dataclass(frozen=True, slots=True)
class QuarantineFilter:
    """Optional filter criteria for listing quarantined reconciliation events."""

    reason_code: str | None = None
    resolved: bool | None = None


@dataclass(frozen=True, slots=True)
class SchedulerCheckpoint:
    """Durable checkpoint tracking the last business day closed by the scheduler."""

    job_name: str
    last_closed_day: date | None
    updated_at: datetime | None = None


class LedgerRepository(Protocol):
    """Async persistence boundary implemented by PostgreSQL and in-memory adapters."""

    async def health_check(self) -> bool: ...
    async def ingest_batch(self, events: list[LedgerEvent]) -> BatchIngestResult: ...
    async def close_day(self, store_id: str, business_day: date) -> bool: ...
    async def list_totals(
        self,
        store_id: str | None = None,
        limit: int = 200,
        offset: int = 0,
    ) -> tuple[list[StoreDayTotal], str]: ...
    async def list_adjustments(
        self,
        store_id: str,
        limit: int = 200,
        offset: int = 0,
    ) -> list[DayAdjustment]: ...
    async def list_parked_returns(
        self,
        store_id: str,
        limit: int = 200,
        offset: int = 0,
    ) -> list[ParkedReturn]: ...

    async def issue_gift_card(
        self,
        card_id: str,
        balance_minor: int,
        max_offline_overspend_minor: int | None = None,
        per_store_offline_cap_minor: int | None = None,
    ) -> GiftCardState: ...

    async def grant_lease(
        self, card_id: str, store_id: str, leased_minor: int
    ) -> GiftCardState: ...
    async def get_gift_card(self, card_id: str) -> GiftCardState: ...
    async def get_offline_policy(self, card_id: str, store_id: str) -> OfflinePolicyView: ...
    async def redeem_online(self, req: OnlineRedeemRequest) -> GiftCardState: ...
    async def list_overspends(
        self,
        limit: int = 200,
        offset: int = 0,
    ) -> list[GiftCardOverspend]: ...
    async def list_quarantined_events(
        self,
        store_id: str | None = None,
        limit: int = 200,
        offset: int = 0,
        filters: QuarantineFilter | None = None,
    ) -> list[QuarantinedEvent]: ...
    async def get_loyalty_account(
        self, account_id: str
    ) -> tuple[LoyaltyAccount, list[LoyaltyNegativeEvent]]: ...
    async def create_snapshot(self) -> SnapshotResult: ...
    async def rebuild(self, use_snapshots: bool = True) -> RebuildResult: ...
    async def get_scheduler_checkpoint(self, job_name: str) -> SchedulerCheckpoint | None: ...
    async def upsert_scheduler_checkpoint(
        self, job_name: str, last_closed_day: date | None
    ) -> SchedulerCheckpoint: ...
