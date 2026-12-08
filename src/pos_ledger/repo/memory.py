"""In-memory repository adapter backed by the pure domain projector (for unit tests)."""

import copy
import time
from datetime import UTC, date, datetime, timedelta
from datetime import time as dt_time
from uuid import uuid4
from zoneinfo import ZoneInfo

from pos_ledger.config import LedgerConfig
from pos_ledger.domain.gift_cards import compute_offline_allowance
from pos_ledger.domain.hashing import (
    compute_event_payload_hash,
    compute_projection_checksums,
    compute_totals_sha256,
)
from pos_ledger.domain.models import (
    DayAdjustment,
    EntityNotFoundError,
    EventType,
    GiftCardOverspend,
    GiftCardState,
    InvalidEventError,
    LedgerEvent,
    LedgerState,
    LoyaltyAccount,
    LoyaltyNegativeEvent,
    ParkedReturn,
    QuarantinedEvent,
    StoreDayTotal,
    deterministic_lease_id,
)
from pos_ledger.domain.projector import apply_event, deterministic_day_close_event_id
from pos_ledger.domain.snapshots import deserialize_ledger_state, serialize_ledger_state
from pos_ledger.domain.totals import business_day_for_timestamp
from pos_ledger.repo.protocol import (
    BatchIngestResult,
    OfflinePolicyView,
    OnlineRedeemRequest,
    QuarantineFilter,
    RebuildResult,
    SchedulerCheckpoint,
    SnapshotResult,
    TotalsPage,
    TotalsQuery,
    decode_totals_cursor,
    encode_totals_cursor,
)


def _deterministic_close_timestamp(
    business_day: date,
    close_hour_local: int,
    store_timezone: str,
) -> datetime:
    """Compute the deterministic UTC timestamp for a scheduled day_closed event."""
    local_close = datetime.combine(
        business_day + timedelta(days=1),
        dt_time(close_hour_local, 0),
        tzinfo=ZoneInfo(store_timezone),
    )
    return local_close.astimezone(UTC)


def _matches_quarantine_filter(
    item: QuarantinedEvent,
    store_id: str | None,
    filters: QuarantineFilter | None,
) -> bool:
    """Return True if a quarantined event matches all supplied filter predicates."""
    if store_id is not None and item.store_id != store_id:
        return False
    if filters is None:
        return True
    if filters.reason_code is not None and item.reason_code != filters.reason_code:
        return False
    return filters.resolved is None or item.resolved is filters.resolved


def _with_ingest_metadata(ev: LedgerEvent, seq: int, received_at: datetime) -> LedgerEvent:
    """Create a persisted LedgerEvent preserving provenance and hash flags."""
    payload_hash = ev.payload_hash or compute_event_payload_hash(ev)
    return LedgerEvent(
        event_id=ev.event_id,
        event_type=ev.event_type,
        store_id=ev.store_id,
        terminal_id=ev.terminal_id,
        occurred_at=ev.occurred_at,
        business_day=ev.business_day,
        payload=dict(ev.payload),
        ingest_seq=seq,
        schema_version=ev.schema_version,
        batch_id=ev.batch_id,
        terminal_seq=ev.terminal_seq,
        payload_hash=payload_hash,
        received_at=ev.received_at or received_at,
        include_timestamps_in_hash=ev.include_timestamps_in_hash,
    )


class InMemoryLedgerRepository:
    """Thread/async-safe single-process LedgerRepository backed by domain rules."""

    def __init__(self, config: LedgerConfig | None = None) -> None:
        self._config = config or LedgerConfig()
        self._state = LedgerState()
        self._log: list[LedgerEvent] = []
        self._snapshots: dict[int, tuple[bytes, str, str]] = {}
        self._checkpoints: dict[str, SchedulerCheckpoint] = {}

    async def health_check(self) -> bool:
        """Return True for in-memory adapter readiness."""
        return True

    async def ingest_batch(self, events: list[LedgerEvent]) -> BatchIngestResult:
        """Idempotently append and project events with full rollback on error."""
        if not events:
            return BatchIngestResult(0, 0, self._state.max_ingest_seq)

        staged_state = copy.deepcopy(self._state)
        staged_events: list[LedgerEvent] = []
        now = datetime.now(UTC)
        accepted = 0
        duplicates = 0
        quarantined = 0
        deferred_quarantined = 0

        for ev in events:
            seq = staged_state.max_ingest_seq + 1
            persisted = _with_ingest_metadata(ev, seq, now)
            q_before = set(staged_state.quarantined_events)
            applied = apply_event(staged_state, persisted, self._config, dedup=True)
            if not applied:
                duplicates += 1
                continue
            staged_events.append(persisted)
            new_q = set(staged_state.quarantined_events) - q_before
            if persisted.event_id in new_q:
                quarantined += 1
                deferred_quarantined += len(new_q) - 1
            else:
                accepted += 1
                deferred_quarantined += len(new_q)

        self._state = staged_state
        self._log.extend(staged_events)
        return BatchIngestResult(
            accepted=accepted,
            duplicates=duplicates,
            max_ingest_seq=self._state.max_ingest_seq,
            quarantined=quarantined,
            deferred_quarantined=deferred_quarantined,
        )

    async def close_day(self, store_id: str, business_day: date) -> bool:
        """Idempotently close a store's business day using deterministic occurred_at."""
        occurred_at = _deterministic_close_timestamp(
            business_day, self._config.day_close_hour_local, self._config.store_timezone
        )
        ev = LedgerEvent(
            event_id=deterministic_day_close_event_id(store_id, business_day),
            event_type=EventType.DAY_CLOSED,
            store_id=store_id,
            terminal_id="SCHEDULER",
            occurred_at=occurred_at,
            business_day=business_day,
            payload={},
        )
        res = await self.ingest_batch([ev])
        return res.accepted > 0

    def _filter_totals(self, query: TotalsQuery) -> list[StoreDayTotal]:
        """Filter and sort store-day totals matching store_id and optional keyset cursor."""
        after = decode_totals_cursor(query.cursor) if query.cursor is not None else None
        items = [
            t
            for t in self._state.store_totals.values()
            if (query.store_id is None or t.store_id == query.store_id)
            and (after is None or (t.store_id, t.business_day) > after)
        ]
        items.sort(key=lambda t: (t.store_id, t.business_day))
        return items

    async def list_totals(self, query: TotalsQuery | None = None) -> TotalsPage:
        """Return filtered/paginated store-day totals and optional global SHA-256."""
        q = query or TotalsQuery()
        if q.cursor is not None and q.offset > 0:
            raise InvalidEventError("Cannot combine cursor and offset pagination")
        items = self._filter_totals(q)
        start = 0 if q.cursor is not None else q.offset
        sliced = items[start : start + q.limit + 1]
        has_more = len(sliced) > q.limit
        page = sliced[: q.limit]
        next_cursor = (
            encode_totals_cursor(page[-1].store_id, page[-1].business_day) if has_more else None
        )
        sha = await self.get_totals_checksum() if q.include_checksum else None
        return TotalsPage(totals=page, totals_sha256=sha, next_cursor=next_cursor)

    async def get_totals_checksum(self) -> str:
        """Compute canonical SHA-256 across all store-day totals."""
        return compute_totals_sha256(self._state.store_totals.values())

    async def list_adjustments(
        self,
        store_id: str,
        limit: int = 200,
        offset: int = 0,
    ) -> list[DayAdjustment]:
        """Return paginated day adjustments for a store."""
        items = [a for a in self._state.day_adjustments if a.store_id == store_id]
        return items[offset : offset + limit]

    async def list_parked_returns(
        self,
        store_id: str,
        limit: int = 200,
        offset: int = 0,
    ) -> list[ParkedReturn]:
        """Return paginated unresolved parked returns for a store."""
        items = sorted(
            (
                p
                for p in self._state.parked_returns.values()
                if p.store_id == store_id and not p.resolved
            ),
            key=lambda p: p.return_id,
        )
        return items[offset : offset + limit]

    async def issue_gift_card(
        self,
        card_id: str,
        balance_minor: int,
        max_offline_overspend_minor: int | None = None,
        per_store_offline_cap_minor: int | None = None,
    ) -> GiftCardState:
        """Issue or top up a gift card via an append-only event."""
        now = datetime.now(UTC)
        payload = {
            "card_id": card_id,
            "balance_minor": balance_minor,
            "max_offline_overspend_minor": (
                max_offline_overspend_minor
                if max_offline_overspend_minor is not None
                else self._config.gift_card_max_offline_overspend_minor
            ),
            "per_store_offline_cap_minor": (
                per_store_offline_cap_minor
                if per_store_offline_cap_minor is not None
                else self._config.gift_card_per_store_offline_cap_minor
            ),
        }
        bday = business_day_for_timestamp(
            now, self._config.day_close_hour_local, self._config.store_timezone
        )
        ev = LedgerEvent(
            event_id=uuid4(),
            event_type=EventType.GIFTCARD_ISSUED,
            store_id="HQ",
            terminal_id="ADMIN",
            occurred_at=now,
            business_day=bday,
            payload=payload,
        )
        await self.ingest_batch([ev])
        return self._state.gift_cards[card_id]

    async def grant_lease(self, card_id: str, store_id: str, leased_minor: int) -> GiftCardState:
        """Grant an offline store lease against available card funds."""
        now = datetime.now(UTC)
        bday = business_day_for_timestamp(
            now, self._config.day_close_hour_local, self._config.store_timezone
        )
        ev = LedgerEvent(
            event_id=uuid4(),
            event_type=EventType.GIFTCARD_LEASE_GRANTED,
            store_id=store_id,
            terminal_id="ADMIN",
            occurred_at=now,
            business_day=bday,
            payload={"card_id": card_id, "leased_minor": leased_minor},
        )
        await self.ingest_batch([ev])
        return self._state.gift_cards[card_id]

    async def get_gift_card(self, card_id: str) -> GiftCardState:
        """Fetch gift card state or raise EntityNotFoundError."""
        card = self._state.gift_cards.get(card_id)
        if card is None:
            raise EntityNotFoundError(f"Gift card {card_id} not found")
        return card

    async def get_offline_policy(self, card_id: str, store_id: str) -> OfflinePolicyView:
        """Return computed offline allowance for a card at a store."""
        card = await self.get_gift_card(card_id)
        lease = self._state.gift_card_leases.get((card_id, store_id))
        usage = self._state.offline_usage.get((card_id, store_id, card.fallback_epoch))
        spent_usage = usage.spent_minor if usage is not None else 0
        active_lease = lease is not None and lease.leased_minor > 0
        leased_rem = max(0, lease.leased_minor - lease.spent_minor) if active_lease and lease else 0
        lease_id = (
            (lease.lease_id or deterministic_lease_id(card_id, store_id, lease.lease_epoch))
            if active_lease and lease is not None
            else None
        )
        fallback = min(
            card.per_store_offline_cap_minor,
            card.max_offline_overspend_minor
            // max(1, self._config.gift_card_max_concurrent_unleased_stores),
        )
        allowance = compute_offline_allowance(
            card,
            lease,
            self._config.gift_card_max_concurrent_unleased_stores,
            offline_usage_spent_minor=spent_usage,
        )
        return OfflinePolicyView(
            card_id=card_id,
            store_id=store_id,
            allowance_minor=allowance,
            leased_remaining_minor=leased_rem,
            fallback_cap_minor=fallback,
            max_offline_overspend_minor=card.max_offline_overspend_minor,
            lease_id=lease_id,
            auth_epoch=card.fallback_epoch,
        )

    async def redeem_online(self, req: OnlineRedeemRequest) -> GiftCardState:
        """Strictly linearizable online redemption (idempotent when occurred_at is None)."""
        include_ts = req.occurred_at is not None
        ts = req.occurred_at if req.occurred_at is not None else datetime.now(UTC)
        bday = business_day_for_timestamp(
            ts, self._config.day_close_hour_local, self._config.store_timezone
        )
        ev = LedgerEvent(
            event_id=req.event_id,
            event_type=EventType.GIFTCARD_REDEEM,
            store_id=req.store_id,
            terminal_id=req.terminal_id,
            occurred_at=ts,
            business_day=bday,
            payload={"card_id": req.card_id, "amount_minor": req.amount_minor, "mode": "online"},
            include_timestamps_in_hash=include_ts,
        )
        await self.ingest_batch([ev])
        return self._state.gift_cards[req.card_id]

    async def list_overspends(
        self,
        limit: int = 200,
        offset: int = 0,
    ) -> list[GiftCardOverspend]:
        """Return paginated gift-card overspend audit records."""
        return self._state.gift_card_overspends[offset : offset + limit]

    async def list_quarantined_events(
        self,
        store_id: str | None = None,
        limit: int = 200,
        offset: int = 0,
        filters: QuarantineFilter | None = None,
    ) -> list[QuarantinedEvent]:
        """Return paginated quarantined reconciliation events matching filters."""
        items = [
            q
            for q in self._state.quarantined_events.values()
            if _matches_quarantine_filter(q, store_id, filters)
        ]
        items.sort(key=lambda q: (q.detected_at, q.event_id))
        return items[offset : offset + limit]

    async def get_loyalty_account(
        self, account_id: str
    ) -> tuple[LoyaltyAccount, list[LoyaltyNegativeEvent]]:
        """Fetch loyalty PN-counter balance and negative-balance audit history."""
        acc = self._state.loyalty_accounts.get(account_id)
        if acc is None:
            raise EntityNotFoundError(f"Loyalty account {account_id} not found")
        negs = [n for n in self._state.loyalty_negative_events if n.account_id == account_id]
        return acc, negs

    async def create_snapshot(self) -> SnapshotResult:
        """Persist an in-memory v2 snapshot checkpoint with full projection checksums."""
        checksums = compute_projection_checksums(self._state)
        blob, sha = serialize_ledger_state(self._state)
        self._snapshots[self._state.max_ingest_seq] = (blob, sha, checksums.aggregate_sha256)
        return SnapshotResult(
            snapshot_seq=self._state.max_ingest_seq,
            totals_sha256=sha,
            blob_bytes=len(blob),
            aggregate_sha256=checksums.aggregate_sha256,
            projection_hashes=checksums.as_dict(),
        )

    def _restore_best_snapshot(self) -> tuple[LedgerState, int]:
        """Restore the newest integrity-verified snapshot or return empty state."""
        for seq in sorted(self._snapshots, reverse=True):
            blob, sha, agg_sha = self._snapshots[seq]
            try:
                restored = deserialize_ledger_state(
                    blob, expected_sha256=sha, expected_aggregate_sha256=agg_sha
                )
                return restored, seq
            except ValueError:
                continue
        return LedgerState(), 0

    async def rebuild(self, use_snapshots: bool = True) -> RebuildResult:
        """Rebuild state from snapshot + tail or from sequence 0."""
        started = time.perf_counter()
        if use_snapshots and self._snapshots:
            rebuilt, snap_seq = self._restore_best_snapshot()
        else:
            rebuilt, snap_seq = LedgerState(), 0

        replayed = 0
        for ev in self._log:
            if ev.ingest_seq > snap_seq:
                apply_event(rebuilt, ev, self._config, dedup=False)
                replayed += 1

        rebuilt.seen_event_ids = {ev.event_id for ev in self._log}
        rebuilt.event_payload_hashes = {
            ev.event_id: (ev.payload_hash or compute_event_payload_hash(ev)) for ev in self._log
        }
        self._state = rebuilt
        elapsed_ms = (time.perf_counter() - started) * 1000.0
        checksums = compute_projection_checksums(self._state)
        return RebuildResult(
            events_replayed=replayed,
            snapshot_used_seq=snap_seq,
            target_seq=self._state.max_ingest_seq,
            elapsed_ms=elapsed_ms,
            totals_sha256=checksums.store_totals_sha256,
            aggregate_sha256=checksums.aggregate_sha256,
            projection_hashes=checksums.as_dict(),
        )

    async def get_scheduler_checkpoint(self, job_name: str) -> SchedulerCheckpoint | None:
        """Return durable scheduler checkpoint for job_name, if present."""
        return self._checkpoints.get(job_name)

    async def upsert_scheduler_checkpoint(
        self, job_name: str, last_closed_day: date | None
    ) -> SchedulerCheckpoint:
        """Insert or update scheduler checkpoint for job_name."""
        cp = SchedulerCheckpoint(
            job_name=job_name,
            last_closed_day=last_closed_day,
            updated_at=datetime.now(UTC),
        )
        self._checkpoints[job_name] = cp
        return cp
