"""In-memory repository adapter backed by the pure domain projector (for unit tests)."""

import time
from datetime import UTC, date, datetime
from uuid import uuid4

from pos_ledger.config import LedgerConfig
from pos_ledger.domain.gift_cards import compute_offline_allowance
from pos_ledger.domain.hashing import compute_totals_sha256
from pos_ledger.domain.models import (
    DayAdjustment,
    EntityNotFoundError,
    EventType,
    GiftCardOverspend,
    GiftCardState,
    LedgerEvent,
    LedgerState,
    LoyaltyAccount,
    LoyaltyNegativeEvent,
    ParkedReturn,
    StoreDayTotal,
)
from pos_ledger.domain.projector import apply_event, deterministic_day_close_event_id
from pos_ledger.domain.snapshots import deserialize_ledger_state, serialize_ledger_state
from pos_ledger.domain.totals import business_day_for_timestamp
from pos_ledger.repo.protocol import (
    BatchIngestResult,
    OfflinePolicyView,
    OnlineRedeemRequest,
    RebuildResult,
    SnapshotResult,
)


class InMemoryLedgerRepository:
    """Thread/async-safe single-process LedgerRepository backed by domain rules."""

    def __init__(self, config: LedgerConfig | None = None) -> None:
        self._config = config or LedgerConfig()
        self._state = LedgerState()
        self._log: list[LedgerEvent] = []
        self._snapshots: dict[int, tuple[bytes, str]] = {}

    async def health_check(self) -> bool:
        """Return True for in-memory adapter readiness."""
        return True

    async def ingest_batch(self, events: list[LedgerEvent]) -> BatchIngestResult:
        """Idempotently append and project events in deterministic order."""
        accepted = 0
        duplicates = 0
        for ev in events:
            if ev.event_id in self._state.seen_event_ids:
                duplicates += 1
                continue
            seq = self._state.max_ingest_seq + 1
            persisted = LedgerEvent(
                event_id=ev.event_id,
                event_type=ev.event_type,
                store_id=ev.store_id,
                terminal_id=ev.terminal_id,
                occurred_at=ev.occurred_at,
                business_day=ev.business_day,
                payload=dict(ev.payload),
                ingest_seq=seq,
            )
            apply_event(self._state, persisted, self._config, dedup=True)
            self._log.append(persisted)
            accepted += 1
        return BatchIngestResult(accepted, duplicates, self._state.max_ingest_seq)

    async def close_day(self, store_id: str, business_day: date) -> bool:
        """Idempotently close a store's business day."""
        ev = LedgerEvent(
            event_id=deterministic_day_close_event_id(store_id, business_day),
            event_type=EventType.DAY_CLOSED,
            store_id=store_id,
            terminal_id="SCHEDULER",
            occurred_at=datetime.now(UTC),
            business_day=business_day,
            payload={},
        )
        res = await self.ingest_batch([ev])
        return res.accepted > 0

    async def list_totals(self, store_id: str | None = None) -> tuple[list[StoreDayTotal], str]:
        """Return sorted store-day totals and canonical SHA-256."""
        items = [
            t
            for t in self._state.store_totals.values()
            if store_id is None or t.store_id == store_id
        ]
        items.sort(key=lambda t: (t.store_id, t.business_day))
        return items, compute_totals_sha256(self._state.store_totals.values())

    async def list_adjustments(self, store_id: str) -> list[DayAdjustment]:
        """Return day adjustments for a store."""
        return [a for a in self._state.day_adjustments if a.store_id == store_id]

    async def list_parked_returns(self, store_id: str) -> list[ParkedReturn]:
        """Return unresolved parked returns for a store."""
        return [
            p
            for p in self._state.parked_returns.values()
            if p.store_id == store_id and not p.resolved
        ]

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
        ev = LedgerEvent(
            event_id=uuid4(),
            event_type=EventType.GIFTCARD_ISSUED,
            store_id="HQ",
            terminal_id="ADMIN",
            occurred_at=now,
            business_day=business_day_for_timestamp(now, self._config.day_close_hour_local),
            payload=payload,
        )
        await self.ingest_batch([ev])
        return self._state.gift_cards[card_id]

    async def grant_lease(self, card_id: str, store_id: str, leased_minor: int) -> GiftCardState:
        """Grant an offline store lease against available card funds."""
        now = datetime.now(UTC)
        ev = LedgerEvent(
            event_id=uuid4(),
            event_type=EventType.GIFTCARD_LEASE_GRANTED,
            store_id=store_id,
            terminal_id="ADMIN",
            occurred_at=now,
            business_day=business_day_for_timestamp(now, self._config.day_close_hour_local),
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
        leased_rem = max(0, lease.leased_minor - lease.spent_minor) if lease else 0
        fallback = min(
            card.per_store_offline_cap_minor,
            card.max_offline_overspend_minor
            // max(1, self._config.gift_card_max_concurrent_unleased_stores),
        )
        allowance = compute_offline_allowance(
            card, lease, self._config.gift_card_max_concurrent_unleased_stores
        )
        return OfflinePolicyView(
            card_id=card_id,
            store_id=store_id,
            allowance_minor=allowance,
            leased_remaining_minor=leased_rem,
            fallback_cap_minor=fallback,
            max_offline_overspend_minor=card.max_offline_overspend_minor,
        )

    async def redeem_online(self, req: OnlineRedeemRequest) -> GiftCardState:
        """Strictly linearizable online redemption."""
        now = datetime.now(UTC)
        ev = LedgerEvent(
            event_id=req.event_id,
            event_type=EventType.GIFTCARD_REDEEM,
            store_id=req.store_id,
            terminal_id=req.terminal_id,
            occurred_at=now,
            business_day=business_day_for_timestamp(now, self._config.day_close_hour_local),
            payload={"card_id": req.card_id, "amount_minor": req.amount_minor, "mode": "online"},
        )
        await self.ingest_batch([ev])
        return self._state.gift_cards[req.card_id]

    async def list_overspends(self) -> list[GiftCardOverspend]:
        """Return all gift-card overspend audit records."""
        return list(self._state.gift_card_overspends)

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
        """Persist an in-memory snapshot checkpoint."""
        blob, sha = serialize_ledger_state(self._state)
        self._snapshots[self._state.max_ingest_seq] = (blob, sha)
        return SnapshotResult(self._state.max_ingest_seq, sha, len(blob))

    async def rebuild(self, use_snapshots: bool = True) -> RebuildResult:
        """Rebuild state from snapshot + tail or from sequence 0."""
        started = time.perf_counter()
        rebuilt = LedgerState()
        snap_seq = 0
        if use_snapshots and self._snapshots:
            latest_seq = max(self._snapshots)
            blob, sha = self._snapshots[latest_seq]
            rebuilt = deserialize_ledger_state(blob, expected_sha256=sha)
            snap_seq = latest_seq

        replayed = 0
        for ev in self._log:
            if ev.ingest_seq > snap_seq:
                apply_event(rebuilt, ev, self._config, dedup=False)
                replayed += 1

        rebuilt.seen_event_ids = {ev.event_id for ev in self._log}
        self._state = rebuilt
        elapsed_ms = (time.perf_counter() - started) * 1000.0
        sha_after = compute_totals_sha256(self._state.store_totals.values())
        return RebuildResult(replayed, snap_seq, self._state.max_ingest_seq, elapsed_ms, sha_after)
