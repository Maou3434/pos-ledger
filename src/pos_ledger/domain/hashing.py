"""Deterministic canonical SHA-256 hashing over events and all read-model projections."""

import hashlib
import json
from collections.abc import Iterable
from datetime import UTC, datetime
from typing import Any

from pos_ledger.domain.models import (
    DayAdjustment,
    GiftCardLease,
    GiftCardOfflineUsage,
    GiftCardOverspend,
    GiftCardState,
    InvalidEventError,
    LedgerEvent,
    LedgerState,
    LoyaltyAccount,
    LoyaltyNegativeEvent,
    ParkedReturn,
    ProjectionChecksums,
    QuarantinedEvent,
    SaleRecord,
    StoreDayTotal,
)


def _sha256_canonical_json(data: Any) -> str:
    """Return SHA-256 hex digest over sorted-key ASCII canonical JSON."""
    encoded = json.dumps(
        data,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=True,
        default=str,
    ).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()


def _utc_iso(ts: datetime) -> str:
    """Normalize a timezone-aware datetime to UTC ISO-8601, rejecting naive timestamps."""
    if ts.tzinfo is None or ts.utcoffset() is None:
        raise InvalidEventError("Timestamp must be timezone-aware for canonical hashing")
    return ts.astimezone(UTC).isoformat()


def compute_event_payload_hash(event: LedgerEvent) -> str:
    """Compute canonical SHA-256 hash over immutable event fields (excluding server metadata)."""
    doc: dict[str, Any] = {
        "event_id": str(event.event_id),
        "event_type": str(event.event_type),
        "store_id": event.store_id,
        "terminal_id": event.terminal_id,
        "payload": event.payload,
        "schema_version": event.schema_version,
        "terminal_seq": event.terminal_seq,
    }
    if event.include_timestamps_in_hash:
        doc["occurred_at"] = _utc_iso(event.occurred_at)
        doc["business_day"] = event.business_day.isoformat()
    return _sha256_canonical_json(doc)


def compute_totals_sha256(totals: Iterable[StoreDayTotal]) -> str:
    """Compute a deterministic SHA-256 hex digest over StoreDayTotal records."""
    ordered = sorted(totals, key=lambda t: (t.store_id, t.business_day.isoformat()))
    rows = [
        [
            t.store_id,
            t.business_day.isoformat(),
            t.gross_sales_minor,
            t.returns_minor,
            t.voids_minor,
            t.adjustments_minor,
            t.net_total_minor,
            t.is_closed,
        ]
        for t in ordered
    ]
    return _sha256_canonical_json(rows)


def compute_adjustments_sha256(adjustments: Iterable[DayAdjustment]) -> str:
    """Compute a deterministic SHA-256 hex digest over DayAdjustment records."""
    ordered = sorted(
        adjustments,
        key=lambda a: (
            a.store_id,
            a.effective_business_day.isoformat(),
            a.original_business_day.isoformat(),
            str(a.source_event_id),
        ),
    )
    rows = [
        [
            a.store_id,
            a.effective_business_day.isoformat(),
            a.original_business_day.isoformat(),
            str(a.source_event_id),
            a.delta_minor,
        ]
        for a in ordered
    ]
    return _sha256_canonical_json(rows)


def compute_sales_index_sha256(sales: Iterable[SaleRecord]) -> str:
    """Compute a deterministic SHA-256 hex digest over SaleRecord entries."""
    ordered = sorted(sales, key=lambda s: str(s.sale_id))
    rows = [
        [
            str(s.sale_id),
            s.store_id,
            s.business_day.isoformat(),
            s.amount_minor,
            s.is_seen,
            s.is_voided,
            s.returned_minor,
        ]
        for s in ordered
    ]
    return _sha256_canonical_json(rows)


def compute_parked_returns_sha256(parked_returns: Iterable[ParkedReturn]) -> str:
    """Compute a deterministic SHA-256 hex digest over ParkedReturn entries."""
    ordered = sorted(parked_returns, key=lambda p: str(p.return_id))
    rows = [
        [
            str(p.return_id),
            str(p.sale_id),
            p.store_id,
            p.business_day.isoformat(),
            p.amount_minor,
            p.resolved,
        ]
        for p in ordered
    ]
    return _sha256_canonical_json(rows)


def compute_gift_cards_sha256(
    cards: Iterable[GiftCardState],
    leases: Iterable[GiftCardLease],
    offline_usage: Iterable[GiftCardOfflineUsage],
    overspends: Iterable[GiftCardOverspend],
) -> str:
    """Compute a deterministic SHA-256 digest over gift cards, leases, usage, and overspends."""
    doc = {
        "gift_cards": [
            [
                c.card_id,
                c.balance_minor,
                c.leased_total_minor,
                c.max_offline_overspend_minor,
                c.per_store_offline_cap_minor,
                c.flagged_overspend,
                c.overspend_minor,
                c.fallback_epoch,
            ]
            for c in sorted(cards, key=lambda x: x.card_id)
        ],
        "gift_card_leases": [
            [
                lease.card_id,
                lease.store_id,
                lease.leased_minor,
                lease.spent_minor,
                str(lease.lease_id) if lease.lease_id is not None else None,
                lease.lease_epoch,
            ]
            for lease in sorted(leases, key=lambda x: (x.card_id, x.store_id))
        ],
        "gift_card_offline_usage": [
            [u.card_id, u.store_id, u.fallback_epoch, u.spent_minor]
            for u in sorted(offline_usage, key=lambda x: (x.card_id, x.store_id, x.fallback_epoch))
        ],
        "gift_card_overspends": [
            [
                o.card_id,
                o.store_id,
                str(o.event_id),
                o.overspend_minor,
                _utc_iso(o.detected_at),
            ]
            for o in sorted(overspends, key=lambda x: (x.card_id, x.store_id, str(x.event_id)))
        ],
    }
    return _sha256_canonical_json(doc)


def compute_loyalty_sha256(
    accounts: Iterable[LoyaltyAccount],
    negative_events: Iterable[LoyaltyNegativeEvent],
) -> str:
    """Compute a deterministic SHA-256 digest over loyalty accounts and negative audit log."""
    doc = {
        "loyalty_accounts": [
            [
                a.account_id,
                a.earned_total,
                a.burned_total,
                a.balance,
                a.burn_frozen,
                a.fraud_flagged,
            ]
            for a in sorted(accounts, key=lambda x: x.account_id)
        ],
        "loyalty_negative_events": [
            [
                n.account_id,
                n.store_id,
                str(n.event_id),
                n.resulting_balance,
                n.fraud_flagged,
                _utc_iso(n.occurred_at),
            ]
            for n in sorted(
                negative_events, key=lambda x: (x.account_id, x.store_id, str(x.event_id))
            )
        ],
    }
    return _sha256_canonical_json(doc)


def compute_quarantine_sha256(quarantined_events: Iterable[QuarantinedEvent]) -> str:
    """Compute a deterministic SHA-256 digest over quarantined reconciliation records."""
    ordered = sorted(quarantined_events, key=lambda q: str(q.event_id))
    rows = [
        [
            str(q.quarantine_id),
            str(q.event_id),
            q.event_type,
            q.store_id,
            q.entity_id,
            q.reason_code,
            q.detail,
            q.amount_minor,
            _utc_iso(q.detected_at),
            q.resolved,
        ]
        for q in ordered
    ]
    return _sha256_canonical_json(rows)


def compute_projection_checksums(state: LedgerState) -> ProjectionChecksums:
    """Compute all 7 independent projection hashes and the aggregate state checksum."""
    totals_sha = compute_totals_sha256(state.store_totals.values())
    adjustments_sha = compute_adjustments_sha256(state.day_adjustments)
    sales_sha = compute_sales_index_sha256(state.sales_index.values())
    parked_sha = compute_parked_returns_sha256(state.parked_returns.values())
    gift_cards_sha = compute_gift_cards_sha256(
        state.gift_cards.values(),
        state.gift_card_leases.values(),
        state.offline_usage.values(),
        state.gift_card_overspends,
    )
    loyalty_sha = compute_loyalty_sha256(
        state.loyalty_accounts.values(),
        state.loyalty_negative_events,
    )
    quarantine_sha = compute_quarantine_sha256(state.quarantined_events.values())
    aggregate_sha = _sha256_canonical_json(
        [
            totals_sha,
            adjustments_sha,
            sales_sha,
            parked_sha,
            gift_cards_sha,
            loyalty_sha,
            quarantine_sha,
        ]
    )
    return ProjectionChecksums(
        store_totals_sha256=totals_sha,
        adjustments_sha256=adjustments_sha,
        sales_index_sha256=sales_sha,
        parked_returns_sha256=parked_sha,
        gift_cards_sha256=gift_cards_sha,
        loyalty_sha256=loyalty_sha,
        quarantine_sha256=quarantine_sha,
        aggregate_sha256=aggregate_sha,
    )
