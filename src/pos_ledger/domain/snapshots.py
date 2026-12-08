"""Compressed deterministic projection snapshots for fast 10M-event rebuilds."""

import json
import zlib
from datetime import date, datetime
from typing import Any
from uuid import UUID

from pos_ledger.domain.hashing import compute_projection_checksums
from pos_ledger.domain.models import (
    DayAdjustment,
    GiftCardLease,
    GiftCardOfflineUsage,
    GiftCardOverspend,
    GiftCardState,
    LedgerState,
    LoyaltyAccount,
    LoyaltyNegativeEvent,
    ParkedReturn,
    QuarantinedEvent,
    SaleRecord,
    StoreDayTotal,
)

SNAPSHOT_SCHEMA_VERSION = 2


def _encode_store_totals(state: LedgerState) -> list[list[Any]]:
    """Serialize store_daily_totals in deterministic key order."""
    ordered = sorted(
        state.store_totals.values(),
        key=lambda t: (t.store_id, t.business_day.isoformat()),
    )
    return [
        [
            t.store_id,
            t.business_day.isoformat(),
            t.gross_sales_minor,
            t.returns_minor,
            t.voids_minor,
            t.adjustments_minor,
            t.net_total_minor,
            t.is_closed,
            t.closed_at_seq,
        ]
        for t in ordered
    ]


def _encode_sales_and_returns(state: LedgerState) -> tuple[list[list[Any]], list[list[Any]]]:
    """Serialize sales_index and parked_returns."""
    sales = [
        [
            str(s.sale_id),
            s.store_id,
            s.business_day.isoformat(),
            s.amount_minor,
            s.is_seen,
            s.is_voided,
            s.returned_minor,
        ]
        for s in sorted(state.sales_index.values(), key=lambda x: str(x.sale_id))
    ]
    parked = [
        [
            str(p.return_id),
            str(p.sale_id),
            p.store_id,
            p.business_day.isoformat(),
            p.amount_minor,
            p.resolved,
        ]
        for p in sorted(state.parked_returns.values(), key=lambda x: str(x.return_id))
    ]
    return sales, parked


def _encode_gift_cards(state: LedgerState) -> dict[str, Any]:
    """Serialize gift cards, leases, offline usage epochs, and overspends."""
    cards = [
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
        for c in sorted(state.gift_cards.values(), key=lambda x: x.card_id)
    ]
    leases = [
        [
            lease.card_id,
            lease.store_id,
            lease.leased_minor,
            lease.spent_minor,
            str(lease.lease_id) if lease.lease_id is not None else None,
            lease.lease_epoch,
        ]
        for lease in sorted(state.gift_card_leases.values(), key=lambda x: (x.card_id, x.store_id))
    ]
    usage = [
        [u.card_id, u.store_id, u.fallback_epoch, u.spent_minor]
        for u in sorted(
            state.offline_usage.values(),
            key=lambda x: (x.card_id, x.store_id, x.fallback_epoch),
        )
    ]
    overspends = [
        [o.card_id, o.store_id, str(o.event_id), o.overspend_minor, o.detected_at.isoformat()]
        for o in state.gift_card_overspends
    ]
    return {
        "gift_cards": cards,
        "gift_card_leases": leases,
        "gift_card_offline_usage": usage,
        "gift_card_overspends": overspends,
    }


def _encode_loyalty_and_quarantine(state: LedgerState) -> dict[str, Any]:
    """Serialize loyalty accounts, negative events, and quarantined events."""
    loyalty = [
        [a.account_id, a.earned_total, a.burned_total, a.balance, a.burn_frozen, a.fraud_flagged]
        for a in sorted(state.loyalty_accounts.values(), key=lambda x: x.account_id)
    ]
    neg_events = [
        [
            n.account_id,
            n.store_id,
            str(n.event_id),
            n.resulting_balance,
            n.fraud_flagged,
            n.occurred_at.isoformat(),
        ]
        for n in state.loyalty_negative_events
    ]
    quarantined = [
        [
            str(q.quarantine_id),
            str(q.event_id),
            q.event_type,
            q.store_id,
            q.entity_id,
            q.reason_code,
            q.detail,
            q.amount_minor,
            q.detected_at.isoformat(),
            q.resolved,
        ]
        for q in sorted(state.quarantined_events.values(), key=lambda x: str(x.event_id))
    ]
    return {
        "loyalty_accounts": loyalty,
        "loyalty_negative_events": neg_events,
        "quarantined_events": quarantined,
    }


def serialize_ledger_state(state: LedgerState) -> tuple[bytes, str]:
    """Compress LedgerState read models into a verified v2 snapshot blob and totals SHA-256."""
    checksums = compute_projection_checksums(state)
    sales, parked = _encode_sales_and_returns(state)
    adjustments = [
        [
            a.store_id,
            a.effective_business_day.isoformat(),
            a.original_business_day.isoformat(),
            str(a.source_event_id),
            a.delta_minor,
        ]
        for a in state.day_adjustments
    ]
    doc: dict[str, Any] = {
        "schema_version": SNAPSHOT_SCHEMA_VERSION,
        "max_ingest_seq": state.max_ingest_seq,
        "totals_sha256": checksums.store_totals_sha256,
        "aggregate_sha256": checksums.aggregate_sha256,
        "projection_hashes": checksums.as_dict(),
        "store_totals": _encode_store_totals(state),
        "day_adjustments": adjustments,
        "sales_index": sales,
        "parked_returns": parked,
        **_encode_gift_cards(state),
        **_encode_loyalty_and_quarantine(state),
    }
    raw = json.dumps(doc, separators=(",", ":"), ensure_ascii=True).encode("utf-8")
    return zlib.compress(raw, level=6), checksums.store_totals_sha256


def _decode_totals_and_sales(doc: dict[str, Any], state: LedgerState) -> None:
    """Populate store_totals, day_adjustments, sales_index, and parked_returns."""
    for row in doc["store_totals"]:
        t = StoreDayTotal(
            store_id=row[0],
            business_day=date.fromisoformat(row[1]),
            gross_sales_minor=row[2],
            returns_minor=row[3],
            voids_minor=row[4],
            adjustments_minor=row[5],
            net_total_minor=row[6],
            is_closed=row[7],
            closed_at_seq=row[8],
        )
        state.store_totals[(t.store_id, t.business_day)] = t
    for row in doc["day_adjustments"]:
        state.day_adjustments.append(
            DayAdjustment(
                store_id=row[0],
                effective_business_day=date.fromisoformat(row[1]),
                original_business_day=date.fromisoformat(row[2]),
                source_event_id=UUID(row[3]),
                delta_minor=row[4],
            )
        )
    for row in doc["sales_index"]:
        s = SaleRecord(
            sale_id=UUID(row[0]),
            store_id=row[1],
            business_day=date.fromisoformat(row[2]),
            amount_minor=row[3],
            is_seen=row[4],
            is_voided=row[5],
            returned_minor=row[6],
        )
        state.sales_index[s.sale_id] = s
    for row in doc["parked_returns"]:
        p = ParkedReturn(
            return_id=UUID(row[0]),
            sale_id=UUID(row[1]),
            store_id=row[2],
            business_day=date.fromisoformat(row[3]),
            amount_minor=row[4],
            resolved=row[5],
        )
        state.parked_returns[p.return_id] = p


def _decode_gift_cards(doc: dict[str, Any], state: LedgerState) -> None:
    """Populate gift cards, leases, offline usage epochs, and overspends."""
    for row in doc["gift_cards"]:
        c = GiftCardState(
            card_id=row[0],
            balance_minor=row[1],
            leased_total_minor=row[2],
            max_offline_overspend_minor=row[3],
            per_store_offline_cap_minor=row[4],
            flagged_overspend=row[5],
            overspend_minor=row[6],
            fallback_epoch=row[7],
        )
        state.gift_cards[c.card_id] = c
    for row in doc["gift_card_leases"]:
        lease = GiftCardLease(
            card_id=row[0],
            store_id=row[1],
            leased_minor=row[2],
            spent_minor=row[3],
            lease_id=UUID(row[4]) if row[4] is not None else None,
            lease_epoch=row[5],
        )
        state.gift_card_leases[(lease.card_id, lease.store_id)] = lease
    for row in doc["gift_card_offline_usage"]:
        usage = GiftCardOfflineUsage(
            card_id=row[0],
            store_id=row[1],
            fallback_epoch=row[2],
            spent_minor=row[3],
        )
        state.offline_usage[(usage.card_id, usage.store_id, usage.fallback_epoch)] = usage
    for row in doc["gift_card_overspends"]:
        state.gift_card_overspends.append(
            GiftCardOverspend(
                card_id=row[0],
                store_id=row[1],
                event_id=UUID(row[2]),
                overspend_minor=row[3],
                detected_at=datetime.fromisoformat(row[4]),
            )
        )


def _decode_loyalty_and_quarantine(doc: dict[str, Any], state: LedgerState) -> None:
    """Populate loyalty accounts, negative audit events, and quarantined events."""
    for row in doc["loyalty_accounts"]:
        acc = LoyaltyAccount(
            account_id=row[0],
            earned_total=row[1],
            burned_total=row[2],
            balance=row[3],
            burn_frozen=row[4],
            fraud_flagged=row[5],
        )
        state.loyalty_accounts[acc.account_id] = acc
    for row in doc["loyalty_negative_events"]:
        state.loyalty_negative_events.append(
            LoyaltyNegativeEvent(
                account_id=row[0],
                store_id=row[1],
                event_id=UUID(row[2]),
                resulting_balance=row[3],
                fraud_flagged=row[4],
                occurred_at=datetime.fromisoformat(row[5]),
            )
        )
    for row in doc["quarantined_events"]:
        q = QuarantinedEvent(
            quarantine_id=UUID(row[0]),
            event_id=UUID(row[1]),
            event_type=row[2],
            store_id=row[3],
            entity_id=row[4],
            reason_code=row[5],
            detail=row[6],
            amount_minor=row[7],
            detected_at=datetime.fromisoformat(row[8]),
            resolved=row[9],
        )
        state.quarantined_events[q.event_id] = q


def deserialize_ledger_state(
    blob: bytes,
    expected_sha256: str | None = None,
    expected_aggregate_sha256: str | None = None,
) -> LedgerState:
    """Decompress and integrity-check a v2 projection snapshot into a LedgerState."""
    try:
        doc: dict[str, Any] = json.loads(zlib.decompress(blob).decode("utf-8"))
    except (zlib.error, UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise ValueError("Corrupt projection snapshot payload") from exc

    if doc.get("schema_version") != SNAPSHOT_SCHEMA_VERSION:
        raise ValueError(f"Unsupported snapshot schema_version: {doc.get('schema_version')}")

    state = LedgerState(max_ingest_seq=int(doc["max_ingest_seq"]))
    _decode_totals_and_sales(doc, state)
    _decode_gift_cards(doc, state)
    _decode_loyalty_and_quarantine(doc, state)

    checksums = compute_projection_checksums(state)
    if checksums.store_totals_sha256 != doc.get("totals_sha256"):
        raise ValueError("Snapshot integrity check failed: embedded SHA-256 mismatch")
    if checksums.aggregate_sha256 != doc.get("aggregate_sha256"):
        raise ValueError("Snapshot integrity check failed: embedded aggregate SHA-256 mismatch")
    if expected_sha256 is not None and checksums.store_totals_sha256 != expected_sha256:
        raise ValueError("Snapshot integrity check failed: expected SHA-256 mismatch")
    if (
        expected_aggregate_sha256 is not None
        and checksums.aggregate_sha256 != expected_aggregate_sha256
    ):
        raise ValueError("Snapshot integrity check failed: expected aggregate SHA-256 mismatch")
    return state
