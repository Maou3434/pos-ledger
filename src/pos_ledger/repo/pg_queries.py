"""Read-only PostgreSQL query helpers for totals, adjustments, gift cards, and loyalty."""

from typing import Any

from psycopg import AsyncConnection

from pos_ledger.config import LedgerConfig
from pos_ledger.domain.gift_cards import compute_offline_allowance
from pos_ledger.domain.hashing import compute_totals_sha256
from pos_ledger.domain.models import (
    DayAdjustment,
    EntityNotFoundError,
    GiftCardLease,
    GiftCardOverspend,
    GiftCardState,
    LoyaltyAccount,
    LoyaltyNegativeEvent,
    ParkedReturn,
    StoreDayTotal,
)
from pos_ledger.repo.protocol import OfflinePolicyView


async def fetch_totals(
    conn: AsyncConnection[Any],
    store_id: str | None = None,
) -> tuple[list[StoreDayTotal], str]:
    """Fetch store-day totals and compute canonical SHA-256 over ALL store-day rows."""
    cur = await conn.execute(
        """
        SELECT store_id, business_day, gross_sales_minor, returns_minor,
               voids_minor, adjustments_minor, net_total_minor, is_closed, closed_at_seq
        FROM store_daily_totals
        ORDER BY store_id ASC, business_day ASC
        """
    )
    all_totals = [
        StoreDayTotal(
            store_id=str(r[0]),
            business_day=r[1],
            gross_sales_minor=int(r[2]),
            returns_minor=int(r[3]),
            voids_minor=int(r[4]),
            adjustments_minor=int(r[5]),
            net_total_minor=int(r[6]),
            is_closed=bool(r[7]),
            closed_at_seq=int(r[8]) if r[8] is not None else None,
        )
        for r in await cur.fetchall()
    ]
    sha = compute_totals_sha256(all_totals)
    if store_id is None:
        return all_totals, sha
    return [t for t in all_totals if t.store_id == store_id], sha


async def fetch_adjustments(conn: AsyncConnection[Any], store_id: str) -> list[DayAdjustment]:
    """Fetch adjustment entries for a store."""
    cur = await conn.execute(
        """
        SELECT store_id, effective_business_day, original_business_day,
               source_event_id, delta_minor
        FROM day_adjustments
        WHERE store_id = %s
        ORDER BY adjustment_id ASC
        """,
        (store_id,),
    )
    return [
        DayAdjustment(
            store_id=str(r[0]),
            effective_business_day=r[1],
            original_business_day=r[2],
            source_event_id=r[3],
            delta_minor=int(r[4]),
        )
        for r in await cur.fetchall()
    ]


async def fetch_parked_returns(conn: AsyncConnection[Any], store_id: str) -> list[ParkedReturn]:
    """Fetch unresolved parked orphan returns for a store."""
    cur = await conn.execute(
        """
        SELECT return_id, sale_id, store_id, business_day, amount_minor, resolved
        FROM parked_returns
        WHERE store_id = %s AND NOT resolved
        ORDER BY return_id ASC
        """,
        (store_id,),
    )
    return [
        ParkedReturn(
            return_id=r[0],
            sale_id=r[1],
            store_id=str(r[2]),
            business_day=r[3],
            amount_minor=int(r[4]),
            resolved=bool(r[5]),
        )
        for r in await cur.fetchall()
    ]


async def fetch_gift_card(conn: AsyncConnection[Any], card_id: str) -> GiftCardState:
    """Fetch gift card state or raise EntityNotFoundError."""
    cur = await conn.execute(
        """
        SELECT card_id, balance_minor, leased_total_minor, max_offline_overspend_minor,
               per_store_offline_cap_minor, flagged_overspend, overspend_minor
        FROM gift_cards
        WHERE card_id = %s
        """,
        (card_id,),
    )
    row = await cur.fetchone()
    if row is None:
        raise EntityNotFoundError(f"Gift card {card_id} not found")
    return GiftCardState(
        card_id=str(row[0]),
        balance_minor=int(row[1]),
        leased_total_minor=int(row[2]),
        max_offline_overspend_minor=int(row[3]),
        per_store_offline_cap_minor=int(row[4]),
        flagged_overspend=bool(row[5]),
        overspend_minor=int(row[6]),
    )


async def fetch_offline_policy(
    conn: AsyncConnection[Any],
    card_id: str,
    store_id: str,
    config: LedgerConfig,
) -> OfflinePolicyView:
    """Compute offline allowance for (card_id, store_id) from DB lease and caps."""
    card = await fetch_gift_card(conn, card_id)
    cur = await conn.execute(
        "SELECT leased_minor, spent_minor FROM gift_card_leases "
        "WHERE card_id = %s AND store_id = %s",
        (card_id, store_id),
    )
    row = await cur.fetchone()
    lease = (
        GiftCardLease(
            card_id=card_id,
            store_id=store_id,
            leased_minor=int(row[0]),
            spent_minor=int(row[1]),
        )
        if row is not None
        else None
    )
    leased_rem = max(0, lease.leased_minor - lease.spent_minor) if lease else 0
    fallback = min(
        card.per_store_offline_cap_minor,
        card.max_offline_overspend_minor // max(1, config.gift_card_max_concurrent_unleased_stores),
    )
    allowance = compute_offline_allowance(
        card, lease, config.gift_card_max_concurrent_unleased_stores
    )
    return OfflinePolicyView(
        card_id=card_id,
        store_id=store_id,
        allowance_minor=allowance,
        leased_remaining_minor=leased_rem,
        fallback_cap_minor=fallback,
        max_offline_overspend_minor=card.max_offline_overspend_minor,
    )


async def fetch_overspends(conn: AsyncConnection[Any]) -> list[GiftCardOverspend]:
    """Fetch all recorded gift-card overspends."""
    cur = await conn.execute(
        """
        SELECT card_id, store_id, event_id, overspend_minor, detected_at
        FROM gift_card_overspends
        ORDER BY overspend_id ASC
        """
    )
    return [
        GiftCardOverspend(
            card_id=str(r[0]),
            store_id=str(r[1]),
            event_id=r[2],
            overspend_minor=int(r[3]),
            detected_at=r[4],
        )
        for r in await cur.fetchall()
    ]


async def fetch_loyalty_account(
    conn: AsyncConnection[Any],
    account_id: str,
) -> tuple[LoyaltyAccount, list[LoyaltyNegativeEvent]]:
    """Fetch loyalty PN-counter state and negative-balance audit entries."""
    cur = await conn.execute(
        """
        SELECT account_id, earned_total, burned_total, balance, burn_frozen, fraud_flagged
        FROM loyalty_accounts
        WHERE account_id = %s
        """,
        (account_id,),
    )
    row = await cur.fetchone()
    if row is None:
        raise EntityNotFoundError(f"Loyalty account {account_id} not found")
    acc = LoyaltyAccount(
        account_id=str(row[0]),
        earned_total=int(row[1]),
        burned_total=int(row[2]),
        balance=int(row[3]),
        burn_frozen=bool(row[4]),
        fraud_flagged=bool(row[5]),
    )
    neg_cur = await conn.execute(
        """
        SELECT account_id, store_id, event_id, resulting_balance, fraud_flagged, occurred_at
        FROM loyalty_negative_events
        WHERE account_id = %s
        ORDER BY neg_id ASC
        """,
        (account_id,),
    )
    negs = [
        LoyaltyNegativeEvent(
            account_id=str(r[0]),
            store_id=str(r[1]),
            event_id=r[2],
            resulting_balance=int(r[3]),
            fraud_flagged=bool(r[4]),
            occurred_at=r[5],
        )
        for r in await neg_cur.fetchall()
    ]
    return acc, negs
