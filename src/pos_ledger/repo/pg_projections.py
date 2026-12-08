"""PostgreSQL projection SQL handlers matching pure domain rules."""

from dataclasses import dataclass
from datetime import date, datetime, timedelta
from typing import Any
from uuid import UUID

from psycopg import AsyncConnection

from pos_ledger.config import LedgerConfig
from pos_ledger.domain.gift_cards import compute_offline_allowance
from pos_ledger.domain.models import (
    EntityNotFoundError,
    EventType,
    GiftCardLease,
    GiftCardState,
    InsufficientFundsError,
    InvalidEventError,
    LeaseLimitExceededError,
    LedgerEvent,
    QuarantineReason,
    deterministic_lease_id,
    deterministic_quarantine_id,
)


@dataclass(frozen=True, slots=True)
class _QuarantineEntry:
    """Descriptor for inserting a non-mutating quarantined event record."""

    event_id: UUID
    event_type: str
    store_id: str
    entity_id: str
    reason: QuarantineReason
    detail: str
    amount_minor: int
    detected_at: datetime


async def _insert_quarantine(conn: AsyncConnection[Any], entry: _QuarantineEntry) -> None:
    """Persist a quarantined reconciliation record idempotently."""
    await conn.execute(
        """
        INSERT INTO quarantined_events (
            quarantine_id, event_id, event_type, store_id, entity_id,
            reason_code, detail, amount_minor, detected_at, resolved
        )
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, FALSE)
        ON CONFLICT (event_id) DO NOTHING
        """,
        (
            deterministic_quarantine_id(entry.event_id),
            entry.event_id,
            entry.event_type,
            entry.store_id,
            entry.entity_id,
            str(entry.reason),
            entry.detail,
            entry.amount_minor,
            entry.detected_at,
        ),
    )


async def _quarantine_gc(
    conn: AsyncConnection[Any],
    event: LedgerEvent,
    reason: QuarantineReason,
    detail: str,
    amount_minor: int,
) -> int:
    """Record a non-mutating quarantined gift-card event and return 1."""
    card_id = str(event.payload.get("card_id", "")).strip()
    await _insert_quarantine(
        conn,
        _QuarantineEntry(
            event_id=event.event_id,
            event_type=str(EventType.GIFTCARD_REDEEM),
            store_id=event.store_id,
            entity_id=card_id,
            reason=reason,
            detail=detail,
            amount_minor=amount_minor,
            detected_at=event.occurred_at,
        ),
    )
    return 1


async def _find_next_open_day(
    conn: AsyncConnection[Any],
    store_id: str,
    original_day: date,
) -> date:
    """Return the earliest open business_day strictly after original_day."""
    cur = await conn.execute(
        """
        SELECT business_day FROM store_daily_totals
        WHERE store_id = %s AND business_day > %s AND is_closed = TRUE
        ORDER BY business_day ASC
        """,
        (store_id, original_day),
    )
    closed_days = {row[0] for row in await cur.fetchall()}
    candidate = original_day + timedelta(days=1)
    while candidate in closed_days:
        candidate += timedelta(days=1)
    return candidate


async def _ensure_store_day(
    conn: AsyncConnection[Any],
    store_id: str,
    business_day: date,
) -> bool:
    """Ensure store_daily_totals row exists, lock it FOR UPDATE, and return is_closed."""
    await conn.execute(
        """
        INSERT INTO store_daily_totals (store_id, business_day)
        VALUES (%s, %s)
        ON CONFLICT (store_id, business_day) DO NOTHING
        """,
        (store_id, business_day),
    )
    cur = await conn.execute(
        "SELECT is_closed FROM store_daily_totals "
        "WHERE store_id = %s AND business_day = %s FOR UPDATE",
        (store_id, business_day),
    )
    row = await cur.fetchone()
    return bool(row[0]) if row is not None else False


async def _book_delta_safe(
    conn: AsyncConnection[Any],
    event: LedgerEvent,
    target_day: date,
    kind: str,
    amount_minor: int,
) -> None:
    """Apply a financial delta atomically under row locks without dynamic SQL."""
    is_closed = await _ensure_store_day(conn, event.store_id, target_day)
    if is_closed:
        signed_delta = amount_minor if kind == "sale" else -amount_minor
        probe_day = target_day
        while True:
            eff_day = await _find_next_open_day(conn, event.store_id, probe_day)
            eff_closed = await _ensure_store_day(conn, event.store_id, eff_day)
            if not eff_closed:
                break
            probe_day = eff_day

        await conn.execute(
            """
            UPDATE store_daily_totals
            SET adjustments_minor = adjustments_minor + %s,
                net_total_minor = net_total_minor + %s
            WHERE store_id = %s AND business_day = %s
            """,
            (signed_delta, signed_delta, event.store_id, eff_day),
        )
        await conn.execute(
            """
            INSERT INTO day_adjustments
                (store_id, effective_business_day, original_business_day,
                 source_event_id, delta_minor)
            VALUES (%s, %s, %s, %s, %s)
            ON CONFLICT (source_event_id) DO NOTHING
            """,
            (event.store_id, eff_day, target_day, event.event_id, signed_delta),
        )
        return

    gross_inc = amount_minor if kind == "sale" else 0
    ret_inc = amount_minor if kind == "return" else 0
    void_inc = amount_minor if kind == "void" else 0
    net_delta = amount_minor if kind == "sale" else -amount_minor
    await conn.execute(
        """
        UPDATE store_daily_totals
        SET gross_sales_minor = gross_sales_minor + %s,
            returns_minor = returns_minor + %s,
            voids_minor = voids_minor + %s,
            net_total_minor = net_total_minor + %s
        WHERE store_id = %s AND business_day = %s
        """,
        (gross_inc, ret_inc, void_inc, net_delta, event.store_id, target_day),
    )


def _sale_id_from(event: LedgerEvent, default_to_event: bool = False) -> UUID:
    """Parse sale_id UUID from payload."""
    if "sale_id" not in event.payload and default_to_event:
        return event.event_id
    raw = event.payload.get("sale_id")
    if isinstance(raw, UUID):
        return raw
    if isinstance(raw, str):
        try:
            return UUID(raw)
        except ValueError as exc:
            raise InvalidEventError(f"Invalid sale_id UUID: {raw}") from exc
    raise InvalidEventError(f"{event.event_type} missing valid sale_id")


def _positive_int(event: LedgerEvent, key: str, allow_zero: bool = False) -> int:
    """Validate integer payload attribute."""
    val = event.payload.get(key)
    min_val = 0 if allow_zero else 1
    if isinstance(val, bool) or not isinstance(val, int) or val < min_val:
        raise InvalidEventError(f"{event.event_type} requires integer {key} >= {min_val}")
    return val


def _required_str(event: LedgerEvent, key: str) -> str:
    """Validate and return a required non-empty string payload attribute."""
    val = event.payload.get(key)
    if not isinstance(val, str) or not val.strip():
        raise InvalidEventError(f"{event.event_type} missing {key}")
    return val.strip()


def _parse_mode(event: LedgerEvent) -> str:
    """Validate and normalize redemption or burn mode ('online' or 'offline')."""
    raw = event.payload.get("mode", "offline")
    if not isinstance(raw, str) or raw.lower() not in ("online", "offline"):
        raise InvalidEventError(f"{event.event_type} invalid mode: {raw!r}")
    return raw.lower()


def _parse_optional_uuid(raw: Any) -> UUID | None:
    """Parse an optional UUID value or raise ValueError on invalid input."""
    if raw is None:
        return None
    if isinstance(raw, UUID):
        return raw
    if isinstance(raw, str):
        return UUID(raw)
    raise ValueError(f"Invalid UUID: {raw!r}")


async def project_sale(conn: AsyncConnection[Any], event: LedgerEvent) -> int:
    """Project a sale event and resolve waiting orphan returns; returns deferred quarantines."""
    sale_id = _sale_id_from(event, default_to_event=True)
    amount_minor = _positive_int(event, "amount_minor")
    cur = await conn.execute(
        "SELECT is_seen, is_voided FROM sales_index WHERE sale_id = %s FOR UPDATE",
        (sale_id,),
    )
    row = await cur.fetchone()
    if row is not None and row[0]:
        return 0

    is_voided = bool(row[1]) if row is not None else False
    await conn.execute(
        """
        INSERT INTO sales_index (sale_id, store_id, business_day, amount_minor, is_seen, is_voided)
        VALUES (%s, %s, %s, %s, TRUE, %s)
        ON CONFLICT (sale_id) DO UPDATE
        SET amount_minor = EXCLUDED.amount_minor, is_seen = TRUE
        """,
        (sale_id, event.store_id, event.business_day, amount_minor, is_voided),
    )
    if is_voided:
        is_closed = await _ensure_store_day(conn, event.store_id, event.business_day)
        if not is_closed:
            await conn.execute(
                """
                UPDATE store_daily_totals
                SET gross_sales_minor = gross_sales_minor + %s,
                    voids_minor = voids_minor + %s
                WHERE store_id = %s AND business_day = %s
                """,
                (amount_minor, amount_minor, event.store_id, event.business_day),
            )
    else:
        await _book_delta_safe(conn, event, event.business_day, "sale", amount_minor)

    return await _drain_parked_returns(conn, sale_id, is_voided, amount_minor, event)


async def _quarantine_return(
    conn: AsyncConnection[Any],
    event_id: UUID,
    store_id: str,
    sale_id: UUID,
    spec: tuple[QuarantineReason, str, int, datetime],
) -> int:
    """Record a quarantined return event and return 1."""
    reason, detail, amount_minor, detected_at = spec
    await _insert_quarantine(
        conn,
        _QuarantineEntry(
            event_id=event_id,
            event_type=str(EventType.RETURN),
            store_id=store_id,
            entity_id=str(sale_id),
            reason=reason,
            detail=detail,
            amount_minor=amount_minor,
            detected_at=detected_at,
        ),
    )
    return 1


def _synthetic_return_event(
    ret_id: UUID,
    store_id: str,
    bday: date,
    parent_event: LedgerEvent,
) -> LedgerEvent:
    """Build a synthetic LedgerEvent for booking a drained parked return."""
    return LedgerEvent(
        event_id=ret_id,
        event_type=EventType.RETURN,
        store_id=store_id,
        terminal_id=parent_event.terminal_id,
        occurred_at=parent_event.occurred_at,
        business_day=bday,
        payload={},
        ingest_seq=parent_event.ingest_seq,
    )


def _parked_return_quarantine_spec(
    ret_id: UUID,
    sale_id: UUID,
    is_voided: bool,
    amt_and_rem: tuple[int, int, datetime],
) -> tuple[QuarantineReason, str, int, datetime]:
    """Build exact domain-matching quarantine descriptor for a parked return."""
    amt_int, remaining, detected_at = amt_and_rem
    if is_voided:
        return (
            QuarantineReason.RETURN_ON_VOIDED_SALE,
            f"Parked return {ret_id} targets voided sale {sale_id}",
            amt_int,
            detected_at,
        )
    return (
        QuarantineReason.RETURN_EXCEEDS_SALE,
        f"Parked return {amt_int} exceeds remaining refundable {remaining} on sale {sale_id}",
        amt_int,
        detected_at,
    )


async def _drain_parked_returns(
    conn: AsyncConnection[Any],
    sale_id: UUID,
    is_voided: bool,
    sale_amount: int,
    parent_event: LedgerEvent,
) -> int:
    """Apply or quarantine all parked returns for sale_id; returns quarantined count."""
    cur = await conn.execute(
        "SELECT return_id, store_id, business_day, amount_minor "
        "FROM parked_returns WHERE sale_id = %s AND NOT resolved "
        "ORDER BY return_id ASC FOR UPDATE",
        (sale_id,),
    )
    rows = await cur.fetchall()
    if not rows:
        return 0
    await conn.execute(
        "UPDATE parked_returns SET resolved = TRUE WHERE sale_id = %s AND NOT resolved",
        (sale_id,),
    )
    deferred_q = 0
    total_ret = 0
    for ret_id, store_id, bday, amt in rows:
        amt_int = int(amt)
        remaining = sale_amount - total_ret
        if is_voided or amt_int > remaining:
            spec = _parked_return_quarantine_spec(
                ret_id, sale_id, is_voided, (amt_int, remaining, parent_event.occurred_at)
            )
            deferred_q += await _quarantine_return(conn, ret_id, str(store_id), sale_id, spec)
            continue
        total_ret += amt_int
        synthetic = _synthetic_return_event(ret_id, str(store_id), bday, parent_event)
        await _book_delta_safe(conn, synthetic, bday, "return", amt_int)
    if total_ret > 0:
        await conn.execute(
            "UPDATE sales_index SET returned_minor = returned_minor + %s WHERE sale_id = %s",
            (total_ret, sale_id),
        )
    return deferred_q


async def project_return(conn: AsyncConnection[Any], event: LedgerEvent) -> int:
    """Project a return event, park if unseen, or quarantine invalid/excess return."""
    sale_id = _sale_id_from(event)
    amount_minor = _positive_int(event, "amount_minor")
    cur = await conn.execute(
        "SELECT amount_minor, is_seen, is_voided, returned_minor "
        "FROM sales_index WHERE sale_id = %s FOR UPDATE",
        (sale_id,),
    )
    row = await cur.fetchone()
    if row is None or (not row[1] and not row[2]):
        await conn.execute(
            """
            INSERT INTO parked_returns (return_id, sale_id, store_id, business_day, amount_minor)
            VALUES (%s, %s, %s, %s, %s)
            ON CONFLICT (return_id) DO NOTHING
            """,
            (event.event_id, sale_id, event.store_id, event.business_day, amount_minor),
        )
        return 0

    if row[2]:
        spec = (
            QuarantineReason.RETURN_ON_VOIDED_SALE,
            f"Return {event.event_id} targets voided sale {sale_id}",
            amount_minor,
            event.occurred_at,
        )
        return await _quarantine_return(conn, event.event_id, event.store_id, sale_id, spec)

    sale_amount = int(row[0]) if row[0] is not None else 0
    returned_minor = int(row[3])
    if returned_minor + amount_minor > sale_amount:
        spec = (
            QuarantineReason.RETURN_EXCEEDS_SALE,
            f"Return {amount_minor} exceeds remaining refundable "
            f"{sale_amount - returned_minor} on sale {sale_id}",
            amount_minor,
            event.occurred_at,
        )
        return await _quarantine_return(conn, event.event_id, event.store_id, sale_id, spec)

    await conn.execute(
        "UPDATE sales_index SET returned_minor = returned_minor + %s WHERE sale_id = %s",
        (amount_minor, sale_id),
    )
    await _book_delta_safe(conn, event, event.business_day, "return", amount_minor)
    return 0


async def project_void(conn: AsyncConnection[Any], event: LedgerEvent) -> int:
    """Project a void event or tombstone; returns count of quarantined parked returns."""
    sale_id = _sale_id_from(event)
    cur = await conn.execute(
        "SELECT store_id, business_day, amount_minor, is_seen, is_voided, returned_minor "
        "FROM sales_index WHERE sale_id = %s FOR UPDATE",
        (sale_id,),
    )
    row = await cur.fetchone()
    if row is None:
        await conn.execute(
            """
            INSERT INTO sales_index (sale_id, store_id, business_day, is_seen, is_voided)
            VALUES (%s, %s, %s, FALSE, TRUE)
            ON CONFLICT (sale_id) DO NOTHING
            """,
            (sale_id, event.store_id, event.business_day),
        )
        return await _drain_parked_returns(conn, sale_id, True, 0, event)

    if row[4]:
        return 0

    await conn.execute("UPDATE sales_index SET is_voided = TRUE WHERE sale_id = %s", (sale_id,))
    deferred_q = await _drain_parked_returns(conn, sale_id, True, 0, event)
    if not row[3] or row[2] is None:
        return deferred_q

    sale_bday = row[1]
    unreturned = max(0, int(row[2]) - int(row[5]))
    if unreturned > 0:
        void_event = LedgerEvent(
            event_id=event.event_id,
            event_type=EventType.VOID,
            store_id=str(row[0]),
            terminal_id=event.terminal_id,
            occurred_at=event.occurred_at,
            business_day=sale_bday,
            payload=event.payload,
            ingest_seq=event.ingest_seq,
        )
        await _book_delta_safe(conn, void_event, sale_bday, "void", unreturned)
    return deferred_q


async def project_day_closed(conn: AsyncConnection[Any], event: LedgerEvent) -> None:
    """Seal a store's business day."""
    await conn.execute(
        """
        INSERT INTO store_daily_totals (store_id, business_day, is_closed, closed_at_seq)
        VALUES (%s, %s, TRUE, %s)
        ON CONFLICT (store_id, business_day) DO UPDATE
        SET is_closed = TRUE,
            closed_at_seq = COALESCE(store_daily_totals.closed_at_seq, EXCLUDED.closed_at_seq)
        """,
        (event.store_id, event.business_day, event.ingest_seq),
    )


async def project_giftcard_issued(
    conn: AsyncConnection[Any],
    event: LedgerEvent,
    config: LedgerConfig,
) -> None:
    """Insert or top up a gift card with strict integer validation and epoch tracking."""
    card_id = _required_str(event, "card_id")
    balance_minor = _positive_int(event, "balance_minor", allow_zero=True)
    max_over = event.payload.get(
        "max_offline_overspend_minor", config.gift_card_max_offline_overspend_minor
    )
    per_cap = event.payload.get(
        "per_store_offline_cap_minor", config.gift_card_per_store_offline_cap_minor
    )
    if (
        isinstance(max_over, bool)
        or not isinstance(max_over, int)
        or max_over < 0
        or isinstance(per_cap, bool)
        or not isinstance(per_cap, int)
        or per_cap < 0
    ):
        raise InvalidEventError("Invalid gift-card limit configuration in payload")

    await conn.execute(
        """
        INSERT INTO gift_cards
            (card_id, balance_minor, max_offline_overspend_minor,
             per_store_offline_cap_minor, fallback_epoch)
        VALUES (%s, %s, %s, %s, 0)
        ON CONFLICT (card_id) DO UPDATE
        SET balance_minor = gift_cards.balance_minor + EXCLUDED.balance_minor,
            overspend_minor = CASE
                WHEN (gift_cards.balance_minor + EXCLUDED.balance_minor) < 0
                THEN -(gift_cards.balance_minor + EXCLUDED.balance_minor)
                WHEN EXCLUDED.balance_minor > 0 THEN 0
                ELSE gift_cards.overspend_minor
            END,
            fallback_epoch = CASE
                WHEN (gift_cards.balance_minor + EXCLUDED.balance_minor) >= 0
                     AND EXCLUDED.balance_minor > 0
                THEN gift_cards.fallback_epoch + 1
                ELSE gift_cards.fallback_epoch
            END
        """,
        (card_id, balance_minor, max_over, per_cap),
    )


async def project_giftcard_lease(conn: AsyncConnection[Any], event: LedgerEvent) -> None:
    """Reserve and grant a store escrow lease with stable lease_id."""
    card_id = _required_str(event, "card_id")
    leased_minor = _positive_int(event, "leased_minor")
    raw_lease_id = event.payload.get("lease_id")
    try:
        parsed_lease_id = _parse_optional_uuid(raw_lease_id)
    except ValueError as exc:
        raise InvalidEventError(f"Invalid lease_id UUID: {raw_lease_id!r}") from exc

    cur = await conn.execute(
        "SELECT balance_minor, leased_total_minor FROM gift_cards WHERE card_id = %s FOR UPDATE",
        (card_id,),
    )
    row = await cur.fetchone()
    if row is None:
        raise EntityNotFoundError(f"Gift card {card_id} not found")
    available = int(row[0]) - int(row[1])
    if leased_minor > available:
        raise LeaseLimitExceededError(f"Lease {leased_minor} exceeds available {available}")

    await conn.execute(
        "UPDATE gift_cards SET leased_total_minor = leased_total_minor + %s WHERE card_id = %s",
        (leased_minor, card_id),
    )
    lease_id = parsed_lease_id or deterministic_lease_id(card_id, event.store_id, 1)
    await conn.execute(
        """
        INSERT INTO gift_card_leases
            (card_id, store_id, leased_minor, spent_minor, lease_id, lease_epoch)
        VALUES (%s, %s, %s, 0, %s, 1)
        ON CONFLICT (card_id, store_id) DO UPDATE
        SET leased_minor = gift_card_leases.leased_minor + EXCLUDED.leased_minor
        """,
        (card_id, event.store_id, leased_minor, lease_id),
    )


async def _apply_pg_online_redeem(
    conn: AsyncConnection[Any],
    card_id: str,
    amount_minor: int,
    row: tuple[Any, ...] | None,
) -> int:
    """Apply strictly linearizable online gift-card debit."""
    if row is None:
        raise EntityNotFoundError(f"Gift card {card_id} not found")
    if amount_minor > int(row[0]) - int(row[1]):
        raise InsufficientFundsError(f"Insufficient online funds on {card_id}")
    await conn.execute(
        "UPDATE gift_cards SET balance_minor = balance_minor - %s WHERE card_id = %s",
        (amount_minor, card_id),
    )
    return 0


async def project_giftcard_redeem(
    conn: AsyncConnection[Any],
    event: LedgerEvent,
    config: LedgerConfig,
) -> int:
    """Apply online (strict) or offline (centrally enforced or quarantined) gift-card debit."""
    card_id = _required_str(event, "card_id")
    amount_minor = _positive_int(event, "amount_minor")
    mode = _parse_mode(event)

    cur = await conn.execute(
        "SELECT balance_minor, leased_total_minor, max_offline_overspend_minor, "
        "per_store_offline_cap_minor, fallback_epoch "
        "FROM gift_cards WHERE card_id = %s FOR UPDATE",
        (card_id,),
    )
    row = await cur.fetchone()
    if mode == "online":
        return await _apply_pg_online_redeem(conn, card_id, amount_minor, row)
    if row is None:
        return await _quarantine_gc(
            conn,
            event,
            QuarantineReason.GC_UNKNOWN_CARD,
            f"Offline redemption for unknown gift card {card_id}",
            amount_minor,
        )

    card = GiftCardState(
        card_id=card_id,
        balance_minor=int(row[0]),
        leased_total_minor=int(row[1]),
        max_offline_overspend_minor=int(row[2]),
        per_store_offline_cap_minor=int(row[3]),
        fallback_epoch=int(row[4]),
    )
    lease_cur = await conn.execute(
        "SELECT leased_minor, spent_minor, lease_id, lease_epoch FROM gift_card_leases "
        "WHERE card_id = %s AND store_id = %s FOR UPDATE",
        (card_id, event.store_id),
    )
    lease_row = await lease_cur.fetchone()
    if lease_row is not None and int(lease_row[0]) > 0:
        lease = GiftCardLease(
            card_id=card_id,
            store_id=event.store_id,
            leased_minor=int(lease_row[0]),
            spent_minor=int(lease_row[1]),
            lease_id=lease_row[2],
            lease_epoch=int(lease_row[3]),
        )
        return await _apply_pg_leased_offline(conn, event, card, lease, amount_minor)
    return await _apply_pg_unleased_offline(conn, event, card, config, amount_minor)


async def _debit_pg_card_balance(
    conn: AsyncConnection[Any],
    event: LedgerEvent,
    card: GiftCardState,
    amount_minor: int,
    lease_consumed: int,
) -> None:
    """Debit gift_cards balance, update overspend state, and log incremental overspend."""
    new_balance = card.balance_minor - amount_minor
    is_over = new_balance < 0
    await conn.execute(
        """
        UPDATE gift_cards
        SET balance_minor = %s,
            leased_total_minor = GREATEST(0, leased_total_minor - %s),
            flagged_overspend = flagged_overspend OR %s,
            overspend_minor = GREATEST(overspend_minor, CASE WHEN %s < 0 THEN -%s ELSE 0 END)
        WHERE card_id = %s
        """,
        (new_balance, lease_consumed, is_over, new_balance, new_balance, card.card_id),
    )
    if is_over:
        inc_over = -new_balance - max(0, -card.balance_minor)
        await conn.execute(
            """
            INSERT INTO gift_card_overspends
                (card_id, store_id, event_id, overspend_minor, detected_at)
            VALUES (%s, %s, %s, %s, %s)
            ON CONFLICT (event_id) DO NOTHING
            """,
            (card.card_id, event.store_id, event.event_id, inc_over, event.occurred_at),
        )


async def _validate_pg_leased_auth(
    conn: AsyncConnection[Any],
    event: LedgerEvent,
    card: GiftCardState,
    lease: GiftCardLease,
    amount_minor: int,
) -> bool:
    """Require and validate lease_id for leased offline gift-card redemptions."""
    raw_lease_id = event.payload.get("lease_id")
    if raw_lease_id is None:
        await _quarantine_gc(
            conn,
            event,
            QuarantineReason.GC_INVALID_AUTH_EVIDENCE,
            f"Missing lease_id for leased store {event.store_id} on {card.card_id}",
            amount_minor,
        )
        return False
    try:
        supplied_id = _parse_optional_uuid(raw_lease_id)
    except ValueError:
        await _quarantine_gc(
            conn,
            event,
            QuarantineReason.GC_INVALID_AUTH_EVIDENCE,
            f"Malformed lease_id {raw_lease_id!r} for {card.card_id}",
            amount_minor,
        )
        return False
    expected_id = lease.lease_id or deterministic_lease_id(
        card.card_id, event.store_id, lease.lease_epoch
    )
    if supplied_id != expected_id:
        await _quarantine_gc(
            conn,
            event,
            QuarantineReason.GC_INVALID_AUTH_EVIDENCE,
            f"Mismatched lease_id {supplied_id} for {card.card_id} at {event.store_id}",
            amount_minor,
        )
        return False
    return True


async def _apply_pg_leased_offline(
    conn: AsyncConnection[Any],
    event: LedgerEvent,
    card: GiftCardState,
    lease: GiftCardLease,
    amount_minor: int,
) -> int:
    """Validate mandatory lease_id and consume from store escrow lease without fallback."""
    if not await _validate_pg_leased_auth(conn, event, card, lease, amount_minor):
        return 1

    if lease.spent_minor + amount_minor > lease.leased_minor:
        return await _quarantine_gc(
            conn,
            event,
            QuarantineReason.GC_EXCEEDS_LEASE_ALLOWANCE,
            f"Lease allowance exceeded for {card.card_id} at {event.store_id}",
            amount_minor,
        )

    await conn.execute(
        "UPDATE gift_card_leases SET spent_minor = spent_minor + %s "
        "WHERE card_id = %s AND store_id = %s",
        (amount_minor, card.card_id, event.store_id),
    )
    await _debit_pg_card_balance(conn, event, card, amount_minor, amount_minor)
    return 0


async def _validate_pg_unleased_auth(
    conn: AsyncConnection[Any],
    event: LedgerEvent,
    card: GiftCardState,
    amount_minor: int,
) -> bool:
    """Validate unleased auth evidence; quarantine and return False on mismatch."""
    if event.payload.get("lease_id") is not None:
        await _quarantine_gc(
            conn,
            event,
            QuarantineReason.GC_INVALID_AUTH_EVIDENCE,
            f"Supplied lease_id for unleased store {event.store_id} on {card.card_id}",
            amount_minor,
        )
        return False

    raw_epoch = event.payload.get("auth_epoch")
    if (
        isinstance(raw_epoch, bool)
        or not isinstance(raw_epoch, int)
        or raw_epoch != card.fallback_epoch
    ):
        await _quarantine_gc(
            conn,
            event,
            QuarantineReason.GC_INVALID_AUTH_EVIDENCE,
            f"Missing or invalid auth_epoch {raw_epoch!r} "
            f"(expected {card.fallback_epoch}) for {card.card_id}",
            amount_minor,
        )
        return False
    return True


async def _apply_pg_unleased_offline(
    conn: AsyncConnection[Any],
    event: LedgerEvent,
    card: GiftCardState,
    config: LedgerConfig,
    amount_minor: int,
) -> int:
    """Enforce cumulative fallback budget and hard overspend bound for unleased stores."""
    if not await _validate_pg_unleased_auth(conn, event, card, amount_minor):
        return 1

    usage_cur = await conn.execute(
        "SELECT spent_minor FROM gift_card_offline_usage "
        "WHERE card_id = %s AND store_id = %s AND fallback_epoch = %s FOR UPDATE",
        (card.card_id, event.store_id, card.fallback_epoch),
    )
    usage_row = await usage_cur.fetchone()
    spent_so_far = int(usage_row[0]) if usage_row is not None else 0
    remaining = compute_offline_allowance(
        card,
        None,
        config.gift_card_max_concurrent_unleased_stores,
        offline_usage_spent_minor=spent_so_far,
    )
    if amount_minor > remaining:
        return await _quarantine_gc(
            conn,
            event,
            QuarantineReason.GC_EXCEEDS_FALLBACK_ALLOWANCE,
            f"Unleased fallback allowance exceeded for {card.card_id} at {event.store_id}",
            amount_minor,
        )

    projected_unleased = card.balance_minor - card.leased_total_minor - amount_minor
    if max(0, -projected_unleased) > card.max_offline_overspend_minor:
        return await _quarantine_gc(
            conn,
            event,
            QuarantineReason.GC_EXCEEDS_HARD_OVERSPEND_BOUND,
            f"Hard overspend bound {card.max_offline_overspend_minor} exceeded for {card.card_id}",
            amount_minor,
        )

    await conn.execute(
        """
        INSERT INTO gift_card_offline_usage (card_id, store_id, fallback_epoch, spent_minor)
        VALUES (%s, %s, %s, %s)
        ON CONFLICT (card_id, store_id, fallback_epoch) DO UPDATE
        SET spent_minor = gift_card_offline_usage.spent_minor + EXCLUDED.spent_minor
        """,
        (card.card_id, event.store_id, card.fallback_epoch, amount_minor),
    )
    await _debit_pg_card_balance(conn, event, card, amount_minor, 0)
    return 0


async def _apply_online_loyalty_burn(
    conn: AsyncConnection[Any],
    account_id: str,
    points: int,
) -> None:
    """Strictly enforce non-frozen and sufficient balance for online loyalty burns."""
    cur = await conn.execute(
        "SELECT balance, burn_frozen FROM loyalty_accounts WHERE account_id = %s FOR UPDATE",
        (account_id,),
    )
    acc_row = await cur.fetchone()
    if acc_row is None or bool(acc_row[1]) or int(acc_row[0]) < points:
        raise InsufficientFundsError(
            f"Online loyalty burn rejected for {account_id}: insufficient or frozen balance"
        )
    await conn.execute(
        "UPDATE loyalty_accounts SET burned_total = burned_total + %s, "
        "balance = balance - %s WHERE account_id = %s",
        (points, points, account_id),
    )


async def _record_pg_loyalty_negative(
    conn: AsyncConnection[Any],
    event: LedgerEvent,
    config: LedgerConfig,
    account_id: str,
    bal: int,
) -> None:
    """Freeze loyalty burning, propagate sticky fraud_flagged, and log negative audit row."""
    flagged = bal < config.loyalty_negative_grace_floor
    flag_cur = await conn.execute(
        "UPDATE loyalty_accounts SET burn_frozen = TRUE, "
        "fraud_flagged = fraud_flagged OR %s WHERE account_id = %s "
        "RETURNING fraud_flagged",
        (flagged, account_id),
    )
    flag_row = await flag_cur.fetchone()
    sticky_flagged = bool(flag_row[0]) if flag_row is not None else flagged
    await conn.execute(
        """
        INSERT INTO loyalty_negative_events
            (account_id, store_id, event_id, resulting_balance, fraud_flagged, occurred_at)
        VALUES (%s, %s, %s, %s, %s, %s)
        ON CONFLICT (event_id) DO NOTHING
        """,
        (account_id, event.store_id, event.event_id, bal, sticky_flagged, event.occurred_at),
    )


async def project_loyalty(
    conn: AsyncConnection[Any],
    event: LedgerEvent,
    config: LedgerConfig,
) -> None:
    """Apply online (strict) or offline (commutative PN-Counter) loyalty earn or burn."""
    account_id = _required_str(event, "account_id")
    points = _positive_int(event, "points")
    if event.event_type == EventType.LOYALTY_BURN and _parse_mode(event) == "online":
        await _apply_online_loyalty_burn(conn, account_id, points)
        return

    earn_inc = points if event.event_type == EventType.LOYALTY_EARN else 0
    burn_inc = points if event.event_type == EventType.LOYALTY_BURN else 0
    cur = await conn.execute(
        """
        INSERT INTO loyalty_accounts (account_id, earned_total, burned_total, balance)
        VALUES (%s, %s, %s, %s)
        ON CONFLICT (account_id) DO UPDATE
        SET earned_total = loyalty_accounts.earned_total + EXCLUDED.earned_total,
            burned_total = loyalty_accounts.burned_total + EXCLUDED.burned_total,
            balance = (loyalty_accounts.earned_total + EXCLUDED.earned_total)
                    - (loyalty_accounts.burned_total + EXCLUDED.burned_total)
        RETURNING balance
        """,
        (account_id, earn_inc, burn_inc, earn_inc - burn_inc),
    )
    row = await cur.fetchone()
    bal = int(row[0]) if row is not None else 0
    if event.event_type == EventType.LOYALTY_EARN and bal >= 0:
        await conn.execute(
            "UPDATE loyalty_accounts SET burn_frozen = FALSE WHERE account_id = %s",
            (account_id,),
        )
    elif event.event_type == EventType.LOYALTY_BURN and bal < 0:
        await _record_pg_loyalty_negative(conn, event, config, account_id, bal)
