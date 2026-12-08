"""PostgreSQL projection SQL handlers matching pure domain rules."""

from datetime import date, timedelta
from typing import Any
from uuid import UUID

from psycopg import AsyncConnection

from pos_ledger.config import LedgerConfig
from pos_ledger.domain.models import (
    EntityNotFoundError,
    EventType,
    InsufficientFundsError,
    InvalidEventError,
    LeaseLimitExceededError,
    LedgerEvent,
)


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
    """Ensure store_daily_totals row exists and return whether it is closed."""
    await conn.execute(
        """
        INSERT INTO store_daily_totals (store_id, business_day)
        VALUES (%s, %s)
        ON CONFLICT (store_id, business_day) DO NOTHING
        """,
        (store_id, business_day),
    )
    cur = await conn.execute(
        "SELECT is_closed FROM store_daily_totals WHERE store_id = %s AND business_day = %s",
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
    """Apply a financial delta without dynamic SQL string formatting."""
    is_closed = await _ensure_store_day(conn, event.store_id, target_day)
    if is_closed:
        signed_delta = amount_minor if kind == "sale" else -amount_minor
        eff_day = await _find_next_open_day(conn, event.store_id, target_day)
        await _ensure_store_day(conn, event.store_id, eff_day)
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
    raw = event.payload.get("sale_id")
    if raw is None and default_to_event:
        return event.event_id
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


async def project_sale(conn: AsyncConnection[Any], event: LedgerEvent) -> None:
    """Project a sale event and resolve any waiting orphan returns."""
    sale_id = _sale_id_from(event, default_to_event=True)
    amount_minor = _positive_int(event, "amount_minor")
    cur = await conn.execute(
        "SELECT is_seen, is_voided FROM sales_index WHERE sale_id = %s",
        (sale_id,),
    )
    row = await cur.fetchone()
    if row is not None and row[0]:
        return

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

    await _drain_parked_returns(conn, sale_id, is_voided, event)


async def _drain_parked_returns(
    conn: AsyncConnection[Any],
    sale_id: UUID,
    is_voided: bool,
    parent_event: LedgerEvent,
) -> None:
    """Apply and mark resolved all parked returns for sale_id."""
    cur = await conn.execute(
        """
        SELECT return_id, store_id, business_day, amount_minor
        FROM parked_returns
        WHERE sale_id = %s AND NOT resolved
        ORDER BY return_id ASC
        """,
        (sale_id,),
    )
    rows = await cur.fetchall()
    if not rows:
        return

    await conn.execute(
        "UPDATE parked_returns SET resolved = TRUE WHERE sale_id = %s AND NOT resolved",
        (sale_id,),
    )
    if is_voided:
        return

    total_ret = 0
    for ret_id, store_id, bday, amt in rows:
        total_ret += int(amt)
        synthetic = LedgerEvent(
            event_id=ret_id,
            event_type=EventType.RETURN,
            store_id=str(store_id),
            terminal_id=parent_event.terminal_id,
            occurred_at=parent_event.occurred_at,
            business_day=bday,
            payload={},
            ingest_seq=parent_event.ingest_seq,
        )
        await _book_delta_safe(conn, synthetic, bday, "return", int(amt))

    await conn.execute(
        "UPDATE sales_index SET returned_minor = returned_minor + %s WHERE sale_id = %s",
        (total_ret, sale_id),
    )


async def project_return(conn: AsyncConnection[Any], event: LedgerEvent) -> None:
    """Project a return event, or park it if the sale has not arrived yet."""
    sale_id = _sale_id_from(event)
    amount_minor = _positive_int(event, "amount_minor")
    cur = await conn.execute(
        "SELECT is_seen, is_voided FROM sales_index WHERE sale_id = %s",
        (sale_id,),
    )
    row = await cur.fetchone()
    if row is None or not row[0]:
        await conn.execute(
            """
            INSERT INTO parked_returns (return_id, sale_id, store_id, business_day, amount_minor)
            VALUES (%s, %s, %s, %s, %s)
            ON CONFLICT (return_id) DO NOTHING
            """,
            (event.event_id, sale_id, event.store_id, event.business_day, amount_minor),
        )
        return

    if row[1]:
        return

    await conn.execute(
        "UPDATE sales_index SET returned_minor = returned_minor + %s WHERE sale_id = %s",
        (amount_minor, sale_id),
    )
    await _book_delta_safe(conn, event, event.business_day, "return", amount_minor)


async def project_void(conn: AsyncConnection[Any], event: LedgerEvent) -> None:
    """Project a void event or record a pre-arrival void tombstone."""
    sale_id = _sale_id_from(event)
    cur = await conn.execute(
        "SELECT store_id, business_day, amount_minor, is_seen, is_voided, returned_minor "
        "FROM sales_index WHERE sale_id = %s",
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
        return

    if row[4]:
        return

    await conn.execute("UPDATE sales_index SET is_voided = TRUE WHERE sale_id = %s", (sale_id,))
    if not row[3] or row[2] is None:
        return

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
    """Insert or top up a gift card."""
    card_id = str(event.payload.get("card_id", "")).strip()
    if not card_id:
        raise InvalidEventError("giftcard_issued missing card_id")
    balance_minor = _positive_int(event, "balance_minor", allow_zero=True)
    max_over = int(
        event.payload.get(
            "max_offline_overspend_minor", config.gift_card_max_offline_overspend_minor
        )
    )
    per_cap = int(
        event.payload.get(
            "per_store_offline_cap_minor", config.gift_card_per_store_offline_cap_minor
        )
    )
    await conn.execute(
        """
        INSERT INTO gift_cards
            (card_id, balance_minor, max_offline_overspend_minor, per_store_offline_cap_minor)
        VALUES (%s, %s, %s, %s)
        ON CONFLICT (card_id) DO UPDATE
        SET balance_minor = gift_cards.balance_minor + EXCLUDED.balance_minor
        """,
        (card_id, balance_minor, max_over, per_cap),
    )


async def project_giftcard_lease(conn: AsyncConnection[Any], event: LedgerEvent) -> None:
    """Reserve and grant a store escrow lease."""
    card_id = str(event.payload.get("card_id", "")).strip()
    leased_minor = _positive_int(event, "leased_minor")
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
    await conn.execute(
        """
        INSERT INTO gift_card_leases (card_id, store_id, leased_minor)
        VALUES (%s, %s, %s)
        ON CONFLICT (card_id, store_id) DO UPDATE
        SET leased_minor = gift_card_leases.leased_minor + EXCLUDED.leased_minor
        """,
        (card_id, event.store_id, leased_minor),
    )


async def project_giftcard_redeem(
    conn: AsyncConnection[Any],
    event: LedgerEvent,
    config: LedgerConfig,
) -> None:
    """Apply online (strict) or offline (bounded + flagged) gift-card debit."""
    card_id = str(event.payload.get("card_id", "")).strip()
    amount_minor = _positive_int(event, "amount_minor")
    mode = str(event.payload.get("mode", "offline")).lower()

    if mode != "online":
        await conn.execute(
            """
            INSERT INTO gift_cards
                (card_id, balance_minor, max_offline_overspend_minor, per_store_offline_cap_minor)
            VALUES (%s, 0, %s, %s)
            ON CONFLICT (card_id) DO NOTHING
            """,
            (
                card_id,
                config.gift_card_max_offline_overspend_minor,
                config.gift_card_per_store_offline_cap_minor,
            ),
        )

    cur = await conn.execute(
        "SELECT balance_minor, leased_total_minor FROM gift_cards WHERE card_id = %s FOR UPDATE",
        (card_id,),
    )
    row = await cur.fetchone()
    if row is None:
        raise EntityNotFoundError(f"Gift card {card_id} not found")

    prev_balance, leased_total = int(row[0]), int(row[1])
    if mode == "online":
        if amount_minor > prev_balance - leased_total:
            raise InsufficientFundsError(f"Insufficient online funds on {card_id}")
        await conn.execute(
            "UPDATE gift_cards SET balance_minor = balance_minor - %s WHERE card_id = %s",
            (amount_minor, card_id),
        )
        return

    await _apply_pg_offline_debit(conn, event, card_id, prev_balance, amount_minor)


async def _apply_pg_offline_debit(
    conn: AsyncConnection[Any],
    event: LedgerEvent,
    card_id: str,
    prev_balance: int,
    amount_minor: int,
) -> None:
    """Debit offline gift-card spend, consuming lease and recording any overspend."""
    cur = await conn.execute(
        "SELECT leased_minor, spent_minor FROM gift_card_leases "
        "WHERE card_id = %s AND store_id = %s FOR UPDATE",
        (card_id, event.store_id),
    )
    lease_row = await cur.fetchone()
    consumed = 0
    if lease_row is not None and int(lease_row[0]) > int(lease_row[1]):
        consumed = min(amount_minor, int(lease_row[0]) - int(lease_row[1]))
        await conn.execute(
            "UPDATE gift_card_leases SET spent_minor = spent_minor + %s "
            "WHERE card_id = %s AND store_id = %s",
            (consumed, card_id, event.store_id),
        )

    new_balance = prev_balance - amount_minor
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
        (new_balance, consumed, is_over, new_balance, new_balance, card_id),
    )
    if is_over:
        inc_over = -new_balance - max(0, -prev_balance)
        await conn.execute(
            """
            INSERT INTO gift_card_overspends
                (card_id, store_id, event_id, overspend_minor, detected_at)
            VALUES (%s, %s, %s, %s, %s)
            ON CONFLICT (event_id) DO NOTHING
            """,
            (card_id, event.store_id, event.event_id, inc_over, event.occurred_at),
        )


async def project_loyalty(
    conn: AsyncConnection[Any],
    event: LedgerEvent,
    config: LedgerConfig,
) -> None:
    """Apply commutative PN-Counter loyalty earn or burn."""
    account_id = str(event.payload.get("account_id", "")).strip()
    if not account_id:
        raise InvalidEventError(f"{event.event_type} missing account_id")
    points = _positive_int(event, "points")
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
        flagged = bal < config.loyalty_negative_grace_floor
        await conn.execute(
            """
            UPDATE loyalty_accounts
            SET burn_frozen = TRUE,
                fraud_flagged = fraud_flagged OR %s
            WHERE account_id = %s
            """,
            (flagged, account_id),
        )
        await conn.execute(
            """
            INSERT INTO loyalty_negative_events
                (account_id, store_id, event_id, resulting_balance, fraud_flagged, occurred_at)
            VALUES (%s, %s, %s, %s, %s, %s)
            ON CONFLICT (event_id) DO NOTHING
            """,
            (account_id, event.store_id, event.event_id, bal, flagged, event.occurred_at),
        )
