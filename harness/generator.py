"""Synthetic 100,000-event workload generator and independent reference oracle."""

import random
from dataclasses import dataclass, field
from datetime import UTC, date, datetime, timedelta
from typing import Any
from uuid import UUID, uuid4

DAY_1 = date(2026, 12, 6)
DAY_2 = date(2026, 12, 7)
SENTINEL_STORE = "S-SENTINEL"
SENTINEL_BATCH_SIZE = 10
SENTINEL_UNIT_MINOR = 1000
SENTINEL_BATCH_COUNT = 60
SENTINEL_BASE_DAY = date(2026, 1, 1)


def _nth_prime(n: int) -> int:
    """Return the n-th prime number (1-indexed) for deterministic batch-unique offsets."""
    primes: list[int] = []
    candidate = 2
    while len(primes) < n:
        if all(candidate % p != 0 for p in primes):
            primes.append(candidate)
        candidate += 1
    return primes[-1]


def compute_sentinel_expectations(
    sentinel_batches: list[list[dict[str, Any]]],
) -> dict[str, tuple[int, int, int]]:
    """Compute exact (gross_sales, returns, net_total) expectations per sentinel marker_day."""
    totals: dict[str, tuple[int, int, int]] = {}
    for batch in sentinel_batches:
        if not batch:
            continue
        day = str(batch[0]["business_day"])
        gross = 0
        returns = 0
        for ev in batch:
            amt = int(ev["payload"]["amount_minor"])
            if ev["event_type"] == "sale":
                gross += amt
            elif ev["event_type"] == "return":
                returns += amt
        totals[day] = (gross, returns, gross - returns)
    return totals


@dataclass(frozen=True, slots=True)
class GeneratedWorkload:
    """Generated batches plus independent oracle expectations."""

    batches: list[list[dict[str, Any]]]
    sentinel_batches: list[list[dict[str, Any]]]
    closed_store_days: list[tuple[str, date]]
    post_close_batches: list[list[dict[str, Any]]]
    total_uploaded_events: int
    unique_events: int
    duplicate_events: int
    orphan_returns: int
    outage_stores: int
    oracle_net_totals: dict[tuple[str, str], int]
    oracle_adjustments: list[tuple[str, str, str, int]]
    sentinel_expectations: dict[str, tuple[int, int, int]] = field(default_factory=dict)


@dataclass(slots=True)
class _OracleSale:
    store_id: str
    business_day: date
    amount_minor: int | None = None
    is_seen: bool = False
    is_voided: bool = False
    returned_minor: int = 0


@dataclass(slots=True)
class _OracleDay:
    net_minor: int = 0
    is_closed: bool = False


@dataclass(slots=True)
class _OracleState:
    days: dict[tuple[str, date], _OracleDay] = field(default_factory=dict)
    sales: dict[str, _OracleSale] = field(default_factory=dict)
    parked: list[tuple[str, str, str, date, int]] = field(default_factory=list)
    seen_ids: set[str] = field(default_factory=set)
    adjustments: list[tuple[str, str, str, int]] = field(default_factory=list)


def _oracle_book(state: _OracleState, store_id: str, bday: date, delta: int) -> None:
    day = state.days.setdefault((store_id, bday), _OracleDay())
    if day.is_closed:
        eff = bday + timedelta(days=1)
        while state.days.get((store_id, eff), _OracleDay()).is_closed:
            eff += timedelta(days=1)
        eff_day = state.days.setdefault((store_id, eff), _OracleDay())
        eff_day.net_minor += delta
        state.adjustments.append((store_id, eff.isoformat(), bday.isoformat(), delta))
        return
    day.net_minor += delta


def compute_oracle_totals(
    ordered_batches: list[list[dict[str, Any]]],
) -> tuple[dict[tuple[str, str], int], list[tuple[str, str, str, int]]]:
    """Independent reference oracle computing expected net totals in upload order."""
    state = _OracleState()
    for batch in ordered_batches:
        for ev in batch:
            eid = str(ev["event_id"])
            if eid in state.seen_ids:
                continue
            state.seen_ids.add(eid)
            _apply_oracle_event(state, ev)

    totals = {(s, d.isoformat()): v.net_minor for (s, d), v in state.days.items()}
    return totals, state.adjustments


def _apply_oracle_event(state: _OracleState, ev: dict[str, Any]) -> None:
    etype = str(ev["event_type"])
    store_id = str(ev["store_id"])
    bday = date.fromisoformat(str(ev["business_day"]))
    payload: dict[str, Any] = ev["payload"]

    if etype == "day_closed":
        state.days.setdefault((store_id, bday), _OracleDay()).is_closed = True
    elif etype == "sale":
        _apply_oracle_sale(
            state, store_id, bday, str(payload["sale_id"]), int(payload["amount_minor"])
        )
    elif etype == "return":
        _apply_oracle_return(
            state,
            str(ev["event_id"]),
            store_id,
            bday,
            str(payload["sale_id"]),
            int(payload["amount_minor"]),
        )
    elif etype == "void":
        _apply_oracle_void(state, store_id, bday, str(payload["sale_id"]))


def _apply_oracle_sale(
    state: _OracleState, store_id: str, bday: date, sale_id: str, amount: int
) -> None:
    rec = state.sales.get(sale_id)
    if rec is not None and rec.is_seen:
        return
    if rec is not None and rec.is_voided:
        rec.amount_minor = amount
        rec.is_seen = True
    else:
        rec = _OracleSale(store_id=store_id, business_day=bday, amount_minor=amount, is_seen=True)
        state.sales[sale_id] = rec
        _oracle_book(state, store_id, bday, amount)

    remaining: list[tuple[str, str, str, date, int]] = []
    matching = [p for p in state.parked if p[1] == sale_id]
    for p in state.parked:
        if p[1] != sale_id:
            remaining.append(p)
    state.parked = remaining
    for _, _, p_store, p_day, p_amt in sorted(matching, key=lambda x: x[0]):
        if not rec.is_voided:
            rec.returned_minor += p_amt
            _oracle_book(state, p_store, p_day, -p_amt)


def _apply_oracle_return(
    state: _OracleState, ret_id: str, store_id: str, bday: date, sale_id: str, amount: int
) -> None:
    rec = state.sales.get(sale_id)
    if rec is None or not rec.is_seen:
        state.parked.append((ret_id, sale_id, store_id, bday, amount))
        return
    if rec.is_voided:
        return
    rec.returned_minor += amount
    _oracle_book(state, store_id, bday, -amount)


def _apply_oracle_void(state: _OracleState, store_id: str, bday: date, sale_id: str) -> None:
    rec = state.sales.get(sale_id)
    if rec is None:
        state.sales[sale_id] = _OracleSale(store_id=store_id, business_day=bday, is_voided=True)
        return
    if rec.is_voided:
        return
    rec.is_voided = True
    if rec.is_seen and rec.amount_minor is not None:
        unreturned = max(0, rec.amount_minor - rec.returned_minor)
        if unreturned > 0:
            _oracle_book(state, rec.store_id, rec.business_day, -unreturned)


def _make_event(
    etype: str,
    store_id: str,
    terminal_id: str,
    occurred_at: datetime,
    bday: date,
    payload: dict[str, Any],
    event_id: UUID | None = None,
) -> dict[str, Any]:
    return {
        "event_id": str(event_id or uuid4()),
        "event_type": etype,
        "store_id": store_id,
        "terminal_id": terminal_id,
        "occurred_at": occurred_at.isoformat(),
        "business_day": bday.isoformat(),
        "payload": payload,
    }


def _build_main_stream(rng: random.Random, target_total: int) -> tuple[list[dict[str, Any]], int]:
    """Build unique + duplicate + out-of-order events totaling target_total."""
    stores = [f"S-{i:03d}" for i in range(1, 301)]
    outage_stores = set(stores[:20])
    base_ts = datetime(2026, 12, 6, 8, 0, tzinfo=UTC)

    unique_count = int(target_total / 1.12)
    sales_count = int(unique_count * 0.72)
    orphan_count = int(target_total * 0.03)
    in_order_returns = int(unique_count * 0.08)
    voids_pre = int(unique_count * 0.04)
    voids_post = int(unique_count * 0.04)
    loyalty_count = unique_count - (
        sales_count + orphan_count + in_order_returns + voids_pre + voids_post
    )

    early_events: list[dict[str, Any]] = []
    main_events: list[dict[str, Any]] = []
    outage_events: list[dict[str, Any]] = []
    sale_refs: list[tuple[str, str, date, int]] = []

    for idx in range(sales_count):
        store = stores[idx % 300]
        term = f"T-{(idx % 2400) + 1:04d}"
        offset_mins = rng.randint(0, 40 * 60)
        ts = base_ts + timedelta(minutes=offset_mins)
        bday = DAY_1 if ts.date() == DAY_1 else DAY_2
        amt = rng.randint(500, 15000)
        sale_id = str(uuid4())
        ev = _make_event("sale", store, term, ts, bday, {"sale_id": sale_id, "amount_minor": amt})
        sale_refs.append((sale_id, store, bday, amt))
        if store in outage_stores and idx % 5 == 0:
            outage_events.append(ev)
        else:
            main_events.append(ev)

    rng.shuffle(sale_refs)
    cursor = 0
    for _ in range(orphan_count):
        sale_id, store, bday, amt = sale_refs[cursor]
        cursor += 1
        ret_amt = max(100, amt // 3)
        ev = _make_event(
            "return",
            store,
            "T-0001",
            base_ts + timedelta(hours=2),
            bday,
            {"sale_id": sale_id, "amount_minor": ret_amt},
        )
        early_events.append(ev)

    for _ in range(voids_pre):
        sale_id, store, bday, _ = sale_refs[cursor]
        cursor += 1
        early_events.append(
            _make_event("void", store, "T-0002", base_ts, bday, {"sale_id": sale_id})
        )

    for _ in range(in_order_returns):
        sale_id, store, bday, amt = sale_refs[cursor]
        cursor += 1
        main_events.append(
            _make_event(
                "return",
                store,
                "T-0003",
                base_ts + timedelta(hours=12),
                bday,
                {"sale_id": sale_id, "amount_minor": max(100, amt // 4)},
            )
        )

    for _ in range(voids_post):
        sale_id, store, bday, _ = sale_refs[cursor]
        cursor += 1
        main_events.append(
            _make_event(
                "void", store, "T-0004", base_ts + timedelta(hours=14), bday, {"sale_id": sale_id}
            )
        )

    for i in range(max(0, loyalty_count)):
        etype = "loyalty_earn" if i % 2 == 0 else "loyalty_burn"
        main_events.append(
            _make_event(
                etype,
                stores[i % 300],
                "T-0005",
                base_ts + timedelta(hours=10),
                DAY_1,
                {"account_id": f"LOY-LOAD-{i % 500}", "points": 25},
            )
        )

    rng.shuffle(main_events)
    rng.shuffle(outage_events)
    unique_stream = early_events + main_events + outage_events

    dup_needed = max(0, target_total - len(unique_stream))
    dups = [dict(rng.choice(unique_stream)) for _ in range(dup_needed)]
    full_stream = unique_stream + dups
    # Keep orphan/void early prefix intact for first 35% of early_events, shuffle the rest
    prefix_len = len(early_events)
    prefix = full_stream[:prefix_len]
    rest = full_stream[prefix_len:]
    rng.shuffle(rest)
    return prefix + rest, orphan_count


def generate_100k_workload(seed: int = 2027, target_events: int = 100_000) -> GeneratedWorkload:
    """Generate the complete 100k DoD workload + sentinel batches + closed-day late batches."""
    rng = random.Random(seed)

    sentinel_batches: list[list[dict[str, Any]]] = []
    for b_idx in range(SENTINEL_BATCH_COUNT):
        marker_day = SENTINEL_BASE_DAY + timedelta(days=b_idx)
        prime_offset = _nth_prime(b_idx + 10)
        ts = datetime.combine(marker_day, datetime.min.time(), tzinfo=UTC) + timedelta(hours=12)
        first_sale_id = str(uuid4())
        batch: list[dict[str, Any]] = []
        for s_idx in range(SENTINEL_BATCH_SIZE - 1):
            sale_id = first_sale_id if s_idx == 0 else str(uuid4())
            amount_minor = SENTINEL_UNIT_MINOR + prime_offset * (s_idx + 1)
            batch.append(
                _make_event(
                    "sale",
                    SENTINEL_STORE,
                    "T-SENT",
                    ts,
                    marker_day,
                    {"sale_id": sale_id, "amount_minor": amount_minor},
                )
            )
        partial_return_minor = 300 + prime_offset
        batch.append(
            _make_event(
                "return",
                SENTINEL_STORE,
                "T-SENT",
                ts + timedelta(minutes=1),
                marker_day,
                {"sale_id": first_sale_id, "amount_minor": partial_return_minor},
            )
        )
        sentinel_batches.append(batch)
    sentinel_expectations = compute_sentinel_expectations(sentinel_batches)

    closed_stores = [f"S-{i:03d}" for i in range(1, 21)]
    closed_store_days = [(s, DAY_1) for s in closed_stores]
    post_close_batches: list[list[dict[str, Any]]] = []
    late_batch = [
        _make_event(
            "sale",
            s,
            "T-LATE",
            datetime(2026, 12, 6, 21, 0, tzinfo=UTC),
            DAY_1,
            {"sale_id": str(uuid4()), "amount_minor": 450},
        )
        for s in closed_stores
    ]
    post_close_batches.append(late_batch)

    reserved_events = (
        SENTINEL_BATCH_COUNT * SENTINEL_BATCH_SIZE + len(closed_store_days) + len(late_batch)
    )
    main_target = max(1000, target_events - reserved_events)
    main_stream, orphan_count = _build_main_stream(rng, main_target)

    batch_size = 500
    batches = [main_stream[i : i + batch_size] for i in range(0, len(main_stream), batch_size)]

    # Compute exact oracle expectations across the exact upload phases
    close_events = [
        [
            {
                "event_id": f"day-close-{s}",
                "event_type": "day_closed",
                "store_id": s,
                "terminal_id": "SCHEDULER",
                "occurred_at": datetime(2026, 12, 7, 2, 0, tzinfo=UTC).isoformat(),
                "business_day": d.isoformat(),
                "payload": {},
            }
            for s, d in closed_store_days
        ]
    ]
    oracle_batches = batches + sentinel_batches + close_events + post_close_batches
    oracle_totals, oracle_adjs = compute_oracle_totals(oracle_batches)

    unique_ids = {ev["event_id"] for b in batches for ev in b}
    total_uploaded = sum(len(b) for b in batches) + reserved_events - len(closed_store_days)
    return GeneratedWorkload(
        batches=batches,
        sentinel_batches=sentinel_batches,
        closed_store_days=closed_store_days,
        post_close_batches=post_close_batches,
        total_uploaded_events=total_uploaded,
        unique_events=len(unique_ids),
        duplicate_events=sum(len(b) for b in batches) - len(unique_ids),
        orphan_returns=orphan_count,
        outage_stores=20,
        oracle_net_totals=oracle_totals,
        oracle_adjustments=oracle_adjs,
        sentinel_expectations=sentinel_expectations,
    )
