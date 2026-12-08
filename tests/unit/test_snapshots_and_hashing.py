"""Unit tests for canonical SHA-256 hashing and projection snapshot round-trips."""

import json
import zlib
from datetime import UTC, date, datetime, timedelta, timezone
from uuid import uuid4

import pytest

from pos_ledger.config import LedgerConfig
from pos_ledger.domain.hashing import (
    compute_event_payload_hash,
    compute_projection_checksums,
    compute_totals_sha256,
)
from pos_ledger.domain.models import (
    EventConflictError,
    EventType,
    InvalidEventError,
    LedgerEvent,
    LedgerState,
    ProjectionChecksums,
)
from pos_ledger.domain.projector import apply_event, apply_events
from pos_ledger.domain.snapshots import (
    SNAPSHOT_SCHEMA_VERSION,
    deserialize_ledger_state,
    serialize_ledger_state,
)

DAY = date(2026, 12, 8)
CFG = LedgerConfig()


def _make_sample_events() -> list[LedgerEvent]:
    sale_id = uuid4()
    return [
        LedgerEvent(
            event_id=uuid4(),
            event_type=EventType.GIFTCARD_ISSUED,
            store_id="HQ",
            terminal_id="ADM",
            occurred_at=datetime(2026, 12, 8, 9, 0, tzinfo=UTC),
            business_day=DAY,
            payload={"card_id": "GC-9", "balance_minor": 1000},
            ingest_seq=1,
        ),
        LedgerEvent(
            event_id=uuid4(),
            event_type=EventType.SALE,
            store_id="store-1",
            terminal_id="T-1",
            occurred_at=datetime(2026, 12, 8, 10, 0, tzinfo=UTC),
            business_day=DAY,
            payload={"sale_id": str(sale_id), "amount_minor": 2000},
            ingest_seq=2,
        ),
        LedgerEvent(
            event_id=uuid4(),
            event_type=EventType.LOYALTY_EARN,
            store_id="store-1",
            terminal_id="T-1",
            occurred_at=datetime(2026, 12, 8, 10, 5, tzinfo=UTC),
            business_day=DAY,
            payload={"account_id": "ACC-9", "points": 200},
            ingest_seq=3,
        ),
        LedgerEvent(
            event_id=uuid4(),
            event_type=EventType.RETURN,
            store_id="store-1",
            terminal_id="T-1",
            occurred_at=datetime(2026, 12, 8, 11, 0, tzinfo=UTC),
            business_day=DAY,
            payload={"sale_id": str(sale_id), "amount_minor": 500},
            ingest_seq=4,
        ),
    ]


def _make_rich_state() -> LedgerState:
    state = LedgerState()
    s1 = uuid4()
    s2 = uuid4()
    events = [
        LedgerEvent(
            event_id=uuid4(),
            event_type=EventType.GIFTCARD_ISSUED,
            store_id="HQ",
            terminal_id="ADM",
            occurred_at=datetime(2026, 12, 7, 9, 0, tzinfo=UTC),
            business_day=date(2026, 12, 7),
            payload={"card_id": "GC-1", "balance_minor": 1000},
            ingest_seq=1,
        ),
        LedgerEvent(
            event_id=uuid4(),
            event_type=EventType.GIFTCARD_LEASE_GRANTED,
            store_id="S-1",
            terminal_id="ADM",
            occurred_at=datetime(2026, 12, 7, 9, 5, tzinfo=UTC),
            business_day=date(2026, 12, 7),
            payload={"card_id": "GC-1", "leased_minor": 500},
            ingest_seq=2,
        ),
        LedgerEvent(
            event_id=uuid4(),
            event_type=EventType.GIFTCARD_REDEEM,
            store_id="S-2",
            terminal_id="T-1",
            occurred_at=datetime(2026, 12, 7, 9, 10, tzinfo=UTC),
            business_day=date(2026, 12, 7),
            payload={"card_id": "GC-1", "amount_minor": 400, "mode": "offline", "auth_epoch": 0},
            ingest_seq=3,
        ),
        LedgerEvent(
            event_id=uuid4(),
            event_type=EventType.GIFTCARD_REDEEM,
            store_id="S-2",
            terminal_id="T-1",
            occurred_at=datetime(2026, 12, 7, 9, 15, tzinfo=UTC),
            business_day=date(2026, 12, 7),
            payload={"card_id": "GC-1", "amount_minor": 400, "mode": "offline", "auth_epoch": 0},
            ingest_seq=4,
        ),
        LedgerEvent(
            event_id=uuid4(),
            event_type=EventType.SALE,
            store_id="S-1",
            terminal_id="T-1",
            occurred_at=datetime(2026, 12, 7, 10, 0, tzinfo=UTC),
            business_day=date(2026, 12, 7),
            payload={"sale_id": str(s1), "amount_minor": 1000},
            ingest_seq=5,
        ),
        LedgerEvent(
            event_id=uuid4(),
            event_type=EventType.RETURN,
            store_id="S-1",
            terminal_id="T-1",
            occurred_at=datetime(2026, 12, 7, 10, 10, tzinfo=UTC),
            business_day=date(2026, 12, 7),
            payload={"sale_id": str(s2), "amount_minor": 200},
            ingest_seq=6,
        ),
        LedgerEvent(
            event_id=uuid4(),
            event_type=EventType.DAY_CLOSED,
            store_id="S-1",
            terminal_id="SCHED",
            occurred_at=datetime(2026, 12, 8, 2, 0, tzinfo=UTC),
            business_day=date(2026, 12, 7),
            payload={},
            ingest_seq=7,
        ),
        LedgerEvent(
            event_id=uuid4(),
            event_type=EventType.SALE,
            store_id="S-1",
            terminal_id="T-1",
            occurred_at=datetime(2026, 12, 8, 9, 0, tzinfo=UTC),
            business_day=date(2026, 12, 7),
            payload={"sale_id": str(uuid4()), "amount_minor": 450},
            ingest_seq=8,
        ),
        LedgerEvent(
            event_id=uuid4(),
            event_type=EventType.LOYALTY_BURN,
            store_id="S-1",
            terminal_id="T-1",
            occurred_at=datetime(2026, 12, 8, 9, 5, tzinfo=UTC),
            business_day=DAY,
            payload={"account_id": "ACC-1", "points": 600},
            ingest_seq=9,
        ),
    ]
    return apply_events(state, events, CFG)


def test_snapshot_plus_tail_replay_matches_full_replay_sha256() -> None:
    # Arrange
    events = _make_sample_events()
    full_state = LedgerState()
    for ev in events:
        apply_event(full_state, ev, CFG, dedup=False)
    full_sha = compute_totals_sha256(full_state.store_totals.values())

    # Act: snapshot after event 2, then replay tail [3, 4]
    prefix_state = LedgerState()
    for ev in events[:2]:
        apply_event(prefix_state, ev, CFG, dedup=False)
    blob, snap_sha = serialize_ledger_state(prefix_state)
    restored = deserialize_ledger_state(blob, expected_sha256=snap_sha)
    for ev in events[2:]:
        apply_event(restored, ev, CFG, dedup=False)
    tail_sha = compute_totals_sha256(restored.store_totals.values())

    # Assert
    assert tail_sha == full_sha
    assert restored.loyalty_accounts["ACC-9"].balance == 200
    assert restored.gift_cards["GC-9"].balance_minor == 1000


def test_corrupt_snapshot_blob_raises_value_error() -> None:
    # Arrange
    state = LedgerState()
    for ev in _make_sample_events():
        apply_event(state, ev, CFG)
    blob, _sha = serialize_ledger_state(state)

    # Act & Assert: wrong expected hash and truncated bytes both fail loudly
    with pytest.raises(ValueError, match="SHA-256 mismatch"):
        deserialize_ledger_state(blob, expected_sha256="0" * 64)

    with pytest.raises(ValueError, match="Corrupt projection snapshot"):
        deserialize_ledger_state(blob[:-8])


def test_event_payload_hash_canonical_and_ignores_server_metadata() -> None:
    # Arrange
    ev_id = uuid4()
    ist = timezone(timedelta(hours=5, minutes=30))
    ev_a = LedgerEvent(
        event_id=ev_id,
        event_type=EventType.SALE,
        store_id="S-1",
        terminal_id="T-1",
        occurred_at=datetime(2026, 12, 8, 12, 0, tzinfo=UTC),
        business_day=DAY,
        payload={"amount_minor": 1000, "sale_id": str(ev_id)},
        ingest_seq=1,
        batch_id=uuid4(),
        received_at=datetime(2026, 12, 8, 12, 1, tzinfo=UTC),
        terminal_seq=7,
    )
    ev_b = LedgerEvent(
        event_id=ev_id,
        event_type=EventType.SALE,
        store_id="S-1",
        terminal_id="T-1",
        occurred_at=datetime(2026, 12, 8, 17, 30, tzinfo=ist),
        business_day=DAY,
        payload={"sale_id": str(ev_id), "amount_minor": 1000},
        ingest_seq=99,
        batch_id=uuid4(),
        received_at=datetime(2026, 12, 8, 12, 5, tzinfo=UTC),
        terminal_seq=7,
    )
    ev_diff = LedgerEvent(
        event_id=ev_id,
        event_type=EventType.SALE,
        store_id="S-1",
        terminal_id="T-1",
        occurred_at=datetime(2026, 12, 8, 12, 0, tzinfo=UTC),
        business_day=DAY,
        payload={"sale_id": str(ev_id), "amount_minor": 2000},
        terminal_seq=7,
    )

    # Act & Assert
    assert compute_event_payload_hash(ev_a) == compute_event_payload_hash(ev_b)
    assert compute_event_payload_hash(ev_a) != compute_event_payload_hash(ev_diff)

    # Server-stamped online redeem with include_timestamps_in_hash=False
    on_1 = LedgerEvent(
        event_id=ev_id,
        event_type=EventType.GIFTCARD_REDEEM,
        store_id="S-1",
        terminal_id="T-1",
        occurred_at=datetime(2026, 12, 8, 1, 59, tzinfo=UTC),
        business_day=date(2026, 12, 7),
        payload={"card_id": "GC-1", "amount_minor": 500, "mode": "online"},
        include_timestamps_in_hash=False,
    )
    on_2 = LedgerEvent(
        event_id=ev_id,
        event_type=EventType.GIFTCARD_REDEEM,
        store_id="S-1",
        terminal_id="T-1",
        occurred_at=datetime(2026, 12, 8, 2, 1, tzinfo=UTC),
        business_day=DAY,
        payload={"card_id": "GC-1", "amount_minor": 500, "mode": "online"},
        include_timestamps_in_hash=False,
    )
    assert compute_event_payload_hash(on_1) == compute_event_payload_hash(on_2)

    naive_ev = LedgerEvent(
        event_id=ev_id,
        event_type=EventType.SALE,
        store_id="S-1",
        terminal_id="T-1",
        occurred_at=datetime(2026, 12, 8, 12, 0),
        business_day=DAY,
        payload={"amount_minor": 100},
    )
    with pytest.raises(InvalidEventError, match="timezone-aware"):
        compute_event_payload_hash(naive_ev)


def test_apply_event_detects_payload_conflict_and_allows_identical_replay() -> None:
    # Arrange
    state = LedgerState()
    ev_id = uuid4()
    ev_1 = LedgerEvent(
        event_id=ev_id,
        event_type=EventType.SALE,
        store_id="S-1",
        terminal_id="T-1",
        occurred_at=datetime(2026, 12, 8, 10, 0, tzinfo=UTC),
        business_day=DAY,
        payload={"sale_id": str(ev_id), "amount_minor": 1000},
        ingest_seq=1,
    )
    ev_replay = LedgerEvent(
        event_id=ev_id,
        event_type=EventType.SALE,
        store_id="S-1",
        terminal_id="T-1",
        occurred_at=datetime(2026, 12, 8, 10, 0, tzinfo=UTC),
        business_day=DAY,
        payload={"amount_minor": 1000, "sale_id": str(ev_id)},
        ingest_seq=2,
    )
    ev_conflict = LedgerEvent(
        event_id=ev_id,
        event_type=EventType.SALE,
        store_id="S-1",
        terminal_id="T-1",
        occurred_at=datetime(2026, 12, 8, 10, 0, tzinfo=UTC),
        business_day=DAY,
        payload={"sale_id": str(ev_id), "amount_minor": 9999},
        ingest_seq=3,
    )

    # Act & Assert
    assert apply_event(state, ev_1, CFG) is True
    assert apply_event(state, ev_replay, CFG) is False
    with pytest.raises(EventConflictError, match="Conflicting payload"):
        apply_event(state, ev_conflict, CFG)
    assert state.store_totals[("S-1", DAY)].gross_sales_minor == 1000


def test_projection_checksums_and_v2_snapshot_roundtrip() -> None:
    # Arrange
    state = _make_rich_state()
    checksums = compute_projection_checksums(state)

    # Act
    blob, totals_sha = serialize_ledger_state(state)
    restored = deserialize_ledger_state(
        blob,
        expected_sha256=totals_sha,
        expected_aggregate_sha256=checksums.aggregate_sha256,
    )
    restored_checksums = compute_projection_checksums(restored)

    # Assert
    assert SNAPSHOT_SCHEMA_VERSION == 2
    assert isinstance(checksums, ProjectionChecksums)
    assert totals_sha == checksums.store_totals_sha256
    assert restored_checksums == checksums
    assert len(checksums.as_dict()) == 8
    assert len(restored.quarantined_events) == 1
    assert len(restored.offline_usage) == 1
    assert restored.gift_card_leases[("GC-1", "S-1")].lease_id is not None

    # Tampered aggregate hash or v1 blob must fail loudly
    with pytest.raises(ValueError, match="aggregate SHA-256 mismatch"):
        deserialize_ledger_state(blob, expected_aggregate_sha256="0" * 64)

    v1_blob = zlib.compress(json.dumps({"schema_version": 1}).encode("utf-8"))
    with pytest.raises(ValueError, match="Unsupported snapshot schema_version"):
        deserialize_ledger_state(v1_blob)
