"""Unit tests for canonical SHA-256 hashing and projection snapshot round-trips."""

from datetime import UTC, date, datetime
from uuid import uuid4

import pytest

from pos_ledger.config import LedgerConfig
from pos_ledger.domain.hashing import compute_totals_sha256
from pos_ledger.domain.models import EventType, LedgerEvent, LedgerState
from pos_ledger.domain.projector import apply_event
from pos_ledger.domain.snapshots import deserialize_ledger_state, serialize_ledger_state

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
    blob, sha = serialize_ledger_state(state)

    # Act & Assert: wrong expected hash and truncated bytes both fail loudly
    with pytest.raises(ValueError, match="SHA-256 mismatch"):
        deserialize_ledger_state(blob, expected_sha256="0" * 64)

    with pytest.raises(ValueError, match="Corrupt projection snapshot"):
        deserialize_ledger_state(blob[:-8])
