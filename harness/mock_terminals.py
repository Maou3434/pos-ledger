"""Offline terminal simulator for the 40-card hybrid gift-card scenario."""

import random
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any
from uuid import uuid4

from pos_ledger.domain.models import deterministic_lease_id


@dataclass(frozen=True, slots=True)
class OfflineCardScenario:
    """Configuration and offline spend events for one gift card."""

    card_id: str
    initial_balance_minor: int
    max_offline_overspend_minor: int
    per_store_offline_cap_minor: int
    leased_store: str | None
    leased_minor: int
    expected_overspend_minor: int
    events: list[dict[str, Any]]


def simulate_40_offline_gift_cards(
    seed: int = 2027,
    k_max_unleased: int = 5,
    max_overspend_minor: int = 2000,
    per_store_cap_minor: int = 2500,
) -> list[OfflineCardScenario]:
    """Simulate 40 gift cards redeemed concurrently across 2-5 offline stores."""
    rng = random.Random(seed)
    scenarios: list[OfflineCardScenario] = []
    unleased_cap = min(per_store_cap_minor, max_overspend_minor // max(1, k_max_unleased))
    now = datetime(2026, 12, 7, 14, 0, tzinfo=UTC)

    for idx in range(1, 41):
        card_id = f"GC-H-{idx:03d}"
        store_count = rng.randint(2, 5)
        stores = [f"S-OFF-{s:02d}" for s in range(1, store_count + 1)]
        use_lease = idx % 2 == 0
        leased_store = stores[0] if use_lease else None
        leased_minor = 1000 if use_lease else 0
        initial_balance = 1000 if use_lease else rng.choice([500, 800, 1000, 1200])

        events: list[dict[str, Any]] = []
        total_spent = 0
        for s_idx, store_id in enumerate(stores):
            is_leased = store_id == leased_store
            spend = leased_minor if is_leased else unleased_cap
            total_spent += spend
            payload: dict[str, Any] = {
                "card_id": card_id,
                "amount_minor": spend,
                "mode": "offline",
            }
            if is_leased:
                payload["lease_id"] = str(deterministic_lease_id(card_id, store_id, 1))
            else:
                payload["auth_epoch"] = 0
            events.append(
                {
                    "event_id": str(uuid4()),
                    "event_type": "giftcard_redeem",
                    "store_id": store_id,
                    "terminal_id": f"T-OFF-{s_idx + 1}",
                    "occurred_at": now.isoformat(),
                    "business_day": "2026-12-07",
                    "payload": payload,
                }
            )

        expected_overspend = max(0, total_spent - initial_balance)
        scenarios.append(
            OfflineCardScenario(
                card_id=card_id,
                initial_balance_minor=initial_balance,
                max_offline_overspend_minor=max_overspend_minor,
                per_store_offline_cap_minor=per_store_cap_minor,
                leased_store=leased_store,
                leased_minor=leased_minor,
                expected_overspend_minor=expected_overspend,
                events=events,
            )
        )
    return scenarios
