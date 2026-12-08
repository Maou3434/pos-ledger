"""Unit tests for FastAPI routes using InMemoryLedgerRepository."""

from datetime import UTC, datetime
from uuid import uuid4

from fastapi.testclient import TestClient

from pos_ledger.api.app import create_app
from pos_ledger.config import Settings
from pos_ledger.repo.memory import InMemoryLedgerRepository


def _client() -> TestClient:
    settings = Settings(replica_id="api-test")
    repo = InMemoryLedgerRepository(settings.to_ledger_config())
    return TestClient(create_app(settings=settings, repo=repo))


def test_health_and_batch_ingest_with_float_rejection() -> None:
    # Arrange
    with _client() as client:
        # Act: health
        h_resp = client.get("/health")
        assert h_resp.status_code == 200
        assert h_resp.json() == {"status": "ok", "replica_id": "api-test", "db": "ok"}

        # Act: float in payload must be rejected with 422
        bad_resp = client.post(
            "/events/batch",
            json={
                "events": [
                    {
                        "event_id": str(uuid4()),
                        "event_type": "sale",
                        "store_id": "S-1",
                        "terminal_id": "T-1",
                        "occurred_at": datetime(2026, 12, 7, 15, 0, tzinfo=UTC).isoformat(),
                        "payload": {"amount_minor": 12.5},
                    }
                ]
            },
        )
        assert bad_resp.status_code == 422

        # Act: valid duplicate batch
        ev_id = str(uuid4())
        event = {
            "event_id": ev_id,
            "event_type": "sale",
            "store_id": "S-1",
            "terminal_id": "T-1",
            "occurred_at": datetime(2026, 12, 7, 15, 0, tzinfo=UTC).isoformat(),
            "payload": {"sale_id": ev_id, "amount_minor": 1250},
        }
        r1 = client.post("/events/batch", json={"events": [event, event]})
        assert r1.status_code == 200
        assert r1.json() == {"accepted": 1, "duplicates": 1, "max_ingest_seq": 1}


def test_orphan_return_day_close_and_rebuild_hash_parity_via_api() -> None:
    # Arrange
    with _client() as client:
        sale_id = str(uuid4())
        ret_id = str(uuid4())
        mon_ts = datetime(2026, 12, 7, 10, 0, tzinfo=UTC).isoformat()

        # Act 1: orphan return arrives first
        client.post(
            "/events/batch",
            json={
                "events": [
                    {
                        "event_id": ret_id,
                        "event_type": "return",
                        "store_id": "S-12",
                        "terminal_id": "T-1",
                        "occurred_at": mon_ts,
                        "payload": {"sale_id": sale_id, "amount_minor": 300},
                    }
                ]
            },
        )
        parked = client.get("/stores/S-12/parked-returns").json()
        assert len(parked) == 1

        # Act 2: sale arrives, resolving parked return -> net 700 on Monday
        client.post(
            "/events/batch",
            json={
                "events": [
                    {
                        "event_id": sale_id,
                        "event_type": "sale",
                        "store_id": "S-12",
                        "terminal_id": "T-1",
                        "occurred_at": mon_ts,
                        "payload": {"sale_id": sale_id, "amount_minor": 1000},
                    }
                ]
            },
        )
        assert client.get("/stores/S-12/parked-returns").json() == []

        # Act 3: snapshot, close Monday, and book late sale (+450)
        snap = client.post("/admin/snapshot")
        assert snap.status_code == 200
        close_resp = client.post(
            "/days/close", json={"store_id": "S-12", "business_day": "2026-12-07"}
        )
        assert close_resp.json()["newly_closed"] is True

        late_id = str(uuid4())
        client.post(
            "/events/batch",
            json={
                "events": [
                    {
                        "event_id": late_id,
                        "event_type": "sale",
                        "store_id": "S-12",
                        "terminal_id": "T-1",
                        "occurred_at": datetime(2026, 12, 7, 21, 0, tzinfo=UTC).isoformat(),
                        "business_day": "2026-12-07",
                        "payload": {"sale_id": late_id, "amount_minor": 450},
                    }
                ]
            },
        )

        # Assert: adjustments + rebuild SHA-256 parity (full vs snapshot)
        adjs = client.get("/stores/S-12/adjustments").json()
        assert len(adjs) == 1
        assert adjs[0]["original_business_day"] == "2026-12-07"
        assert adjs[0]["effective_business_day"] == "2026-12-08"
        assert adjs[0]["delta_minor"] == 450

        before_sha = client.get("/totals").json()["totals_sha256"]
        reb_snap = client.post("/admin/rebuild", json={"use_snapshots": True}).json()
        reb_full = client.post("/admin/rebuild", json={"use_snapshots": False}).json()
        assert reb_snap["totals_sha256"] == before_sha
        assert reb_full["totals_sha256"] == before_sha


def test_gift_card_and_loyalty_endpoints_with_error_mapping() -> None:
    # Arrange
    with _client() as client:
        # Act: issue gift card, grant lease, inspect policy, redeem online
        c_resp = client.post("/gift-cards", json={"card_id": "GC-API", "balance_minor": 3000})
        assert c_resp.status_code == 201

        lease_resp = client.post(
            "/gift-cards/GC-API/leases", json={"store_id": "S-1", "leased_minor": 1000}
        )
        assert lease_resp.status_code == 200
        assert lease_resp.json()["leased_total_minor"] == 1000

        pol_s1 = client.get("/gift-cards/GC-API/offline-policy?store_id=S-1").json()
        pol_s2 = client.get("/gift-cards/GC-API/offline-policy?store_id=S-2").json()
        assert pol_s1["allowance_minor"] == 1000
        assert pol_s2["allowance_minor"] == 400

        # Online spend of 2000 succeeds (3000 - 1000 leased = 2000 online available)
        ok_redeem = client.post(
            "/gift-cards/GC-API/redeem",
            json={
                "event_id": str(uuid4()),
                "store_id": "S-3",
                "terminal_id": "T-1",
                "amount_minor": 2000,
            },
        )
        assert ok_redeem.status_code == 200
        assert ok_redeem.json()["balance_minor"] == 1000

        # Second online spend of 500 fails with 409 because remaining 1000 is leased
        fail_redeem = client.post(
            "/gift-cards/GC-API/redeem",
            json={
                "event_id": str(uuid4()),
                "store_id": "S-3",
                "terminal_id": "T-1",
                "amount_minor": 500,
            },
        )
        assert fail_redeem.status_code == 409

        # Offline overspend at S-2 -> flagged & listed in /gift-cards/overspends
        client.post(
            "/events/batch",
            json={
                "events": [
                    {
                        "event_id": str(uuid4()),
                        "event_type": "giftcard_redeem",
                        "store_id": "S-2",
                        "terminal_id": "T-9",
                        "occurred_at": datetime(2026, 12, 8, 12, 0, tzinfo=UTC).isoformat(),
                        "payload": {"card_id": "GC-API", "amount_minor": 1500, "mode": "offline"},
                    }
                ]
            },
        )
        card_after = client.get("/gift-cards/GC-API").json()
        assert card_after["flagged_overspend"] is True
        assert card_after["overspend_minor"] == 500
        assert len(client.get("/gift-cards/overspends").json()) == 1

        # Missing card -> 404; loyalty 404 & negative-balance freeze
        assert client.get("/gift-cards/NOPE").status_code == 404
        assert client.get("/loyalty/NOPE").status_code == 404
        client.post(
            "/events/batch",
            json={
                "events": [
                    {
                        "event_id": str(uuid4()),
                        "event_type": "loyalty_burn",
                        "store_id": "S-1",
                        "terminal_id": "T-1",
                        "occurred_at": datetime(2026, 12, 8, 12, 0, tzinfo=UTC).isoformat(),
                        "payload": {"account_id": "LOY-1", "points": 200},
                    }
                ]
            },
        )
        loy = client.get("/loyalty/LOY-1").json()
        assert loy["balance"] == -200
        assert loy["burn_frozen"] is True
        assert len(loy["negative_events"]) == 1
