"""Unit tests for FastAPI routes using InMemoryLedgerRepository."""

from datetime import UTC, date, datetime
from types import SimpleNamespace
from typing import cast
from uuid import uuid4

import pytest
from fastapi import HTTPException, Request
from fastapi.testclient import TestClient
from harness.generator import SENTINEL_STORE, compute_sentinel_expectations, generate_100k_workload
from pydantic import ValidationError

from pos_ledger.api.app import create_app
from pos_ledger.api.deps import require_admin_token
from pos_ledger.config import Settings
from pos_ledger.repo.memory import InMemoryLedgerRepository


def _client(admin_token: str | None = None) -> TestClient:
    settings = Settings(replica_id="api-test", admin_api_token=admin_token)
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
        assert r1.json() == {
            "accepted": 1,
            "duplicates": 1,
            "quarantined": 0,
            "deferred_quarantined": 0,
            "max_ingest_seq": 1,
        }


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

        before_sha = client.get("/totals/checksum").json()["totals_sha256"]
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
        assert pol_s1["lease_id"] is not None
        assert pol_s2["allowance_minor"] == 400
        assert pol_s2["lease_id"] is None
        assert pol_s2["auth_epoch"] == 0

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
        assert "detail" in fail_redeem.json()

        # Consume leased allowance at S-1 (1000), then 2 unleased offline spends of 400 (C_fallback)
        # push balance negative (-800, within H_c = 2000) and get flagged;
        # an excess unleased spend of 1500 (> 400) is quarantined with zero balance mutation.
        excess_id = str(uuid4())
        batch_resp = client.post(
            "/events/batch",
            json={
                "events": [
                    {
                        "event_id": str(uuid4()),
                        "event_type": "giftcard_redeem",
                        "store_id": "S-1",
                        "terminal_id": "T-1",
                        "occurred_at": datetime(2026, 12, 8, 12, 0, tzinfo=UTC).isoformat(),
                        "payload": {
                            "card_id": "GC-API",
                            "amount_minor": 1000,
                            "mode": "offline",
                            "lease_id": pol_s1["lease_id"],
                        },
                    },
                    {
                        "event_id": str(uuid4()),
                        "event_type": "giftcard_redeem",
                        "store_id": "S-2",
                        "terminal_id": "T-9",
                        "occurred_at": datetime(2026, 12, 8, 12, 1, tzinfo=UTC).isoformat(),
                        "payload": {
                            "card_id": "GC-API",
                            "amount_minor": 400,
                            "mode": "offline",
                            "auth_epoch": 0,
                        },
                    },
                    {
                        "event_id": str(uuid4()),
                        "event_type": "giftcard_redeem",
                        "store_id": "S-4",
                        "terminal_id": "T-9",
                        "occurred_at": datetime(2026, 12, 8, 12, 2, tzinfo=UTC).isoformat(),
                        "payload": {
                            "card_id": "GC-API",
                            "amount_minor": 400,
                            "mode": "offline",
                            "auth_epoch": 0,
                        },
                    },
                    {
                        "event_id": excess_id,
                        "event_type": "giftcard_redeem",
                        "store_id": "S-5",
                        "terminal_id": "T-9",
                        "occurred_at": datetime(2026, 12, 8, 12, 3, tzinfo=UTC).isoformat(),
                        "payload": {
                            "card_id": "GC-API",
                            "amount_minor": 1500,
                            "mode": "offline",
                            "auth_epoch": 0,
                        },
                    },
                ]
            },
        )
        assert batch_resp.status_code == 200
        assert batch_resp.json()["accepted"] == 3
        assert batch_resp.json()["quarantined"] == 1

        card_after = client.get("/gift-cards/GC-API").json()
        assert card_after["flagged_overspend"] is True
        assert card_after["overspend_minor"] == 800
        assert len(client.get("/gift-cards/overspends").json()) == 2
        quarantine = client.get("/reconciliation/quarantine").json()
        assert len(quarantine) == 1
        assert quarantine[0]["event_id"] == excess_id
        assert quarantine[0]["reason_code"] == "GC_EXCEEDS_FALLBACK_ALLOWANCE"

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


def test_naive_occurred_at_rejected_at_validation_even_with_business_day() -> None:
    # Arrange
    with _client() as client:
        client.post("/gift-cards", json={"card_id": "GC-TZ", "balance_minor": 1000})

        # Act: batch event with naive occurred_at and explicit business_day
        batch_resp = client.post(
            "/events/batch",
            json={
                "events": [
                    {
                        "event_id": str(uuid4()),
                        "event_type": "sale",
                        "store_id": "S-1",
                        "terminal_id": "T-1",
                        "occurred_at": "2026-12-08T12:00:00",
                        "business_day": "2026-12-08",
                        "payload": {"amount_minor": 500},
                    }
                ]
            },
        )
        redeem_resp = client.post(
            "/gift-cards/GC-TZ/redeem",
            json={
                "event_id": str(uuid4()),
                "store_id": "S-1",
                "terminal_id": "T-1",
                "amount_minor": 100,
                "occurred_at": "2026-12-08T12:00:00",
            },
        )

        # Assert
        assert batch_resp.status_code == 422
        assert redeem_resp.status_code == 422


def test_batch_rollback_error_contract_mappings() -> None:
    # Arrange
    with _client() as client:
        ts = datetime(2026, 12, 8, 12, 0, tzinfo=UTC).isoformat()
        client.post("/gift-cards", json={"card_id": "GC-ERR", "balance_minor": 500})
        dup_id = str(uuid4())
        client.post(
            "/events/batch",
            json={
                "batch_id": str(uuid4()),
                "events": [
                    {
                        "event_id": dup_id,
                        "event_type": "sale",
                        "store_id": "S-ERR",
                        "terminal_id": "T-1",
                        "occurred_at": ts,
                        "schema_version": 2,
                        "terminal_seq": 1,
                        "payload": {"sale_id": dup_id, "amount_minor": 1000},
                    }
                ],
            },
        )

        # Act 1: conflicting payload under same event_id rolls back preceding valid event
        other_sale = str(uuid4())
        conflict_resp = client.post(
            "/events/batch",
            json={
                "events": [
                    {
                        "event_id": other_sale,
                        "event_type": "sale",
                        "store_id": "S-ERR",
                        "terminal_id": "T-1",
                        "occurred_at": ts,
                        "payload": {"sale_id": other_sale, "amount_minor": 700},
                    },
                    {
                        "event_id": dup_id,
                        "event_type": "sale",
                        "store_id": "S-ERR",
                        "terminal_id": "T-1",
                        "occurred_at": ts,
                        "payload": {"sale_id": dup_id, "amount_minor": 9999},
                    },
                ]
            },
        )
        totals_after_conflict = client.get("/stores/S-ERR/totals").json()["totals"]

        # Act 2: online insufficient funds, unknown card, lease limit exceeded, invalid event
        funds_resp = client.post(
            "/events/batch",
            json={
                "events": [
                    {
                        "event_id": str(uuid4()),
                        "event_type": "giftcard_redeem",
                        "store_id": "S-ERR",
                        "terminal_id": "T-1",
                        "occurred_at": ts,
                        "payload": {"card_id": "GC-ERR", "amount_minor": 900, "mode": "online"},
                    }
                ]
            },
        )
        missing_resp = client.post(
            "/events/batch",
            json={
                "events": [
                    {
                        "event_id": str(uuid4()),
                        "event_type": "giftcard_redeem",
                        "store_id": "S-ERR",
                        "terminal_id": "T-1",
                        "occurred_at": ts,
                        "payload": {"card_id": "NOPE", "amount_minor": 100, "mode": "online"},
                    }
                ]
            },
        )
        lease_resp = client.post(
            "/events/batch",
            json={
                "events": [
                    {
                        "event_id": str(uuid4()),
                        "event_type": "giftcard_lease_granted",
                        "store_id": "S-ERR",
                        "terminal_id": "T-1",
                        "occurred_at": ts,
                        "payload": {"card_id": "GC-ERR", "leased_minor": 900},
                    }
                ]
            },
        )
        invalid_resp = client.post(
            "/events/batch",
            json={
                "events": [
                    {
                        "event_id": str(uuid4()),
                        "event_type": "sale",
                        "store_id": "S-ERR",
                        "terminal_id": "T-1",
                        "occurred_at": ts,
                        "payload": {"amount_minor": -5},
                    }
                ]
            },
        )

        # Assert
        assert conflict_resp.status_code == 409
        assert conflict_resp.json()["error_code"] == "EVENT_PAYLOAD_CONFLICT"
        assert conflict_resp.json()["batch_rolled_back"] is True
        assert totals_after_conflict[0]["net_total_minor"] == 1000

        assert funds_resp.status_code == 409
        assert funds_resp.json()["error_code"] == "INSUFFICIENT_FUNDS"
        assert funds_resp.json()["batch_rolled_back"] is True

        assert missing_resp.status_code == 404
        assert missing_resp.json()["error_code"] == "ENTITY_NOT_FOUND"
        assert missing_resp.json()["batch_rolled_back"] is True

        assert lease_resp.status_code == 409
        assert lease_resp.json()["error_code"] == "LEASE_LIMIT_EXCEEDED"
        assert lease_resp.json()["batch_rolled_back"] is True

        assert invalid_resp.status_code == 422
        assert invalid_resp.json()["error_code"] == "INVALID_EVENT"
        assert invalid_resp.json()["batch_rolled_back"] is True


def test_admin_auth_enforced_and_scheduler_state_persisted() -> None:
    # Arrange
    token = f"tok-{uuid4()}"
    with _client(admin_token=token) as client:
        # Act & Assert: missing (401), wrong (403), valid X-Admin-Token & Bearer (200)
        for path in ("/admin/scheduler-state", "/reconciliation/quarantine"):
            assert client.get(path).status_code == 401
            assert client.get(path, headers={"X-Admin-Token": "wrong"}).status_code == 403
            assert client.get(path, headers={"X-Admin-Token": token}).status_code == 200
            assert client.get(path, headers={"Authorization": f"Bearer {token}"}).status_code == 200

        assert client.post("/admin/snapshot").status_code == 401
        assert (
            client.post(
                "/admin/rebuild",
                json={"use_snapshots": True},
                headers={"Authorization": "Bearer wrong"},
            ).status_code
            == 403
        )
        assert client.get("/health").status_code == 200
        assert client.get("/totals").status_code == 200

        # Act: persist scheduler checkpoint and inspect snapshot/rebuild projection hashes
        put_resp = client.put(
            "/admin/scheduler-state",
            json={"job_name": "daily_close", "last_closed_day": "2026-12-07"},
            headers={"X-Admin-Token": token},
        )
        get_resp = client.get(
            "/admin/scheduler-state",
            headers={"Authorization": f"Bearer {token}"},
        )
        snap_resp = client.post("/admin/snapshot", headers={"X-Admin-Token": token})
        reb_resp = client.post(
            "/admin/rebuild",
            json={"use_snapshots": True},
            headers={"X-Admin-Token": token},
        )

        # Assert
        assert put_resp.status_code == 200
        assert get_resp.json()["last_closed_day"] == "2026-12-07"
        assert snap_resp.json()["aggregate_sha256"]
        assert "quarantine_sha256" in snap_resp.json()["projection_hashes"]
        assert reb_resp.json()["aggregate_sha256"] == snap_resp.json()["aggregate_sha256"]


def test_gift_card_day_close_overspend_auth_and_production_fail_closed() -> None:
    # Arrange: Settings validation enforces non-empty ADMIN_API_TOKEN when APP_ENV=production
    with pytest.raises(ValidationError, match="app_env"):
        Settings(app_env="staging")
    with pytest.raises(ValidationError, match="ADMIN_API_TOKEN"):
        Settings(app_env="production", admin_api_token=None)
    blank_token = " " * 3
    with pytest.raises(ValidationError, match="ADMIN_API_TOKEN"):
        Settings(app_env="production", admin_api_token=blank_token)
    prod_token = f"prod-{uuid4()}"
    prod_settings = Settings(app_env="production", admin_api_token=prod_token)
    assert prod_settings.app_env == "production"

    # Defense-in-depth runtime check fails closed (503) if production app state has blank token
    unconfigured_prod = Settings.model_construct(app_env="production", admin_api_token=blank_token)
    fake_req = cast(
        Request,
        SimpleNamespace(app=SimpleNamespace(state=SimpleNamespace(settings=unconfigured_prod))),
    )
    with pytest.raises(HTTPException) as exc_info:
        require_admin_token(fake_req)
    assert exc_info.value.status_code == 503

    token = f"tok-{uuid4()}"
    with _client(admin_token=token) as client:
        # Act & Assert: protected mutations/audit fail with 401/403 and succeed with valid token
        assert (
            client.post("/gift-cards", json={"card_id": "GC-A", "balance_minor": 1000}).status_code
            == 401
        )
        assert (
            client.post(
                "/gift-cards",
                json={"card_id": "GC-A", "balance_minor": 1000},
                headers={"X-Admin-Token": "wrong"},
            ).status_code
            == 403
        )
        assert (
            client.post(
                "/gift-cards",
                json={"card_id": "GC-A", "balance_minor": 1000},
                headers={"X-Admin-Token": token},
            ).status_code
            == 201
        )

        assert (
            client.post(
                "/gift-cards/GC-A/leases",
                json={"store_id": "S-1", "leased_minor": 400},
            ).status_code
            == 401
        )
        assert (
            client.post(
                "/gift-cards/GC-A/leases",
                json={"store_id": "S-1", "leased_minor": 400},
                headers={"Authorization": "Bearer wrong"},
            ).status_code
            == 403
        )
        assert (
            client.post(
                "/gift-cards/GC-A/leases",
                json={"store_id": "S-1", "leased_minor": 400},
                headers={"Authorization": f"Bearer {token}"},
            ).status_code
            == 200
        )

        assert client.get("/gift-cards/overspends").status_code == 401
        assert (
            client.get("/gift-cards/overspends", headers={"X-Admin-Token": "wrong"}).status_code
            == 403
        )
        assert (
            client.get("/gift-cards/overspends", headers={"X-Admin-Token": token}).status_code
            == 200
        )

        assert (
            client.post(
                "/days/close",
                json={"store_id": "S-1", "business_day": "2026-12-08"},
            ).status_code
            == 401
        )
        assert (
            client.post(
                "/days/close",
                json={"store_id": "S-1", "business_day": "2026-12-08"},
                headers={"X-Admin-Token": "wrong"},
            ).status_code
            == 403
        )
        assert (
            client.post(
                "/days/close",
                json={"store_id": "S-1", "business_day": "2026-12-08"},
                headers={"Authorization": f"Bearer {token}"},
            ).status_code
            == 200
        )

        # Ordinary gift-card reads, offline-policy, and online redeem remain accessible
        assert client.get("/gift-cards/GC-A").status_code == 200
        assert client.get("/gift-cards/GC-A/offline-policy?store_id=S-1").status_code == 200
        assert (
            client.post(
                "/gift-cards/GC-A/redeem",
                json={
                    "event_id": str(uuid4()),
                    "store_id": "S-2",
                    "terminal_id": "T-1",
                    "amount_minor": 200,
                },
            ).status_code
            == 200
        )


def test_pagination_preserves_full_totals_sha256_and_quarantine_filters() -> None:
    # Arrange
    with _client() as client:
        ts = datetime(2026, 12, 8, 12, 0, tzinfo=UTC).isoformat()
        client.post("/gift-cards", json={"card_id": "GC-PG", "balance_minor": 100})
        events = []
        for idx in range(5):
            sid = f"S-PG-{idx}"
            sale_id = str(uuid4())
            events.append(
                {
                    "event_id": sale_id,
                    "event_type": "sale",
                    "store_id": sid,
                    "terminal_id": "T-1",
                    "occurred_at": ts,
                    "payload": {"sale_id": sale_id, "amount_minor": 1000 + idx},
                }
            )
            events.append(
                {
                    "event_id": str(uuid4()),
                    "event_type": "giftcard_redeem",
                    "store_id": sid,
                    "terminal_id": "T-1",
                    "occurred_at": ts,
                    "payload": {
                        "card_id": "GC-PG" if idx < 3 else "MISSING-CARD",
                        "amount_minor": 1000,
                        "mode": "offline",
                        "auth_epoch": 0,
                    },
                }
            )
        client.post("/events/batch", json={"events": events})

        # Act
        full = client.get("/totals?include_checksum=true").json()
        checksum_ep = client.get("/totals/checksum").json()
        page_1 = client.get("/totals?limit=2&offset=0").json()
        page_2 = client.get("/totals?limit=2&offset=2").json()
        cursor_pages: list[str] = []
        cursor: str | None = None
        while True:
            q_str = f"/totals?limit=2{f'&cursor={cursor}' if cursor else ''}"
            cur_resp = client.get(q_str).json()
            assert cur_resp["totals_sha256"] is None
            cursor_pages.extend(row["store_id"] for row in cur_resp["totals"])
            cursor = cur_resp["next_cursor"]
            if cursor is None:
                break

        q_filtered = client.get(
            "/reconciliation/quarantine?reason_code=GC_UNKNOWN_CARD&resolved=false&limit=1&offset=1"
        ).json()

        # Assert
        assert len(full["totals"]) == 5
        assert checksum_ep["totals_sha256"] == full["totals_sha256"]
        assert len(page_1["totals"]) == 2
        assert len(page_2["totals"]) == 2
        assert page_1["totals_sha256"] is None
        assert page_1["next_cursor"] is not None
        assert page_2["totals_sha256"] is None
        assert cursor_pages == [f"S-PG-{i}" for i in range(5)]
        assert client.get("/totals?cursor=bad-cursor").status_code == 422
        assert client.get(f"/totals?cursor={page_1['next_cursor']}&offset=1").status_code == 422
        assert len(q_filtered) == 1
        assert q_filtered[0]["reason_code"] == "GC_UNKNOWN_CARD"


def test_online_gift_card_redeem_idempotent_replay_and_conflict() -> None:
    # Arrange
    with _client() as client:
        client.post("/gift-cards", json={"card_id": "GC-IDEM", "balance_minor": 3000})
        ev_id = str(uuid4())
        body = {
            "event_id": ev_id,
            "store_id": "S-1",
            "terminal_id": "T-1",
            "amount_minor": 1000,
        }

        # Act
        r1 = client.post("/gift-cards/GC-IDEM/redeem", json=body)
        r2 = client.post("/gift-cards/GC-IDEM/redeem", json=body)
        r_conflict = client.post(
            "/gift-cards/GC-IDEM/redeem",
            json={**body, "amount_minor": 1500},
        )

        # Assert
        assert r1.status_code == 200
        assert r2.status_code == 200
        assert r2.json()["balance_minor"] == 2000
        assert r_conflict.status_code == 409
        assert date.fromisoformat("2026-12-08")


def test_sentinel_marker_day_batches_exact_atomic_expectations() -> None:
    # Arrange
    workload = generate_100k_workload(target_events=2000)
    expected_by_day = compute_sentinel_expectations(workload.sentinel_batches)

    # Assert: 60 distinct marker days with unique (gross, returns, net) tuples
    assert len(workload.sentinel_batches) == 60
    assert len(expected_by_day) == 60
    assert len(set(expected_by_day.values())) == 60

    with _client() as client:
        # Act: ingest first 3 sentinel batches and verify exact marker-day totals
        for batch in workload.sentinel_batches[:3]:
            resp = client.post("/events/batch", json={"events": batch})
            assert resp.status_code == 200
            assert resp.json()["accepted"] == 10

        totals = client.get(f"/stores/{SENTINEL_STORE}/totals?limit=500").json()["totals"]
        assert len(totals) == 3
        for row in totals:
            observed = (
                row["gross_sales_minor"],
                row["returns_minor"],
                row["net_total_minor"],
            )
            assert observed == expected_by_day[row["business_day"]]
            assert workload.oracle_net_totals[(SENTINEL_STORE, row["business_day"])] == observed[2]
