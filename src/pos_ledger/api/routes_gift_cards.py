"""Gift card provisioning, escrow leases, offline policy, and online redemption endpoints."""

from fastapi import APIRouter, Depends, Query, Request, status

from pos_ledger.api.deps import get_repo, require_admin_token
from pos_ledger.api.schemas import (
    GiftCardCreateIn,
    GiftCardLeaseIn,
    GiftCardOnlineRedeemIn,
    GiftCardOut,
    GiftCardOverspendOut,
    OfflinePolicyOut,
)
from pos_ledger.domain.models import GiftCardState
from pos_ledger.repo.protocol import OnlineRedeemRequest

router = APIRouter()


def _to_card_out(c: GiftCardState) -> GiftCardOut:
    return GiftCardOut(
        card_id=c.card_id,
        balance_minor=c.balance_minor,
        leased_total_minor=c.leased_total_minor,
        max_offline_overspend_minor=c.max_offline_overspend_minor,
        per_store_offline_cap_minor=c.per_store_offline_cap_minor,
        flagged_overspend=c.flagged_overspend,
        overspend_minor=c.overspend_minor,
    )


@router.post(
    "/gift-cards",
    response_model=GiftCardOut,
    status_code=status.HTTP_201_CREATED,
    dependencies=[Depends(require_admin_token)],
)
async def create_gift_card(body: GiftCardCreateIn, request: Request) -> GiftCardOut:
    """Issue or top up a gift card."""
    repo = get_repo(request)
    card = await repo.issue_gift_card(
        card_id=body.card_id,
        balance_minor=body.balance_minor,
        max_offline_overspend_minor=body.max_offline_overspend_minor,
        per_store_offline_cap_minor=body.per_store_offline_cap_minor,
    )
    return _to_card_out(card)


@router.get(
    "/gift-cards/overspends",
    response_model=list[GiftCardOverspendOut],
    dependencies=[Depends(require_admin_token)],
)
async def list_gift_card_overspends(
    request: Request,
    limit: int = Query(default=200, ge=1, le=1000),
    offset: int = Query(default=0, ge=0),
) -> list[GiftCardOverspendOut]:
    """List paginated recorded offline gift-card overspend incidents."""
    repo = get_repo(request)
    rows = await repo.list_overspends(limit=limit, offset=offset)
    return [
        GiftCardOverspendOut(
            card_id=o.card_id,
            store_id=o.store_id,
            event_id=o.event_id,
            overspend_minor=o.overspend_minor,
            detected_at=o.detected_at,
        )
        for o in rows
    ]


@router.get("/gift-cards/{card_id}", response_model=GiftCardOut)
async def get_gift_card(card_id: str, request: Request) -> GiftCardOut:
    """Retrieve gift card balance, leases, and overspend flags."""
    repo = get_repo(request)
    return _to_card_out(await repo.get_gift_card(card_id))


@router.post(
    "/gift-cards/{card_id}/leases",
    response_model=GiftCardOut,
    dependencies=[Depends(require_admin_token)],
)
async def grant_gift_card_lease(
    card_id: str, body: GiftCardLeaseIn, request: Request
) -> GiftCardOut:
    """Allocate a store-level offline escrow lease from unleased funds."""
    repo = get_repo(request)
    card = await repo.grant_lease(
        card_id=card_id, store_id=body.store_id, leased_minor=body.leased_minor
    )
    return _to_card_out(card)


@router.get("/gift-cards/{card_id}/offline-policy", response_model=OfflinePolicyOut)
async def get_gift_card_offline_policy(
    card_id: str, store_id: str, request: Request
) -> OfflinePolicyOut:
    """Resolve the offline spending allowance for a gift card at a given store."""
    repo = get_repo(request)
    pol = await repo.get_offline_policy(card_id=card_id, store_id=store_id)
    return OfflinePolicyOut(
        card_id=pol.card_id,
        store_id=pol.store_id,
        allowance_minor=pol.allowance_minor,
        leased_remaining_minor=pol.leased_remaining_minor,
        fallback_cap_minor=pol.fallback_cap_minor,
        max_offline_overspend_minor=pol.max_offline_overspend_minor,
        lease_id=pol.lease_id,
        auth_epoch=pol.auth_epoch,
    )


@router.post("/gift-cards/{card_id}/redeem", response_model=GiftCardOut)
async def redeem_gift_card_online(
    card_id: str, body: GiftCardOnlineRedeemIn, request: Request
) -> GiftCardOut:
    """Execute a strictly exact online gift-card redemption."""
    repo = get_repo(request)
    card = await repo.redeem_online(
        OnlineRedeemRequest(
            event_id=body.event_id,
            card_id=card_id,
            store_id=body.store_id,
            terminal_id=body.terminal_id,
            amount_minor=body.amount_minor,
            occurred_at=body.occurred_at,
        )
    )
    return _to_card_out(card)
