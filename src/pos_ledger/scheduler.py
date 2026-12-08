"""02:00 day-close scheduler and periodic snapshot worker."""

import asyncio
import logging
from datetime import UTC, date, datetime, timedelta
from typing import Any
from zoneinfo import ZoneInfo

import httpx

from pos_ledger.config import Settings

logger = logging.getLogger(__name__)
SCHEDULER_JOB_NAME = "daily_close"
TOTALS_PAGE_SIZE = 200


def due_close_cutoff_day(
    now: datetime,
    close_hour: int,
    store_timezone: str = "UTC",
) -> date | None:
    """Return the latest business_day eligible for 02:00 close in store_timezone, or None."""
    if now.tzinfo is None or now.utcoffset() is None:
        raise ValueError("now must be timezone-aware")
    local_now = now.astimezone(ZoneInfo(store_timezone))
    if local_now.hour >= close_hour:
        return (local_now - timedelta(days=1)).date()
    return None


def _admin_headers(settings: Settings) -> dict[str, str]:
    """Return X-Admin-Token header mapping when admin_api_token is configured."""
    if settings.admin_api_token:
        return {"X-Admin-Token": settings.admin_api_token}
    return {}


async def _fetch_all_totals(
    client: httpx.AsyncClient,
    settings: Settings,
    page_size: int = TOTALS_PAGE_SIZE,
) -> list[dict[str, Any]]:
    """Keyset-cursor paginate /totals so 300+ stores across multiple days are never truncated."""
    rows: list[dict[str, Any]] = []
    cursor: str | None = None
    while True:
        params: dict[str, Any] = {"limit": page_size}
        if cursor is not None:
            params["cursor"] = cursor
        resp = await client.get(
            f"{settings.scheduler_target_url}/totals",
            params=params,
            timeout=10.0,
        )
        resp.raise_for_status()
        payload = resp.json()
        page = list(payload.get("totals", []))
        rows.extend(page)
        next_cursor = payload.get("next_cursor")
        if not next_cursor or not page:
            return rows
        cursor = str(next_cursor)


async def _load_last_closed_day(
    client: httpx.AsyncClient,
    settings: Settings,
    headers: dict[str, str],
) -> date | None:
    """Fetch the durable last_closed_day checkpoint from the API."""
    resp = await client.get(
        f"{settings.scheduler_target_url}/admin/scheduler-state",
        params={"job_name": SCHEDULER_JOB_NAME},
        headers=headers,
        timeout=10.0,
    )
    resp.raise_for_status()
    raw = resp.json().get("last_closed_day")
    return date.fromisoformat(str(raw)) if raw else None


async def _save_last_closed_day(
    client: httpx.AsyncClient,
    settings: Settings,
    cutoff: date,
    headers: dict[str, str],
) -> None:
    """Persist the durable last_closed_day checkpoint to the API."""
    resp = await client.put(
        f"{settings.scheduler_target_url}/admin/scheduler-state",
        json={"job_name": SCHEDULER_JOB_NAME, "last_closed_day": cutoff.isoformat()},
        headers=headers,
        timeout=10.0,
    )
    resp.raise_for_status()


async def run_scheduler_tick(
    client: httpx.AsyncClient,
    settings: Settings,
    now: datetime,
    closed_days: set[date],
) -> int:
    """Close any open store-days at/before the 02:00 cutoff, snapshot, and checkpoint."""
    cutoff = due_close_cutoff_day(now, settings.day_close_hour_local, settings.store_timezone)
    if cutoff is None or cutoff in closed_days:
        return 0

    headers = _admin_headers(settings)
    persisted_day = await _load_last_closed_day(client, settings, headers)
    if persisted_day is not None and persisted_day >= cutoff:
        closed_days.add(cutoff)
        return 0

    rows = await _fetch_all_totals(client, settings)
    closed_count = 0
    for row in rows:
        bday = date.fromisoformat(str(row["business_day"]))
        if not row["is_closed"] and bday <= cutoff:
            close_resp = await client.post(
                f"{settings.scheduler_target_url}/days/close",
                json={"store_id": row["store_id"], "business_day": row["business_day"]},
                headers=headers,
                timeout=10.0,
            )
            close_resp.raise_for_status()
            closed_count += 1

    snap_resp = await client.post(
        f"{settings.scheduler_target_url}/admin/snapshot",
        headers=headers,
        timeout=10.0,
    )
    snap_resp.raise_for_status()
    await _save_last_closed_day(client, settings, cutoff, headers)
    closed_days.add(cutoff)
    return closed_count


async def scheduler_loop(settings: Settings) -> None:
    """Background loop executing periodic day-close and snapshot checks."""
    closed_days: set[date] = set()
    async with httpx.AsyncClient(trust_env=False) as client:
        while True:
            try:
                await run_scheduler_tick(client, settings, datetime.now(UTC), closed_days)
            except httpx.HTTPError as exc:
                logger.warning("Scheduler tick failed: %s", exc)
            await asyncio.sleep(settings.scheduler_poll_seconds)


def main() -> None:
    """CLI entrypoint for the scheduler container."""
    logging.basicConfig(level=logging.INFO)
    asyncio.run(scheduler_loop(Settings()))


if __name__ == "__main__":  # pragma: no cover
    main()
