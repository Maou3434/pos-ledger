"""02:00 day-close scheduler and periodic snapshot worker."""

import asyncio
import logging
from datetime import UTC, date, datetime, timedelta

import httpx

from pos_ledger.config import Settings

logger = logging.getLogger(__name__)


def due_close_cutoff_day(now: datetime, close_hour: int) -> date | None:
    """Return the latest business_day eligible for 02:00 close, or None before cutoff."""
    if now.hour >= close_hour:
        return (now - timedelta(days=1)).date()
    return None


async def run_scheduler_tick(
    client: httpx.AsyncClient,
    settings: Settings,
    now: datetime,
    closed_days: set[date],
) -> int:
    """Close any open store-days at/before the 02:00 cutoff and take a snapshot."""
    cutoff = due_close_cutoff_day(now, settings.day_close_hour_local)
    if cutoff is None or cutoff in closed_days:
        return 0

    totals_resp = await client.get(f"{settings.scheduler_target_url}/totals", timeout=10.0)
    totals_resp.raise_for_status()
    rows = totals_resp.json().get("totals", [])

    closed_count = 0
    for row in rows:
        bday = date.fromisoformat(str(row["business_day"]))
        if not row["is_closed"] and bday <= cutoff:
            close_resp = await client.post(
                f"{settings.scheduler_target_url}/days/close",
                json={"store_id": row["store_id"], "business_day": row["business_day"]},
                timeout=10.0,
            )
            close_resp.raise_for_status()
            closed_count += 1

    snap_resp = await client.post(f"{settings.scheduler_target_url}/admin/snapshot", timeout=10.0)
    snap_resp.raise_for_status()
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
