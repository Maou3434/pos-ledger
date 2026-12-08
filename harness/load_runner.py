"""Concurrent HTTP load runner: batch ingest + 50 req/s reader + online gift-card race."""

import asyncio
import time
from dataclasses import dataclass
from typing import Any
from uuid import uuid4

import httpx

from harness.generator import SENTINEL_STORE, compute_sentinel_expectations


@dataclass(frozen=True, slots=True)
class LoadRunMetrics:
    """Observed metrics from concurrent ingest and 50 req/s reader execution."""

    total_reads: int
    achieved_read_rps: float
    partial_batches_observed: int
    ingest_elapsed_s: float
    batches_uploaded: int


def _interleave_batches(
    batches: list[list[dict[str, Any]]],
    sentinel_batches: list[list[dict[str, Any]]],
) -> list[list[dict[str, Any]]]:
    """Interleave sentinel batches evenly across main workload batches."""
    combined: list[list[dict[str, Any]]] = []
    sent_idx = 0
    stride = max(1, len(batches) // max(1, len(sentinel_batches)))
    for i, batch in enumerate(batches):
        combined.append(batch)
        if i % stride == 0 and sent_idx < len(sentinel_batches):
            combined.append(sentinel_batches[sent_idx])
            sent_idx += 1
    combined.extend(sentinel_batches[sent_idx:])
    return combined


async def run_concurrent_ingest_and_reads(
    client: httpx.AsyncClient,
    batches: list[list[dict[str, Any]]],
    sentinel_batches: list[list[dict[str, Any]]],
    target_read_rps: int = 50,
) -> LoadRunMetrics:
    """Upload batches concurrently while polling sentinel marker-days at >= 50 req/s."""
    stop_event = asyncio.Event()
    partial_batches = 0
    total_reads = 0
    expected_by_day = compute_sentinel_expectations(sentinel_batches)

    async def reader_worker() -> None:
        nonlocal partial_batches, total_reads
        interval = 1.0 / max(1, target_read_rps)
        while not stop_event.is_set():
            tick_start = time.perf_counter()
            resp = await client.get(
                f"/stores/{SENTINEL_STORE}/totals",
                params={"limit": 500},
                timeout=15.0,
            )
            resp.raise_for_status()
            total_reads += 1
            for row in resp.json()["totals"]:
                expected = expected_by_day.get(str(row["business_day"]))
                if expected is None:
                    continue
                observed = (
                    int(row["gross_sales_minor"]),
                    int(row["returns_minor"]),
                    int(row["net_total_minor"]),
                )
                if observed not in ((0, 0, 0), expected):
                    partial_batches += 1
            elapsed = time.perf_counter() - tick_start
            if elapsed < interval:
                await asyncio.sleep(interval - elapsed)

    combined = _interleave_batches(batches, sentinel_batches)
    sem = asyncio.Semaphore(4)

    async def upload_batch(batch: list[dict[str, Any]]) -> None:
        async with sem:
            resp = await client.post("/events/batch", json={"events": batch}, timeout=60.0)
            resp.raise_for_status()

    started = time.perf_counter()
    readers = [asyncio.create_task(reader_worker()) for _ in range(2)]
    try:
        # Upload early prefix sequentially so orphan returns/voids arrive before sales.
        for prefix_batch in combined[:16]:
            await upload_batch(prefix_batch)
        await asyncio.gather(*(upload_batch(b) for b in combined[16:]))
    finally:
        stop_event.set()
        await asyncio.gather(*readers)

    ingest_elapsed = time.perf_counter() - started
    achieved_rps = total_reads / max(0.001, ingest_elapsed)
    return LoadRunMetrics(
        total_reads=total_reads,
        achieved_read_rps=achieved_rps,
        partial_batches_observed=partial_batches,
        ingest_elapsed_s=ingest_elapsed,
        batches_uploaded=len(combined),
    )


async def run_online_gift_card_race(
    client: httpx.AsyncClient,
    headers: dict[str, str] | None = None,
) -> tuple[int, int, int]:
    """Fire 20 concurrent $20 online redemptions on a $30 card; exactly 1 must succeed."""
    card_id = f"GC-ONLINE-{uuid4().hex[:8]}"
    create_resp = await client.post(
        "/gift-cards",
        json={"card_id": card_id, "balance_minor": 3000},
        headers=headers or {},
        timeout=15.0,
    )
    create_resp.raise_for_status()

    async def attempt(i: int) -> int:
        resp = await client.post(
            f"/gift-cards/{card_id}/redeem",
            json={
                "event_id": str(uuid4()),
                "store_id": f"S-ONL-{i % 4}",
                "terminal_id": f"T-{i}",
                "amount_minor": 2000,
            },
            timeout=15.0,
        )
        return resp.status_code

    statuses = await asyncio.gather(*(attempt(i) for i in range(20)))
    ok_count = sum(1 for s in statuses if s == 200)
    conflict_count = sum(1 for s in statuses if s == 409)
    card_resp = await client.get(f"/gift-cards/{card_id}", timeout=15.0)
    card_resp.raise_for_status()
    final_balance = int(card_resp.json()["balance_minor"])
    return ok_count, conflict_count, final_balance
