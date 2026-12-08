"""Deterministic canonical SHA-256 hashing over store-day totals."""

import hashlib
import json
from collections.abc import Iterable

from pos_ledger.domain.models import StoreDayTotal


def compute_totals_sha256(totals: Iterable[StoreDayTotal]) -> str:
    """Compute a deterministic SHA-256 hex digest over StoreDayTotal records."""
    ordered = sorted(totals, key=lambda t: (t.store_id, t.business_day.isoformat()))
    rows = [
        [
            t.store_id,
            t.business_day.isoformat(),
            t.gross_sales_minor,
            t.returns_minor,
            t.voids_minor,
            t.adjustments_minor,
            t.net_total_minor,
            t.is_closed,
        ]
        for t in ordered
    ]
    encoded = json.dumps(rows, separators=(",", ":"), ensure_ascii=True).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()
