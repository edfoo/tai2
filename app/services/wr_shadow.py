"""Shadow (log-only) re-entry after a wick_rejection stop-out.

Research hook, never trades.  When a wick_rejection position closes at a loss
(a stop-out), ``MarketService`` keeps it pending; at the next wick_rejection
trigger in the same hour (HH:59:20 with the default lead) the trigger records
the price a re-short would have been taken at to ``logs/wr_shadow.jsonl``.
The re-entries are scored offline against 1m candles for any TP/SL pair.

Enabled by the wick_rejection config key ``shadow_reentry_enabled``.
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

SHADOW_LOG = Path(__file__).resolve().parents[2] / "logs" / "wr_shadow.jsonl"


def is_stop_out(side: str, entry_price: float | None, price: float | None) -> bool:
    """True when ``price`` is on the losing side of ``entry_price``.

    A WR stop sits 5% from entry and its TP 2% the other way, so a price
    checked shortly after the close is unambiguous.
    """
    if not entry_price or not price or entry_price <= 0 or price <= 0:
        return False
    if str(side).lower() in ("short", "sell"):
        return price > entry_price
    return price < entry_price


def record(row: dict[str, Any], path: Path | None = None) -> None:
    """Append one shadow re-entry as a JSON line (to ``SHADOW_LOG`` by default)."""
    path = path or SHADOW_LOG
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path, "a", encoding="utf-8") as fh:
        fh.write(json.dumps(row, default=str) + "\n")
