"""Shadow (log-only) re-entry after a wick_rejection stop-out.

Research hook, never trades.  When a wick_rejection position closes at a loss
(a stop-out), ``MarketService`` keeps it pending; at the next wick_rejection
trigger in the same hour (HH:59:20 with the default lead) the trigger records
the price a re-short would have been taken at to ``logs/wr_shadow.jsonl``.
The re-entries are scored offline against 1m candles for any TP/SL pair.

Enabled by the wick_rejection config key ``shadow_reentry_enabled``.

Add-on shadow (``shadow_addon_enabled``): a second short via a sell limit
``ADDON_PCT`` above the signal price, placed while the original short is open
(offline test 2026-12-21: +270 on 284 trades with exits shared with the
original).  Each WR entry, the first touch of the limit while the original is
open, and the original's close are appended to ``logs/wr_addon_shadow.jsonl``;
``scripts/score_wr_addon_shadow.py`` scores the add-on against 1m candles.
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

SHADOW_LOG = Path(__file__).resolve().parents[2] / "logs" / "wr_shadow.jsonl"
ADDON_LOG = Path(__file__).resolve().parents[2] / "logs" / "wr_addon_shadow.jsonl"
ADDON_PCT = 2.0


def addon_limit(side: str, signal_price: float | None, pct: float = ADDON_PCT) -> float | None:
    """Add-on limit price: ``pct`` against the position from the signal price
    (above it for a short).  ``None`` without a usable price."""
    if not signal_price or signal_price <= 0:
        return None
    sign = 1.0 if str(side).lower() in ("short", "sell") else -1.0
    return signal_price * (1.0 + sign * pct / 100.0)


def limit_touched(side: str, limit: float | None, price: float | None) -> bool:
    """True when ``price`` has reached the add-on limit."""
    if not limit or not price or price <= 0:
        return False
    if str(side).lower() in ("short", "sell"):
        return price >= limit
    return price <= limit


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
    _append(row, path)


def record_addon(row: dict[str, Any], path: Path | None = None) -> None:
    """Append one add-on shadow event as a JSON line (to ``ADDON_LOG`` by default)."""
    _append(row, path or ADDON_LOG)


def _append(row: dict[str, Any], path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path, "a", encoding="utf-8") as fh:
        fh.write(json.dumps(row, default=str) + "\n")


def simulate_addon(
    candles: list[list[float]],
    *,
    side: str,
    signal_price: float,
    tp_price: float,
    sl_price: float,
    limit: float,
    addon_tp_pct: float = 2.0,
    addon_sl_pct: float = 5.0,
) -> dict[str, Any]:
    """Score the original WR position and the add-on on 1m candles.

    ``candles`` are ``[ts, open, high, low, close]`` from the first full
    minute after the entry.  Stops are checked before targets within a
    candle, and in the candle where the add-on fills only stops count
    (conservative: the order of high and low inside a candle is unknown).  The add-on fills when the limit is reached while
    the original is open.  Add-on exits:

    * ``A`` own TP/stop: ``addon_tp_pct`` / ``addon_sl_pct`` from the limit
    * ``B`` shared: closes with the original, at its TP or stop
    * ``C`` TP at the signal price, stop shared with the original

    Returns the original's exit and, per mode, the add-on's exit price and
    reason (``None`` when it never filled).  Moves still open at the end of
    the candles report reason ``"open"`` at the last close.
    """
    short = str(side).lower() in ("short", "sell")

    def hit_stop(h: float, lo: float, stop: float) -> bool:
        return h >= stop if short else lo <= stop

    def hit_target(h: float, lo: float, target: float) -> bool:
        return lo <= target if short else h >= target

    def stop_px(o: float, stop: float) -> float:
        return max(o, stop) if short else min(o, stop)

    sign = 1.0 if short else -1.0
    a_tp = limit * (1 - sign * addon_tp_pct / 100.0)
    a_sl = limit * (1 + sign * addon_sl_pct / 100.0)
    exits = {"A": (a_tp, a_sl), "B": (tp_price, sl_price), "C": (signal_price, sl_price)}
    base: tuple[float, str] | None = None
    filled = False
    addon: dict[str, tuple[float, str] | None] = {m: None for m in exits}
    last_close = candles[-1][4] if candles else signal_price
    for ts, o, h, lo, c in (row[:5] for row in candles):
        fill_candle = False
        if base is None and not filled and limit_touched(side, limit, h if short else lo):
            # Within the fill candle the order of high and low is unknown: if
            # the original's TP is also in it, assume it came first (no fill).
            if hit_stop(h, lo, sl_price) or not hit_target(h, lo, tp_price):
                filled = fill_candle = True
        if filled:
            for m, (tgt, stop) in exits.items():
                if addon[m] is not None:
                    continue
                if hit_stop(h, lo, stop):
                    addon[m] = (stop_px(o, stop) if not fill_candle else stop, "sl")
                elif not fill_candle and hit_target(h, lo, tgt):
                    addon[m] = (tgt, "tp")
        if base is None:
            if hit_stop(h, lo, sl_price):
                base = (stop_px(o, sl_price), "sl")
            elif hit_target(h, lo, tp_price):
                base = (tp_price, "tp")
            if base is not None and filled and addon["B"] is None:
                addon["B"] = base
        if base is not None and (not filled or all(v is not None for v in addon.values())):
            break
    if base is None:
        base = (last_close, "open")
    if filled:
        for m in addon:
            if addon[m] is None:
                addon[m] = (last_close, "open")
    return {"base": base, "filled": filled, "addon": addon if filled else {m: None for m in exits}}


def short_return_pct(entry: float, exit_px: float, side: str = "short") -> float:
    """Price return of a position in %, positive = profit."""
    r = (entry - exit_px) / entry * 100.0
    return r if str(side).lower() in ("short", "sell") else -r
