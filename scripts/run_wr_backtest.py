"""Backtest wick_rejection with the live settings, directly through BacktestEngine.

Reads the saved runtime settings (launcher, trade management, guardrails,
screener) from Postgres — read-only — or from a snapshot file, runs one
window with the live screener universe (vol list), and writes
``trades.csv`` + ``summary.json`` to the output directory.  The app does not
need to be running and no OKX account calls are made (public candle history
only, cached in ``backtest_cache/``).

Usage (from the repo root; one run needs up to ~5.5 GB, run at most 2 at once):

    systemd-run --user --scope -p MemoryMax=5632M --quiet \\
      .venv/bin/python scripts/run_wr_backtest.py \\
        --start 2026-11-09 --end 2026-11-25 --out /tmp/wr_nov

Options:
    --overrides JSON      merged over the live wick_rejection config,
                          e.g. '{"wake_max_candle_pct": 5}'
    --settings FILE       use a settings snapshot instead of Postgres
    --save-settings FILE  write the settings used to FILE (to rerun later on
                          exactly the same config)
    --timeframe 1H        base timeframe.  Keep 1H: WR works on the 1H candle
                          (a 15m base produced 0 trades).
    --eval-tf 1m          evaluation candles (finer_ltf mode)
    --capital 160         starting equity, USDT
    --slip-bps 5          fixed slippage, basis points

Output: ``pnl`` per trade and ``net_pnl`` in the summary are net of fees and
funding (``gross_pnl`` = price PnL incl. slippage; ``funding`` = amount paid,
positive is a cost).  Before 2026-12-18 ``pnl``/``net_pnl`` were gross.

Reference (Nov 9–25 2026, settings of 2026-12-07): 51 trades, 84.3% win,
net +83.47 (gross +101.00, fees 12.65, funding 4.88), 43 TP / 8 SL.
"""

from __future__ import annotations

import argparse
import asyncio
import csv
import json
import logging
import os
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from app.services.backtest.engine import BacktestEngine  # noqa: E402
from app.services.backtest.runner import build_backtest_config  # noqa: E402
from app.services.strategies.defaults import screener_defaults  # noqa: E402

STRATEGY = "wick_rejection"
SETTINGS_KEYS = ("launcher_config", "strategy_config", "guardrails", "screener_config")


async def load_settings_from_db() -> dict:
    """Read the saved runtime settings (SELECT only)."""
    import asyncpg

    from app.core.config import get_settings

    url = get_settings().database_url
    if not url:
        raise SystemExit("DATABASE_URL is not set; pass --settings FILE instead")
    conn = await asyncpg.connect(url)
    try:
        rows = await conn.fetch(
            "SELECT key, value FROM runtime_settings WHERE key = ANY($1::text[])", list(SETTINGS_KEYS)
        )
    finally:
        await conn.close()
    out = {}
    for r in rows:
        v = r["value"]
        out[r["key"]] = json.loads(v) if isinstance(v, str) else v
    missing = [k for k in SETTINGS_KEYS if k not in out]
    if missing:
        raise SystemExit(f"runtime_settings has no {missing}")
    return out


def parse_ts(s: str) -> int:
    return int(datetime.fromisoformat(s).replace(tzinfo=timezone.utc).timestamp() * 1000)


def write_results(res, out: Path) -> dict:
    rows = []
    for t in (t for t in res.trades if t.strategy_name == STRATEGY):
        rows.append({
            "symbol": t.symbol, "side": t.direction,
            "entry_utc": datetime.fromtimestamp(t.entry_ts / 1000, tz=timezone.utc).strftime("%Y-%m-%d %H:%M"),
            "entry": t.entry_price, "close": t.close_price, "reason": t.close_reason,
            "size": t.size, "pnl": round(t.net_pnl, 4), "gross_pnl": round(t.pnl, 4),
            "fees": round(t.entry_fee + t.exit_fee, 4), "funding": round(t.funding, 4),
            "hold_min": round(((t.close_ts or t.entry_ts) - t.entry_ts) / 60000.0, 1),
            "tp": t.tp_price, "sl": t.sl_price, "risk_pct": getattr(t, "initial_risk_pct", None),
            "mfe_pct": round(t.max_favorable_pct, 3), "mae_pct": round(t.max_adverse_pct, 3),
        })
    with open(out / "trades.csv", "w", newline="") as fh:
        if rows:
            w = csv.DictWriter(fh, fieldnames=list(rows[0]))
            w.writeheader()
            w.writerows(rows)
    pnl = [r["pnl"] for r in rows]
    summary = {
        "error": res.error,
        "trades": len(rows),
        "win_rate": round(sum(p > 0 for p in pnl) / len(pnl) * 100, 1) if pnl else None,
        "net_pnl": round(sum(pnl), 2),
        "gross_pnl": round(sum(r["gross_pnl"] for r in rows), 2),
        "fees": round(sum(r["fees"] for r in rows), 2),
        "funding": round(sum(r["funding"] for r in rows), 2),
        "reasons": {k: sum(r["reason"] == k for r in rows) for k in sorted({r["reason"] for r in rows})},
        "duration_s": round(res.duration_seconds, 1),
    }
    (out / "summary.json").write_text(json.dumps(summary, indent=1, default=str))
    return summary


async def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--start", required=True, help="window start, ISO date/time (UTC)")
    ap.add_argument("--end", required=True, help="window end, ISO date/time (UTC)")
    ap.add_argument("--out", required=True, help="output directory")
    ap.add_argument("--overrides", default="{}", help="JSON merged over the live WR config")
    ap.add_argument("--settings", help="settings snapshot file instead of Postgres")
    ap.add_argument("--save-settings", help="write the settings used to this file")
    ap.add_argument("--timeframe", default="1H")
    ap.add_argument("--eval-tf", default="1m")
    ap.add_argument("--capital", type=float, default=160.0)
    ap.add_argument("--slip-bps", type=float, default=5.0)
    args = ap.parse_args()

    out = Path(args.out)
    out.mkdir(parents=True, exist_ok=True)
    logging.basicConfig(level=logging.WARNING, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    logging.getLogger("app.services.backtest.engine").setLevel(logging.INFO)

    settings = json.loads(Path(args.settings).read_text()) if args.settings else await load_settings_from_db()
    if args.save_settings:
        Path(args.save_settings).write_text(json.dumps(settings, indent=1, default=str))

    lc = settings["launcher_config"]
    overrides = json.loads(args.overrides)
    wr_cfg = {**(lc.get("strategies") or {}).get(STRATEGY, {}), "enabled": True, **overrides}
    launcher = {k: v for k, v in lc.items() if k != "strategies"}
    launcher["strategies"] = {STRATEGY: wr_cfg}
    strategy_config = {"trade_management": (settings["strategy_config"] or {}).get("trade_management") or {}}
    screener = {**screener_defaults(), **(settings["screener_config"] or {})}

    print(f"wick_rejection {args.start} → {args.end} tf {args.timeframe}/{args.eval_tf} "
          f"capital {args.capital} overrides {overrides}", flush=True)

    cfg = build_backtest_config(
        symbols=[], timeframe=args.timeframe, strategy_names=[STRATEGY],
        start_ts=parse_ts(args.start), end_ts=parse_ts(args.end),
        capital=args.capital, warmup=200,
        evaluation_mode="finer_ltf", evaluation_timeframe=args.eval_tf,
        launcher_config=launcher, strategy_config=strategy_config,
        guardrails_config=settings["guardrails"], universe_mode="screener",
        screener_config=screener,
        slippage_mode="fixed", slippage_bps=args.slip_bps,
    )
    (out / "run_config.json").write_text(json.dumps(
        {"args": vars(args), "wick_rejection": wr_cfg}, indent=1, default=str))

    last = {"pct": -10}

    def _progress(p) -> None:
        if p.phase == "backtest" and p.total:
            pct = int(p.current * 100 / p.total)
            if pct >= last["pct"] + 10:
                last["pct"] = pct
                print(f"PROGRESS {pct}% {time.strftime('%H:%M:%S')}", flush=True)

    t0 = time.time()
    res = await BacktestEngine(cfg).run(progress_cb=_progress)
    print(f"DONE in {time.time() - t0:.0f}s", flush=True)
    summary = write_results(res, out)
    print("SUMMARY", json.dumps(summary, default=str), flush=True)


if __name__ == "__main__":
    asyncio.run(main())
