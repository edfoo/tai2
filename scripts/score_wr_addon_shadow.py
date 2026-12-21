"""Score the wick_rejection add-on shadow log against 1m candles.

Reads ``logs/wr_addon_shadow.jsonl`` (written by the live bot, see
``app/services/wr_shadow.py``), fetches public OKX 1m candles from the first
full minute after each entry (cached in ``backtest_cache/wr_addon_c1m/``), and
reports the original short and the +2% add-on for three exits:

  A  own TP 2% / stop 5% from the add-on price
  B  shared with the original (its TP / stop)
  C  TP at the signal price, stop shared with the original

Usage (repo root; no app, no account calls):

    .venv/bin/python scripts/score_wr_addon_shadow.py [--notional 375] [--fee 0.1]
"""

from __future__ import annotations

import argparse
import json
import sys
import time
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from app.services import wr_shadow  # noqa: E402

CACHE = ROOT / "backtest_cache" / "wr_addon_c1m"
M, H = 60_000, 3_600_000


def _get(url: str) -> list:
    for i in range(5):
        try:
            req = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0"})
            data = json.load(urllib.request.urlopen(req, timeout=20))
            if data.get("code") == "0":
                return data["data"]
        except Exception:
            pass
        time.sleep(1 + 2 * i)
    raise RuntimeError(url)


def candles(inst: str, start: int, end: int) -> list[list[float]]:
    """1m candles [ts, o, h, l, c] with start <= ts <= end (complete windows cached)."""
    CACHE.mkdir(parents=True, exist_ok=True)
    fn = CACHE / f"{inst}_{start}_{end}.json"
    if fn.exists():
        return json.loads(fn.read_text())
    out: dict[int, list[float]] = {}
    after = end + M
    while True:
        rows = _get(f"https://www.okx.com/api/v5/market/history-candles?instId={inst}&bar=1m&limit=100&after={after}")
        time.sleep(0.12)
        if not rows:
            break
        for r in rows:
            out[int(r[0])] = [int(r[0])] + [float(x) for x in r[1:5]]
        after = int(rows[-1][0])
        if after <= start:
            break
    res = [out[k] for k in sorted(out) if start <= k <= end]
    if end + 2 * M < time.time() * 1000:
        fn.write_text(json.dumps(res))
    return res


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--log", default=str(wr_shadow.ADDON_LOG))
    ap.add_argument("--notional", type=float, default=375.0, help="USDT per leg")
    ap.add_argument("--fee", type=float, default=0.1, help="round-trip fee, %% of notional")
    ap.add_argument("--hours", type=float, default=48.0, help="max follow-up per trade")
    args = ap.parse_args()

    rows = [json.loads(x) for x in Path(args.log).read_text().splitlines() if x.strip()]
    entries = [r for r in rows if r.get("kind") == "entry"]
    if not entries:
        print("no entries logged yet")
        return
    now_ms = int(time.time() * 1000)
    usd = lambda pct: args.notional * (pct - args.fee) / 100.0  # noqa: E731
    tot = {"base": 0.0, "A": 0.0, "B": 0.0, "C": 0.0}
    n_fill = 0
    print(f"{'entry (UTC)':<17}{'symbol':<20}{'base':>11}  {'add-on':<7}{'A':>8}{'B':>8}{'C':>8}")
    for e in entries:
        ts = int(float(e["ts"]) * 1000)
        start = (ts // M + 1) * M
        end = min(start + int(args.hours * H), now_ms - 2 * M)
        c = candles(e["symbol"], start, end)
        if not c:
            continue
        res = wr_shadow.simulate_addon(
            c, side=e["side"], signal_price=e["signal_price"], tp_price=e["tp_price"],
            sl_price=e["sl_price"], limit=e["addon_limit"],
        )
        bpx, bwhy = res["base"]
        b = usd(wr_shadow.short_return_pct(e["entry_price"], bpx, e["side"]))
        tot["base"] += b
        cells = []
        if res["filled"]:
            n_fill += 1
            for m in ("A", "B", "C"):
                px, why = res["addon"][m]
                v = usd(wr_shadow.short_return_pct(e["addon_limit"], px, e["side"]))
                tot[m] += v
                cells.append(f"{v:+7.2f}{'*' if why == 'open' else ' '}")
        when = time.strftime("%Y-%m-%d %H:%M", time.gmtime(ts / 1000))
        print(f"{when:<17}{e['symbol']:<20}{b:+8.2f} {bwhy:<3}  {'filled' if res['filled'] else '-':<7}" + "".join(cells))
    print(f"\n{len(entries)} entries, add-on filled {n_fill}. Totals (USDT at {args.notional:g}/leg, "
          f"fee {args.fee:g}%): base {tot['base']:+.2f} | add-on A {tot['A']:+.2f}  B {tot['B']:+.2f}  C {tot['C']:+.2f}")
    print("* still open at the end of the candles (marked at the last close)")


if __name__ == "__main__":
    main()
