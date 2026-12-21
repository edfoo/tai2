"""Offline 1m-candle simulation of two WR trade-management ideas.

Input: WR short entries (symbol, entry_ts ms, entry price).
Baseline: fixed TP 2% / SL 5% (reproduces live + backtest outcomes).
Idea 1: after a stop-out, short again at the open of the HH:59 candle of the
        hour the stop hit, with TP a% / SL b%, 24h timeout.
Idea 2: on trades that reach +2%, trail instead of taking TP: stop = best
        price × (1 + d), never worse than entry × (1 − lock); optional half
        taken at 2%. 24h timeout.
Conservative intrabar order: stop is checked before the target / trail update.
Notional 250 USDT, 0.1% round-trip fees.
"""
import csv, json, os, sys, time, urllib.request
from datetime import datetime, timezone

HERE = os.path.dirname(os.path.abspath(__file__))
CACHE = os.path.join(HERE, "c1m")
os.makedirs(CACHE, exist_ok=True)
NOTIONAL, FEE = 250.0, 0.001
H = 3600_000


def _get(url):
    for i in range(5):
        try:
            req = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0"})
            return json.load(urllib.request.urlopen(req, timeout=20))["data"]
        except Exception:
            time.sleep(2 + i * 2)
    raise RuntimeError(url)


def candles(inst, start, end):
    """1m candles [ts, o, h, l, c] with start <= ts <= end (cached per call)."""
    fn = os.path.join(CACHE, f"{inst}_{start}_{end}.json")
    if os.path.exists(fn):
        return json.load(open(fn))
    out, after = {}, end + 60000
    while True:
        d = _get(f"https://www.okx.com/api/v5/market/history-candles?instId={inst}&bar=1m&limit=100&after={after}")
        if not d:
            break
        for r in d:
            out[int(r[0])] = [int(r[0])] + [float(x) for x in r[1:5]]
        after = int(d[-1][0])
        if after <= start:
            break
        time.sleep(0.25)
    rows = [out[k] for k in sorted(out) if start <= k <= end]
    json.dump(rows, open(fn, "w"))
    return rows


def run_short(c, i0, entry, tp_pct, sl_pct, timeout_ms, trail=None, anchor=None):
    """Simulate a short from candle index i0 on.  Returns (exit_px, reason, exit_idx).

    trail = (activate_pct, dist_pct, lock_pct): replaces the TP once price has
    fallen activate_pct; stop = best × (1+dist), capped at entry × (1−lock).
    """
    a = anchor or entry
    sl = a * (1 + sl_pct / 100)
    tp = a * (1 - tp_pct / 100) if tp_pct else None
    t_end = c[i0][0] + timeout_ms
    active, best, tstop = False, entry, None
    for i in range(i0, len(c)):
        ts, o, h, l, cl = c[i]
        if ts >= t_end:
            return o, "timeout", i
        if active:
            if h >= tstop:
                return max(o, tstop), "trail", i
            best = min(best, l)
            tstop = min(best * (1 + trail[1] / 100), entry * (1 - trail[2] / 100))
            continue
        if h >= sl:
            return max(o, sl), "sl", i
        if trail and l <= a * (1 - trail[0] / 100):
            active, best = True, l
            tstop = min(best * (1 + trail[1] / 100), entry * (1 - trail[2] / 100))
            continue
        if tp and l <= tp:
            return tp, "tp", i
    return c[-1][4], "open", len(c) - 1


def usdt(entry, exit_px, frac=1.0):
    return frac * NOTIONAL * ((entry - exit_px) / entry - FEE)


def load_trades(paths, live_rows):
    tr = []
    for p in paths:
        for t in csv.DictReader(open(p)):
            ts = int(datetime.fromisoformat(t["entry_utc"]).replace(tzinfo=timezone.utc).timestamp() * 1000)
            # backtest entries are at the close of the HH:58 1m candle ≈ HH:59:00
            tr.append((t["symbol"], ts + 60000, float(t["entry"]), os.path.basename(os.path.dirname(p))))
    tr += live_rows
    return tr


def main():
    trades = json.load(open(os.path.join(HERE, "trades_in.json")))
    now = int(time.time() * 1000)
    res = []
    for t in trades:
        sym, ets, entry, src = t[:4]
        anchor = t[4] if len(t) > 4 else entry
        c = candles(sym, ets - ets % 60000, min(ets + 50 * H, now - 120000))
        i0 = next(i for i, r in enumerate(c) if r[0] >= ets)
        bpx, breason, bi = run_short(c, i0, entry, 2.0, 5.0, 48 * H, anchor=anchor)
        res.append(dict(sym=sym, ets=ets, entry=entry, anchor=anchor, src=src, c=c, i0=i0, bpx=bpx, breason=breason, bi=bi))
        print(f"{src:<12} {sym:<24} {datetime.fromtimestamp(ets/1000, timezone.utc):%m-%d %H:%M} base={breason} {usdt(entry,bpx):+.2f}", flush=True)
    base_total = sum(usdt(r["entry"], r["bpx"]) for r in res)
    print(f"\nBASELINE {len(res)} trades: {sum(r['breason']=='tp' for r in res)} tp / {sum(r['breason']=='sl' for r in res)} sl, net {base_total:+.2f}")

    # ── Idea 1: re-short at HH:59 of the stop hour ──
    stops = [r for r in res if r["breason"] == "sl"]
    print(f"\n== IDEA 1: re-entry after {len(stops)} stop-outs (entry at open of HH:59 candle of the stop hour) ==")
    detail = []
    for r in stops:
        c, bi = r["c"], r["bi"]
        hour = c[bi][0] - c[bi][0] % H
        j = next((i for i in range(bi, len(c)) if c[i][0] >= hour + 59 * 60000), None)
        if j is None or j == bi and False:
            continue
        rp = c[j][1] if c[j][0] > c[bi][0] else c[j][4]
        jj = j if c[j][0] > c[bi][0] else j + 1
        # what happened over the next 24h from re-entry
        win = c[jj: jj + 24 * 60]
        mx = max(x[2] for x in win) / rp - 1
        mn = min(x[3] for x in win) / rp - 1
        detail.append((r, jj, rp))
        print(f"  {r['src']:<12} {r['sym']:<24} stop {datetime.fromtimestamp(c[bi][0]/1000, timezone.utc):%m-%d %H:%M} "
              f"re-entry {datetime.fromtimestamp(c[jj][0]/1000, timezone.utc):%H:%M} @ {rp:.6g} "
              f"(+{(rp/r['entry']-1)*100:.1f}% vs orig entry)  next 24h: up {mx*100:+.1f}% / down {mn*100:+.1f}%")
    print("\n  TP%  SL%   wins/n   net USDT   (each re-entry 250 notional, 24h timeout)")
    for tp in (2, 3, 4, 5, 6, 8):
        for sl in (2, 3, 4, 5):
            if sl > tp:
                continue
            tot, w = 0.0, 0
            for r, jj, rp in detail:
                px, why, _ = run_short(r["c"], jj, rp, tp, sl, 24 * H)
                tot += usdt(rp, px)
                w += why == "tp"
            print(f"  {tp:>3}  {sl:>3}   {w:>2}/{len(detail):<3}  {tot:+8.2f}")

    # ── Idea 2: trailing instead of fixed 2% TP ──
    print(f"\n== IDEA 2: trailing on {len(res)} trades (SL 5% unchanged, activates at -2%) ==")
    print(f"  baseline fixed 2% TP: {base_total:+.2f}")
    print("  dist%  lock%  half@2%   net USDT   avg exit% on TP-trades")
    for dist in (0.5, 1.0, 1.5, 2.0, 3.0):
        for lock in (0.5, 1.0, 1.5):
            for half in (False, True):
                tot, ex = 0.0, []
                for r in res:
                    px, why, _ = run_short(r["c"], r["i0"], r["entry"], None, 5.0, 24 * H, trail=(2.0, dist, lock), anchor=r["anchor"])
                    if half and why != "sl":
                        v = usdt(r["entry"], r["anchor"] * 0.98, 0.5) + usdt(r["entry"], px, 0.5)
                    else:
                        v = usdt(r["entry"], px)
                    tot += v
                    if r["breason"] == "tp":
                        ex.append((r["entry"] - px) / r["entry"] * 100)
                print(f"  {dist:>5} {lock:>5}  {'yes' if half else 'no ':<5}  {tot:+9.2f}   {sum(ex)/len(ex):+.2f}%")


if __name__ == "__main__":
    main()
