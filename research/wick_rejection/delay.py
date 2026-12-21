"""Delayed WR entry: same signal (HH:59), enter at the open of minute N of the next hour
(N=0 means HH+1:00:00); TP 2% / SL 5% from the delayed entry price, 48h timeout."""
import json, os, time
from tmsim import candles, usdt, H
HERE = os.path.dirname(os.path.abspath(__file__))
FIRST = {"base_sep", "base_oct1", "base_oct"}
M = 60_000
def run(c, i, entry, tp=2.0, sl=5.0):
    s, t = entry * (1 + sl / 100), entry * (1 - tp / 100)
    for j in range(i, min(len(c), i + 48 * 60)):
        ts, o, h, l, cl = c[j]
        if j == i:  # entered at this candle's open: same-candle checks
            pass
        if h >= s: return max(o, s), "sl"
        if l <= t: return t, "tp"
    return c[min(len(c), i + 48 * 60) - 1][4], "to"
now = int(time.time() * 1000)
T = []
for t in json.load(open(os.path.join(HERE, "trades_in.json"))):
    sym, ets, entry, src = t[:4]; anchor = t[4] if len(t) > 4 else entry
    c = candles(sym, ets - ets % 60000, min(ets + 50 * H, now - 120000))
    T.append((src in FIRST, sym, ets, entry, anchor, c))
print(f"{'entry':<16}{'half1':>8}{'half2':>8}{'total':>8}   TP/SL/TO half1 | half2   avg entry vs :59")
for N in (None, 0, 1, 2, 3, 5, 10, 15, 20, 30, 45):
    res = {True: [0.0, 0, 0, 0], False: [0.0, 0, 0, 0]}; dev = []
    for half, sym, ets, entry, anchor, c in T:
        if N is None:
            i = next(k for k, r in enumerate(c) if r[0] >= ets); e = entry
            # baseline anchors TP/SL on the signal price like live
            s, tpx = anchor * 1.05, anchor * 0.98
            px, why = None, None
            for j in range(i, min(len(c), i + 48 * 60)):
                ts, o, h, l, cl = c[j]
                if h >= s: px, why = max(o, s), "sl"; break
                if l <= tpx: px, why = tpx, "tp"; break
            if px is None: px, why = c[min(len(c), i + 48*60) - 1][4], "to"
        else:
            hour1 = (ets // H) * H + H
            i = next((k for k, r in enumerate(c) if r[0] >= hour1 + N * M), None)
            if i is None: continue
            e = c[i][1]; px, why = run(c, i, e)
            dev.append((e / entry - 1) * 100)
        r = res[half]; r[0] += usdt(e, px); r[1] += why == "tp"; r[2] += why == "sl"; r[3] += why == "to"
    lab = "at :59 (live)" if N is None else f"HH+{N:>2} min"
    a, b = res[True], res[False]
    d = f"{sum(dev)/len(dev):+.2f}%" if dev else ""
    print(f"{lab:<16}{a[0]:+8.1f}{b[0]:+8.1f}{a[0]+b[0]:+8.1f}   {a[1]}/{a[2]}/{a[3]} | {b[1]}/{b[2]}/{b[3]}   {d}")
