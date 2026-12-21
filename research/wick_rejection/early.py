"""Early-exit rules for WR shorts on 1m paths (TP 2% / SL 5% from the signal anchor).
Rules (short; 'up' = against us):
  A  at minute N: exit at that minute's close if price >= entry*(1+X%)
  B  during the first N minutes: stop at X% instead of 5% (then 5%)
  C  at minute N: exit at close if the trade has not yet dipped Y% (MFE < Y)
Conservative intrabar order: stops before targets."""
import json, os, time
from tmsim import candles, usdt, H, NOTIONAL
HERE = os.path.dirname(os.path.abspath(__file__))
FIRST = {"base_sep", "base_oct1", "base_oct"}
M = 60_000

def sim(c, i0, entry, anchor, rule=None):
    sl = anchor * 1.05; tp = anchor * 0.98
    mfe = 0.0
    for k, i in enumerate(range(i0, min(len(c), i0 + 48 * 60))):
        ts, o, h, l, cl = c[i]
        minute = k + 1  # minutes since entry at the end of this candle
        stop = sl
        if rule and rule[0] == "B" and minute <= rule[1]:
            stop = min(sl, entry * (1 + rule[2] / 100))
        if h >= stop: return max(o, stop), "sl" if stop == sl else "early"
        if l <= tp: return tp, "tp"
        mfe = max(mfe, (entry - l) / entry * 100)
        if rule and minute == rule[1]:
            if rule[0] == "A" and cl >= entry * (1 + rule[2] / 100): return cl, "early"
            if rule[0] == "C" and mfe < rule[2]: return cl, "early"
    return c[min(len(c), i0 + 48 * 60) - 1][4], "timeout"

def main():
    now = int(time.time() * 1000)
    T = []
    for t in json.load(open(os.path.join(HERE, "trades_in.json"))):
        sym, ets, entry, src = t[:4]; anchor = t[4] if len(t) > 4 else entry
        c = candles(sym, ets - ets % 60000, min(ets + 50 * H, now - 120000))
        i0 = next(i for i, r in enumerate(c) if r[0] >= ets)
        T.append((src in FIRST, c, i0, entry, anchor))
    def run(rule):
        out = {True: [0.0, 0, 0, 0], False: [0.0, 0, 0, 0]}  # pnl, early exits, early exits that were baseline TPs, base SL avoided
        for half, c, i0, e, a in T:
            px, why = sim(c, i0, e, a, rule)
            bpx, bwhy = BASE[(id(c), i0)]
            o = out[half]; o[0] += usdt(e, px)
            if why == "early":
                o[1] += 1; o[2] += bwhy == "tp"; o[3] += bwhy == "sl"
        return out
    global BASE
    BASE = {}
    for half, c, i0, e, a in T: BASE[(id(c), i0)] = sim(c, i0, e, a)
    b = run(None)
    nsl = {h: sum(1 for hh, c, i0, e, a in T if hh == h and BASE[(id(c), i0)][1] == "sl") for h in (True, False)}
    ntp = {h: sum(1 for hh, c, i0, e, a in T if hh == h and BASE[(id(c), i0)][1] == "tp") for h in (True, False)}
    print(f"trades {len(T)}  half1 {sum(h for h,*_ in T)} (TP {ntp[True]} / SL {nsl[True]})  half2 {sum(not h for h,*_ in T)} (TP {ntp[False]} / SL {nsl[False]})")
    print(f"BASELINE  half1 {b[True][0]:+7.1f}  half2 {b[False][0]:+7.1f}   (USDT at {NOTIONAL:.0f} notional, after 0.1% fees)")
    rules = [("A", n, x) for n in (5, 10, 15, 30, 60) for x in (0.5, 1.0, 1.5, 2.0, 3.0)]
    rules += [("B", n, x) for n in (10, 30, 60, 120) for x in (1.5, 2.0, 3.0)]
    rules += [("C", n, y) for n in (5, 10, 15, 30) for y in (0.25, 0.5, 1.0)]
    res = []
    for r in rules:
        o = run(r)
        res.append((o[True][0] - b[True][0], o[False][0] - b[False][0], r, o))
    print(f"{'rule':<14}{'d half1':>9}{'d half2':>9}   early exits (were TP / were SL) half1 | half2")
    for d1, d2, r, o in sorted(res, key=lambda x: -(min(x[0], x[1]))):
        desc = {"A": f"A {r[1]}m >=+{r[2]}%", "B": f"B {r[2]}% stop {r[1]}m", "C": f"C {r[1]}m mfe<{r[2]}%"}[r[0]]
        flag = " <- both" if d1 > 0 and d2 > 0 else ""
        print(f"{desc:<14}{d1:+9.1f}{d2:+9.1f}   {o[True][1]:3d} ({o[True][2]}/{o[True][3]}) | {o[False][1]:3d} ({o[False][2]}/{o[False][3]}){flag}")
main()
