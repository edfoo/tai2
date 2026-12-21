import json, random
exec(open('delay.py').read().split('print(f"{\'entry\'')[0])
from collections import defaultdict
src_of = {t[1]: t[3] for t in json.load(open('trades_in.json'))}
order = ['base_sep','base_oct1','base_oct','baseline','base_dec','live']
FEE = 0.001; N = 250.0
def pnl(side, e, x): return N * ((x - e) / e * (1 if side == 'L' else -1) - FEE)
def walk(c, i, side, e, tp, sl, start_open=False):
    """returns (exit_px, why, idx). Long: tp above, sl below. Short: reverse. Stop first."""
    for j in range(i, min(len(c), i + 48 * 60)):
        ts, o, h, l, cl = c[j]
        if side == 'S':
            if h >= sl: return max(o, sl), 'sl', j
            if l <= tp: return tp, 'tp', j
        else:
            if l <= sl: return min(o, sl), 'sl', j
            if h >= tp: return tp, 'tp', j
    k = min(len(c), i + 48 * 60) - 1
    return c[k][4], 'to', k
def base(c, i, e, a):
    x, w, _ = walk(c, i, 'S', e, a * 0.98, a * 1.05); return pnl('S', e, x), w
def v1(c, i, e, a, lsl):   # extra long hedge
    x, w, _ = walk(c, i, 'L', e, e * 1.02, e * (1 - lsl / 100)); return pnl('L', e, x)
def v2(c, i, e, a, lsl):   # long first, short after the long TP
    x, w, j = walk(c, i, 'L', e, e * 1.02, e * (1 - lsl / 100))
    r = pnl('L', e, x)
    if w != 'tp': return r, 0
    e2 = e * 1.02
    # short opens inside candle j at e2; check from the next candle (conservative on same-candle stop is skipped)
    x2, w2, _ = walk(c, j + 1, 'S', e2, e2 * 0.98, e2 * 1.05)
    return r + pnl('S', e2, x2), 1
def v3(c, i, e, a, hours):  # sell limit at +2% for N hours
    lim = a * 1.02
    for j in range(i, min(len(c), i + hours * 60)):
        if c[j][2] >= lim:
            x, w, _ = walk(c, j + 1, 'S', lim, lim * 0.98, lim * 1.05); return pnl('S', lim, x), 1
    return 0.0, 0
rows = []
for half, sym, ets, e, a, c in T:
    i = next(k for k, r in enumerate(c) if r[0] >= ets); rows.append((half, src_of[ets], c, i, e, a))
B = [base(c, i, e, a) for _, _, c, i, e, a in rows]
def report(name, vals, extra=""):
    per = defaultdict(float); h = [0, 0]
    for (half, s, *_), v in zip(rows, vals): per[s] += v; h[0 if half else 1] += v
    print(f"{name:<34}{sum(vals):+8.1f}  half1 {h[0]:+7.1f} half2 {h[1]:+7.1f}  " + " ".join(f"{per[s]:+6.1f}" for s in order) + extra)
print(f"{'variant':<34}{'total':>8}  {'':>27}  per window: sep oct1 oct nov dec live")
report("baseline short (live)", [b[0] for b in B])
for lsl in (1.0, 2.0, 3.0):
    report(f"V1 hedge long TP+2 SL-{lsl}: long only", [v1(c, i, e, a, lsl) for _, _, c, i, e, a in rows])
for lsl in (1.0, 2.0, 3.0, 5.0):
    r = [v2(c, i, e, a, lsl) for _, _, c, i, e, a in rows]
    report(f"V2 long TP+2 SL-{lsl}, then short", [x[0] for x in r], f"   shorts opened {sum(x[1] for x in r)}")
for hours in (1, 3, 24):
    r = [v3(c, i, e, a, hours) for _, _, c, i, e, a in rows]
    report(f"V3 sell limit +2% for {hours}h", [x[0] for x in r], f"   filled {sum(x[1] for x in r)}")
# how often does price hit +2% before -2% from the signal anchor
up = sum(1 for _, _, c, i, e, a in rows if walk(c, i, 'L', e, e * 1.02, e * 0.98)[1] == 'tp')
print(f"\nprice reached +2% before -2%: {up} of {len(rows)} trades ({100*up/len(rows):.0f}%)")
