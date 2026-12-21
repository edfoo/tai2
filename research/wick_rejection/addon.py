import json, random
exec(open('longfirst.py').read().split('rows = []')[0])
rows = []
for half, sym, ets, e, a, c in T:
    i = next(k for k, r in enumerate(c) if r[0] >= ets); rows.append((half, src_of[ets], sym, c, i, e, a))
def trade(c, i, e, a, mode):
    """Returns (base_pnl, addon_pnl, filled, base_why)."""
    sl, tp = a * 1.05, a * 0.98; lim = a * 1.02
    if mode == 'A':   atp, asl = lim * 0.98, lim * 1.05
    elif mode == 'B': atp, asl = tp, sl
    else:             atp, asl = a, sl
    bx = bw = None; fill = None; ax = None
    end = min(len(c), i + 48 * 60)
    for j in range(i, end):
        ts, o, h, l, cl = c[j]
        if bx is None and fill is None and h >= lim:
            fill = j
            if h >= asl: ax = max(o, asl)          # same-candle stop on the add-on (conservative)
        elif fill is not None and ax is None:
            if h >= asl: ax = max(o, asl)
            elif l <= atp: ax = atp
        if bx is None:
            if h >= sl: bx, bw = max(o, sl), 'sl'
            elif l <= tp: bx, bw = tp, 'tp'
        if bx is not None and (fill is None or ax is not None): break
        if bx is not None and mode == 'B' and fill is not None and ax is None: ax = bx; break
    if bx is None: bx, bw = c[end - 1][4], 'to'
    if fill is not None and ax is None: ax = c[end - 1][4]
    return pnl('S', e, bx), (pnl('S', lim, ax) if fill is not None else 0.0), fill is not None, bw
for mode in ('A', 'B', 'C'):
    res = [trade(c, i, e, a, mode) for *_, c, i, e, a in rows]
    per = defaultdict(float); h = [0, 0]
    for r, x in zip(rows, res): per[r[1]] += x[1]; h[0 if r[0] else 1] += x[1]
    add = [x[1] for x in res]; tot_b = sum(x[0] for x in res)
    on_sl = [x[1] for x in res if x[3] == 'sl']; on_tp = [x[1] for x in res if x[3] == 'tp' and x[2]]
    random.seed(1); bs = sorted(sum(random.choice(add) for _ in add) for _ in range(5000))
    print(f"== {mode}: add-on filled {sum(x[2] for x in res)} of {len(res)}; add-on total {sum(add):+.1f} "
          f"(half1 {h[0]:+.1f}, half2 {h[1]:+.1f}; 90% CI {bs[250]:+.1f}..{bs[4750]:+.1f})")
    print("   per window: " + " ".join(f"{s.replace('base_','')} {per[s]:+.1f}" for s in order))
    print(f"   on the {len(on_sl)} stop-out signals add-on adds {sum(on_sl):+.1f} (avg {sum(on_sl)/len(on_sl):+.1f}); "
          f"on {len(on_tp)} filled TP signals {sum(on_tp):+.1f}")
    # worst single signal & max drawdown of the combined sequence
    comb = [x[0] + x[1] for x in res]
    eq = pk = dd = 0.0
    for v in comb: eq += v; pk = max(pk, eq); dd = min(dd, eq - pk)
    eqb = pkb = ddb = 0.0
    for x in res: eqb += x[0]; pkb = max(pkb, eqb); ddb = min(ddb, eqb - pkb)
    print(f"   combined {sum(comb):+.1f} vs base {tot_b:+.1f}; worst signal {min(comb):+.1f} vs {min(x[0] for x in res):+.1f}; "
          f"max drawdown {dd:.1f} vs {ddb:.1f}")
