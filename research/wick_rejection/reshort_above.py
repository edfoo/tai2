"""Re-short a stopped-out WR trade at HH:59 of the stop hour, only if the price
then is still above the original stop price. Base trades TP 2.1 / SL 4.9 anchored
on the signal price; 375 notional, 0.1% round-trip fee."""
import json, sys, random, time
R_DIR = __import__('os').path.dirname(__import__('os').path.abspath(__file__))
sys.path.insert(0, R_DIR)
from tmsim import candles, run_short, H
N, FEE = 375.0, 0.001
def usd(e, x): return N * ((e - x) / e - FEE)
tr = json.load(open(f'{R_DIR}/trades_in.json')); now = int(time.time()*1000)
M = {'baseline': 'nov', 'base_dec': 'dec', 'base_oct': 'oct', 'base_sep': 'sep', 'base_oct1': 'oct1'}
srcs = ['sep', 'oct1', 'oct', 'nov', 'dec', 'live']
R = []
for t in tr:
    sym, ets, entry, src = t[:4]; a = t[4] if len(t) > 4 else entry
    c = candles(sym, ets - ets % 60000, min(ets + 50*H, now - 120000))
    i0 = next(i for i, r in enumerate(c) if r[0] >= ets)
    px, why, bi = run_short(c, i0, entry, 2.1, 4.9, 48*H, anchor=a)
    R.append(dict(sym=sym, src=M.get(src, src), c=c, e=entry, a=a, base=usd(entry, px), why=why, bi=bi))

def reentry_point(c, stop_idx):
    """Index of the HH:59 candle in the hour of stop_idx (next hour if the stop hit at :59)."""
    ts = c[stop_idx][0]; hour = ts - ts % H
    if ts >= hour + 59*60000: hour += H
    return next((i for i in range(stop_idx + 1, len(c)) if c[i][0] >= hour + 59*60000), None)

def sim(r, tp, sl, cond, chain=False):
    """PnL of the re-entries for one stopped trade. cond: 'above' | 'below' | 'any'."""
    c, bi, stop_px, tot, legs = r['c'], r['bi'], r['a'] * 1.049, 0.0, []
    while True:
        j = reentry_point(c, bi)
        if j is None: break
        rp = c[j][1]  # price at the :59 decision (~59:00–59:25)
        ok = {'above': rp > stop_px, 'below': rp <= stop_px, 'any': True}[cond]
        if not ok: break
        px, why, bi = run_short(c, j, rp, tp, sl, 24*H)
        tot += usd(rp, px); legs.append((rp / stop_px - 1, why, usd(rp, px)))
        if not (chain and why == 'sl'): break
        stop_px = rp * (1 + sl/100)
    return tot, legs

def table(name, vals):
    per = {s: [v for s2, v in vals if s2 == s] for s in srcs}
    allv = [v for _, v in vals]
    random.seed(1); bs = sorted(sum(random.choice(allv) for _ in allv) for _ in range(4000)) if allv else [0]*4000
    print(f"  {name:<30}" + "".join(f"{s}:{sum(per[s]):+7.1f} " for s in srcs)
          + f"| n{len(allv):<3} total {sum(allv):+7.1f}  90%CI [{bs[200]:+.0f},{bs[3800]:+.0f}]")

stops = [r for r in R if r['why'] == 'sl']
print(f"BASE {len(R)} trades, {sum(r['why']=='tp' for r in R)} TP / {len(stops)} SL, net {sum(r['base'] for r in R):+.1f}")
table('baseline', [(r['src'], r['base']) for r in R])
print("\nHow many stop-outs are still above the stop at HH:59?")
for cond in ('above', 'below'):
    n = sum(1 for r in stops if (j := reentry_point(r['c'], r['bi'])) is not None and
            ({'above': r['c'][j][1] > r['a']*1.049, 'below': r['c'][j][1] <= r['a']*1.049}[cond]))
    print(f"  {cond}: {n}")
print("\nRe-entry PnL only (added on top of baseline):")
for tp, sl in [(2.1, 4.9), (2, 2), (3, 3), (3, 2), (4, 3), (5, 3), (5, 5), (8, 3)]:
    print(f" TP {tp} / SL {sl}")
    for cond in ('above', 'below', 'any'):
        vals = [(r['src'], v) for r in stops for v, legs in [sim(r, tp, sl, cond)] if legs]
        table(f"{cond}", vals)
    vals = [(r['src'], v) for r in stops for v, legs in [sim(r, tp, sl, 'above', chain=True)] if legs]
    table("above, chained", vals)
print("\nDetail, rule = above, TP 2.1 / SL 4.9:")
for r in stops:
    v, legs = sim(r, 2.1, 4.9, 'above', chain=True)
    if legs:
        print(f"  {r['src']:<5} {r['sym']:<22} " + "  ".join(f"[{d*100:+.1f}% vs stop → {w} {p:+.1f}]" for d, w, p in legs))
