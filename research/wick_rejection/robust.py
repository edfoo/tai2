import json, sys, random, time
sys.path.insert(0, sys.argv[1])
from tmsim import candles, run_short, usdt, H
tr = json.load(open('trades_in.json')); now = int(time.time()*1000)
R = []
for t in tr:
    sym, ets, entry, src = t[:4]; a = t[4] if len(t) > 4 else entry
    src = {'baseline': 'nov', 'base_dec': 'dec', 'base_oct': 'oct', 'base_sep': 'sep', 'base_oct1': 'oct1'}.get(src, src)
    c = candles(sym, ets - ets % 60000, min(ets + 50*H, now - 120000))
    i0 = next(i for i, r in enumerate(c) if r[0] >= ets)
    px, why, bi = run_short(c, i0, entry, 2.0, 5.0, 48*H, anchor=a)
    R.append(dict(src=src, c=c, i0=i0, e=entry, a=a, base=usdt(entry, px), why=why, bi=bi))
srcs = ['sep', 'oct1', 'oct', 'nov', 'dec', 'live']
def table(name, fn, rows):
    per = {s: [fn(r) for r in rows if r['src'] == s] for s in srcs}
    allv = [v for s in srcs for v in per[s]]
    random.seed(1); bs = sorted(sum(random.choice(allv) for _ in allv) for _ in range(4000))
    print(f"  {name:<34}" + "".join(f"{s}:{sum(per[s]):+7.1f}(n{len(per[s])}) " for s in srcs)
          + f"| total {sum(allv):+7.1f}  90%CI [{bs[200]:+.0f},{bs[3800]:+.0f}]")
print("BASELINE per window (fixed 2%/5%)")
table("baseline", lambda r: r['base'], R)
stops = [r for r in R if r['why'] == 'sl']
def reentry(tp, sl):
    def f(r):
        c, bi = r['c'], r['bi']; hour = c[bi][0] - c[bi][0] % H
        j = next(i for i in range(bi, len(c)) if c[i][0] >= hour + 59*60000)
        rp = c[j][1] if c[j][0] > c[bi][0] else c[j][4]; jj = j if c[j][0] > c[bi][0] else j + 1
        px, _, _ = run_short(c, jj, rp, tp, sl, 24*H); return usdt(rp, px)
    return f
print(f"\nIDEA 1 re-entry after {len(stops)} stop-outs (net of the re-entry trades only)")
for tp, sl in [(2,2),(3,2),(3,3),(4,3),(5,2),(5,3),(6,3),(8,3),(5,5)]:
    table(f"TP {tp}% / SL {sl}%", reentry(tp, sl), stops)
def trail(dist, lock, half):
    def f(r):
        px, why, _ = run_short(r['c'], r['i0'], r['e'], None, 5.0, 24*H, trail=(2.0, dist, lock), anchor=r['a'])
        v = (usdt(r['e'], r['a']*0.98, .5) + usdt(r['e'], px, .5)) if half and why != 'sl' else usdt(r['e'], px)
        return v - r['base']
    return f
print("\nIDEA 2 trailing after -2% — GAIN vs baseline")
for d, l, h in [(0.5,1.0,False),(0.5,1.0,True),(1.0,1.5,False),(1.0,1.5,True),(2.0,1.0,True)]:
    table(f"trail {d}% lock {l}% {'half@2%' if h else 'full'}", trail(d, l, h), R)
print("\n  same, with 0.15% extra slippage on every trailing exit:")
def trail_slip(dist, lock, half, slip=0.0015):
    g = trail(dist, lock, half)
    def f(r):
        px, why, _ = run_short(r['c'], r['i0'], r['e'], None, 5.0, 24*H, trail=(2.0, dist, lock), anchor=r['a'])
        return g(r) - (250*slip*(0.5 if half else 1) if why == 'trail' else 0)
    return f
for d, l, h in [(0.5,1.0,False),(0.5,1.0,True)]:
    table(f"trail {d}% lock {l}% {'half@2%' if h else 'full'} +slip", trail_slip(d, l, h), R)
