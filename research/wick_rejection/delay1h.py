"""Postpone every WR entry by one hour: signal at HH:59 -> short at (HH+1):59,
TP 2.1 / SL 4.9 anchored on the price then. Optionally only for coins with <= 2
'larger green' 1H candles before the signal hour. 375 notional, 0.1% fees."""
import json, sys, random, time, statistics as st
R_DIR = __import__('os').path.dirname(__import__('os').path.abspath(__file__))
sys.path.insert(0, R_DIR)
from tmsim import candles as c1m, run_short, H
from features import candles as cbar
N, FEE = 375.0, 0.001
def usd(e, x): return N * ((e - x) / e - FEE)
tr = json.load(open(f'{R_DIR}/trades_in.json')); now = int(time.time()*1000)
M = {'baseline': 'nov', 'base_dec': 'dec', 'base_oct': 'oct', 'base_sep': 'sep', 'base_oct1': 'oct1'}
srcs = ['sep', 'oct1', 'oct', 'nov', 'dec', 'live']
R = []
for t in tr:
    sym, ets, entry, src = t[:4]; a = t[4] if len(t) > 4 else entry
    c = c1m(sym, ets - ets % 60000, min(ets + 50*H, now - 120000))
    i0 = next(i for i, r in enumerate(c) if r[0] >= ets)
    px, why, _ = run_short(c, i0, entry, 2.1, 4.9, 48*H, anchor=a)
    hour0 = (ets // H) * H
    j = next((i for i, r in enumerate(c) if r[0] >= hour0 + H + 59*60000), None)
    dp, dwhy = (None, None)
    if j is not None:
        dprice = c[j][1]
        x, dwhy, _ = run_short(c, j, dprice, 2.1, 4.9, 48*H)
        dp = usd(dprice, x)
        # how the delayed hour went: signal price -> price an hour later
        dmove = dprice / a - 1
    h1 = cbar(sym, "1H", hour0 - 72*H, hour0 - H, H)
    R.append(dict(sym=sym, src=M.get(src, src), base=usd(entry, px), why=why, d=dp, dwhy=dwhy, dmove=dmove, h1=h1))
R = [r for r in R if r['d'] is not None and len(r['h1']) >= 30]

def body(c): return (c[4] - c[1]) / c[1] * 100
def big_green(c, h1, mode):
    b = body(c)
    if b <= 0: return False
    if mode == '>=1%': return b >= 1
    if mode == '>=2%': return b >= 2
    med = st.median(abs(body(x)) for x in h1[-25:-1]) or 1e-9
    return b >= 2 * med               # '2x median body (24h)'
def streak(r, mode):
    n = 0
    for c in reversed(r['h1']):
        if big_green(c, r['h1'], mode): n += 1
        else: break
    return n
def count6(r, mode): return sum(big_green(c, r['h1'], mode) for c in r['h1'][-6:])

def table(name, vals):
    allv = [v for _, v in vals]
    random.seed(1); bs = sorted(sum(random.choice(allv) for _ in allv) for _ in range(4000))
    print(f"  {name:<40}" + "".join(f"{s}:{sum(v for s2, v in vals if s2 == s):+7.1f} " for s in srcs)
          + f"| n{len(allv):<3} {sum(allv):+7.1f}  CI [{bs[200]:+.0f},{bs[3800]:+.0f}]")

print(f"{len(R)} trades")
table("now (enter at :59 of the signal hour)", [(r['src'], r['base']) for r in R])
table("all postponed 1h", [(r['src'], r['d']) for r in R])
table("gain from postponing (paired)", [(r['src'], r['d'] - r['base']) for r in R])
w = lambda k, ws: sum(r[k] == ws for r in R)
print(f"  outcomes now: {w('why','tp')} TP / {w('why','sl')} SL; postponed: {w('dwhy','tp')} TP / {w('dwhy','sl')} SL")
mv = sorted(r['dmove'] for r in R)
print(f"  price 1h after the signal vs signal price: median {st.median(mv)*100:+.2f}%, up in {sum(m > 0 for m in mv)}/{len(mv)}")

print("\nNarrowed: postpone only coins with <= 2 larger green 1H candles before the signal hour, others enter as now")
for mode in ('>=1%', '>=2%', '2x median body'):
    for how, fn in (('in a row', streak), ('in last 6h', count6)):
        grp = [r for r in R if fn(r, mode) <= 2]
        rest = [r for r in R if fn(r, mode) > 2]
        print(f" big green = body {mode}, counted {how}: {len(grp)} coins <=2, {len(rest)} coins >2")
        table("   <=2 group: now", [(r['src'], r['base']) for r in grp])
        table("   <=2 group: postponed", [(r['src'], r['d']) for r in grp])
        if rest:
            table("   >2 group: now", [(r['src'], r['base']) for r in rest])
            table("   >2 group: postponed", [(r['src'], r['d']) for r in rest])
        table("   rule total (<=2 postponed, >2 now)", [(r['src'], r['d'] if fn(r, mode) <= 2 else r['base']) for r in R])
