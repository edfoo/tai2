"""After a WR stop-out: how far does price keep going, and does a LONG pay,
split by how soon after the :59 entry the stop hit. Base TP 2.1 / SL 4.9 on the
signal price. Long entry = close of the 1m candle in which the stop hit."""
import json, sys, random, time, statistics as st
R_DIR = __import__('os').path.dirname(__import__('os').path.abspath(__file__))
sys.path.insert(0, R_DIR)
from tmsim import candles, run_short, H
N, FEE = 375.0, 0.001
tr = json.load(open(f'{R_DIR}/trades_in.json')); now = int(time.time()*1000)
M = {'baseline': 'nov', 'base_dec': 'dec', 'base_oct': 'oct', 'base_sep': 'sep', 'base_oct1': 'oct1'}
S = []
for t in tr:
    sym, ets, entry, src = t[:4]; a = t[4] if len(t) > 4 else entry
    c = candles(sym, ets - ets % 60000, min(ets + 50*H, now - 120000))
    i0 = next(i for i, r in enumerate(c) if r[0] >= ets)
    px, why, bi = run_short(c, i0, entry, 2.1, 4.9, 48*H, anchor=a)
    if why == 'sl':
        hour0 = ets - ets % H + H          # the HH:00 right after the :59 entry
        S.append(dict(sym=sym, src=M.get(src, src), c=c, bi=bi, min=(c[bi][0] - hour0) / 60000, e=c[bi][4], stop=a*1.049))

def run_long(c, i, e, tp, sl, tmo):
    t_end = c[i][0] + tmo
    for k in range(i + 1, len(c)):
        ts, o, h, l, cl = c[k]
        if ts >= t_end: return o, 'tmo'
        if l <= e * (1 - sl/100): return min(o, e * (1 - sl/100)), 'sl'
        if h >= e * (1 + tp/100): return e * (1 + tp/100), 'tp'
    return c[-1][4], 'open'

def lpnl(e, x): return N * ((x - e) / e - FEE)

def bucket(m):
    return '0-5 min' if m < 5 else '5-10 min' if m < 10 else '10-60 min' if m < 60 else 'later'
B = ['0-5 min', '5-10 min', '10-60 min', 'later']
print(f"{len(S)} stop-outs; minutes after HH:00 when the stop hit:")
for b in B: print(f"  {b:<10} {sum(bucket(s['min']) == b for s in S)}")

print("\nAfter the stop (from the close of the stop candle): median / share of cases")
print(f"  {'group':<10} {'n':>3} | {'max up 1h':>9} {'max up 4h':>9} {'max up 24h':>10} | {'down first':>10} | {'+2% before -2%':>14} {'+3% before -3%':>14} | {'4h later':>8}")
for g in B + ['ALL']:
    ss = [s for s in S if g == 'ALL' or bucket(s['min']) == g]
    if not ss: continue
    up = {w: [max(x[2] for x in s['c'][s['bi']+1:s['bi']+1+w]) / s['e'] - 1 for s in ss if len(s['c']) > s['bi']+w] for w in (60, 240, 1440)}
    dn = [min(x[3] for x in s['c'][s['bi']+1:s['bi']+241]) / s['e'] - 1 for s in ss]
    after4 = [s['c'][s['bi']+240][4] / s['e'] - 1 for s in ss if len(s['c']) > s['bi']+240]
    r2 = sum(run_long(s['c'], s['bi'], s['e'], 2, 2, 24*H)[1] == 'tp' for s in ss) / len(ss)
    r3 = sum(run_long(s['c'], s['bi'], s['e'], 3, 3, 24*H)[1] == 'tp' for s in ss) / len(ss)
    md = lambda v: f"{st.median(v)*100:+.1f}%"
    print(f"  {g:<10} {len(ss):>3} | {md(up[60]):>9} {md(up[240]):>9} {md(up[1440]):>10} | {md(dn):>10} | {r2*100:>13.0f}% {r3*100:>13.0f}% | {md(after4):>8}")

srcs = ['sep', 'oct1', 'oct', 'nov', 'dec', 'live']
def table(name, vals):
    allv = [v for _, v in vals]
    if not allv: return
    random.seed(1); bs = sorted(sum(random.choice(allv) for _ in allv) for _ in range(4000))
    w = sum(v > 0 for v in allv)
    print(f"  {name:<26}" + "".join(f"{s}:{sum(v for s2, v in vals if s2 == s):+6.1f} " for s in srcs)
          + f"| {w}/{len(allv)} won, total {sum(allv):+7.1f}  90%CI [{bs[200]:+.0f},{bs[3800]:+.0f}]")
print("\nLONG at the stop, PnL of the long only (375 notional, fees in, 24h timeout):")
for x in (5, 10, 60, 10**9):
    ss = [s for s in S if s['min'] < x]
    print(f" stopped within {('%d min' % x) if x < 10**9 else 'any time'} (n={len(ss)})")
    for tp, sl in [(2, 2), (3, 3), (4, 2), (5, 3), (5, 5), (8, 4), (2.1, 4.9)]:
        table(f"TP {tp} / SL {sl}", [(s['src'], lpnl(s['e'], run_long(s['c'], s['bi'], s['e'], tp, sl, 24*H)[0])) for s in ss])
print("\nDetail, stops within 10 min: minute, max up 1h / 4h, max down 4h")
for s in sorted(S, key=lambda s: s['min']):
    if s['min'] >= 10: break
    c, i, e = s['c'], s['bi'], s['e']
    u1 = max(x[2] for x in c[i+1:i+61]) / e - 1; u4 = max(x[2] for x in c[i+1:i+241]) / e - 1; d4 = min(x[3] for x in c[i+1:i+241]) / e - 1
    print(f"  {s['src']:<5} {s['sym']:<22} {s['min']:>4.0f}m  up {u1*100:+5.1f}% / {u4*100:+5.1f}%  down {d4*100:+5.1f}%")
