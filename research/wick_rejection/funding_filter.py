"""Funding filter study for WR: skip an entry when a funding settlement falls at
the top of the entry hour and the rate (known before settlement) is below -thr.
Uses backtest trades.csv (pnl net of fees + funding) and OKX funding history."""
import csv, json, os, sys, time, urllib.request, glob
from datetime import datetime, timezone
HERE = os.path.dirname(os.path.abspath(__file__)); FD = os.path.join(HERE, 'fund')
H = 3600_000
def _get(url):
    for i in range(5):
        try:
            return json.load(urllib.request.urlopen(urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0"}), timeout=20))["data"]
        except Exception:
            time.sleep(2 + 2 * i)
    raise RuntimeError(url)
def funding(sym, start, end):
    fn = os.path.join(FD, f"{sym}.json")
    have = json.load(open(fn)) if os.path.exists(fn) else {}
    if have and min(map(int, have)) <= start and max(map(int, have)) >= end - 8 * H:
        return {int(k): v for k, v in have.items()}
    out, after = {}, end + 9 * H
    while True:
        d = _get(f"https://www.okx.com/api/v5/public/funding-rate-history?instId={sym}&limit=100&after={after}")
        if not d: break
        for r in d: out[int(r['fundingTime'])] = float(r['realizedRate'])
        after = int(d[-1]['fundingTime'])
        if after <= start - 9 * H: break
        time.sleep(0.2)
    have.update({str(k): v for k, v in out.items()}); json.dump(have, open(fn, 'w'))
    return {int(k): v for k, v in have.items()}
runs = sys.argv[1:]
rows = []
for d in runs:
    for t in csv.DictReader(open(os.path.join(HERE, 'runs', d, 'trades.csv'))):
        ets = int(datetime.fromisoformat(t['entry_utc']).replace(tzinfo=timezone.utc).timestamp() * 1000) + 60000
        settle = ets - ets % H + H              # top of the next hour
        hold = float(t['hold_min']) * 60000
        f = funding(t['symbol'], ets - 2 * H, ets + 2 * H)
        rate = f.get(settle)                     # None = no settlement at that hour
        rows.append(dict(src=d, sym=t['symbol'], ets=ets, pnl=float(t['pnl']) - float(t['fees']) - float(t['funding']), fund=float(t['funding']), reason=t['reason'],
                         rate=rate, crosses=hold > (settle - ets), notional=float(t['size']) * float(t['entry'])))
n_set = sum(r['rate'] is not None for r in rows)
print(f"{len(rows)} trades; {n_set} have a funding settlement at the top of the entry hour; "
      f"{sum(r['rate'] is not None and r['crosses'] for r in rows)} of those were still open at it")
print(f"backtest funding total {sum(r['fund'] for r in rows):+.2f}, worst single {min(r['fund'] for r in rows):+.2f}")
neg = sorted([r for r in rows if r['rate'] is not None], key=lambda r: r['rate'])[:15]
print("\nmost negative top-of-hour rates:")
for r in neg:
    print(f"  {r['src']:<11} {r['sym']:<22} {datetime.fromtimestamp(r['ets']/1000, timezone.utc):%m-%d %H:%M} rate {r['rate']*100:+.3f}%  {r['reason']:<4} pnl {r['pnl']:+.2f} (funding {r['fund']:+.2f}) open-at-settle={r['crosses']}")
print("\n thr     skipped  (TP/SL)   pnl of skipped   net change")
for thr in (0.05, 0.1, 0.2, 0.3, 0.5, 1.0):
    sk = [r for r in rows if r['rate'] is not None and r['rate'] * 100 < -thr]
    print(f" -{thr:<5}% {len(sk):>5}   ({sum(r['reason']=='tp' for r in sk)}/{sum(r['reason']=='sl' for r in sk)})   {sum(r['pnl'] for r in sk):+9.2f}   {-sum(r['pnl'] for r in sk):+8.2f}")
