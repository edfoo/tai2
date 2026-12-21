import json, time, sys
from datetime import datetime, timezone
import tmsim
from tmsim import candles, run_short, H
tmsim.NOTIONAL = 375.0
from tmsim import usdt
f = lambda t: datetime.fromtimestamp(t, timezone.utc).strftime('%m-%d %H:%M')
now = int(time.time() * 1000)
rows = [json.loads(l) for l in open('/home/fisheagle/projects/tai2/logs/wr_shadow.jsonl')]
combos = [(2, 2), (3, 3), (5, 3), (8, 3), (2, 5)]
tot = {c: 0.0 for c in combos}
for r in rows:
    rts = int(r['reentry_ts'] * 1000); rp = r['reentry_price']
    c = candles(r['symbol'], rts // 60000 * 60000, min(rts + 25 * H, now - 120000))
    i0 = next(i for i, x in enumerate(c) if x[0] > rts)
    w = c[i0:i0 + 24 * 60]
    hi = max(x[2] for x in w) / rp - 1; lo = min(x[3] for x in w) / rp - 1
    print(f"{r['symbol']:<20} entry {f(r['orig_entry_ts'])} @ {r['orig_entry']:.6g}  stop {f(r['stop_detected_ts'])}  re-short {f(r['reentry_ts'])} @ {rp:.6g} ({(rp/r['orig_entry']-1)*100:+.1f}% vs entry)  data {len(w)/60:.1f}h: up {hi*100:+.1f}% / down {lo*100:+.1f}%")
    out = []
    for tp, sl in combos:
        px, why, i = run_short(c, i0, rp, tp, sl, 24 * H)
        v = usdt(rp, px); tot[(tp, sl)] += v
        out.append(f"TP{tp}/SL{sl}: {why} {v:+.1f}" + (f" @{f(c[i][0]/1000)}" if why in ('tp', 'sl') else ''))
    print('    ' + ' | '.join(out))
print('TOTAL (375 notional each): ' + ' | '.join(f"TP{tp}/SL{sl} {v:+.1f}" for (tp, sl), v in tot.items()))
