import sys; sys.path.insert(0, sys.argv[1])
from after import candles, ts, T
from datetime import datetime, timezone
for inst,entry,sl,e,x in T:
    c=candles(inst, ts(e), ts(x)+3*3600_000)
    hit=next(k for k,v in c if v[1]>=sl)
    f=lambda k: datetime.fromtimestamp(k/1000,timezone.utc).strftime('%m-%d %H:%M')
    print(f"\n{inst} SL={sl} first touched {f(hit)}")
    for k,v in c:
        if hit-2*60000<=k<=hit+60*60000 and (k-hit)%(5*60000)==0 or k==hit:
            print(f"  {f(k)} o={v[0]:.6g} h={v[1]:.6g} l={v[2]:.6g} c={v[3]:.6g}")
