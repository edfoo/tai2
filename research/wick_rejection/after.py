import json, time, urllib.request
from datetime import datetime, timezone, timedelta
def ts(s): return int(datetime.fromisoformat(s).replace(tzinfo=timezone.utc).timestamp()*1000)
def candles(inst, start, end, bar='1m'):
    out={}; after=end+60000
    while True:
        u=f"https://www.okx.com/api/v5/market/history-candles?instId={inst}&bar={bar}&limit=100&after={after}"
        d=json.load(urllib.request.urlopen(urllib.request.Request(u,headers={"User-Agent":"Mozilla/5.0"})))['data']
        if not d: break
        for r in d: out[int(r[0])]=[float(x) for x in r[1:5]]
        after=int(d[-1][0])
        if after<=start: break
        time.sleep(0.15)
    return sorted((k,v) for k,v in out.items() if start<=k<=end)
T=[("UVXY-USDT-SWAP",20.79,21.81,"2026-12-07 15:59","2026-12-07 16:41"),
   ("RLS-USDT-SWAP",0.000913,0.000963,"2026-12-08 21:59","2026-12-08 22:12"),
   ("PROS-USDT-SWAP",0.6258,0.6571,"2026-12-09 09:59","2026-12-09 10:27")]
now=int(time.time()*1000)
for inst,entry,sl,e,x in T:
    ex=ts(x); c=candles(inst, ts(e), min(ex+24*3600_000, now))
    pre=[v for k,v in c if k<ex]; post=[(k,v) for k,v in c if k>=ex]
    hi_pre=max(v[1] for v in pre)
    print(f"\n{inst} entry={entry} sl={sl} exit~{x}  max high before stop={hi_pre}")
    for h in [0.5,1,2,4,8,12,24]:
        w=[v for k,v in post if k<ex+h*3600_000]
        if not w or post[-1][0] < ex+h*3600_000-120000 and h>0.5 and len(w)==len(post): 
            if not w: continue
        lo=min(v[2] for v in w); hi=max(v[1] for v in w); last=w[-1][3]
        print(f"  +{h:>4}h: high={hi:.6g} ({(hi/sl-1)*100:+.1f}% vs SL) low={lo:.6g} ({(lo/sl-1)*100:+.1f}% vs SL, {(lo/entry-1)*100:+.1f}% vs entry) close={last:.6g}")
    print("  data until", datetime.fromtimestamp(post[-1][0]/1000, timezone.utc))
