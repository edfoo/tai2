import asyncio, asyncpg, json, sys, os
sys.argv = ["x"]
from dotenv import dotenv_values
HERE = os.path.dirname(os.path.abspath(__file__)); sys.path.insert(0, HERE)
import importlib.util
spec = importlib.util.spec_from_file_location("features", os.path.join(HERE, "features.py"))
src = open(os.path.join(HERE, "features.py")).read().replace("\nmain()\n", "\n")
F = {"__file__": os.path.join(HERE, "features.py")}; exec(compile(src, "features", "exec"), F)
url = dotenv_values('/home/fisheagle/projects/tai2/.env')['DATABASE_URL']
async def rows():
    c = await asyncpg.connect(url); await c.execute("SET default_transaction_read_only = on")
    return await c.fetch("select timestamp,symbol,price,pnl from executed_trades where strategy='wick_rejection' and timestamp >= '2026-12-08' and pnl is not null order by timestamp")
rs = asyncio.run(rows())
H = 3600_000
lo = int(rs[0]['timestamp'].timestamp()*1000) - 30*H; hi = int(rs[-1]['timestamp'].timestamp()*1000) + H
btc = {c[0]: c[4] for c in F["candles"]("BTC-USDT-SWAP", "1H", lo, hi, H)}
out = []
for r in rs:
    ts = int(r['timestamp'].timestamp()*1000); ts58 = (ts // 60000) * 60000 - 60000
    t = dict(run="live", sym=r['symbol'], ts58=ts58, entry=float(r['price']), win=float(r['pnl']) > 0, mfe=0, mae=0)
    f = F["feats"](t, btc)
    if f: out.append(t | f)
json.dump(out, open(os.path.join(HERE, "feat_live.json"), "w"))
for t in out:
    print(f"{t['ts58']//1000} {t['sym']:<18} {'TP' if t['win'] else 'SL'} below_high {t['below_high']:.2f} ret5 {t['ret5']:+.2f} hour_range {t['hour_range']:.2f}")
