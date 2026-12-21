"""Entry features for WR trades (backtest windows), TP vs SL comparison.
Data visible at entry = close of the HH:58 1m candle. Public OKX candles only."""
import csv, json, os, statistics as st, sys, time, urllib.request
from datetime import datetime, timezone
HERE = os.path.dirname(os.path.abspath(__file__)); C = os.path.join(HERE, "feat")
M, H = 60_000, 3_600_000
RUNS = ["base_sep", "base_oct1", "base_oct", "baseline", "base_dec", "parity_dec"]

def _get(url):
    for i in range(6):
        try:
            req = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0"})
            d = json.load(urllib.request.urlopen(req, timeout=20))
            if d.get("code") == "0": return d["data"]
        except Exception: pass
        time.sleep(1 + i * 2)
    raise RuntimeError(url)

def candles(inst, bar, start, end, step):
    fn = os.path.join(C, f"{inst}_{bar}_{start}_{end}.json")
    if os.path.exists(fn): return json.load(open(fn))
    out, after = {}, end + step
    while True:
        d = _get(f"https://www.okx.com/api/v5/market/history-candles?instId={inst}&bar={bar}&limit=100&after={after}")
        time.sleep(0.12)
        if not d: break
        for r in d: out[int(r[0])] = [int(r[0])] + [float(x) for x in r[1:6]] + [float(r[7] or 0)]
        after = int(d[-1][0])
        if after <= start: break
    rows = [out[k] for k in sorted(out) if start <= k <= end]  # ts o h l c vol volQuote
    json.dump(rows, open(fn, "w")); return rows

def trades():
    out = []
    for run in RUNS:
        for r in csv.DictReader(open(os.path.join(HERE, "runs", run, "trades.csv"))):
            if r["reason"] not in ("tp", "sl"): continue
            ts = int(datetime.strptime(r["entry_utc"], "%Y-%m-%d %H:%M").replace(tzinfo=timezone.utc).timestamp() * 1000)
            out.append(dict(run=run, sym=r["symbol"], ts58=ts, entry=float(r["entry"]), win=r["reason"] == "tp",
                            mfe=float(r["mfe_pct"]), mae=float(r["mae_pct"])))
    return out

def pct(a, b): return (a / b - 1) * 100 if b else None

def feats(t, btc):
    sym, ts58 = t["sym"], t["ts58"]
    asof = ts58 + M; hour0 = (asof // H) * H
    old0 = asof - H  # cache key of the first run
    m1 = [c for c in candles(sym, "1m", old0 - 3 * H, ts58, M) if c[0] >= hour0 - 3 * H]
    h1 = candles(sym, "1H", hour0 - 72 * H, hour0 - H, H)
    if len(h1) < 52 or len(m1) < 100: return None
    hr = [c for c in m1 if c[0] >= hour0]
    pre = [c for c in m1 if c[0] < hour0]
    p = hr[-1][4]; o = hr[0][1]; hi = max(c[2] for c in hr); lo = min(c[3] for c in hr)
    hi_idx = max(range(len(hr)), key=lambda i: hr[i][2])
    def ret(n): return pct(p, hr[-1 - n][4]) if len(hr) > n else None
    qv = lambda cs: sum(c[6] for c in cs)
    base = h1[-51:-3]; recent = h1[-3:]
    base_v = st.median(c[6] for c in base)
    rng = lambda c: pct(c[2], c[3])
    base_rng = st.median(rng(c) for c in base)
    body = lambda c: abs(c[4] - c[1])
    avg_body = st.mean(body(c) for c in h1[-8:]) or 1e-12
    r1m = [pct(c[4], c[1]) for c in hr]
    vol_last5 = qv(hr[-5:]) / 5; vol_hour = qv(hr) / len(hr)
    hi24 = max(c[2] for c in h1[-24:]); hi72 = max(c[2] for c in h1)
    bnow = btc.get(hour0 - H); b = btc.get(hour0 - 2 * H); b24 = btc.get(hour0 - 25 * H)
    green6 = sum(1 for c in h1[-6:] if c[4] > c[1])
    return dict(
        candle_pct=pct(p, o), hour_range=pct(hi, lo), below_high=pct(hi, p),
        offset=(hi - p) / (hi - lo) * 100 if hi > lo else 0,
        body_x=body({1: o, 4: p} | {0: 0}) / avg_body if False else abs(p - o) / avg_body,
        ret1=ret(1), ret3=ret(3), ret5=ret(5), ret10=ret(10),
        min_since_high=len(hr) - 1 - hi_idx, high_minute=hi_idx,
        vol_last5_x=vol_last5 / vol_hour if vol_hour else None,
        vol_last15_x=(qv(hr[-15:]) / 15) / vol_hour if vol_hour else None,
        hour_vol_x=qv(hr) * 60 / len(hr) / base_v if base_v else None,
        recent_vol_x=st.mean(c[6] for c in recent) / base_v if base_v else None,
        base_vol_k=base_v / 1000, hour_range_x=pct(hi, lo) / base_rng if base_rng else None,
        max_1m_pct=max(r1m), green_last10=sum(1 for c in hr[-10:] if c[4] > c[1]),
        vola_1m=st.pstdev(r1m), vola_pre=st.pstdev([pct(c[4], c[1]) for c in pre]) if len(pre) > 30 else None,
        prior1h=pct(h1[-1][4], h1[-1][1]), prior3h=pct(h1[-1][4], h1[-3][1]), prior24h=pct(h1[-1][4], h1[-24][1]),
        green6=green6, dist_hi24=pct(hi24, p), dist_hi72=pct(hi72, p), new_hi24=int(hi >= hi24), new_hi72=int(hi >= hi72),
        btc1h=pct(bnow, b) if b and bnow else None, btc24h=pct(bnow, b24) if b24 and bnow else None,
        hour_utc=datetime.fromtimestamp(asof / 1000, timezone.utc).hour,
        weekday=datetime.fromtimestamp(asof / 1000, timezone.utc).weekday(),
    )

def main():
    ts = trades()
    lo = min(t["ts58"] for t in ts) - 30 * H; hi = max(t["ts58"] for t in ts) + H
    btc = {c[0]: c[4] for c in candles("BTC-USDT-SWAP", "1H", lo, hi, H)}
    rows = []
    for i, t in enumerate(ts):
        try: f = feats(t, btc)
        except Exception as e: print("skip", t["sym"], e, file=sys.stderr); f = None
        if f: rows.append(t | f)
        if i % 25 == 0: print(i, len(ts), file=sys.stderr)
    json.dump(rows, open(os.path.join(HERE, "feat_rows.json"), "w"))
    print(len(rows), "of", len(ts))
main()
