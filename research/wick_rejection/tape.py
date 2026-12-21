"""Public trade tape for the 5 min before each WR entry (HH:54:00-HH:59:00); footprint features."""
import json, os, sys, time, urllib.request
HERE = os.path.dirname(os.path.abspath(__file__)); C = os.path.join(HERE, "tape"); os.makedirs(C, exist_ok=True)
M = 60_000; WIN = 5 * M; MAX_PAGES = 80

def _get(url):
    for i in range(6):
        try:
            req = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0"})
            d = json.load(urllib.request.urlopen(req, timeout=20))
            if d.get("code") == "0": return d["data"]
            if d.get("code") == "50011": time.sleep(2); continue
        except Exception: pass
        time.sleep(1 + i * 2)
    raise RuntimeError(url)

def tape(sym, start, end):
    fn = os.path.join(C, f"{sym}_{start}_{end}.json")
    if os.path.exists(fn): return json.load(open(fn))
    seen, rows, cur, pages, trunc = set(), [], end, 0, False
    while True:
        d = _get(f"https://www.okx.com/api/v5/market/history-trades?instId={sym}&type=2&after={cur}&limit=100")
        pages += 1; time.sleep(0.11)
        if not d: break
        for t in d:
            if t["tradeId"] in seen: continue
            seen.add(t["tradeId"]); ts = int(t["ts"])
            if start <= ts < end: rows.append([ts, float(t["px"]), float(t["sz"]), 1 if t["side"] == "buy" else -1])
        oldest = min(int(t["ts"]) for t in d)
        if oldest < start: break
        if pages >= MAX_PAGES: trunc = True; break
        cur = oldest + 1 if oldest + 1 < cur else oldest
        if len(d) < 100: break
    out = {"rows": sorted(rows), "trunc": trunc}
    json.dump(out, open(fn, "w")); return out

def feats(tp, asof):
    rows, start = tp["rows"], asof - WIN
    if tp["trunc"]:
        start = rows[0][0] if rows else asof
    if not rows: return None
    def bs(a):
        sel = [r for r in rows if r[0] >= a]
        tot = sum(r[1] * r[2] for r in sel)
        return (sum(r[1] * r[2] for r in sel if r[3] > 0) / tot) if tot else None
    n60 = sum(1 for r in rows if r[0] >= asof - M)
    span_prior = max(1, (asof - M - start) / M)
    nprior = sum(1 for r in rows if r[0] < asof - M)
    notional = [r[1] * r[2] for r in rows]
    big = sorted(notional)[int(len(notional) * 0.95)] if len(notional) > 20 else None
    bigb = [r for r, n in zip(rows, notional) if big and n >= big]
    hi = max(rows, key=lambda r: r[1])
    last = rows[-1][1]
    vw = sum(r[1] * r[1] * r[2] for r in rows) / sum(r[1] * r[2] for r in rows)
    return dict(
        t_buy60=bs(asof - M), t_buy30=bs(asof - 30_000), t_buy300=bs(start) if not tp["trunc"] else None,
        t_rate_x=(n60 / (nprior / span_prior)) if nprior else None,
        t_big_buy=(sum(1 for r in bigb if r[3] > 0) / len(bigb)) if bigb else None,
        t_secs_hi=(asof - hi[0]) / 1000, t_vs_vwap=(last / vw - 1) * 100,
        t_trades60=n60,
    )

if __name__ == "__main__":
    rows = json.load(open(os.path.join(HERE, "feat_rows.json")))
    from concurrent.futures import ThreadPoolExecutor
    def job(r):
        asof = r["ts58"] + M
        try: return r, tape(r["sym"], asof - WIN, asof)
        except Exception as e: print("fail", r["sym"], e, file=sys.stderr, flush=True); return r, None
    n = 0
    with ThreadPoolExecutor(6) as ex:
        for i, (r, tp) in enumerate(ex.map(job, rows)):
            if tp is None: continue
            f = feats(tp, r["ts58"] + M)
            if f: r.update(f); n += 1
            if i % 20 == 0: print(i, len(rows), file=sys.stderr, flush=True)
    json.dump(rows, open(os.path.join(HERE, "feat_rows_tape.json"), "w"))
    print(n, "with tape of", len(rows))
