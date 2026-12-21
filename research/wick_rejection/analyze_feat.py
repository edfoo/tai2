"""TP vs SL per feature: medians, AUC (P(SL value > TP value)), stability across halves."""
import json, os, statistics as st
HERE = os.path.dirname(os.path.abspath(__file__))
rows = json.load(open(os.path.join(HERE, os.environ.get("ROWS", "feat_rows.json"))))
FIRST = {"base_sep", "base_oct1", "base_oct"}
skip = {"run", "sym", "ts58", "entry", "win", "mfe", "mae"}
keys = sorted({k for r in rows for k in r if k not in skip})

def auc(sl, tp):
    if not sl or not tp: return None
    n = 0.0
    for a in sl:
        for b in tp: n += 1 if a > b else 0.5 if a == b else 0
    return n / (len(sl) * len(tp))

def split(rs, k):
    sl = [r[k] for r in rs if not r["win"] and r.get(k) is not None]
    tp = [r[k] for r in rs if r["win"] and r.get(k) is not None]
    return sl, tp

h1 = [r for r in rows if r["run"] in FIRST]; h2 = [r for r in rows if r["run"] not in FIRST]
print(f"trades {len(rows)}: TP {sum(r['win'] for r in rows)}, SL {sum(not r['win'] for r in rows)}; "
      f"half1 {len(h1)} (SL {sum(not r['win'] for r in h1)}), half2 {len(h2)} (SL {sum(not r['win'] for r in h2)})")
out = []
for k in keys:
    sl, tp = split(rows, k)
    a = auc(sl, tp); a1 = auc(*split(h1, k)); a2 = auc(*split(h2, k))
    if None in (a, a1, a2): print("no data", k, len(sl), len(tp)); continue
    out.append((abs(a - 0.5), k, st.median(tp), st.median(sl), a, a1, a2))
print(f"{'feature':<16}{'TP med':>9}{'SL med':>9}{'AUC':>7}{'half1':>7}{'half2':>7}   (AUC>0.5: SL higher)")
for _, k, mt, ms, a, a1, a2 in sorted(out, reverse=True):
    flag = "  <- both halves" if (a1 - 0.5) * (a2 - 0.5) > 0 and min(abs(a1 - .5), abs(a2 - .5)) >= 0.08 else ""
    print(f"{k:<16}{mt:9.2f}{ms:9.2f}{a:7.2f}{a1:7.2f}{a2:7.2f}{flag}")
