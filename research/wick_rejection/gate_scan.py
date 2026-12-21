"""Skip trades where feature < or > threshold; PnL change per half (TP +4.5, SL -13.3 USDT at $250 net)."""
import json, os, sys
HERE = os.path.dirname(os.path.abspath(__file__))
rows = json.load(open(os.path.join(HERE, sys.argv[1] if len(sys.argv) > 1 else "feat_rows.json")))
FIRST = {"base_sep", "base_oct1", "base_oct"}
TP, SL = 4.5, -13.3
feats = sys.argv[2].split(",") if len(sys.argv) > 2 else ["ret5", "ret3", "below_high", "hour_range", "btc1h", "prior3h", "min_since_high"]
def val(r): return TP if r["win"] else SL
for k in feats:
    vs = sorted({round(r[k], 2) for r in rows if r.get(k) is not None})
    qs = [vs[int(len(vs) * q)] for q in (0.1, 0.2, 0.3, 0.7, 0.8, 0.9)]
    print(f"== {k}")
    for q in qs:
        for side in ("<", ">"):
            if (side == "<") != (q <= vs[len(vs) // 2]): continue
            res = []
            for half in (True, False):
                rs = [r for r in rows if (r["run"] in FIRST) == half and r.get(k) is not None]
                skip = [r for r in rs if (r[k] < q if side == "<" else r[k] > q)]
                res.append((len(skip), sum(not r["win"] for r in skip), -sum(val(r) for r in skip)))
            (n1, s1, d1), (n2, s2, d2) = res
            print(f"  skip {k} {side} {q:7.2f}: half1 skip {n1:3d} ({s1} SL) {d1:+7.1f} | half2 skip {n2:3d} ({s2} SL) {d2:+7.1f}")
base = [sum(val(r) for r in rows if (r["run"] in FIRST) == h) for h in (True, False)]
print(f"baseline (approx): half1 {base[0]:+.1f}, half2 {base[1]:+.1f}")
