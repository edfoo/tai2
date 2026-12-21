import csv,sys,os
S=sys.argv[1]; runs=[r for r in ['baseline','stop6','stop7','close5_bs10'] if os.path.exists(f'{S}/runs/{r}/trades.csv')]
D={r:{(t['symbol'],t['entry_utc']):t for t in csv.DictReader(open(f'{S}/runs/{r}/trades.csv'))} for r in runs}
keys=sorted(set().union(*[d.keys() for d in D.values()]),key=lambda k:k[1])
print('trade'.ljust(40),*[r.rjust(22) for r in runs])
for k in keys:
    row=[D[r].get(k) for r in runs]
    if all(x and x['reason']=='tp' for x in row): continue
    print(f'{k[1]} {k[0][:22]}'.ljust(40),*[(f"{x['reason']} {float(x['pnl']):+.2f}" if x else '-').rjust(22) for x in row])
