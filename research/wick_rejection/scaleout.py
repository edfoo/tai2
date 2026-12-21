import json,glob
NOT,FEE=250.0,0.001
tr=json.load(open('trades_in.json'))
data=[]
for t in tr:
    sym,ets,entry,src=t[:4]; a=t[4] if len(t)>4 else entry
    f=[g for g in glob.glob(f'c1m/{sym}_*.json') if int(g.split('_')[1])<=ets<=int(g.split('_')[1])+70000][0]
    data.append((entry,a,[r for r in json.load(open(f)) if r[0]>=ets]))
def sim(entry,a,c,tp1,tp2,frac1,be_off,hold_h):
    """short: frac1 off at tp1; rest targets tp2 with stop moved to entry*(1-be_off) after tp1; timeout hold_h after entry."""
    sl=a*1.05; got1=False; pnl=0.0
    for i,r in enumerate(c[:int(hold_h*60)]):
        ts,o,h,l,cl=r
        if not got1:
            if h>=sl: return NOT*((entry-max(o,sl))/entry-FEE)
            if l<=a*(1-tp1/100):
                got1=True; pnl+=frac1*NOT*(tp1/100*a/entry-FEE+ (a-entry)/entry*0)  # tp1 at a*(1-tp1)
                pnl=frac1*NOT*((entry-a*(1-tp1/100))/entry-FEE)
                if frac1>=1: return pnl
                sl=entry*(1-be_off/100)
                if l<=a*(1-tp2/100): return pnl+(1-frac1)*NOT*((entry-a*(1-tp2/100))/entry-FEE)
                continue
        else:
            if h>=sl: return pnl+(1-frac1)*NOT*((entry-max(o,sl))/entry-FEE)
            if l<=a*(1-tp2/100): return pnl+(1-frac1)*NOT*((entry-a*(1-tp2/100))/entry-FEE)
    cl=c[min(len(c),int(hold_h*60))-1][4]
    return pnl+(1-frac1 if got1 else 1)*NOT*((entry-cl)/entry-FEE)
print('baseline (tp 2%%, 48h):            %+.2f' % sum(sim(e,a,c,2,2,1,0,48) for e,a,c in data))
for tp in (3,4):
    print('full TP %d%%, SL 5%%, 48h:          %+.2f' % (tp, sum(sim(e,a,c,tp,tp,1,0,48) for e,a,c in data)))
print('\nhalf at 2%, rest: TP2 / stop after TP1 / max hold')
for tp2 in (3,4,5,7):
  for be in (0,1):
    for hold in (2,6,24):
      print(f'  TP2 {tp2}%  stop {"entry" if be==0 else "+1%"}  hold {hold:>2}h: {sum(sim(e,a,c,2,tp2,0.5,be,hold) for e,a,c in data):+8.2f}')
