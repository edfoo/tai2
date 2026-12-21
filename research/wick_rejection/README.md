# wick_rejection research (Dec 2026)

Offline studies of the WR short (TP/SL, trade management, entry filters,
add-on). Moved here from a session scratchpad on 2026-12-21. Run scripts
from this directory (`cd research/wick_rejection && python3 <script>.py`);
they read and write files next to themselves.

**Editing or adding `.py` files here restarts the live bot** (`uvicorn
--reload` watches the whole repo) and switches the Scheduler off. Follow the
live-checkout rules: not at :58–:00 UTC, and no WR position open.

## Data
- `runs/<name>/` — `scripts/run_wr_backtest.py` outputs (trades.csv,
  summary.json, run_config.json). Windows: base_sep (Sep 22–Oct 8),
  base_oct1 (Oct 8–24), base_oct (Oct 24–Nov 9), baseline (Nov 9–25),
  base_dec (Nov 25–Dec 7), parity_dec (Dec 8–18). Runs made before
  2026-12-19 report gross `pnl` (true net = pnl − fees − funding).
  m15_* = 15m-candle variant (lost), stop6/stop7/close5_bs10 = stop tests.
- `trades_in.json` — 284 WR entries [symbol, entry ms, entry price, source].
- `feat_rows*.json`, `feat_live*.json` — entry features per trade.
- `settings_2026-12-09.json`, `settings_2026-12-18.json` — live settings snapshots.
- `c1m/`, `feat/`, `fund/`, `tape/` — caches (gitignored).

## Scripts
| Script | Study | Result |
|---|---|---|
| tmsim.py | re-short after stop, trailing >2% | not worth it |
| reshort_above.py | re-short at HH:59 only if price is still above the original stop (2026-12-21) | −67 at 2.1/4.9, no |
| long_after_stop.py | how far price runs after a stop; LONG at the stop, split by minutes after HH:00 (2026-12-21) | coin flip; only 6 stops within 10 min, no |
| delay1h.py | postpone every entry by 1h, or only for coins with <=2 big green 1H candles before the signal (2026-12-21) | +99 / best narrowed +333 vs +597 now, no |
| robust.py, funding_filter.py | robustness per window, funding filter | no filter |
| score_shadow.py | scores logs/wr_shadow.jsonl (re-entry shadow) | — |
| features.py, tape.py, analyze_feat.py, gate_scan.py, live_feat.py | SL vs TP entry features incl. tape footprint | nothing separates |
| early.py | early-exit rules | worse |
| delay.py | entering N min after the hour | luck at N=5, no |
| longfirst.py | long first / long hedge / +2% limit short | worse |
| addon.py | +2% add-on short on top of the :59 short | +270 (shadow log live) |

Add-on live shadow: `logs/wr_addon_shadow.jsonl`, scored by
`scripts/score_wr_addon_shadow.py`.
