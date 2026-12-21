"""Canonical default configuration for all Launcher strategies.

This module is the single source of truth for acceptable default values for
every pluggable strategy.  Each strategy's ``evaluate()`` merges the caller's
config over these defaults, so any missing key falls back to a sane, validated
value instead of a hardcoded inline default scattered across the strategy code.

The values here mirror the "Set Recommended Defaults" buttons on the STRATEGY
page (``app/ui/pages.py``), which were validated against live/backtest
behaviour (see ``.github/skills/strategy-tuning-playbook`` and
``.github/skills/launcher-strategy-reference``).

Config lives under ``config["launcher"]["strategies"][<strategy_name>]``.
"""

from __future__ import annotations

from typing import Any

# ── Mean Reversion ──────────────────────────────────────────────────────────
DEFAULT_MEAN_REVERSION: dict[str, Any] = {
    "enabled": False,
    "tp_pct": 2.0,
    "sl_pct": 3.0,
    "rsi_oversold": 30.0,
    "rsi_overbought": 70.0,
    "min_adx": 0.0,
    "max_adx": 28.0,
    "require_htf_trend": True,
    # Per-strategy analysis timeframe. None = use the global LTF. Set to e.g.
    # "15m" to analyze on that bar; the snapshot exposes a ``timeframes[<tf>]``
    # map for the distinct set of timeframes requested by enabled strategies.
    # MR fades 15m overextension → analysis on 15m.
    "analysis_timeframe": "15m",
    # HTF regime gate preference: "chop" (block when HTF trending),
    # "trend" (block when HTF not trending), or "off" (disable gate).
    # MR wants a ranging HTF → default "chop" (preserves legacy behaviour).
    "htf_regime_preference": "chop",
    "require_cmf": False,
    "require_htf_cmf": False,
    "require_cmf_cross": False,
    "require_cmf_no_divergence": False,
    "require_footprint_delta": False,
    "require_bb_position": True,
    "bb_proximity_pct": 0.5,
    "min_bb_bandwidth": 2.0,
    "max_bb_bandwidth": 0.0,
    "require_candle_rejection": True,
    "candle_rejection_pct": 30.0,
    "require_vwap_reversion": False,
    "vwap_min_distance_pct": 1.0,
    "require_volume_cooling": False,
    "volume_rsi_max": 80.0,
    # Volume-participation gate (default OFF): block entries on a candle whose
    # volume has collapsed below ``min_volume_ratio`` × the recent average —
    # the "price action halted" failure mode.  Neutral (pass) when volume data
    # is absent.
    "require_min_volume": False,
    "min_volume_ratio": 0.7,
    "volume_lookback": 20,
    "require_regime": True,
    "max_bb_bandwidth_percentile": 55.0,
    "regime_lookback": 50,
    "use_atr_sizing": True,
    "use_structural_sizing": True,
    # Adaptive ATR applies to SIZING only (never the min_atr_pct gate).
    "use_adaptive_atr": False,
    "structural_sl_buffer_atr": 1.0,
    "atr_min_tp_mult": 0.5,
    "atr_max_tp_mult": 4.0,
    "atr_min_sl_mult": 0.3,
    "atr_max_sl_mult": 3.0,
    # Skip (don't clamp) when the anchored stop is too far: 0 = off.
    "max_structural_sl_atr": 0.0,
    "max_sl_pct": 0.0,
    "atr_tp_multiplier": 1.8,
    "atr_sl_multiplier": 1.0,
    "min_atr_pct": 1.0,
    "min_reward_risk_ratio": 1.0,
    # Flatten an open MR position when the HTF regime flips from chop to
    # trend while the position is underwater (the reversion thesis is
    # invalidated).  Opt-in (default False) to preserve live behaviour until
    # tuned.
    "exit_on_regime_breakdown": False,
    "flip_launcher_direction": None,
    # Liquidity-aware gates (§3).  ``require_price_in_va`` (default ON): only enter
    # when price is inside the 70% value area — mean reversion wants price fading
    # toward the mean, not trending out of value.  Prevents catching falling
    # knives that have already broken below value on thin alt books.
    "require_price_in_va": True,
    "require_no_extreme_funding": False,
    "funding_max_abs_rate": 0.001,
    "require_balanced_book": False,
    "imbalance_min": 0.6,
    "imbalance_max": 1.4,
    "dynamic_tp": False,
    "dynamic_tp_fraction": 0.7,
}

# ── Spike Continuation ──────────────────────────────────────────────────────
# Single source of truth for the ATR exit multipliers.  The class docstring
# and the inline fallbacks in ``spike_continuation.py`` MUST reference these
# values (4.0 TP / 2.0 SL → ≥ 2.0 R:R) so they cannot drift again.
DEFAULT_SPIKE_CONTINUATION: dict[str, Any] = {
    "enabled": False,
    "tp_pct": 6.0,
    "sl_pct": 4.0,
    "volume_rsi_min": 72.0,
    "rsi_min": 55.0,
    "rsi_max": 80.0,
    "require_bb_breakout": True,
    "require_candle_strength": True,
    "candle_strength_pct": 60.0,
    "min_bb_bandwidth": 3.0,
    "max_adx": 0.0,
    "max_adx_for_entry": 32.0,
    # Anti-late-entry filter is the ATR-anchored extension gate below.
    # The body-ratio acceleration check is opt-in and default-off so it
    # cannot compound the extension gate and collapse the entry window.
    "require_momentum_acceleration": False,
    "acceleration_lookback": 3,
    "acceleration_min_ratio": 1.3,
    "require_rsi_rising": True,
    "require_volume_rsi_rising": False,
    "require_regime": True,
    "min_bb_bandwidth_percentile": 65.0,
    "regime_lookback": 50,
    "use_atr_sizing": True,
    "atr_tp_multiplier": 4.0,
    "atr_sl_multiplier": 2.0,
    "min_atr_pct": 1.0,
    "min_reward_risk_ratio": 2.0,
    "flip_launcher_direction": None,
    # Per-strategy analysis timeframe. SC rides 15m impulses → analysis on 15m.
    "analysis_timeframe": "15m",
    # HTF regime gate preference: SC wants a trending HTF → default "trend".
    "htf_regime_preference": "trend",
    # Anti-late-entry filter: entry is capped at this many ATR% from the
    # volume-expansion origin.  Loosened 2.0→3.0 so the entry window is not so
    # deep into the move; TP widened to 4.0 ATR keeps the exit reachable and
    # raises R:R to 2.0 (breakeven win rate ~33% vs ~40%).
    "max_spike_extension_atr": 3.0,
    "spike_lookback": 5,
    # HTF direction: longs only in an HTF uptrend (EMA50 > EMA200), shorts
    # only in a downtrend.  Opt-in; the regime gate above ignores direction.
    "require_htf_trend": False,
    # Liquidity-aware gates (§3).  OI confirmation is ON by default for SC:
    # momentum continuation specifically benefits from fresh leverage (rising
    # OI for longs / falling for shorts) separating a real impulse from a
    # thin-book vacuum.  Degrades to pass on instruments without OI data.
    "require_oi_confirmation": True,
    "oi_min_zscore": 0.7,
    # Volume-participation gate (default OFF): SC already gates on volume RSI,
    # but this additionally blocks a spike entry on a dead-volume candle.
    "require_min_volume": False,
    "min_volume_ratio": 0.7,
    "volume_lookback": 20,
    # Momentum-rollover exit (opt-in): flatten an open SC position when both
    # volume-RSI and RSI roll over against the trade (exhaustion), instead of
    # holding to the fixed TP/SL.  Encodes the strategy's "exit before
    # exhaustion signs appear" thesis as an exit rather than a fixed price.
    "exit_on_momentum_rollover": False,
}

# ── Liquidity Sweep ─────────────────────────────────────────────────────────
DEFAULT_LIQUIDITY_SWEEP: dict[str, Any] = {
    "enabled": False,
    "tp_pct": 3.0,
    "sl_pct": 2.0,
    "lookback": 20,
    "sweep_buffer_pct": 0.1,
    # Penetration mode: "atr" (volatility-scaled) or "pct" (legacy flat %).
    # Volatile alt-coin 15m wicks routinely breach a level by >0.1%, so the
    # legacy % buffer is nearly a no-op at default; ATR-scaled penetration is
    # the correct discriminator.  ``sweep_buffer_pct`` still applies in "pct"
    # mode (and is kept as the backtest-comparison baseline).
    "sweep_penetration_mode": "atr",
    "sweep_buffer_atr": 0.25,
    # Reclaim: the close must genuinely reclaim the swept level (by this %
    # margin, symmetrised with sweep_buffer_pct) — not merely sit high in its
    # own candle body while remaining below/above the level (breakdown).
    "reclaim_buffer_pct": 0.1,
    "reclaim_ratio": 0.5,
    # Fractal pivot swing: ``swing_low/high`` come from real local pivots
    # (candle i is a pivot when its low/high is the min/max of [i-n, i+n])
    # rather than a trailing 20-bar min/max.  Falls back to min/max when too
    # few pivots are available.
    "pivot_bars": 3,
    # Off (2026-12-06 review): the HTF regime gate already requires a ranging
    # HTF (htf_regime_preference "chop"), and in a range the EMA50/EMA200 order
    # is mostly left over from the previous trend, so it halved the setups
    # without a thesis behind it.
    "require_htf_trend": False,
    "require_volume_spike": True,
    "volume_spike_ratio": 1.5,
    "volume_lookback": 10,
    "max_adx": 28.0,
    "require_regime": True,
    "max_bb_bandwidth_percentile": 60.0,
    "regime_lookback": 50,
    "use_atr_sizing": True,
    "use_structural_sizing": True,
    "structural_sl_buffer_atr": 0.15,
    "atr_min_tp_mult": 0.5,
    "atr_max_tp_mult": 4.0,
    "atr_min_sl_mult": 0.3,
    "atr_max_sl_mult": 3.0,
    "atr_tp_multiplier": 1.2,
    "atr_sl_multiplier": 1.0,
    "min_atr_pct": 0.8,
    "min_reward_risk_ratio": 1.0,
    "flip_launcher_direction": None,
    # Per-strategy analysis timeframe. Sweeps are a 15m microstructure pattern.
    "analysis_timeframe": "15m",
    # HTF regime gate preference: sweep wants a ranging HTF → default "chop".
    "htf_regime_preference": "chop",
    # Liquidity-aware gates (§3).  The stop-hunt thesis only holds when the wick
    # closes back *inside* value (absorbed) rather than breaking through it.
    # Enabled by default: a bare "wick pierces swing + close reclaims" on 15m
    # alts is far more often a real breakdown than a stop-run (27% live win rate
    # on the ungated version).  A close outside value is treated as a breakout.
    "require_close_in_va": True,
    "require_macro_sl": False,
    "macro_sl_lookback": 50,
    # Order-book imbalance gate (§3) — OFF by default (opt-in).  A fade into a
    # stop-run wants the book supportive after the reclaim: bid-heavy for a
    # long sweep, ask-heavy for a short sweep.
    "require_book_imbalance": False,
    "imbalance_min_for_long": 1.0,
    "imbalance_max_for_short": 1.0,
}

# ── VWAP Reversion ──────────────────────────────────────────────────────────
DEFAULT_VWAP_REVERSION: dict[str, Any] = {
    "enabled": False,
    "tp_pct": 2.0,
    "sl_pct": 3.0,
    # Minimum extension from VWAP (in ATR). Raised to 2.5 so the TP-hop back
    # to VWAP is meaningful relative to the structural SL → better structural
    # R:R and fewer guardrail blocks (F3).
    "vwap_min_distance_atr": 2.5,
    # Loosened 3.0 → 3.25: VWAP reversion was the best per-trade performer
    # (75% win rate) and under-firing; widening the cap captures more edge
    # without entering knife-catch territory (ADX gate still guards trends).
    "vwap_max_distance_atr": 3.25,
    "max_adx": 25.0,
    "require_closeback": True,
    "require_htf_trend": True,
    "require_regime": True,
    "max_bb_bandwidth_percentile": 55.0,
    "regime_lookback": 50,
    # F4: ONE primary "not-trending" filter. "adx" makes the LTF ADX the
    # blocking trend veto (a strong trend means the VWAP deviation is a real
    # directional move, not noise that will revert — entering is catching a
    # falling knife); BB-bandwidth then reports soft/secondary only. "bb"
    # swaps them (BB-bandwidth becomes the blocking chop gate). ADX is the
    # safer primary for reversion: a low-volatility grinding trend produces
    # tight bands (low bandwidth percentile) and would otherwise pass a "bb"
    # primary gate, re-opening the knife-catch failure mode.
    "regime_primary_gate": "adx",
    "use_atr_sizing": True,
    "use_structural_sizing": True,
    "structural_sl_buffer_atr": 0.15,
    "atr_min_tp_mult": 0.5,
    "atr_max_tp_mult": 4.0,
    # SL floor raised from 0.3 so the stop survives an ordinary 15m wick
    # instead of being clamped into a wick-able gap (F3).
    "atr_min_sl_mult": 0.5,
    "atr_max_sl_mult": 3.0,
    "atr_tp_multiplier": 1.0,
    "atr_sl_multiplier": 1.0,
    "min_atr_pct": 1.0,
    "min_reward_risk_ratio": 1.0,
    "flip_launcher_direction": None,
    # Per-strategy analysis timeframe. VWAP reversion on 15m deviations.
    "analysis_timeframe": "15m",
    # HTF regime gate preference: VWAP reversion wants a ranging HTF → "chop".
    "htf_regime_preference": "chop",
    # Liquidity-aware gates (§3) — OFF by default (opt-in).
    "require_no_funding_bias": False,
    "funding_max_abs_rate": 0.0007,
    # Volume-participation gate (default OFF): block a VWAP reversion on a
    # dead-volume candle where the snap-back has no participation behind it.
    "require_min_volume": False,
    "min_volume_ratio": 0.7,
    "volume_lookback": 20,
}

# ── Trend Pullback ──────────────────────────────────────────────────────────
# Single source of truth for the ATR exit multipliers and the R:R floor.  The
# class docstring and the inline fallbacks in ``trend_pullback.py`` MUST
# reference these values (1.5 TP / 1.0 SL → ≥ 1.5 R:R) so they cannot drift.
#
# The multipliers were rebalanced to 2.25/1.5 (R:R unchanged at 1.5).  The SL
# was widened from 1.0→1.5×ATR because a 1.0×ATR stop sat inside single-candle
# alt-coin noise (wick-bait); the TP was widened 1.5→2.25 proportionally to
# hold the 1.5 R:R floor.  Both distances grow, keeping the ratio unchanged.
DEFAULT_TREND_PULLBACK: dict[str, Any] = {
    "enabled": False,
    # Static fallback floor: 6.0 / 4.0 → 1.5 R:R (matches the ATR floor).
    "tp_pct": 6.0,
    "sl_pct": 4.0,
    "pullback_ema": 21,
    # Fixed % proximity floor (never collapses to zero on dead coins).
    # Tightened 0.3 → 0.2 (2026-09-10): the fixed floor matters on low-ATR names.
    "pullback_proximity_pct": 0.2,
    # Volatility-normalised proximity: effective band = max(floor, atr × ATR%).
    # Tightened 0.5 → 0.3 (2026-09-10): on high-ATR names (e.g. a coin that just
    # 2×'d overnight) 0.5×ATR% became a needlessly wide "touch" band and admitted
    # fake pullbacks several % away from VWAP/EMA21.  A tighter band requires a
    # genuine arrival at value before entering.
    "pullback_proximity_atr": 0.3,
    "use_vwap_as_level": True,
    "require_htf_trend": True,
    "require_bullish_candle": True,
    "candle_rejection_pct": 25.0,
    # ADX band widened (ADX is lagging on volatile alts); the primary
    # anti-late-entry filter is the ATR-anchored extension gate below.
    # Tightened from 40 → 30: 40 admitted late/mature-trend entries (the
    # documented failure mode — entering as the move exhausts).
    "min_adx": 18.0,
    "max_adx_for_entry": 30.0,
    # Volatility-normalised extension gate: price must not be more than this
    # × ATR% past the pullback level (blocks late entries). 0 = disabled.
    # Tightened 2.0 → 1.0 (2026-09-10): at 2.0, a high-ATR coin (6.6% ATR) was
    # allowed to be ~13% past the level and still enter — a parabolic blow-off
    # entry, not a pullback.  1.0 halves that allowance so a genuine
    # continuation-away-from-the-level rejects the entry.
    # Off by default (2026-12-06 review): entry already requires price within
    # the proximity band (≤ 0.5 ATR) of a level, so the touched level can never
    # be > 1 ATR away; the gate only fired when the *other* level (EMA vs VWAP)
    # was far off.  Late entries are left to ``max_adx_for_entry``.
    "max_pullback_extension_atr": 0.0,
    "use_atr_sizing": True,
    "use_structural_sizing": True,
    "structural_sl_buffer_atr": 0.15,
    "atr_min_tp_mult": 0.5,
    "atr_max_tp_mult": 4.0,
    "atr_min_sl_mult": 0.3,
    "atr_max_sl_mult": 3.0,
    # Unified exit model: 2.25 / 1.5 → 1.5 R:R when ATR sizing active.
    # SL widened 1.0→1.5 so the stop sits outside single-candle alt-coin noise
    # (the 1.0×ATR stop was wick-bait); TP widened 1.5→2.25 to preserve the
    # 1.5 R:R floor.  Both distances grow together, keeping the ratio unchanged.
    "atr_tp_multiplier": 2.25,
    "atr_sl_multiplier": 1.5,
    # Adaptive ATR applies to SIZING only (never the min_atr_pct gate).
    "use_adaptive_atr": False,
    # Fast-ATR sizing (default OFF): cap the SIZING ATR by a short-lookback ATR%
    # so TP/SL track the *current* realized range instead of a lagging 14-bar ATR
    # that stays elevated for ~3.5h after a coin goes quiet.  Only ever tightens
    # (min(slow, fast)) — never widens.  Applied to sizing only, never the
    # min_atr_pct gate or the proximity/extension checks.
    "use_fast_atr": False,
    "fast_atr_length": 4,
    "min_atr_pct": 1.0,
    # R:R floor raised to 1.5 so structurally sub-1.5 exits are rejected, not
    # silently degraded.
    "min_reward_risk_ratio": 1.5,
    "flip_launcher_direction": None,
    # When the Launcher direction is flipped, swap the TP and SL distances from
    # entry (old TP distance becomes the new SL distance and vice versa) instead
    # of mirroring them symmetrically around entry.  This inverts the R:R
    # geometry of the flipped trade rather than preserving it.
    "flip_tp_sl": False,
    # Per-strategy analysis timeframe. Trend pullbacks execute at 15m, so the
    # pullback level, candle confirmation, and ATR% are all 15m values (Fix 3).
    "analysis_timeframe": "15m",
    # HTF regime gate preference: trend pullback wants a trending HTF → "trend".
    "htf_regime_preference": "trend",
    # Liquidity-aware gates (§3).  ``require_poc_proximity`` (default ON): the
    # pullback must occur at a POC / value-area node — adds a liquidity-confluence
    # confirmation on top of the 21-EMA/VWAP touch, filtering pullbacks that are
    # merely noise on thin books (the dominant trend_pullback drag in live logs).
    "require_poc_proximity": True,
    "poc_proximity_va_width": 0.2,
    # Volume-participation gate (default OFF): block a pullback entry on a
    # candle whose volume has collapsed below ``min_volume_ratio`` × the recent
    # average.  This is the "price action halted" failure mode that tight
    # 1–1.5×ATR stops are especially vulnerable to on thin alt books.
    "require_min_volume": False,
    "min_volume_ratio": 0.7,
    "volume_lookback": 20,
    # Volume-deceleration gate (default OFF): blocks entries when volume has
    # been *trending down* into the pullback — mean(recent N bars) / mean(prior
    # M bars) < min_volume_decel_ratio.  Unlike ``require_min_volume`` (a
    # point-in-time single-candle veto), this detects the "activity is over"
    # regime: a coin hot a few hours ago, now quiet — the dominant cause of
    # wide-TP / unreachable-target stop-outs (Step-0 diagnostic: stop-out cohort
    # volDecel=0.64 vs TP cohort 0.90).
    "require_volume_deceleration": False,
    "min_volume_decel_ratio": 0.7,
    "volume_decel_recent_bars": 4,
    "volume_decel_prior_bars": 16,
    # Completed pullback gate (default OFF): a mere level touch (via wick) is not
    # enough — the candle must *close* back above (longs) or below (shorts) the
    # pullback level to confirm the pullback completion. Rejects pullbacks that
    # only wick-touch the EMA but fail to reclaim it (the "fake touch" failure
    # mode where a tight stop is immediately wicked).
    "require_completed_pullback": False,
    # Trend-side approach (default ON, 2026-12-06 review): price must reach the
    # level from the trend side — for a long the previous candle closed above
    # the level and the last candle's low came down to it (mirrored for
    # shorts).  Without it, price rising *into* the EMA from below in an
    # uptrend (resistance) counted as a pullback.
    "require_trend_side_approach": True,
}

# ── Wick Rejection ──────────────────────────────────────────────────────────
# Hourly wick-rejection short, derived from the user's manual trades
# (docs/objectives/wick_rejection_plan.md §1, §5).  Entry in the last seconds of
# a strong green 1H candle; exits are strategy-owned (§3.2).  Keys used by
# later phases (sizing, trigger, momentum mode) are defined here already so the
# config shape is stable.
DEFAULT_WICK_REJECTION: dict[str, Any] = {
    "enabled": False,
    "analysis_timeframe": "1H",
    "htf_regime_preference": "off",
    # Setup: big green bodies in the recent hours
    "min_body_ratio": 3.0,             # green body ÷ avg |body| of the prior window (user's rule: 5)
    "body_avg_window": 8,
    "setup_lookback_candles": 4,       # closed 1H candles searched for a big body
    "setup_include_forming": True,     # the forming candle (to current price) also counts
    "min_big_bodies": 1,
    # Entry
    "entry_seconds_before_close": 40,  # live trigger time (H:00 − this)
    "ws_price_max_age_seconds": 5,     # websocket price if fresher than this, else REST
    # Rescore the vol list this many seconds before the hourly close, with the
    # hour in progress included, so WR sees what is moving now (0 = off; the
    # hourly screener's list, built on closed candles, is used).  Runs at least
    # 20 s before the trigger wakes; the backtest cuts the hour at the same
    # minute (§3.5).  Backtest 2026-10-24..11-09: +15.6 → +64.3 USDT.
    "vol_refresh_seconds_before_close": 90,
    # Momentum entry mode (§3.8, Phase 9) — off by default
    "entry_mode": "clock",             # clock | momentum | momentum_or_clock
    "watch_seconds_before_close": 300,
    "momentum_entry_max_seconds_to_close": 120,
    "momentum_eval_interval_seconds": 2,
    "stall_min_seconds": 60,
    "max_below_high_pct": 1.5,
    "min_ret_60s": -1.0,
    "max_ret_60s": None,               # "still pushing up" veto, off
    "max_buy_share_60s": None,         # off
    "min_seconds_to_close": 10,        # entry window gate (live + backtest)
    "max_seconds_to_close": 90,
    "require_forming_green": True,
    "min_candle_range_pct": 1.5,
    "max_high_offset_pct": 20.0,       # (H − P)/(H − L) × 100 (user's rule: 5–10)
    # Skip coins already up more than this over the prior_rise_hours closed
    # candles before the forming one (None = off; stops cluster on such coins).
    "max_prior_rise_pct": None,
    "prior_rise_hours": 24,
    # Quiet-coin wake profile (off by default; the thresholds are the values
    # backtested over five windows Sep 6 – Nov 25, 2026).  A blank threshold
    # turns that condition off.  Tested with min_big_bodies 0, max_high_offset
    # 100 (off), 5% price stop / 2% price TP, no time stop, and the screener's
    # vol_min_volume_usd 250k / vol_max_symbols 20.
    "wake_profile_enabled": False,
    "wake_base_hours": 48,                 # quiet baseline: closed hours before the recent ones
    "wake_recent_hours": 3,
    "wake_max_base_volume_usd": 500_000.0,  # median hourly traded value of the baseline
    "wake_min_recent_volume_x": 3.0,       # recent hours' mean value ÷ baseline
    "wake_min_hour_volume_x": 5.0,         # forming hour's value per hour ÷ baseline
    "wake_min_hour_range_x": 3.0,          # forming hour's range ÷ baseline median range
    "wake_1m_minutes": 15,
    "wake_min_avg_1m_range_pct": 0.4,      # "still moving": mean 1m range
    "wake_min_below_high_pct": 0.3,        # price below the hour's high, %
    "wake_max_below_high_pct": 1.5,
    "wake_max_candle_pct": 4.0,            # skip candles already up this much (stops cluster there)
    # Exits (strategy-owned)
    "use_global_trade_management": False,
    "tp_pct": 0.5,
    "tp_unit": "price",                # price | margin
    "emergency_stop_mode": "exchange", # exchange | software | off
    "emergency_stop_pct": 35.0,
    "emergency_stop_unit": "margin",   # price | margin
    "max_hold_minutes": 60,            # 0 = off
    "reentry_cooldown_minutes": 55,
    # With emergency_stop_mode "exchange": close at market when price is this
    # many price-% past the stop's trigger price and the position is still
    # open (the stop's limit order was jumped).  0 = off.  Never fires in a
    # backtest.
    "stop_fallback_pct": 0.5,
    # Take profit as an attached trigger algo + market order ("market") or a
    # resting reduce-only limit order at the TP price ("limit": maker fee, no
    # TP slippage; live Dec 2026 market TPs filled a median 0.19% past the TP).
    "tp_order_mode": "market",
    # Research: after a stop-out, log (never trade) the price a re-short would
    # get at the next trigger in the same hour -> logs/wr_shadow.jsonl.
    "shadow_reentry_enabled": True,
    # Research: log (never trade) a second short via a sell limit 2% above
    # the signal price while the position is open -> logs/wr_addon_shadow.jsonl.
    "shadow_addon_enabled": True,
    # Risk / sizing
    "leverage": 5,
    "margin_mode": "fixed_usdt",       # fixed_usdt | pct_equity
    "margin_usdt": 20.0,
    "margin_pct": 50.0,                # used when margin_mode == "pct_equity"
    "max_concurrent_positions": 3,     # open WR positions at once, ranked by rank_score
    "max_total_margin_pct": 100.0,     # summed WR margin cap, % of equity
    "skip_rr_guard": True,
    "disable_protection": False,       # strips TP and SL; stop mode "off" is already TP-only
}

# Registry keyed by strategy name.
# The backtested quiet-wake setup for wick_rejection (STRATEGY page "Quiet-wake
# preset"): the wake profile replaces the big-body and high-offset gates (100%
# offset = off), with 5% price stop / 2% price TP and no time stop.  Five
# 16-day windows Sep 6 – Nov 25, 2026, 20 USDT margin at 5x: +9.6, +18.7, +20.4,
# +34.3, +20.7 (the first three were used to pick the candle cap).
WR_WAKE_PRESET: dict[str, Any] = {
    "wake_profile_enabled": True,
    "min_big_bodies": 0,
    "max_high_offset_pct": 100.0,
    "tp_pct": 2.0,
    "tp_unit": "price",
    "emergency_stop_mode": "exchange",
    "emergency_stop_pct": 5.0,
    "emergency_stop_unit": "price",
    "max_hold_minutes": 0,
}

DEFAULT_STRATEGY_CONFIG: dict[str, dict[str, Any]] = {
    "mean_reversion": DEFAULT_MEAN_REVERSION,
    "spike_continuation": DEFAULT_SPIKE_CONTINUATION,
    "liquidity_sweep": DEFAULT_LIQUIDITY_SWEEP,
    "vwap_reversion": DEFAULT_VWAP_REVERSION,
    "trend_pullback": DEFAULT_TREND_PULLBACK,
    "wick_rejection": DEFAULT_WICK_REJECTION,
}

# ── Symbol screener ─────────────────────────────────────────────────────────
# Canonical defaults for ``config["screener"]``.  This is not a launcher
# strategy, but it belongs here for the same reason: it is the single source of
# truth for the screener's default values, so ``app/main.py`` (runtime config
# bootstrap) and the CFG page cannot drift apart.
DEFAULT_SCREENER: dict[str, Any] = {
    "enabled": False,
    "dual_universe": True,
    "universe_filter": "*-USDT-SWAP",
    "max_symbols": 10,
    "sc_max_symbols": 8,
    "mr_max_symbols": 8,
    "interval_minutes": 60,
    "min_volume_usd": 10_000_000,
    "max_spread_pct": 0.5,
    # Recent-activity window: rank on the last N hours instead of 24h
    # aggregates so "was hot, now dead" names stop being picked.  0 disables
    # the window and restores pure 24h ranking.
    "activity_lookback_hours": 4.0,
    "activity_timeframe": "1H",
    "activity_prefilter_top_n": 120,
    "activity_min_ratio": 1.0,
    "activity_cache_seconds": 300.0,
    "sc_min_momentum_pct": 1.5,
    "sc_min_hl_range_pct": 0.0,
    "min_momentum_pct": 1.5,
    "min_hl_range_pct": 0.0,
    "mr_min_hl_range_pct": 2.5,
    "mr_max_momentum_pct": 5.0,
    # ── Fast lane: short-window move discovery ────────────────────────
    # The trailing-24h volume gate above is a LAGGING indicator: a coin whose
    # baseline is quiet cannot reach min_volume_usd until the pump's own
    # candles have printed.  SHELL-USDT-SWAP is the canonical example — it went
    # +9% at 15:00 and +72% by 18:00, but only crossed the 10M floor at 18:00,
    # i.e. the gate confirmed the move after it was over.
    #
    # The fast lane admits symbols whose price moved sharply inside the recent
    # window, using a much lower (tradability-only) volume floor.  It costs no
    # extra REST calls: the move is computed from the all-SWAP ticker poll the
    # screener already performs.  Admitted symbols are NOT auto-selected — they
    # join the candidate pool and must still win SC/MR scoring.
    "fast_lane_enabled": False,
    "fast_move_threshold_pct": 4.0,
    "fast_move_window_minutes": 60,
    "fast_lane_min_volume_usd": 250_000,
    "fast_lane_max_symbols": 40,
    # Cold-start fallback: use the session-open price (sodUtc0) as the move
    # reference only while the session is younger than this multiple of the
    # window, so an old move is not mistaken for a fresh one.
    "fast_lane_sod_max_age_mult": 3.0,
    # ── Vol universe (wick_rejection plan §3.5) ───────────────────────────
    # A third list ranked on speed (% per hour): max of the closed-candle
    # range rate over the activity window and the |move| rate over
    # fast_move_window_minutes from the rolling price samples.  Own gates
    # (no activity_min_ratio); appended to the fetch list after SC and MR.
    # Routes wick_rejection.
    "vol_enabled": False,
    "vol_max_symbols": 8,
    "vol_min_speed_pct_per_hour": 1.0,
    "vol_min_vol_ratio": 0.5,
    # 24h quote-volume floor for the vol list only (None = min_volume_usd).
    # Coins between this and min_volume_usd are screened for the vol list but
    # never reach the SC/MR lists.  Backtest (2026-10-24..11-09): 0.5M lifted
    # the wick_rejection net from +15.6 to +42.3 USDT.
    "vol_min_volume_usd": None,
    # Of those thinner coins, how many get activity candles per run: the
    # fastest by price-sample speed (no fetch needed to rank them).
    "vol_activity_top_n": 40,
}

# ── Trade management (position-overlay) ─────────────────────────────────────
# Canonical defaults for the trade-management sub-config.  This is NOT one of
# the pluggable launcher strategies — it lives under
# ``config["strategy"]["trade_management"]`` — but its "Set Recommended
# Defaults" button in ``pages.py`` reads from here so the same drift-proof
# single source of truth applies.
DEFAULT_TRADE_MANAGEMENT: dict[str, Any] = {
    "enabled": True,
    "breakeven_enabled": True,
    # Lowered 0.7 → 0.3 (2026-09-09) so the breakeven stop fires earlier and
    # locks in profit sooner.  At the median structural risk (~1.4%), 0.3R
    # arms breakeven at ~0.4% favorable move instead of waiting for ~1.0%,
    # which directly reduces the "was in profit → gave it all back" failure
    # (observed 83.7% winner give-back in the performance summary).
    "breakeven_at_r": 0.3,
    "breakeven_buffer_pct": 0.05,
    "partial_tp_enabled": True,
    "partial_tp_at_r": 0.8,
    "partial_tp_fraction": 0.5,
    "time_stop_enabled": True,
    "time_stop_seconds": 1800.0,
    "time_stop_candles": 5,
    "time_stop_min_r": 0.3,
    "time_stop_underwater_only": True,
    "reentry_cooldown_seconds": 1800.0,
    "trailing_enabled": True,
    # Lowered 1.0→0.8 so the runner is protected the moment the partial TP
    # fires (partial_tp_at_r=0.8), instead of drifting from 0.8R→1.0R with no
    # stop and giving its profit back to the time-stop.
    #
    # 2026-09-09 tuning: the trailing stop almost never ARMED in production
    # (28 partial-TP fires vs only 3 trailing fires in 4.5 days).  Root cause:
    # the ratchet required ``risk_pct > 2.5 × atr_pct`` to clear the breakeven
    # stop + step distance, which median trades (risk≈1.4%, atr≈1%) never hit,
    # so the runner had no working exit and gave back its move.  Fix: arm
    # earlier, trail tighter, lower the floor, and take smaller ratchet steps.
    "trailing_activate_r": 0.6,
    "trailing_distance_atr": 1.0,
    "trailing_floor_r": 0.25,
    # Profit floor as a % of notional (== % of entry price).  Locks the
    # runner's stop 0.5% in profit instead of the legacy R floor that sat
    # *below* entry (the "trailing SL at a small loss" bug).
    "trailing_floor_profit_pct": 0.5,
    "trailing_step_r": 0.1,
    # Drop the fixed TP on the runner after the partial fires so the trailing
    # stop is the profit-taker (asymmetric exit).  When False, the original TP
    # is preserved (legacy capped behaviour).
    "trailing_remove_tp": True,
    # Optional far-out safety TP on the runner (in R multiples beyond entry).
    # When set (float), the runner keeps a wide TP instead of having it removed.
    "trailing_far_tp_mult": None,
    "software_stop_loss_enabled": True,
}


def strategy_defaults(name: str) -> dict[str, Any]:
    """Return a shallow copy of the canonical defaults for a strategy."""
    return dict(DEFAULT_STRATEGY_CONFIG.get(name, {}))


def trade_management_defaults() -> dict[str, Any]:
    """Return a shallow copy of the canonical trade-management defaults."""
    return dict(DEFAULT_TRADE_MANAGEMENT)


def screener_defaults() -> dict[str, Any]:
    """Return a shallow copy of the canonical screener defaults."""
    return dict(DEFAULT_SCREENER)


def merged_config(config: dict[str, Any] | None, name: str) -> dict[str, Any]:
    """Merge caller config over the canonical defaults for a strategy.

    Any key the caller did not provide falls back to the acceptable default.
    The returned dict is a fresh copy; the caller's dict is never mutated.
    """
    merged = strategy_defaults(name)
    if config:
        merged.update(config)
    return merged
