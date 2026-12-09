"""Mean Reversion Scalping strategy.

Enters when RSI is oversold/overbought and optional confirming filters
(CMF, HTF trend, ADX, BB position, footprint delta) agree.
"""

from __future__ import annotations

from typing import Any

from . import StrategyHelpers, StrategySignal, compute_bb_bandwidth_percentile, resolve_analysis_block
from .defaults import merged_config
from .liquidity_helpers import funding_is_blocked, order_book_imbalance, volume_participation_ok


class MeanReversionStrategy:
    """Rule-based RSI mean-reversion strategy.

    Config keys (all live under ``config["strategies"]["mean_reversion"]``);
    the authoritative defaults are ``defaults.py`` ``DEFAULT_MEAN_REVERSION``.
      - ``enabled`` (bool): master switch
      - ``rsi_oversold`` (float, default 30): BUY when RSI < this
      - ``rsi_overbought`` (float, default 70): SELL when RSI > this
      - ``require_htf_trend`` (bool, default True): auto-disabled when no
        HTF data is available (e.g. 1D LTF has no higher timeframe).
        NOTE: combined with ``htf_regime_preference="chop"`` (blocks trending
        HTF), the net effect for a long is "buy dips in a *quiet* uptrend"
        (EMA50 > EMA200 yet ADX low) — a trend-aligned MR overlay, not a
        symmetric fade.  Shorts therefore fire less often than longs.
      - ``require_cmf`` (bool, default False): requires CMF already positive
        for BUY / negative for SELL — enters AFTER the turn. For catching
        the bottom, prefer ``require_cmf_cross`` instead.
      - ``require_htf_cmf`` (bool, default False)
      - ``require_cmf_cross`` (bool, default False): CMF must have just
        crossed zero this bar — catches the turn earlier than require_cmf.
        Default off (rare event; redundant with BB position + candle rejection).
      - ``require_cmf_no_divergence`` (bool, default False)
      - ``require_footprint_delta`` (bool, default False)
      - ``require_bb_position`` (bool, default True)
      - ``bb_proximity_pct`` (float, default 0.5)
      - ``min_bb_bandwidth`` (float, default 2.0)
      - ``max_bb_bandwidth`` (float, default 0.0)
      - ``min_adx`` (float, default 0.0)
      - ``max_adx`` (float, default 28.0): chop-only gate; lower = stricter
        no-trend filter (recommended ~24-28).
      - ``tp_pct`` (float, default None): strategy-level TP %. Mean reversion
        typically wants a tight TP (reversion to midline). Falls back to
        launcher-level if None.
      - ``sl_pct`` (float, default None): strategy-level SL %. Mean reversion
        typically wants a wider SL (allow exhaustion wick to extend).
      - ``require_candle_rejection`` (bool, default True): require upper wick
        for shorts, lower wick for longs (exhaustion confirmation)
      - ``candle_rejection_pct`` (float, default 30): minimum wick size as %
        of candle range (30 = wick is 30%+ of the candle)
      - ``require_vwap_reversion`` (bool, default False): require price extended
        from VWAP AND closing back toward it
      - ``vwap_min_distance_pct`` (float, default 1.0): minimum % distance from
        VWAP to qualify as "extended"
      - ``require_volume_cooling`` (bool, default False): require volume RSI
        below threshold (volume momentum fading)
      - ``volume_rsi_max`` (float, default 80.0): maximum volume RSI to allow entry
      - ``require_regime`` (bool, default True)
      - ``max_bb_bandwidth_percentile`` (float, default 55)
      - ``use_structural_sizing`` (bool, default True): use structural TP/SL
        based on Bollinger Bands and the entry candle instead of (or
        clamped by) ATR.  TP targets the BB middle band (the mean price
        reverts to).  SL sits just beyond the entry candle's wick (the
        exhaustion extreme).  ATR clamps both to a sane range.  Falls back
        to ATR sizing when BB or candle data is unavailable.
      - ``structural_sl_buffer_atr`` (float, default 1.0): SL is placed
        this many ATR units *beyond* the entry candle's low/high.
      - ``atr_min_tp_mult`` (float, default 0.5): structural TP distance
        must be at least this × ATR% from entry.
      - ``atr_max_tp_mult`` (float, default 4.0): structural TP distance
        capped at this × ATR% from entry.
      - ``atr_min_sl_mult`` (float, default 0.3): structural SL distance
        must be at least this × ATR% from entry.
      - ``atr_max_sl_mult`` (float, default 3.0): structural SL distance
        capped at this × ATR% from entry.
      - ``max_structural_sl_atr`` (float, default 0 = off): skip the trade
        when the structural stop (anchor + buffer) is further than this ×
        ATR from the entry, instead of letting ``atr_max_sl_mult`` pull the
        stop inside the structure.
      - ``max_sl_pct`` (float, default 0 = off): skip the trade when the
        final stop is further than this % from the entry.
      - ``use_atr_sizing`` (bool, default True)
      - ``atr_tp_multiplier`` (float, default 1.8): TP = multiplier × ATR%.
        Must be >= atr_sl_multiplier so the reward-to-risk ratio is >= 1.0;
        an inverted R:R (TP < SL) mathematically guarantees a losing bias
        because MR win rates are naturally < 50%.
      - ``atr_sl_multiplier`` (float, default 1.0): SL = multiplier × ATR%.
        Must be <= atr_tp_multiplier (see above).
      - ``min_atr_pct`` (float, default 1.0)
      - ``exit_on_regime_breakdown`` (bool, default False): when True, an
        open MR position is flattened (reduce-only) if the HTF regime flips
        from chop to trend while the position is below breakeven.  Opt-in.
    """

    name = "mean_reversion"

    def evaluate(
        self,
        symbol: str,
        snapshot: dict[str, Any],
        config: dict[str, Any],
        helpers: StrategyHelpers,
    ) -> StrategySignal | None:
        """Return a StrategySignal for mean-reversion, or None."""
        if not bool(config.get("enabled", False)):
            return None

        # Merge caller config over the canonical defaults so any missing key
        # falls back to an acceptable, validated value.
        cfg = merged_config(config, self.name)

        rsi_oversold = helpers.extract_float(cfg.get("rsi_oversold"))
        if rsi_oversold is None:
            rsi_oversold = 30.0
        rsi_overbought = helpers.extract_float(cfg.get("rsi_overbought"))
        if rsi_overbought is None:
            rsi_overbought = 70.0
        require_htf_trend = bool(cfg.get("require_htf_trend", True))
        require_cmf = bool(cfg.get("require_cmf", True))
        require_htf_cmf = bool(cfg.get("require_htf_cmf", False))
        # CMF cross is a rare event that cuts frequency ~90%.  BB position +
        # candle rejection already confirm extension+exhaustion, so the cross
        # is redundant.  Default off for frequency; enable for ultra-strict.
        require_cmf_cross = bool(cfg.get("require_cmf_cross", False))
        require_cmf_no_divergence = bool(cfg.get("require_cmf_no_divergence", False))
        require_footprint_delta = bool(cfg.get("require_footprint_delta", False))
        require_bb_position = bool(cfg.get("require_bb_position", True))
        require_candle_rejection = bool(cfg.get("require_candle_rejection", True))
        candle_rejection_pct = helpers.extract_float(cfg.get("candle_rejection_pct"))
        if candle_rejection_pct is None:
            candle_rejection_pct = 30.0
        # VWAP reversion is redundant with BB position + candle rejection
        # (all three confirm "price extended and snapping back").  Default
        # off to avoid triple-gating the same signal.
        require_vwap_reversion = bool(cfg.get("require_vwap_reversion", False))
        vwap_min_distance_pct = helpers.extract_float(cfg.get("vwap_min_distance_pct"))
        if vwap_min_distance_pct is None:
            vwap_min_distance_pct = 1.0
        # Volume cooling is redundant with candle rejection (both confirm
        # spike is fading).  Default off; enable for ultra-strict.
        require_volume_cooling = bool(cfg.get("require_volume_cooling", False))
        volume_rsi_max = helpers.extract_float(cfg.get("volume_rsi_max"))
        if volume_rsi_max is None:
            volume_rsi_max = 80.0
        # ── Volume-participation gate ────────────────────────────────
        # Block an entry on a candle whose volume has collapsed below
        # ``min_volume_ratio`` × the recent average — the "price action
        # halted" failure mode where a tight stop is wick-bait.
        require_min_volume = bool(cfg.get("require_min_volume", False))
        min_volume_ratio = helpers.extract_float(cfg.get("min_volume_ratio"))
        if min_volume_ratio is None:
            min_volume_ratio = 0.7
        _vol_lookback = helpers.extract_float(cfg.get("volume_lookback"))
        volume_lookback = int(_vol_lookback) if _vol_lookback is not None else 20
        # ── Regime gate (BB bandwidth percentile) ──────────────────────
        # MR works best in low-volatility chop.  When require_regime is True,
        # the current BB bandwidth must be below max_bb_bandwidth_percentile
        # relative to the last N candles (e.g. < 55th percentile = chop).
        require_regime = bool(cfg.get("require_regime", True))
        max_bb_bandwidth_percentile = helpers.extract_float(cfg.get("max_bb_bandwidth_percentile"))
        if max_bb_bandwidth_percentile is None:
            max_bb_bandwidth_percentile = 55.0
        regime_lookback = helpers.extract_float(cfg.get("regime_lookback"))
        if regime_lookback is None:
            regime_lookback = 50
        # ── ATR-scaled TP/SL ────────────────────────────────────────────
        # When use_atr_sizing is True, TP/SL are computed as
        # multiplier × ATR% instead of fixed percentages.  This adapts to
        # the volatility regime.  Recommended: wider SL (survive noise)
        # and modest TP (bank the snapback).
        use_structural_sizing = bool(cfg.get("use_structural_sizing", True))
        structural_sl_buffer_atr = helpers.extract_float(cfg.get("structural_sl_buffer_atr"))
        if structural_sl_buffer_atr is None:
            structural_sl_buffer_atr = 1.0
        atr_min_tp_mult = helpers.extract_float(cfg.get("atr_min_tp_mult"))
        if atr_min_tp_mult is None:
            atr_min_tp_mult = 0.5
        atr_max_tp_mult = helpers.extract_float(cfg.get("atr_max_tp_mult"))
        if atr_max_tp_mult is None:
            atr_max_tp_mult = 4.0
        atr_min_sl_mult = helpers.extract_float(cfg.get("atr_min_sl_mult"))
        if atr_min_sl_mult is None:
            atr_min_sl_mult = 0.3
        atr_max_sl_mult = helpers.extract_float(cfg.get("atr_max_sl_mult"))
        if atr_max_sl_mult is None:
            atr_max_sl_mult = 3.0
        max_structural_sl_atr = helpers.extract_float(cfg.get("max_structural_sl_atr")) or 0.0
        max_sl_pct = helpers.extract_float(cfg.get("max_sl_pct")) or 0.0
        use_atr_sizing = bool(cfg.get("use_atr_sizing", True))
        atr_tp_multiplier = helpers.extract_float(cfg.get("atr_tp_multiplier"))
        if atr_tp_multiplier is None:
            atr_tp_multiplier = 1.8
        atr_sl_multiplier = helpers.extract_float(cfg.get("atr_sl_multiplier"))
        if atr_sl_multiplier is None:
            atr_sl_multiplier = 1.0
        # ── Minimum ATR% filter ───────────────────────────────────────
        # Skip entries on coins with ATR% below this threshold — too quiet
        # for a meaningful reversion.  0 = disabled.
        min_atr_pct = helpers.extract_float(cfg.get("min_atr_pct"))
        if min_atr_pct is None:
            min_atr_pct = 1.0
        # R:R floor for structural sizing (mirrors DEFAULT_MEAN_REVERSION).
        min_reward_risk_ratio = helpers.extract_float(cfg.get("min_reward_risk_ratio"))
        if min_reward_risk_ratio is None:
            min_reward_risk_ratio = 1.0
        bb_proximity_pct = helpers.extract_float(cfg.get("bb_proximity_pct"))
        if bb_proximity_pct is None:
            bb_proximity_pct = 0.5
        min_bb_bandwidth = helpers.extract_float(cfg.get("min_bb_bandwidth"))
        if min_bb_bandwidth is None:
            min_bb_bandwidth = 2.0
        max_bb_bandwidth = helpers.extract_float(cfg.get("max_bb_bandwidth"))
        if max_bb_bandwidth is None:
            max_bb_bandwidth = 0.0
        min_adx = helpers.extract_float(cfg.get("min_adx"))
        if min_adx is None:
            min_adx = 0.0
        max_adx = helpers.extract_float(cfg.get("max_adx"))
        if max_adx is None:
            max_adx = 28.0
        # ── Liquidity-aware gates (§3) ────────────────────────────────
        # ``require_price_in_va`` is ON by default (in ``defaults.py``): only
        # enter when price is inside the 70 % value area (mean reversion wants
        # price fading toward the mean, not trending out of value).
        # ``require_no_extreme_funding`` and ``require_balanced_book`` are OFF
        # by default (opt-in).
        require_price_in_va = bool(cfg.get("require_price_in_va", True))
        require_no_extreme_funding = bool(cfg.get("require_no_extreme_funding", False))
        funding_max_abs_rate = helpers.extract_float(cfg.get("funding_max_abs_rate"))
        if funding_max_abs_rate is None:
            funding_max_abs_rate = 0.001
        require_balanced_book = bool(cfg.get("require_balanced_book", False))
        imbalance_min = helpers.extract_float(cfg.get("imbalance_min"))
        imbalance_max = helpers.extract_float(cfg.get("imbalance_max"))
        if imbalance_min is None:
            imbalance_min = 0.6
        if imbalance_max is None:
            imbalance_max = 1.4

        market_data: dict[str, Any] = snapshot.get("market_data") or {}
        sym_data = market_data.get(symbol) or {}
        indicators = resolve_analysis_block(sym_data, cfg)

        # ── Liquidity-aware data extraction (§3) ──────────────────────
        # Read the same per-symbol fields the broader launcher uses so the
        # gates work in both live and backtest snapshots.  All gates are
        # opt-in (default off) and degrade to "pass" when data is absent.
        last_price = helpers.get_last_price(symbol)

        def _in_value_area() -> bool:
            va_high = helpers.extract_float(indicators.get("value_area_high"))
            va_low = helpers.extract_float(indicators.get("value_area_low"))
            if va_high is None or va_low is None or last_price is None:
                return True  # no VA data → neutral (don't block)
            return va_low <= last_price <= va_high

        va_ok = _in_value_area()

        funding = sym_data.get("funding_rate") or {}
        # Phase 0d: use the pre-computed 30-day rolling z-score when available;
        # falls back to the absolute-rate proxy when history is not yet seeded.
        _funding_z: float | None = sym_data.get("funding_z")
        funding_blocked_long, _f_info = funding_is_blocked(
            funding, direction="long", max_abs_rate=funding_max_abs_rate, funding_z=_funding_z
        )
        funding_blocked_short, _ = funding_is_blocked(
            funding, direction="short", max_abs_rate=funding_max_abs_rate, funding_z=_funding_z
        )

        order_book = sym_data.get("order_book") or {}
        imbalance = order_book_imbalance(order_book)
        imbalance_ok = (
            not require_balanced_book
            or imbalance is None
            or (imbalance_min <= imbalance <= imbalance_max)
        )

        # ---- Higher-timeframe regime gate ----------------------------------
        # Configurable per-strategy: "chop" (block when HTF trending — the
        # legacy MR behaviour), "trend" (block when HTF not trending), or
        # "off" (disable the gate).  Neutral (no HTF data) never blocks.
        from app.services.indicator_service import htf_regime_allows  # local import to avoid circulars

        adx_htf = helpers.extract_float(indicators.get("adx_htf"))
        chop_htf = helpers.extract_float(indicators.get("choppiness_htf"))
        htf_pref = cfg.get("htf_regime_preference", "chop")

        if not htf_regime_allows(adx_htf, chop_htf, htf_pref):
            # Market is trending → disable mean-reversion entry prematurely.
            helpers.emit_debug(
                f"MeanReversion: {symbol} — no signal (HTF regime: want {htf_pref}, "
                f"ADX_htf={adx_htf}, chop_htf={chop_htf})"
            )
            return None

        rsi = helpers.extract_float(indicators.get("rsi"))
        # Use 14-period CMF for LTF entries (gap 2); fall back to 20-period if unavailable.
        _cmf_14_block = indicators.get("cmf_14") or indicators.get("cmf") or {}
        cmf = helpers.extract_float(_cmf_14_block.get("value"))
        cmf_series_vals: list[float] = _cmf_14_block.get("series") or []
        adx = helpers.extract_float((indicators.get("adx") or {}).get("value"))

        # Bollinger Band position filter: entry must be near/beyond the band.
        _bb = indicators.get("bollinger_bands") or {}
        bb_lower = helpers.extract_float(_bb.get("lower"))
        bb_upper = helpers.extract_float(_bb.get("upper"))
        bb_middle = helpers.extract_float(_bb.get("middle"))
        bb_last_price = helpers.get_last_price(symbol)
        bb_bandwidth: float | None = (
            (bb_upper - bb_lower) / bb_middle * 100.0
            if bb_upper is not None and bb_lower is not None and bb_middle and bb_middle > 0
            else None
        )
        bb_long_ok = (
            bb_last_price is not None
            and bb_lower is not None
            and bb_last_price <= bb_lower * (1.0 + bb_proximity_pct / 100.0)
        )
        bb_short_ok = (
            bb_last_price is not None
            and bb_upper is not None
            and bb_last_price >= bb_upper * (1.0 - bb_proximity_pct / 100.0)
        )

        # HTF indicators are nested inside the LTF indicators dict.
        htf_indicators: dict[str, Any] = indicators.get("htf_indicators") or {}
        htf_ma = htf_indicators.get("moving_averages") or {}
        htf_ema50 = helpers.extract_float(htf_ma.get("ema_50"))
        htf_ema200 = helpers.extract_float(htf_ma.get("ema_200"))
        htf_bullish = htf_ema50 is not None and htf_ema200 is not None and htf_ema50 > htf_ema200
        htf_bearish = htf_ema50 is not None and htf_ema200 is not None and htf_ema50 < htf_ema200

        # Auto-disable HTF filters when no HTF data is available (e.g. 1D LTF
        # has no higher timeframe). Without this guard, require_htf_trend=True
        # would silently block every signal on 1D because htf_bullish/bearish
        # are both False when htf_indicators is absent.
        htf_available = bool(htf_indicators)
        if require_htf_trend and not htf_available:
            helpers.emit_debug(
                f"MeanReversion: {symbol} — HTF indicators unavailable, "
                f"auto-disabling require_htf_trend for this evaluation"
            )
        if require_htf_cmf and not htf_available:
            helpers.emit_debug(
                f"MeanReversion: {symbol} — HTF indicators unavailable, "
                f"auto-disabling require_htf_cmf for this evaluation"
            )

        # HTF CMF governor (gap 1): HTF CMF must agree with trade direction.
        htf_cmf = helpers.extract_float((htf_indicators.get("cmf") or {}).get("value"))
        htf_cmf_bullish = htf_cmf is not None and htf_cmf > 0
        htf_cmf_bearish = htf_cmf is not None and htf_cmf < 0

        # CMF zero-line cross (gap 3a): CMF must have just crossed zero on this bar.
        cmf_crossed_up = False
        cmf_crossed_down = False
        if require_cmf_cross and len(cmf_series_vals) >= 2:
            prev_cmf = cmf_series_vals[-2]
            if cmf is not None:
                cmf_crossed_up = cmf > 0 and prev_cmf <= 0
                cmf_crossed_down = cmf < 0 and prev_cmf >= 0

        # CMF divergence (gap 3b): price direction vs CMF direction over last 5 bars.
        bearish_div = False
        bullish_div = False
        if require_cmf_no_divergence and len(cmf_series_vals) >= 5:
            ohlcv_compact = indicators.get("ohlcv") or []
            closes = [c["close"] for c in ohlcv_compact if isinstance(c, dict) and "close" in c]
            if len(closes) >= 5:
                price_up = closes[-1] > closes[-5]
                cmf_up = cmf_series_vals[-1] > cmf_series_vals[-5]
                bearish_div = price_up and not cmf_up   # price higher, CMF lower → exhaustion
                bullish_div = not price_up and cmf_up   # price lower, CMF higher → hidden strength

        # Footprint net delta from the live market metrics (populated by _compute_custom_metrics)
        # When footprint data is structurally absent (e.g. backtest — no historical
        # trade tape), the filter is skipped rather than blocking every signal.
        # When footprint data IS present, the delta must agree with direction.
        fp_net_delta: float | None = None
        fp_data_available = False
        if require_footprint_delta:
            fp_data = (sym_data.get("custom_metrics") or {}).get("footprint") or helpers.compute_footprint(symbol)
            if fp_data:
                fp_data_available = True
                fp_net_delta = helpers.extract_float(fp_data.get("net_delta"))

        # ── Candle rejection filter ──────────────────────────────────────────
        # Requires the current candle to show a rejection wick — i.e., the close
        # is significantly below the high (for shorts) or above the low (for longs).
        # This prevents entering mid-spike; the candle must show exhaustion.
        # candle_rejection_pct = minimum wick size as % of candle range.
        candle_rejection_long_ok = False
        candle_rejection_short_ok = False
        if require_candle_rejection:
            ohlcv_compact = indicators.get("ohlcv") or []
            if ohlcv_compact and isinstance(ohlcv_compact[-1], dict):
                _c = ohlcv_compact[-1]
                _high = helpers.extract_float(_c.get("high"))
                _low = helpers.extract_float(_c.get("low"))
                _close = helpers.extract_float(_c.get("close"))
                _open = helpers.extract_float(_c.get("open"))
                if _high is not None and _low is not None and _close is not None:
                    _range = _high - _low
                    if _range > 0:
                        # True wick: upper = high - max(close, open),
                        # lower = min(close, open) - low.  Using close alone
                        # overstates the upper wick on a bearish rejection
                        # candle (close < open), weakening the exhaustion test.
                        _body_high = max(_close, _open) if _open is not None else _close
                        _body_low = min(_close, _open) if _open is not None else _close
                        _upper_wick = _high - _body_high
                        _lower_wick = _body_low - _low
                        _upper_wick_pct = (_upper_wick / _range) * 100.0
                        _lower_wick_pct = (_lower_wick / _range) * 100.0
                        candle_rejection_long_ok = _lower_wick_pct >= candle_rejection_pct
                        candle_rejection_short_ok = _upper_wick_pct >= candle_rejection_pct

        # ── VWAP reversion filter ────────────────────────────────────────────
        # Requires price to be extended from VWAP (confirming the spike) AND
        # the current candle closing back toward VWAP (confirming reversion started).
        # vwap_min_distance_pct = minimum % distance from VWAP to qualify as "extended".
        vwap_value = helpers.extract_float(indicators.get("vwap"))
        vwap_long_ok = False
        vwap_short_ok = False
        if require_vwap_reversion and vwap_value is not None and vwap_value > 0 and bb_last_price is not None:
            _vwap_dist_pct = abs(bb_last_price - vwap_value) / vwap_value * 100.0
            if _vwap_dist_pct >= vwap_min_distance_pct:
                # Price is extended from VWAP. Now check if this candle is closing
                # back toward VWAP (reversion started).
                ohlcv_compact = indicators.get("ohlcv") or []
                if len(ohlcv_compact) >= 2 and isinstance(ohlcv_compact[-1], dict):
                    _prev_close = helpers.extract_float(ohlcv_compact[-2].get("close"))
                    _curr_close = helpers.extract_float(ohlcv_compact[-1].get("close"))
                    if _prev_close is not None and _curr_close is not None:
                        # For longs: price below VWAP, closing up toward it
                        vwap_long_ok = (
                            bb_last_price < vwap_value
                            and _curr_close > _prev_close
                        )
                        # For shorts: price above VWAP, closing down toward it
                        vwap_short_ok = (
                            bb_last_price > vwap_value
                            and _curr_close < _prev_close
                        )

        # ── Volume RSI cooling filter ────────────────────────────────────────
        # Volume RSI measures volume momentum. When extremely high, the spike
        # is still being driven by heavy volume. Wait for it to cool below
        # volume_rsi_max before entering — this signals buying pressure is fading.
        volume_rsi_series = indicators.get("volume_rsi_series") or []
        volume_rsi_value: float | None = None
        if volume_rsi_series:
            volume_rsi_value = helpers.extract_float(volume_rsi_series[-1])
        volume_cooling_ok = (
            not require_volume_cooling
            or (volume_rsi_value is not None and volume_rsi_value < volume_rsi_max)
        )

        # ── Volume-participation gate ────────────────────────────────
        volume_ok = True
        vol_ratio: float | None = None
        if require_min_volume:
            volume_ok, vol_ratio = volume_participation_ok(
                indicators, min_ratio=min_volume_ratio, lookback=volume_lookback
            )

        # ── Regime gate: BB bandwidth percentile ──────────────────────
        # MR works best in low-volatility chop (low bandwidth percentile).
        ohlcv_compact = indicators.get("ohlcv") or []
        bw_percentile = compute_bb_bandwidth_percentile(
            ohlcv_compact, bb_bandwidth, lookback=int(regime_lookback)
        )
        # Neutral-on-missing-data (consistent with every other gate): when the
        # percentile cannot be ranked (insufficient history or no BB bandwidth)
        # we degrade to pass rather than silently blocking every signal.
        regime_ok = True
        if require_regime:
            if bw_percentile is None:
                helpers.emit_debug(
                    f"MeanReversion: {symbol} — regime gate skipped "
                    "(insufficient history / BB bandwidth unavailable)"
                )
            else:
                regime_ok = bw_percentile <= max_bb_bandwidth_percentile

        # ── Minimum ATR% filter ──────────────────────────────────────
        # Skip entries on coins too quiet for a meaningful reversion.
        atr_pct_value = helpers.extract_float(indicators.get("atr_pct"))
        atr_ok = (
            min_atr_pct <= 0
            or (atr_pct_value is not None and atr_pct_value >= min_atr_pct)
        )

        if rsi is None:
            helpers.emit_debug(f"MeanReversion: {symbol} — no entry signal (RSI unavailable)")
            return None
        if min_adx > 0 and (adx is None or adx < min_adx):
            helpers.emit_debug(
                f"MeanReversion: {symbol} — no entry signal "
                f"(ADX={'n/a' if adx is None else f'{adx:.1f}'} < min={min_adx:.1f})"
            )
            return None
        if max_adx > 0 and adx is not None and adx > max_adx:
            helpers.emit_debug(
                f"MeanReversion: {symbol} — no entry signal "
                f"(ADX={adx:.1f} > max={max_adx:.1f})"
            )
            return None
        if min_bb_bandwidth > 0 and (bb_bandwidth is None or bb_bandwidth < min_bb_bandwidth):
            helpers.emit_debug(
                f"MeanReversion: {symbol} — no entry signal "
                f"(BB bandwidth={bb_bandwidth:.2f}% < min={min_bb_bandwidth:.2f}%)"
                if bb_bandwidth is not None else
                f"MeanReversion: {symbol} — no entry signal (BB bandwidth unavailable, min={min_bb_bandwidth:.2f}%)"
            )
            return None
        if max_bb_bandwidth > 0 and bb_bandwidth is not None and bb_bandwidth > max_bb_bandwidth:
            helpers.emit_debug(
                f"MeanReversion: {symbol} — no entry signal "
                f"(BB bandwidth={bb_bandwidth:.2f}% > max={max_bb_bandwidth:.2f}%)"
            )
            return None

        buy_signal = (
            rsi < rsi_oversold
            and (not require_cmf or (cmf is not None and cmf > 0))
            and (not require_htf_cmf or not htf_available or htf_cmf_bullish)
            and (not require_cmf_cross or cmf_crossed_up)
            and (not require_cmf_no_divergence or not bearish_div)
            and (not require_htf_trend or not htf_available or htf_bullish)
            and (not require_footprint_delta or not fp_data_available or (fp_net_delta is not None and fp_net_delta > 0))
            and (not require_bb_position or bb_long_ok)
            and (not require_candle_rejection or candle_rejection_long_ok)
            and (not require_vwap_reversion or vwap_long_ok)
            and volume_cooling_ok
            and regime_ok
            and atr_ok
            and (not require_price_in_va or va_ok)
            and (not require_no_extreme_funding or not funding_blocked_long)
            and imbalance_ok
            and volume_ok
        )
        sell_signal = (
            rsi > rsi_overbought
            and (not require_cmf or (cmf is not None and cmf < 0))
            and (not require_htf_cmf or not htf_available or htf_cmf_bearish)
            and (not require_cmf_cross or cmf_crossed_down)
            and (not require_cmf_no_divergence or not bullish_div)
            and (not require_htf_trend or not htf_available or htf_bearish)
            and (not require_footprint_delta or not fp_data_available or (fp_net_delta is not None and fp_net_delta < 0))
            and (not require_bb_position or bb_short_ok)
            and (not require_candle_rejection or candle_rejection_short_ok)
            and (not require_vwap_reversion or vwap_short_ok)
            and volume_cooling_ok
            and regime_ok
            and atr_ok
            and (not require_price_in_va or va_ok)
            and (not require_no_extreme_funding or not funding_blocked_short)
            and imbalance_ok
            and volume_ok
        )

        # ------------------------------------------------------------------
        # Unified TP/SL sizing via trade_management
        # ------------------------------------------------------------------

        from app.services.trade_management import OrderContext, compute_tp_sl_pct

        entry_price = bb_last_price or helpers.get_last_price(symbol)

        atr_tf_pct = helpers.extract_float(indicators.get("atr_pct")) or 1.0  # fallback to small >0
        atr_htf_pct = helpers.extract_float(indicators.get("atr_pct_htf")) or atr_tf_pct

        vpoc = helpers.extract_float(indicators.get("vpoc"))
        va_width = helpers.extract_float(indicators.get("value_area_width"))
        swing_high = helpers.extract_float(indicators.get("swing_high"))
        swing_low = helpers.extract_float(indicators.get("swing_low"))

        side = "long" if buy_signal else "short" if sell_signal else None

        if side is not None:
            static_tp = helpers.extract_float(config.get("tp_pct"))
            static_sl = helpers.extract_float(config.get("sl_pct"))

            # ── Thesis-specific structural levels ─────────────────────────
            # TP at BB middle (the mean price reverts to).  SL is anchored to
            # *validated* structure rather than the live forming wick, which
            # is an active stop-hunt target on 15m alts.  Anchor priority:
            #   1. swing low/high (macro pivot, fully closed-bar data)
            #   2. value-area edge (value_area_low/high)
            #   3. the previous *closed* candle's wick + buffer
            #   4. the forming wick + buffer (last resort, logged)
            # The buffer is scaled by the adaptive-ATR regime when enabled
            # (F6) so volatile regimes get a proportionally wider stop.
            tp_target: float | None = None
            sl_level: float | None = None
            if use_structural_sizing and entry_price and bb_middle and bb_middle > 0:
                atr_price = (atr_tf_pct / 100.0) * entry_price
                # Adaptive-ATR regime scaling for the structural SL buffer.
                _buffer = structural_sl_buffer_atr
                if config.get("use_adaptive_atr", False):
                    _base_atr = helpers.extract_float(indicators.get("atr_pct")) or atr_tf_pct
                    if _base_atr < 1.5:
                        _buffer *= 1.20
                    elif _base_atr < 3.0:
                        _buffer *= 1.80
                    else:
                        _buffer *= 2.50

                ohlcv_compact = indicators.get("ohlcv") or []
                # The last candle in the launcher path is already the previous
                # *closed* candle (see _build_closed_candle_snapshot).  In the
                # direct/backtest path it may be the forming bar — we prefer
                # structure over the wick regardless.
                _curr = ohlcv_compact[-1] if ohlcv_compact and isinstance(ohlcv_compact[-1], dict) else {}
                curr_low = helpers.extract_float(_curr.get("low"))
                curr_high = helpers.extract_float(_curr.get("high"))
                va_low = helpers.extract_float(indicators.get("value_area_low"))
                va_high = helpers.extract_float(indicators.get("value_area_high"))

                # Only anchors on the protective side of the entry count: at
                # an MR long, price has just made new lows, so the latest
                # pivot low is usually ABOVE the entry.  Anchoring there gave
                # a level above the entry, which calculate() mirrors into a
                # tiny stop (its abs distance, clamped to the ATR minimum).
                _structure = indicators.get("structure") or {}
                if side == "long":
                    tp_target = bb_middle
                    _anchor, _src = _protective_anchor(
                        side, entry_price,
                        _pivot_prices(_structure.get("swing_lows"), swing_low, helpers),
                        va_low, curr_low,
                    )
                    swing_low = _anchor if _src == "swing" else None
                    if _anchor is not None:
                        sl_level = _anchor - _buffer * atr_price
                    else:
                        helpers.emit_debug(
                            f"MeanReversion: {symbol} — structural SL unavailable "
                            "(no swing low / value_area_low / candle low below the entry); "
                            "falling back to ATR/static"
                        )
                else:
                    tp_target = bb_middle
                    _anchor, _src = _protective_anchor(
                        side, entry_price,
                        _pivot_prices(_structure.get("swing_highs"), swing_high, helpers),
                        va_high, curr_high,
                    )
                    swing_high = _anchor if _src == "swing" else None
                    if _anchor is not None:
                        sl_level = _anchor + _buffer * atr_price
                    else:
                        helpers.emit_debug(
                            f"MeanReversion: {symbol} — structural SL unavailable "
                            "(no swing high / value_area_high / candle high above the entry); "
                            "falling back to ATR/static"
                        )

            if (
                sl_level is not None
                and max_structural_sl_atr > 0
                and entry_price
                and abs(entry_price - sl_level) > max_structural_sl_atr * (atr_tf_pct / 100.0) * entry_price
            ):
                helpers.emit_debug(
                    f"MeanReversion: {symbol} — no signal (structural stop "
                    f"{abs(entry_price - sl_level) / entry_price * 100:.2f}% is more than "
                    f"{max_structural_sl_atr:g} ATR ({atr_tf_pct:.2f}%) from the entry)"
                )
                return None

            tp_pct_final: float | None = None
            sl_pct_final: float | None = None
            if entry_price is not None:
                tp_pct_final, sl_pct_final = compute_tp_sl_pct(
                    entry=entry_price,
                    side=side,
                    ctx=OrderContext(
                        atr_tf_pct=atr_tf_pct,
                        atr_htf_pct=atr_htf_pct,
                        vpoc=vpoc,
                        value_area_width=va_width,
                        swing_high=swing_high,
                        swing_low=swing_low,
                        last_price=entry_price,
                        tp_target=tp_target,
                        sl_level=sl_level,
                        structural_sl_buffer_atr=structural_sl_buffer_atr,
                        atr_min_tp_mult=atr_min_tp_mult,
                        atr_max_tp_mult=atr_max_tp_mult,
                        atr_min_sl_mult=atr_min_sl_mult,
                        atr_max_sl_mult=atr_max_sl_mult,
                        min_reward_risk_ratio=min_reward_risk_ratio,
                    ),
                    static_tp_pct=static_tp,
                    static_sl_pct=static_sl,
                    atr_tp_multiplier=atr_tp_multiplier if use_atr_sizing else None,
                    atr_sl_multiplier=atr_sl_multiplier if use_atr_sizing else None,
                )

                # Defensive audit: a degraded structural exit (R:R < 1.0) that
                # fell back to ATR/static should be visible in /debug rather than
                # silently shipped.  The launcher R:R guardrail still owns the
                # final go/no-go, but this surfaces the fallback path.
                if (
                    tp_pct_final is not None
                    and sl_pct_final is not None
                    and sl_pct_final > 0
                    and (tp_pct_final / sl_pct_final) < 1.0
                ):
                    helpers.emit_debug(
                        f"MeanReversion: {symbol} — low R:R {tp_pct_final/sl_pct_final:.2f} "
                        f"(tp={tp_pct_final:.3f}% / sl={sl_pct_final:.3f}%) — "
                        "structural exit likely degraded to ATR/static fallback"
                    )

                if max_sl_pct > 0 and sl_pct_final is not None and sl_pct_final > max_sl_pct:
                    helpers.emit_debug(
                        f"MeanReversion: {symbol} — no signal (stop {sl_pct_final:.2f}% "
                        f"> max_sl_pct {max_sl_pct:g}%)"
                    )
                    return None

            return StrategySignal(
                direction="buy" if side == "long" else "sell",
                strategy_name=self.name,
                    tp_pct=tp_pct_final,
                    sl_pct=sl_pct_final,
                    rationale=(
                        f"MeanReversion {'BUY' if side=='long' else 'SELL'}: RSI={rsi:.1f}"
                        f" {'<' if side=='long' else '>'}{rsi_oversold if side=='long' else rsi_overbought} [trade_mgmt]"
                    ),
                )

        # Build a human-readable breakdown of which filters blocked the signal.
        rsi_str = f"RSI={rsi:.1f} (need <{rsi_oversold} or >{rsi_overbought})"
        parts = [rsi_str]
        if require_cmf:
            parts.append(f"CMF14={cmf:.3f}" if cmf is not None else "CMF14=n/a")
        if require_htf_cmf:
            if not htf_available:
                parts.append("HTF_CMF=skipped(no HTF data)")
            elif htf_cmf is not None:
                parts.append(f"HTF_CMF={htf_cmf:.3f}")
            else:
                parts.append("HTF_CMF=n/a")
        if require_cmf_cross:
            parts.append(f"CMF_cross={'up' if cmf_crossed_up else 'down' if cmf_crossed_down else 'none'}")
        if require_cmf_no_divergence:
            if bearish_div:
                parts.append("CMF_div=bearish")
            elif bullish_div:
                parts.append("CMF_div=bullish")
            else:
                parts.append("CMF_div=none")
        if require_htf_trend:
            if not htf_available:
                parts.append("HTF EMA=skipped(no HTF data)")
            elif htf_ema50 is not None and htf_ema200 is not None:
                parts.append(f"HTF EMA50={htf_ema50:.4g}/EMA200={htf_ema200:.4g} ({'bull' if htf_bullish else 'bear' if htf_bearish else 'flat'})")
            else:
                parts.append("HTF EMA=n/a")
        if require_footprint_delta:
            if not fp_data_available:
                parts.append("fp_delta=skipped(no data)")
            elif fp_net_delta is not None:
                parts.append(f"fp_delta={fp_net_delta:.2f}")
            else:
                parts.append("fp_delta=n/a")
        if require_bb_position:
            if bb_last_price is not None and bb_lower is not None and bb_upper is not None:
                parts.append(
                    f"BB lower={bb_lower:.4g}/upper={bb_upper:.4g}/price={bb_last_price:.4g} "
                    f"(long={'ok' if bb_long_ok else 'blocked'}, short={'ok' if bb_short_ok else 'blocked'})"
                )
            else:
                parts.append("BB=n/a")
        if min_bb_bandwidth > 0 or max_bb_bandwidth > 0:
            parts.append(
                f"BB_bw={bb_bandwidth:.2f}%" if bb_bandwidth is not None else "BB_bw=n/a"
            )
        if require_candle_rejection:
            parts.append(f"candle_rej={'ok' if (candle_rejection_long_ok or candle_rejection_short_ok) else 'blocked'}")
        if require_regime:
            parts.append(
                f"regime=BW_pct {bw_percentile:.0f} ({'ok' if regime_ok else 'blocked'}, "
                f"max {max_bb_bandwidth_percentile:.0f})"
                if bw_percentile is not None else "regime=skipped"
            )
        if not atr_ok:
            parts.append("ATR%=blocked")
        if require_vwap_reversion:
            if vwap_value is not None and bb_last_price is not None:
                _vwap_dist = abs(bb_last_price - vwap_value) / vwap_value * 100.0 if vwap_value > 0 else 0.0
                parts.append(f"VWAP={vwap_value:.4g}/dist={_vwap_dist:.2f}% (long={'ok' if vwap_long_ok else 'blocked'}, short={'ok' if vwap_short_ok else 'blocked'})")
            else:
                parts.append("VWAP=n/a")
        if require_volume_cooling:
            parts.append(f"vol_rsi={volume_rsi_value:.1f}" if volume_rsi_value is not None else "vol_rsi=n/a")
        if require_price_in_va:
            if helpers.extract_float(indicators.get("value_area_high")) is not None:
                parts.append(
                    f"in_va={'ok' if va_ok else 'blocked'}"
                    f"(va_low={helpers.extract_float(indicators.get('value_area_low'))}, "
                    f"va_high={helpers.extract_float(indicators.get('value_area_high'))})"
                )
            else:
                parts.append("in_va=n/a")
        if require_no_extreme_funding:
            if _f_info.get("available"):
                parts.append(f"funding={_f_info['rate']:.5g} (blocked={'yes' if (funding_blocked_long or funding_blocked_short) else 'no'})")
            else:
                parts.append("funding=n/a")
        if require_balanced_book:
            parts.append(f"imbalance={imbalance:.3f}" if imbalance is not None else "imbalance=n/a")
        if require_min_volume:
            parts.append(
                f"vol={vol_ratio:.2f}" if vol_ratio is not None else "vol=n/a"
            )
        helpers.emit_debug(f"MeanReversion: {symbol} — no entry signal ({', '.join(parts)})")
        return None


def _pivot_prices(pivots: Any, latest: float | None, helpers: Any) -> list[float]:
    """Pivot prices from ``structure`` swing lists, plus the flattened scalar."""
    out: list[float] = []
    for p in pivots or []:
        price = helpers.extract_float(p.get("price")) if isinstance(p, dict) else None
        if price is not None and price > 0:
            out.append(price)
    if latest is not None and latest > 0:
        out.append(latest)
    return out


def _protective_anchor(
    side: str, entry: float, pivots: list[float], va_edge: float | None, candle_extreme: float | None,
) -> tuple[float | None, str | None]:
    """Structural SL anchor on the protective side of *entry*.

    Long: the nearest pivot low below the entry, else the value-area low if
    below, else the signal candle's low if below.  Short mirrors.  Returns
    ``(anchor, source)``; ``(None, None)`` when nothing qualifies.
    """
    if side == "long":
        below = [p for p in pivots if p < entry]
        if below:
            return max(below), "swing"
        for level, src in ((va_edge, "va"), (candle_extreme, "candle")):
            if level is not None and 0 < level < entry:
                return level, src
    else:
        above = [p for p in pivots if p > entry]
        if above:
            return min(above), "swing"
        for level, src in ((va_edge, "va"), (candle_extreme, "candle")):
            if level is not None and level > entry:
                return level, src
    return None, None
