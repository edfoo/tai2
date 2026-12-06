"""Shared-helper fixes from the liquidity_sweep review (2026-12-06)."""
from __future__ import annotations

import numpy as np
import pandas as pd
import pandas_ta as ta

from app.services.backtest.engine import backtest_data_gaps
from app.services.strategies import compute_bb_bandwidth_percentile, fractal_swings


def _c(low: float, high: float) -> dict[str, float]:
    return {"open": (low + high) / 2, "high": high, "low": low, "close": (low + high) / 2}


class TestFractalPivotsNeedFullConfirmation:
    def test_low_one_candle_before_the_sweep_candle_is_not_a_pivot(self) -> None:
        # Body (all but the last candle): a confirmed pivot low 95 at index 4
        # (3 higher lows each side) and, at index 9, a lower low 94 with only
        # one candle after it.  The old truncated window took 94.
        lows = [99, 98, 97, 96, 95, 96, 97, 98, 97, 94, 96]
        candles = [_c(lo, lo + 2) for lo in lows] + [_c(93, 97)]
        swing_low, _, _ = fractal_swings(candles, pivot_bars=3)
        assert swing_low == 95

    def test_first_candles_of_the_window_are_not_pivots(self) -> None:
        # Index 1 (low 90) has only one candle to its left.
        lows = [92, 90, 93, 94, 95, 94, 93, 92, 93, 94, 95]
        candles = [_c(lo, lo + 2) for lo in lows] + [_c(93, 97)]
        swing_low, _, _ = fractal_swings(candles, pivot_bars=3)
        assert swing_low == 92


def test_bandwidth_percentile_ranks_against_the_same_stdev_as_bbands() -> None:
    # A flat-volatility random walk: the current bandwidth is typical, so it
    # should rank near the middle.  With the population-stdev proxy every
    # history value was ~2.6% narrower and the current bar ranked too high.
    rng = np.random.default_rng(7)
    over = []
    for _ in range(200):
        close = pd.Series(100 + np.cumsum(rng.normal(0, 0.3, 150)))
        bb = ta.bbands(close=close, length=20)
        cur = (bb.iloc[-1, 2] - bb.iloc[-1, 0]) / bb.iloc[-1, 1] * 100
        pct = compute_bb_bandwidth_percentile([{"close": x} for x in close], cur, 50)
        # The current bar's own proxy equals ``cur`` and is not counted below
        # it, so an unbiased rank is computed against the other 49 values.
        window = close.iloc[-20:]
        assert abs(4 * window.std(ddof=1) / window.mean() * 100 - cur) < 1e-9
        over.append(pct)
    assert 40 < float(np.mean(over)) < 55


def test_book_imbalance_gate_warns_in_backtest() -> None:
    cfg = {"strategies": {"liquidity_sweep": {"enabled": True, "require_book_imbalance": True}}}
    assert any("require_book_imbalance" in m for m in backtest_data_gaps(cfg))


def test_ema_trend_requirement_off_by_default() -> None:
    from app.services.strategies.defaults import strategy_defaults

    assert strategy_defaults("liquidity_sweep")["require_htf_trend"] is False


def test_vwap_funding_gate_warns_in_backtest() -> None:
    cfg = {"strategies": {"vwap_reversion": {"enabled": True, "require_no_funding_bias": True}}}
    assert any("require_no_funding_bias" in m for m in backtest_data_gaps(cfg))


class TestReclaimHoldsAtEntry:
    """The sweep is read from the closed candle; the entry can come later in
    the next bar.  If price is back through the swept level, the reclaim
    failed and LS must not fade it."""

    @staticmethod
    def _run(sweep: dict[str, float], price: float):
        from app.services.strategies import StrategyHelpers
        from app.services.strategies.liquidity_sweep import LiquiditySweepStrategy

        # 11 range candles 99–101 (no pivots → trailing min/max ≈ 98.99/101.01).
        prior = [{"open": 100.0, "high": 101.0 + i * 0.001, "low": 99.0 - i * 0.001,
                  "close": 100.0, "volume": 100.0} for i in range(11)]
        block = {"adx": {"value": 20.0}, "atr_pct": 2.0, "ohlcv": prior + [sweep],
                 "bollinger_bands": {"lower": 95.0, "upper": 105.0, "middle": 100.0}}
        snap = {"market_data": {"S": {"indicators": block}}}
        log: list[str] = []
        helpers = StrategyHelpers(
            extract_float=lambda v: None if v is None else float(v),
            emit_debug=log.append, get_last_price=lambda s: price,
            compute_footprint=lambda s: {},
        )
        cfg = {"enabled": True, "analysis_timeframe": None, "htf_regime_preference": "off",
               "lookback": 10, "sweep_penetration_mode": "pct", "require_volume_spike": False,
               "max_adx": 0.0, "require_regime": False, "min_atr_pct": 0.0,
               "require_close_in_va": False, "use_atr_sizing": False}
        return LiquiditySweepStrategy().evaluate("S", snap, cfg, helpers), log

    LOW_SWEEP = {"open": 99.5, "high": 100.8, "low": 98.5, "close": 100.5, "volume": 200.0}
    HIGH_SWEEP = {"open": 100.5, "high": 101.5, "low": 99.2, "close": 99.5, "volume": 200.0}

    def test_long_with_price_still_above_the_swept_low(self) -> None:
        signal, _ = self._run(self.LOW_SWEEP, price=100.3)
        assert signal is not None and signal.direction == "buy"

    def test_long_blocked_when_price_fell_back_below(self) -> None:
        signal, log = self._run(self.LOW_SWEEP, price=98.9)
        assert signal is None
        assert any("reclaim lost at entry" in line for line in log)

    def test_short_blocked_when_price_rose_back_above(self) -> None:
        assert self._run(self.HIGH_SWEEP, price=99.6)[0] is not None
        signal, log = self._run(self.HIGH_SWEEP, price=101.2)
        assert signal is None
        assert any("reclaim lost at entry" in line for line in log)
