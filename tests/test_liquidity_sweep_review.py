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
