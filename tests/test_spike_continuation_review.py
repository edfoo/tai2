"""spike_continuation fixes from the strategy review (2026-12-06).

``max_spike_extension_atr`` anchors on the first recent candle whose volume RSI
reached ``volume_rsi_min``.  It indexed ``volume_rsi_series`` with positions
from ``ohlcv``, but the series is shorter (RSI warm-up NaNs dropped, capped at
200), so the lookup always fell off the end, no origin was found and the gate
never blocked anything — live or backtest.
"""
from __future__ import annotations

from typing import Any

import pytest

from app.services.strategies import StrategyHelpers
from app.services.strategies.spike_continuation import SpikeContinuationStrategy

SYM = "TEST-USDT-SWAP"
N = 40  # candles; the volume-RSI series is 14 shorter, like pandas-ta output


def _snapshot(last_close: float) -> dict[str, Any]:
    ohlcv = [{"ts": i * 900_000, "open": 100.0, "high": 100.5, "low": 99.5,
              "close": 100.0, "volume": 10.0} for i in range(N)]
    # Spike origin two candles back (low 100), then the current candle.
    ohlcv[-3] = {"ts": (N - 3) * 900_000, "open": 100.0, "high": 101.0, "low": 100.0,
                 "close": 101.0, "volume": 50.0}
    ohlcv[-1] = {"ts": (N - 1) * 900_000, "open": last_close - 0.5, "high": last_close,
                 "low": last_close - 0.6, "close": last_close, "volume": 60.0}
    vrsi = [50.0] * (N - 14)
    vrsi[-3] = 80.0   # aligned from the end with ohlcv[-3]
    vrsi[-1] = 85.0
    block = {
        "rsi": 65.0, "rsi_series": [60.0, 65.0], "volume_rsi_series": vrsi,
        "bollinger_bands": {"lower": 95.0, "middle": 100.0, "upper": 104.0},
        "adx": {"value": 25.0}, "atr_pct": 1.0, "ohlcv": ohlcv,
    }
    return {"market_data": {SYM: {"indicators": block}}}


def _cfg(**kw: Any) -> dict[str, Any]:
    return {"enabled": True, "analysis_timeframe": None, "htf_regime_preference": "off",
            "require_regime": False, "require_oi_confirmation": False, **kw}


def _evaluate(last_close: float, **kw: Any) -> tuple[Any, list[str]]:
    log: list[str] = []
    helpers = StrategyHelpers(
        extract_float=lambda v: None if v is None else float(v),
        emit_debug=log.append, get_last_price=lambda s: last_close,
        compute_footprint=lambda s: {},
    )
    return SpikeContinuationStrategy().evaluate(SYM, _snapshot(last_close), _cfg(**kw), helpers), log


def test_entry_close_to_the_spike_origin_passes() -> None:
    signal, _ = _evaluate(104.5, max_spike_extension_atr=5.0)  # 4.5 ATR from the origin, under 5
    assert signal is not None and signal.direction == "buy"


@pytest.mark.parametrize("cap", [3.0])
def test_entry_far_past_the_spike_origin_is_blocked(cap: float) -> None:
    signal, log = _evaluate(104.5, max_spike_extension_atr=cap)
    assert signal is None
    assert any("spike_ext=4.50ATR" in line for line in log)


def test_gate_off_lets_it_through() -> None:
    signal, _ = _evaluate(104.5, max_spike_extension_atr=0)
    assert signal is not None


def test_extension_is_measured_to_the_entry_price() -> None:
    """The signal candle closed 2.5 ATR from the origin, but price has since run
    to 4.5 ATR (the BB breakout reads the current price, so SC can fire well
    after the candle closed).  The cap applies to where the entry happens."""
    log: list[str] = []
    helpers = StrategyHelpers(
        extract_float=lambda v: None if v is None else float(v),
        emit_debug=log.append, get_last_price=lambda s: 104.5,
        compute_footprint=lambda s: {},
    )
    strat = SpikeContinuationStrategy()
    assert strat.evaluate(SYM, _snapshot(102.5), _cfg(max_spike_extension_atr=3.0), helpers) is None
    assert any("spike_ext=4.50ATR" in line for line in log)
    # Same closed candle, price still near its close → allowed.
    helpers_near = StrategyHelpers(
        extract_float=lambda v: None if v is None else float(v),
        emit_debug=log.append, get_last_price=lambda s: 104.1,
        compute_footprint=lambda s: {},
    )
    assert strat.evaluate(SYM, _snapshot(102.5), _cfg(max_spike_extension_atr=5.0), helpers_near) is not None


class TestBacktestDataGapWarnings:
    """The backtest has no OI or footprint history; it says so when a config
    relies on them (the footprint warning read the wrong config section)."""

    def test_sc_oi_gate_on_by_default_warns(self) -> None:
        from app.services.backtest.engine import backtest_data_gaps

        msgs = backtest_data_gaps({"strategies": {"spike_continuation": {"enabled": True}}})
        assert len(msgs) == 1 and "require_oi_confirmation" in msgs[0]

    def test_sc_oi_gate_off_is_quiet(self) -> None:
        from app.services.backtest.engine import backtest_data_gaps

        cfg = {"strategies": {"spike_continuation": {"enabled": True, "require_oi_confirmation": False}}}
        assert backtest_data_gaps(cfg) == []

    def test_mr_footprint_warns_from_launcher_config(self) -> None:
        from app.services.backtest.engine import backtest_data_gaps

        cfg = {"strategies": {"mean_reversion": {"enabled": True, "require_footprint_delta": True}}}
        assert any("require_footprint_delta" in m for m in backtest_data_gaps(cfg))

    def test_disabled_strategy_is_quiet(self) -> None:
        from app.services.backtest.engine import backtest_data_gaps

        assert backtest_data_gaps({"strategies": {"spike_continuation": {"enabled": False}}}) == []
