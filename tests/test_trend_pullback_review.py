"""trend_pullback fixes from the strategy review (2026-12-06)."""
from __future__ import annotations

from typing import Any

from app.services.strategies import StrategyHelpers
from app.services.strategies.trend_pullback import TrendPullbackStrategy

SYM = "TEST-USDT-SWAP"


def _snapshot(curr: dict[str, float], *, htf: bool = True) -> dict[str, Any]:
    prev = {"ts": 0, "open": 99.5, "high": 99.8, "low": 98.8, "close": 99.0, "volume": 10.0}
    block: dict[str, Any] = {
        "atr_pct": 1.5, "adx": {"value": 25.0},
        "moving_averages": {"ema_21": 100.0},
        "ohlcv": [prev, {"ts": 900_000, "volume": 10.0, **curr}],
    }
    if htf:
        block["htf_indicators"] = {"moving_averages": {"ema_50": 110.0, "ema_200": 100.0}}
    return {"market_data": {SYM: {"indicators": block}}}


def _evaluate(curr: dict[str, float], **kw: Any) -> tuple[Any, list[str]]:
    log: list[str] = []
    helpers = StrategyHelpers(
        extract_float=lambda v: None if v is None else float(v),
        emit_debug=log.append, get_last_price=lambda s: 100.1,
        compute_footprint=lambda s: {},
    )
    cfg = {"enabled": True, "analysis_timeframe": None, "htf_regime_preference": "off",
           "use_vwap_as_level": False, "require_poc_proximity": False,
           "use_structural_sizing": False, **kw}
    return TrendPullbackStrategy().evaluate(SYM, _snapshot(curr), cfg, helpers), log


# Range 99.0–100.2 (1.2); close 100.1 above the previous close 99.0.
NO_WICK = {"open": 99.0, "high": 100.2, "low": 99.0, "close": 100.1}   # full body, 0% lower wick
HAMMER = {"open": 99.6, "high": 100.2, "low": 99.0, "close": 100.1}    # 50% lower wick


class TestRejectionWick:
    def test_full_body_candle_has_no_rejection_wick(self) -> None:
        signal, log = _evaluate(NO_WICK)
        assert signal is None
        assert any("candle(long=blocked" in line for line in log)

    def test_candle_with_a_lower_wick_passes(self) -> None:
        signal, _ = _evaluate(HAMMER)
        assert signal is not None and signal.direction == "buy"


class TestCompletedPullback:
    def test_without_htf_trend_one_completed_direction_is_enough(self) -> None:
        # No HTF data → both directions allowed; close 100.1 is above EMA 100
        # (long completed).  The old test also demanded close below the level.
        log: list[str] = []
        helpers = StrategyHelpers(
            extract_float=lambda v: None if v is None else float(v),
            emit_debug=log.append, get_last_price=lambda s: 100.1,
            compute_footprint=lambda s: {},
        )
        cfg = {"enabled": True, "analysis_timeframe": None, "htf_regime_preference": "off",
               "use_vwap_as_level": False, "require_poc_proximity": False,
               "use_structural_sizing": False, "require_completed_pullback": True}
        signal = TrendPullbackStrategy().evaluate(SYM, _snapshot(HAMMER, htf=False), cfg, helpers)
        assert not any("pullback touch not completed" in line for line in log)
        assert signal is not None and signal.direction == "buy"
