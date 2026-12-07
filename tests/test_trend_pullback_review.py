"""trend_pullback fixes from the strategy review (2026-12-06)."""
from __future__ import annotations

from typing import Any

from app.services.strategies import StrategyHelpers
from app.services.strategies.trend_pullback import TrendPullbackStrategy

SYM = "TEST-USDT-SWAP"


def _snapshot(curr: dict[str, float], *, htf: bool = True,
              prev: dict[str, float] | None = None) -> dict[str, Any]:
    prev = prev or {"ts": 0, "open": 99.5, "high": 99.8, "low": 98.8, "close": 99.0, "volume": 10.0}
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
           "use_structural_sizing": False, "require_trend_side_approach": False, **kw}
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
               "use_structural_sizing": False, "require_completed_pullback": True,
               "require_trend_side_approach": False}
        signal = TrendPullbackStrategy().evaluate(SYM, _snapshot(HAMMER, htf=False), cfg, helpers)
        assert not any("pullback touch not completed" in line for line in log)
        assert signal is not None and signal.direction == "buy"


class TestTrendSideApproach:
    """In an uptrend a long needs price to come DOWN to the level: previous
    close above it, last candle reaching it.  Rising into the EMA from below
    is resistance, not a pullback."""

    def _run(self, prev: dict[str, float], curr: dict[str, float]) -> tuple[Any, list[str]]:
        log: list[str] = []
        helpers = StrategyHelpers(
            extract_float=lambda v: None if v is None else float(v),
            emit_debug=log.append, get_last_price=lambda s: 100.3,
            compute_footprint=lambda s: {},
        )
        cfg = {"enabled": True, "analysis_timeframe": None, "htf_regime_preference": "off",
               "use_vwap_as_level": False, "require_poc_proximity": False,
               "use_structural_sizing": False}   # approach on by default
        snap = _snapshot(curr, prev={"ts": 0, "volume": 10.0, **prev})
        return TrendPullbackStrategy().evaluate(SYM, snap, cfg, helpers), log

    def test_rising_into_the_ema_from_below_is_blocked(self) -> None:
        signal, log = self._run({"open": 98.8, "high": 99.2, "low": 98.6, "close": 99.0}, HAMMER)
        assert signal is None
        assert any("approach(long=blocked" in line for line in log)

    def test_coming_down_to_the_ema_from_above_passes(self) -> None:
        # Previous close 100.6 above EMA 100; last candle dips to 99.95 and
        # closes 100.8 with a 58% lower wick.
        prev = {"open": 101.0, "high": 101.2, "low": 100.5, "close": 100.6}
        curr = {"open": 100.5, "high": 100.9, "low": 99.95, "close": 100.8}
        signal, _ = self._run(prev, curr)
        assert signal is not None and signal.direction == "buy"

    def test_default_is_on_and_extension_gate_off(self) -> None:
        from app.services.strategies.defaults import strategy_defaults

        d = strategy_defaults("trend_pullback")
        assert d["require_trend_side_approach"] is True
        assert d["max_pullback_extension_atr"] == 0.0


def test_ui_number_helper_keeps_zero() -> None:
    from app.ui.pages import _num_or

    assert _num_or(0, 2.0) == 0.0
    assert _num_or(None, 2.0) == 2.0
    assert _num_or("", 2.0) == 2.0
    assert _num_or("1.5", 2.0) == 1.5


class TestCompletedPullbackUsesTouchedLevel:
    """The close must reclaim the level price pulled back to.  A close above a
    VWAP far below did count as "completed" for an EMA touch."""

    def _run(self, vwap: float) -> tuple[Any, list[str]]:
        log: list[str] = []
        helpers = StrategyHelpers(
            extract_float=lambda v: None if v is None else float(v),
            emit_debug=log.append, get_last_price=lambda s: 100.1,
            compute_footprint=lambda s: {},
        )
        cfg = {"enabled": True, "analysis_timeframe": None, "htf_regime_preference": "off",
               "use_vwap_as_level": True, "require_poc_proximity": False,
               "use_structural_sizing": False, "require_completed_pullback": True,
               "require_trend_side_approach": False}
        # Bullish hammer that closes 99.9, just under EMA 100.
        snap = _snapshot({"open": 99.5, "high": 99.95, "low": 98.9, "close": 99.9})
        snap["market_data"][SYM]["indicators"]["vwap"] = vwap
        return TrendPullbackStrategy().evaluate(SYM, snap, cfg, helpers), log

    def test_close_under_the_touched_ema_is_not_completed(self) -> None:
        signal, log = self._run(vwap=95.0)  # VWAP untouched, far below the close
        assert signal is None
        assert any("pullback touch not completed" in line for line in log)


class TestStopAnchor:
    """The structural stop sits beyond the nearest pivot, the pullback level
    AND the signal candle's extreme, never inside the pullback."""

    def _run(self, swing_lows: list[float]) -> Any:
        snap = _snapshot(HAMMER)  # candle low 99.0, EMA21 100, entry 100.1, ATR 1.5%
        snap["market_data"][SYM]["indicators"]["structure"] = {
            "swing_lows": [{"price": p} for p in swing_lows],
            "swing_highs": [{"price": 104.0}],
        }
        helpers = StrategyHelpers(
            extract_float=lambda v: None if v is None else float(v),
            emit_debug=lambda m: None, get_last_price=lambda s: 100.1,
            compute_footprint=lambda s: {},
        )
        cfg = {"enabled": True, "analysis_timeframe": None, "htf_regime_preference": "off",
               "use_vwap_as_level": False, "require_poc_proximity": False,
               "require_trend_side_approach": False, "use_structural_sizing": True,
               "use_fast_atr": False, "use_adaptive_atr": False,
               "structural_sl_buffer_atr": 0.15, "atr_min_sl_mult": 0.3}
        return TrendPullbackStrategy().evaluate(SYM, snap, cfg, helpers)

    def test_minor_pivot_just_under_entry_does_not_set_the_stop(self) -> None:
        # Old: pivot 99.9 − 0.15 ATR → 0.42%, clamped to 0.3 ATR (0.45%).
        # New: below the 99.0 candle low: 99.0 − 0.225 = 98.775 → 1.32%.
        signal = self._run([97.0, 99.9])
        assert signal is not None and signal.direction == "buy"
        assert abs(signal.sl_pct - 1.32) < 0.02

    def test_deeper_pivot_below_the_candle_sets_the_stop(self) -> None:
        # Nearest pivot below entry is 98.5, under the candle low → it anchors:
        # 98.5 − 0.225 = 98.275 → 1.82%.
        signal = self._run([98.5])
        assert signal is not None
        assert abs(signal.sl_pct - 1.82) < 0.02
