"""mean_reversion fixes from the strategy review (2026-12-06)."""
from __future__ import annotations

from app.services.strategies import StrategyHelpers
from app.services.strategies.mean_reversion import MeanReversionStrategy

SYM = "TEST-USDT-SWAP"


def _helpers(log: list[str]) -> StrategyHelpers:
    def _f(v):
        try:
            return None if v is None or v == "" else float(v)
        except (TypeError, ValueError):
            return None

    return StrategyHelpers(
        extract_float=_f, emit_debug=log.append,
        get_last_price=lambda s: 100.0, compute_footprint=lambda s: {},
    )


def test_min_adx_without_adx_vetoes_instead_of_crashing() -> None:
    log: list[str] = []
    snapshot = {"market_data": {SYM: {"indicators": {"rsi": 20.0}}}}
    cfg = {"enabled": True, "analysis_timeframe": None, "min_adx": 15.0,
           "htf_regime_preference": "off"}
    assert MeanReversionStrategy().evaluate(SYM, snapshot, cfg, _helpers(log)) is None
    assert any("ADX=n/a < min=15.0" in line for line in log)
