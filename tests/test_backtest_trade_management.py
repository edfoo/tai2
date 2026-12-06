"""Backtest global trade management matches live (review-strategies, 2026-12-06).

Three simulator bugs made every backtest of a strategy that uses the global
trade management (mean_reversion, spike_continuation, …) differ from live:

1. The time stop counted step candles (``time_stop_candles``): with 1m
   finer_ltf steps, the live setting of 5 closed trades after 5 minutes.  Live
   uses the wall-clock ``time_stop_seconds`` (1800s) and ignores the candles.
2. 1R was recomputed from the current SL, so after breakeven moved the SL to
   entry R was unknown and partial TP / trailing could never fire.  Live keeps
   the entry risk in the trade-management state.
3. The trailing distance used an ATR of the step candles (1m) instead of the
   trade timeframe's ``indicators.atr_pct`` that live trails on.
"""
from __future__ import annotations

from typing import Any

import pytest

import app.services.backtest.simulator as simmod
from app.services.backtest.models import Candle
from app.services.backtest.simulator import Simulator

SYM = "TEST-USDT-SWAP"
MIN = 60_000
T0 = 1_700_000_000_000


def _sim(**tm: Any) -> Simulator:
    cfg = {
        "enabled": True,
        "breakeven_enabled": False,
        "partial_tp_enabled": False,
        "trailing_enabled": False,
        "time_stop_enabled": False,
        "software_stop_loss_enabled": False,
        **tm,
    }
    return Simulator(
        initial_capital=1000.0,
        notional_per_trade=100.0,
        strategy_config={"trade_management": cfg},
        timeframe_seconds=900.0,
    )


def _candle(minute: int, o: float, h: float, low: float, c: float) -> Candle:
    return Candle(ts=T0 + minute * MIN, open=o, high=h, low=low, close=c, volume=1.0)


class TestTimeStop:
    def _run(self, minutes: int) -> Simulator:
        sim = _sim(time_stop_enabled=True, time_stop_seconds=1800.0, time_stop_candles=5,
                   time_stop_min_r=0.3, time_stop_underwater_only=True)
        sim.open_position(symbol=SYM, direction="long", entry_price=100.0, entry_ts=T0,
                          tp_price=110.0, sl_price=95.0, strategy_name="mean_reversion")
        for m in range(1, minutes + 1):
            sim.update_multi({SYM: _candle(m, 99.6, 99.8, 99.4, 99.5)})
        return sim

    def test_not_after_five_one_minute_steps(self) -> None:
        sim = self._run(29)
        assert len(sim.open_positions) == 1

    def test_after_thirty_minutes_wall_clock(self) -> None:
        sim = self._run(30)
        assert not sim.open_positions
        assert sim.closed_positions[0].close_reason == "timeout"
        assert sim.closed_positions[0].close_ts == T0 + 30 * MIN


class TestRiskFixedAtEntry:
    def test_partial_tp_still_fires_after_breakeven(self) -> None:
        # Entry 100, SL 98 → 1R = 2%.  Breakeven at 0.3R (100.6), partial at 0.8R (101.6).
        sim = _sim(breakeven_enabled=True, breakeven_at_r=0.3, breakeven_buffer_pct=0.05,
                   partial_tp_enabled=True, partial_tp_at_r=0.8, partial_tp_fraction=0.5)
        pos = sim.open_position(symbol=SYM, direction="long", entry_price=100.0, entry_ts=T0,
                                tp_price=110.0, sl_price=98.0, strategy_name="mean_reversion")
        assert pos is not None
        assert pos.initial_risk_pct == pytest.approx(2.0)
        sim.update_multi({SYM: _candle(1, 100.0, 100.7, 100.2, 100.5)})
        assert pos.breakeven_done
        assert pos.sl_price == pytest.approx(100.05)
        sim.update_multi({SYM: _candle(2, 100.5, 101.7, 100.4, 101.5)})
        assert pos.partial_done
        partial = [p for p in sim.closed_positions if p.close_reason == "partial_tp"]
        assert len(partial) == 1
        assert partial[0].close_price == pytest.approx(101.6)


class TestTrailingAtr:
    def test_uses_the_snapshot_atr(self, monkeypatch: pytest.MonkeyPatch) -> None:
        seen: list[Any] = []
        real = simmod.compute_trade_management_decision

        def spy(params, **kw):
            seen.append(kw["atr_pct"])
            return real(params, **kw)

        monkeypatch.setattr(simmod, "compute_trade_management_decision", spy)
        sim = _sim(trailing_enabled=True)
        sim.open_position(symbol=SYM, direction="long", entry_price=100.0, entry_ts=T0,
                          tp_price=110.0, sl_price=98.0, strategy_name="mean_reversion")
        sim.set_snapshot_atr_pct(SYM, 1.8)
        sim.update_multi({SYM: _candle(1, 100.0, 100.2, 99.9, 100.1)})
        assert seen == [pytest.approx(1.8)]

    def test_falls_back_to_step_candles_without_a_snapshot(self) -> None:
        sim = _sim()
        for m in range(3):
            sim.update_multi({SYM: _candle(m, 100.0, 101.0, 99.0, 100.0)})
        assert sim._atr_pct(SYM) == pytest.approx(2.0)
