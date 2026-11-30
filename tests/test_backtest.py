"""Tests for the backtesting engine.

Covers:
  - Simulator TP/SL close logic (long & short, TP hit, SL hit, both hit)
  - Simulator equity tracking and position lifecycle
  - Metrics computation (net profit, win rate, profit factor, drawdown)
  - Per-strategy metrics breakdown
  - SnapshotBuilder produces the expected dict shape
  - DataFetcher cache key generation and HTF mapping
  - Engine strategy registry and TP/SL price computation
"""

from __future__ import annotations

from typing import Any

import pytest

from app.services.backtest.data_fetcher import htf_for, _timeframe_to_ms
from app.services.backtest.engine import (
    _extract_float,
    _passes_protection_guard,
    _passes_reward_risk_guard,
    _requested_tfs,
    available_strategy_names,
)
from app.services.launcher_tp_sl import LauncherTpSl
from app.services.backtest.metrics import (
    compute_buy_and_hold,
    compute_equal_weight_buy_and_hold,
    compute_metrics,
    compute_per_strategy_metrics,
)
from app.services.backtest.models import Candle, EquityPoint, SimPosition
from app.services.backtest.simulator import Simulator
from app.services.backtest.sizing import compute_order_size
from app.services.backtest.snapshot_builder import SnapshotBuilder


# ── Simulator tests ──────────────────────────────────────────────────────────


class TestSimulatorTPSL:
    """Test the simulated broker's TP/SL close logic."""

    @pytest.mark.parametrize(
        ("direction", "tp_price", "sl_price", "high", "low"),
        [
            ("long", 51000.0, 49500.0, 51200.0, 49400.0),
            ("short", 49000.0, 50500.0, 50600.0, 48800.0),
        ],
    )
    def test_entry_candle_cannot_trigger_exit(
        self,
        direction: str,
        tp_price: float,
        sl_price: float,
        high: float,
        low: float,
    ) -> None:
        sim = Simulator(initial_capital=1000.0, notional_per_trade=100.0)
        sim.open_position(
            symbol="BTC-USDT-SWAP",
            direction=direction,
            entry_price=50000.0,
            entry_ts=1000,
            tp_price=tp_price,
            sl_price=sl_price,
            strategy_name="test",
        )

        sim.update_multi({
            "BTC-USDT-SWAP": Candle(
                ts=1000, open=50000.0, high=high, low=low, close=50000.0, volume=1.0
            )
        })

        assert len(sim.open_positions) == 1
        assert sim.closed_positions == []
        assert sim.open_positions[0].candles_held == 0
        assert sim.open_positions[0].max_favorable_pct == 0.0
        assert sim.open_positions[0].max_adverse_pct == 0.0

    def test_first_candle_after_entry_still_triggers_tp(self) -> None:
        sim = Simulator(initial_capital=1000.0, notional_per_trade=100.0)
        sim.open_position(
            symbol="BTC-USDT-SWAP",
            direction="long",
            entry_price=50000.0,
            entry_ts=1000,
            tp_price=51000.0,
            sl_price=49500.0,
            strategy_name="test",
        )

        sim.update_multi({
            "BTC-USDT-SWAP": Candle(
                ts=2000, open=50500.0, high=51100.0, low=50400.0, close=51050.0, volume=1.0
            )
        })

        assert sim.open_positions == []
        assert sim.closed_positions[0].close_reason == "tp"

    @pytest.mark.parametrize(
        ("direction", "tp_price", "sl_price", "open_price", "high", "low", "reason", "expected"),
        [
            ("long", 120.0, 90.0, 80.0, 85.0, 75.0, "sl", 80.0),
            ("short", 80.0, 110.0, 120.0, 125.0, 115.0, "sl", 120.0),
            ("long", 110.0, 90.0, 115.0, 120.0, 112.0, "tp", 115.0),
            ("short", 90.0, 110.0, 85.0, 88.0, 80.0, "tp", 85.0),
        ],
    )
    def test_gap_fills_use_open_when_more_favorable_or_adverse_as_appropriate(
        self, direction, tp_price, sl_price, open_price, high, low, reason, expected
    ) -> None:
        sim = Simulator(initial_capital=1000.0, notional_per_trade=100.0)
        sim.open_position(
            symbol="BTC-USDT-SWAP",
            direction=direction,
            entry_price=100.0,
            entry_ts=1000,
            tp_price=tp_price,
            sl_price=sl_price,
            strategy_name="test",
        )
        sim.update_multi({
            "BTC-USDT-SWAP": Candle(
                ts=2000, open=open_price, high=high, low=low, close=open_price, volume=1.0
            )
        })

        assert sim.closed_positions[0].close_reason == reason
        assert sim.closed_positions[0].close_price == pytest.approx(expected)

    def test_long_position_hits_tp(self) -> None:
        """A long position should close at tp_price when candle high reaches it."""
        sim = Simulator(initial_capital=1000.0, notional_per_trade=100.0)
        sim.open_position(
            symbol="BTC-USDT-SWAP",
            direction="long",
            entry_price=50000.0,
            entry_ts=1000,
            tp_price=51000.0,
            sl_price=49500.0,
            strategy_name="test",
        )
        # Candle with high >= 51000 (TP hit)
        candle = Candle(ts=2000, open=50500, high=51100, low=50400, close=51050, volume=1.0)
        sim.update_multi({"BTC-USDT-SWAP": candle})

        assert len(sim.open_positions) == 0
        assert len(sim.closed_positions) == 1
        trade = sim.closed_positions[0]
        assert trade.close_reason == "tp"
        assert trade.close_price == 51000.0
        assert trade.pnl > 0
        # PnL = (51000 - 50000) * (100/50000) = 2.0
        assert trade.pnl == pytest.approx(2.0)
        assert trade.pnl_pct == pytest.approx(2.0)

    def test_long_position_hits_sl(self) -> None:
        """A long position should close at sl_price when candle low reaches it."""
        sim = Simulator(initial_capital=1000.0, notional_per_trade=100.0)
        sim.open_position(
            symbol="BTC-USDT-SWAP",
            direction="long",
            entry_price=50000.0,
            entry_ts=1000,
            tp_price=51000.0,
            sl_price=49500.0,
            strategy_name="test",
        )
        # Candle with low <= 49500 (SL hit)
        candle = Candle(ts=2000, open=49900, high=49950, low=49400, close=49450, volume=1.0)
        sim.update_multi({"BTC-USDT-SWAP": candle})

        assert len(sim.open_positions) == 0
        trade = sim.closed_positions[0]
        assert trade.close_reason == "sl"
        assert trade.close_price == 49500.0
        assert trade.pnl < 0
        # PnL = (49500 - 50000) * (100/50000) = -1.0
        assert trade.pnl == pytest.approx(-1.0)

    def test_short_position_hits_tp(self) -> None:
        """A short position should close at tp_price when candle low reaches it."""
        sim = Simulator(initial_capital=1000.0, notional_per_trade=100.0)
        sim.open_position(
            symbol="BTC-USDT-SWAP",
            direction="short",
            entry_price=50000.0,
            entry_ts=1000,
            tp_price=49000.0,
            sl_price=50500.0,
            strategy_name="test",
        )
        # Candle with low <= 49000 (TP hit for short)
        candle = Candle(ts=2000, open=49500, high=49600, low=48900, close=49050, volume=1.0)
        sim.update_multi({"BTC-USDT-SWAP": candle})

        assert len(sim.open_positions) == 0
        trade = sim.closed_positions[0]
        assert trade.close_reason == "tp"
        assert trade.close_price == 49000.0
        assert trade.pnl > 0
        # PnL = (50000 - 49000) * (100/50000) = 2.0
        assert trade.pnl == pytest.approx(2.0)

    def test_short_position_hits_sl(self) -> None:
        """A short position should close at sl_price when candle high reaches it."""
        sim = Simulator(initial_capital=1000.0, notional_per_trade=100.0)
        sim.open_position(
            symbol="BTC-USDT-SWAP",
            direction="short",
            entry_price=50000.0,
            entry_ts=1000,
            tp_price=49000.0,
            sl_price=50500.0,
            strategy_name="test",
        )
        # Candle with high >= 50500 (SL hit for short)
        candle = Candle(ts=2000, open=50100, high=50600, low=50050, close=50550, volume=1.0)
        sim.update_multi({"BTC-USDT-SWAP": candle})

        assert len(sim.open_positions) == 0
        trade = sim.closed_positions[0]
        assert trade.close_reason == "sl"
        assert trade.close_price == 50500.0
        assert trade.pnl < 0
        # PnL = (50000 - 50500) * (100/50000) = -1.0
        assert trade.pnl == pytest.approx(-1.0)

    def test_both_tp_sl_hit_sl_wins(self) -> None:
        """When both TP and SL are within the candle range, SL should win (pessimistic)."""
        sim = Simulator(initial_capital=1000.0, notional_per_trade=100.0)
        sim.open_position(
            symbol="BTC-USDT-SWAP",
            direction="long",
            entry_price=50000.0,
            entry_ts=1000,
            tp_price=51000.0,
            sl_price=49500.0,
            strategy_name="test",
        )
        # Candle where both TP (high >= 51000) and SL (low <= 49500) are hit
        candle = Candle(ts=2000, open=50000, high=51200, low=49400, close=50000, volume=1.0)
        sim.update_multi({"BTC-USDT-SWAP": candle})

        trade = sim.closed_positions[0]
        assert trade.close_reason == "sl"
        assert trade.close_price == 49500.0

    def test_position_stays_open_when_no_hit(self) -> None:
        """Position should remain open when neither TP nor SL is hit."""
        sim = Simulator(initial_capital=1000.0, notional_per_trade=100.0)
        sim.open_position(
            symbol="BTC-USDT-SWAP",
            direction="long",
            entry_price=50000.0,
            entry_ts=1000,
            tp_price=51000.0,
            sl_price=49500.0,
            strategy_name="test",
        )
        candle = Candle(ts=2000, open=50100, high=50300, low=49900, close=50200, volume=1.0)
        sim.update_multi({"BTC-USDT-SWAP": candle})

        assert len(sim.open_positions) == 1
        assert len(sim.closed_positions) == 0

    def test_close_all_at_market(self) -> None:
        """Remaining open positions should close at market price at end of data."""
        sim = Simulator(initial_capital=1000.0, notional_per_trade=100.0)
        sim.open_position(
            symbol="BTC-USDT-SWAP",
            direction="long",
            entry_price=50000.0,
            entry_ts=1000,
            tp_price=51000.0,
            sl_price=49500.0,
            strategy_name="test",
        )
        sim.close_all_at_market({"BTC-USDT-SWAP": 50500.0}, ts=2000)

        assert len(sim.open_positions) == 0
        trade = sim.closed_positions[0]
        assert trade.close_reason == "end_of_data"
        assert trade.close_price == 50500.0

    def test_has_open_position(self) -> None:
        """has_open_position should detect existing positions per symbol/strategy."""
        sim = Simulator(initial_capital=1000.0, notional_per_trade=100.0)
        sim.open_position(
            symbol="BTC-USDT-SWAP",
            direction="long",
            entry_price=50000.0,
            entry_ts=1000,
            strategy_name="mean_reversion",
        )
        assert sim.has_open_position("BTC-USDT-SWAP")
        assert sim.has_open_position("BTC-USDT-SWAP", "mean_reversion")
        assert not sim.has_open_position("BTC-USDT-SWAP", "spike_continuation")
        assert not sim.has_open_position("ETH-USDT-SWAP")

    def test_equity_tracking(self) -> None:
        """Equity should be cash + unrealised PnL of open positions."""
        sim = Simulator(initial_capital=1000.0, notional_per_trade=100.0)
        sim.open_position(
            symbol="BTC-USDT-SWAP",
            direction="long",
            entry_price=50000.0,
            entry_ts=1000,
            tp_price=51000.0,
            sl_price=49500.0,
            strategy_name="test",
        )
        # After opening, equity = 1000 (cash unchanged, no realised PnL yet)
        eq = sim.equity({"BTC-USDT-SWAP": 50000.0})
        assert eq == pytest.approx(1000.0)
        # Price moves up 2% → unrealised PnL = +2.0
        eq_up = sim.equity({"BTC-USDT-SWAP": 51000.0})
        assert eq_up == pytest.approx(1002.0)
        # Price moves down 1% → unrealised PnL = -1.0
        eq_down = sim.equity({"BTC-USDT-SWAP": 49500.0})
        assert eq_down == pytest.approx(999.0)

    def test_cash_updates_on_close(self) -> None:
        """Cash should increase/decrease by realised PnL when a position closes."""
        sim = Simulator(initial_capital=1000.0, notional_per_trade=100.0)
        sim.open_position(
            symbol="BTC-USDT-SWAP",
            direction="long",
            entry_price=50000.0,
            entry_ts=1000,
            tp_price=51000.0,
            sl_price=49500.0,
            strategy_name="test",
        )
        candle = Candle(ts=2000, open=50500, high=51100, low=50400, close=51050, volume=1.0)
        sim.update_multi({"BTC-USDT-SWAP": candle})
        # PnL = +2.0, so cash should be 1002.0
        assert sim.cash == pytest.approx(1002.0)


# ── Sizing tests ─────────────────────────────────────────────────────────────
# ``max_position_pct`` and ``symbol_position_caps`` are stored live as
# *fractions* (0.2 = 20%), matching ``ui/pages.py::_percent_to_fraction`` and
# ``MarketService.base_max_pct``/``symbol_cap_pct`` — NOT percentages divided
# by 100 like ``atr_risk_per_trade_pct``. These tests pin that convention so
# backtest sizing can't silently drift back to the wrong scale.


class TestSizing:
    """Test compute_order_size against the live sizing conventions."""

    def test_max_position_pct_is_a_fraction_not_a_percent(self) -> None:
        """0.2 means 20% of equity, matching live's base_max_pct convention."""
        _, notional = compute_order_size(
            requested_notional=1000.0,
            entry_price=100.0,
            equity=1000.0,
            guardrails={"max_position_pct": 0.2},
        )
        # Cap = equity * 0.2 = 200, well below the requested 1000.
        assert notional == pytest.approx(200.0)

    def test_max_position_pct_no_cap_when_requested_is_smaller(self) -> None:
        _, notional = compute_order_size(
            requested_notional=50.0,
            entry_price=100.0,
            equity=1000.0,
            guardrails={"max_position_pct": 0.5},
        )
        assert notional == pytest.approx(50.0)

    def test_symbol_position_caps_overrides_base_cap(self) -> None:
        """A tighter per-symbol cap should win over the base max_position_pct."""
        _, notional = compute_order_size(
            requested_notional=1000.0,
            entry_price=100.0,
            equity=1000.0,
            guardrails={
                "max_position_pct": 0.5,
                "symbol_position_caps": {"BTC-USDT-SWAP": 0.1},
            },
            symbol="BTC-USDT-SWAP",
        )
        assert notional == pytest.approx(100.0)

    def test_symbol_position_caps_ignored_for_other_symbols(self) -> None:
        _, notional = compute_order_size(
            requested_notional=1000.0,
            entry_price=100.0,
            equity=1000.0,
            guardrails={
                "max_position_pct": 0.5,
                "symbol_position_caps": {"ETH-USDT-SWAP": 0.1},
            },
            symbol="BTC-USDT-SWAP",
        )
        assert notional == pytest.approx(500.0)

    def test_atr_risk_per_trade_pct_is_a_percent(self) -> None:
        """atr_risk_per_trade_pct=1.0 means 1% of equity risked, divided by stop distance."""
        _, notional = compute_order_size(
            requested_notional=1000.0,
            entry_price=100.0,
            equity=1000.0,
            stop_price=99.0,  # 1% stop distance
            guardrails={"atr_risk_per_trade_pct": 1.0},
        )
        # max_notional = (equity * 1%) / stop_fraction = 10 / 0.01 = 1000
        assert notional == pytest.approx(1000.0)

    def test_ct_val_and_lot_size_quantization(self) -> None:
        base_units, notional = compute_order_size(
            requested_notional=1000.0,
            entry_price=100.0,
            equity=10_000.0,
            instrument={"ct_val": 10.0, "lot_size": 1.0},
        )
        # contracts = 1000 / (100 * 10) = 1.0 → already on the lot increment.
        assert base_units == pytest.approx(10.0)
        assert notional == pytest.approx(1000.0)

    def test_zero_size_below_lot_increment(self) -> None:
        base_units, notional = compute_order_size(
            requested_notional=1.0,
            entry_price=100.0,
            equity=10_000.0,
            instrument={"ct_val": 10.0, "lot_size": 1.0},
        )
        assert base_units == 0.0
        assert notional == 0.0

    def test_size_below_exchange_minimum_is_blocked(self) -> None:
        base_units, notional = compute_order_size(
            requested_notional=20.0,
            entry_price=100.0,
            equity=1000.0,
            instrument={"ct_val": 1.0, "lot_size": 1.0, "min_size": 1.0},
        )

        assert base_units == 0.0
        assert notional == 0.0


class TestRewardRiskGuard:
    """Test the live-compatible launcher reward-to-risk entry gate."""

    def _passes(self, **overrides: object) -> bool:
        values = {
            "action": "BUY",
            "entry_price": 100.0,
            "tp_price": 120.0,
            "sl_price": 110.0,
            "guardrails_config": {"min_reward_risk_ratio": 1.5},
            "strategy_config": {},
        }
        values.update(overrides)
        return _passes_reward_risk_guard(**values)

    def test_blocks_below_minimum(self) -> None:
        assert not self._passes(tp_price=110.0, sl_price=90.0)

    def test_accepts_exact_floor_with_epsilon(self) -> None:
        assert self._passes(tp_price=115.0, sl_price=100.0)

    def test_handles_short_direction(self) -> None:
        assert self._passes(
            action="SELL",
            entry_price=100.0,
            tp_price=85.0,
            sl_price=110.0,
        )

    def test_blocks_take_profit_on_wrong_side(self) -> None:
        assert not self._passes(tp_price=95.0, sl_price=90.0)

    def test_missing_protection_does_not_apply_rr_gate(self) -> None:
        assert self._passes(tp_price=None, sl_price=90.0)

    def test_flip_rr_bypass(self) -> None:
        assert self._passes(tp_price=105.0, sl_price=90.0, skip_guard=True)


class TestProtectionGuard:
    """Test the live-compatible TP/SL protection entry gate."""

    def _resolved(self, tp_price: float | None, sl_price: float | None, disable: bool = False) -> LauncherTpSl:
        return LauncherTpSl(
            action="BUY",
            tp_price=tp_price,
            sl_price=sl_price,
            disable_protection=disable,
        )

    def test_blocks_missing_stop_loss(self) -> None:
        assert not _passes_protection_guard(
            resolved=self._resolved(120.0, None),
            guardrails_config={"require_protection": True},
        )

    def test_blocks_missing_take_profit(self) -> None:
        assert not _passes_protection_guard(
            resolved=self._resolved(None, 90.0),
            guardrails_config={"require_protection": True},
        )

    def test_accepts_complete_protection(self) -> None:
        assert _passes_protection_guard(
            resolved=self._resolved(120.0, 90.0),
            guardrails_config={"require_protection": True},
        )

    def test_allows_explicit_unmanaged_entry(self) -> None:
        assert _passes_protection_guard(
            resolved=self._resolved(None, None, disable=True),
            guardrails_config={"require_protection": True},
        )


class TestDailyLossGuard:
    """Test the live-compatible daily-loss entry lockout."""

    def _make_sim(self, limit: float | None) -> Simulator:
        config: dict[str, object] = {}
        if limit is not None:
            config["guardrails"] = {"daily_loss_limit_pct": limit}
        return Simulator(initial_capital=1000.0, notional_per_trade=100.0, strategy_config=config)

    def test_disabled_when_no_limit(self) -> None:
        sim = self._make_sim(None)
        sim._equity_history = [(0, 900.0)]  # already down 10%
        assert not sim.is_daily_loss_locked(1000)

    def test_not_locked_when_drop_below_threshold(self) -> None:
        sim = self._make_sim(0.03)
        sim._equity_history = [(0, 1000.0), (1000, 990.0)]
        assert not sim.is_daily_loss_locked(1000)

    def test_locked_when_drop_reaches_threshold(self) -> None:
        sim = self._make_sim(0.03)
        sim._equity_history = [(0, 1000.0), (1000, 960.0)]  # -4%
        assert sim.is_daily_loss_locked(1000)

    def test_reference_uses_window_start_not_peak(self) -> None:
        sim = self._make_sim(0.03)
        sim._equity_history = [(0, 900.0), (1000, 1000.0), (2000, 960.0)]
        assert not sim.is_daily_loss_locked(2000)

    def test_blocks_open_position_when_locked(self) -> None:
        sim = self._make_sim(0.03)
        sim._equity_history = [(0, 1000.0), (1000, 960.0)]
        result = sim.open_position(
            symbol="BTC-USDT-SWAP",
            direction="long",
            entry_price=100.0,
            entry_ts=1000,
            tp_price=120.0,
            sl_price=90.0,
            strategy_name="test",
        )
        assert result is None
        assert len(sim.open_positions) == 0


class TestBacktestSymbolConcurrency:
    def test_cross_margin_request_is_accepted(self) -> None:
        from app.services.backtest.engine import BacktestEngine
        from app.services.backtest.models import BacktestConfig

        config = BacktestConfig(
            symbols=["BTC-USDT-SWAP"],
            timeframe="15m",
            start_ts=0,
            end_ts=1000,
            margin_mode="cross",
        )

        engine = BacktestEngine(config)
        assert engine._simulator.margin_mode == "cross"

    def test_unknown_margin_mode_is_rejected(self) -> None:
        from app.services.backtest.engine import BacktestEngine
        from app.services.backtest.models import BacktestConfig

        config = BacktestConfig(
            symbols=["BTC-USDT-SWAP"],
            timeframe="15m",
            start_ts=0,
            end_ts=1000,
            margin_mode="portfolio",
        )

        with pytest.raises(ValueError, match="Unsupported margin_mode"):
            BacktestEngine(config)

    def test_cross_strategy_same_symbol_is_blocked_by_default(self) -> None:
        from app.services.backtest.engine import BacktestEngine
        from app.services.backtest.models import BacktestConfig

        config = BacktestConfig(
            symbols=["BTC-USDT-SWAP"],
            timeframe="15m",
            start_ts=0,
            end_ts=1000,
            strategy_names=["mean_reversion", "trend_pullback"],
        )
        engine = BacktestEngine(config)
        engine._simulator.open_position(
            symbol="BTC-USDT-SWAP",
            direction="long",
            entry_price=100.0,
            entry_ts=100,
            strategy_name="mean_reversion",
        )

        assert engine._has_blocking_position("BTC-USDT-SWAP", "trend_pullback")
        assert engine._has_blocking_position("BTC-USDT-SWAP", "mean_reversion")

    def test_cross_strategy_same_symbol_can_be_opted_in(self) -> None:
        from app.services.backtest.engine import BacktestEngine
        from app.services.backtest.models import BacktestConfig

        config = BacktestConfig(
            symbols=["BTC-USDT-SWAP"],
            timeframe="15m",
            start_ts=0,
            end_ts=1000,
            strategy_names=["mean_reversion", "trend_pullback"],
            allow_concurrent_strategies_per_symbol=True,
        )
        engine = BacktestEngine(config)
        engine._simulator.open_position(
            symbol="BTC-USDT-SWAP",
            direction="long",
            entry_price=100.0,
            entry_ts=100,
            strategy_name="mean_reversion",
        )

        assert not engine._has_blocking_position("BTC-USDT-SWAP", "trend_pullback")
        assert engine._has_blocking_position("BTC-USDT-SWAP", "mean_reversion")

class TestPortfolioCap:
    """Test the live-compatible portfolio free-equity cap."""

    def test_blocks_when_equity_exhausted(self) -> None:
        sim = Simulator(initial_capital=100.0, notional_per_trade=100.0)
        sim.open_position(
            symbol="BTC-USDT-SWAP",
            direction="long",
            entry_price=100.0,
            entry_ts=0,
            strategy_name="test",
        )
        # Existing position already deploys all equity → second entry blocked.
        result = sim.open_position(
            symbol="ETH-USDT-SWAP",
            direction="long",
            entry_price=100.0,
            entry_ts=0,
            strategy_name="test",
        )
        assert result is None

    def test_clips_notional_to_free_equity(self) -> None:
        sim = Simulator(initial_capital=100.0, notional_per_trade=100.0)
        pos = sim.open_position(
            symbol="BTC-USDT-SWAP",
            direction="long",
            entry_price=100.0,
            entry_ts=0,
            strategy_name="test",
        )
        # First entry deploys min(100, 100) = 100 notional → equity fully used.
        assert pos is not None
        assert sim.open_position_notional() == pytest.approx(100.0)


class TestStrategyExits:
    """Test the live-compatible regime-breakdown and momentum-rollover exits."""

    def _sim_with_strategy(self, strategies: dict[str, object]) -> Simulator:
        return Simulator(
            initial_capital=1000.0,
            notional_per_trade=100.0,
            strategy_config={"strategies": strategies},
        )

    def _open(self, sim: Simulator, strategy: str, direction: str, entry: float = 100.0) -> SimPosition:
        pos = sim.open_position(
            symbol="BTC-USDT-SWAP",
            direction=direction,
            entry_price=entry,
            entry_ts=0,
            tp_price=entry * 1.2,
            sl_price=entry * 0.9,
            strategy_name=strategy,
        )
        assert pos is not None
        return pos

    def test_regime_breakdown_flattens_underwater_long(self) -> None:
        sim = self._sim_with_strategy(
            {"mean_reversion": {"exit_on_regime_breakdown": True, "htf_regime_preference": "chop"}}
        )
        self._open(sim, "mean_reversion", "long", entry=100.0)
        snapshot = {
            "market_data": {
                "BTC-USDT-SWAP": {
                    "indicators": {"adx_htf": 35.0, "choppiness_htf": 20.0}  # trending
                }
            }
        }
        candle = Candle(ts=1, open=99, high=99, low=98, close=98.0, volume=1.0)  # underwater
        sim.apply_strategy_exits({"BTC-USDT-SWAP": snapshot}, {"BTC-USDT-SWAP": candle})
        assert len(sim.open_positions) == 0
        trade = sim.closed_positions[0]
        assert trade.close_reason == "regime_breakdown"

    def test_regime_breakdown_skips_profitable_position(self) -> None:
        sim = self._sim_with_strategy(
            {"mean_reversion": {"exit_on_regime_breakdown": True, "htf_regime_preference": "chop"}}
        )
        self._open(sim, "mean_reversion", "long", entry=100.0)
        snapshot = {
            "market_data": {
                "BTC-USDT-SWAP": {"indicators": {"adx_htf": 35.0, "choppiness_htf": 20.0}}
            }
        }
        candle = Candle(ts=1, open=101, high=102, low=101, close=102.0, volume=1.0)  # in profit
        sim.apply_strategy_exits({"BTC-USDT-SWAP": snapshot}, {"BTC-USDT-SWAP": candle})
        assert len(sim.open_positions) == 1

    def test_regime_breakdown_skips_when_still_chop(self) -> None:
        sim = self._sim_with_strategy(
            {"mean_reversion": {"exit_on_regime_breakdown": True, "htf_regime_preference": "chop"}}
        )
        self._open(sim, "mean_reversion", "long", entry=100.0)
        snapshot = {
            "market_data": {
                "BTC-USDT-SWAP": {"indicators": {"adx_htf": 15.0, "choppiness_htf": 55.0}}  # chop
            }
        }
        candle = Candle(ts=1, open=99, high=99, low=98, close=98.0, volume=1.0)
        sim.apply_strategy_exits({"BTC-USDT-SWAP": snapshot}, {"BTC-USDT-SWAP": candle})
        assert len(sim.open_positions) == 1

    def test_momentum_rollover_flattens_profitable_long(self) -> None:
        sim = self._sim_with_strategy(
            {"spike_continuation": {"exit_on_momentum_rollover": True}}
        )
        self._open(sim, "spike_continuation", "long", entry=100.0)
        snapshot = {
            "market_data": {
                "BTC-USDT-SWAP": {
                    "indicators": {
                        "volume_rsi_series": [60.0, 50.0],  # fading
                        "rsi_series": [70.0, 60.0],  # rolled over for long
                    }
                }
            }
        }
        candle = Candle(ts=1, open=101, high=102, low=101, close=102.0, volume=1.0)  # in profit
        sim.apply_strategy_exits({"BTC-USDT-SWAP": snapshot}, {"BTC-USDT-SWAP": candle})
        assert len(sim.open_positions) == 0
        trade = sim.closed_positions[0]
        assert trade.close_reason == "momentum_rollover"

    def test_momentum_rollover_skips_underwater(self) -> None:
        sim = self._sim_with_strategy(
            {"spike_continuation": {"exit_on_momentum_rollover": True}}
        )
        self._open(sim, "spike_continuation", "long", entry=100.0)
        snapshot = {
            "market_data": {
                "BTC-USDT-SWAP": {
                    "indicators": {
                        "volume_rsi_series": [60.0, 50.0],
                        "rsi_series": [70.0, 60.0],
                    }
                }
            }
        }
        candle = Candle(ts=1, open=99, high=99, low=98, close=98.0, volume=1.0)  # underwater
        sim.apply_strategy_exits({"BTC-USDT-SWAP": snapshot}, {"BTC-USDT-SWAP": candle})
        assert len(sim.open_positions) == 1


# ── Metrics tests ────────────────────────────────────────────────────────────


class TestMetrics:
    """Test performance metrics computation."""

    def _make_trade(
        self,
        pnl: float = 2.0,
        pnl_pct: float = 2.0,
        strategy_name: str = "test",
    ) -> SimPosition:
        return SimPosition(
            symbol="BTC-USDT-SWAP",
            direction="long",
            size=0.002,
            entry_price=50000.0,
            entry_ts=1000,
            tp_price=51000.0,
            sl_price=49500.0,
            strategy_name=strategy_name,
            close_price=51000.0,
            close_ts=2000,
            close_reason="tp",
            pnl=pnl,
            pnl_pct=pnl_pct,
        )

    def test_empty_metrics(self) -> None:
        """Metrics with no trades should return zeros."""
        m = compute_metrics([], [], 1000.0)
        assert m["total_trades"] == 0
        assert m["win_rate"] == 0.0
        assert m["net_profit"] == 0.0

    def test_all_wins(self) -> None:
        """Metrics with only winning trades."""
        trades = [self._make_trade(pnl=2.0), self._make_trade(pnl=3.0)]
        m = compute_metrics(trades, [], 1000.0)
        assert m["total_trades"] == 2
        assert m["winning_trades"] == 2
        assert m["losing_trades"] == 0
        assert m["win_rate"] == 100.0
        assert m["net_profit"] == 5.0
        assert m["profit_factor"] == float("inf")

    def test_all_losses(self) -> None:
        """Metrics with only losing trades."""
        trades = [self._make_trade(pnl=-1.0), self._make_trade(pnl=-2.0)]
        m = compute_metrics(trades, [], 1000.0)
        assert m["total_trades"] == 2
        assert m["winning_trades"] == 0
        assert m["losing_trades"] == 2
        assert m["win_rate"] == 0.0
        assert m["net_profit"] == -3.0
        assert m["profit_factor"] == 0.0

    def test_mixed_trades(self) -> None:
        """Metrics with a mix of wins and losses."""
        trades = [
            self._make_trade(pnl=3.0, strategy_name="mr"),
            self._make_trade(pnl=-1.0, strategy_name="sc"),
            self._make_trade(pnl=2.0, strategy_name="mr"),
        ]
        m = compute_metrics(trades, [], 1000.0)
        assert m["total_trades"] == 3
        assert m["winning_trades"] == 2
        assert m["losing_trades"] == 1
        assert m["win_rate"] == pytest.approx(66.67, abs=0.1)
        assert m["net_profit"] == 4.0
        assert m["gross_profit"] == 5.0
        assert m["gross_loss"] == 1.0
        assert m["profit_factor"] == 5.0

    def test_equity_curve_metrics(self) -> None:
        """Max drawdown and total return from equity curve."""
        curve = [
            EquityPoint(ts=1000, equity=1000.0, open_positions=0),
            EquityPoint(ts=2000, equity=1100.0, open_positions=1),
            EquityPoint(ts=3000, equity=1050.0, open_positions=1),
            EquityPoint(ts=4000, equity=1080.0, open_positions=0),
        ]
        m = compute_metrics([], curve, 1000.0)
        assert m["final_equity"] == 1080.0
        assert m["total_return_pct"] == pytest.approx(8.0, abs=0.1)
        # Peak = 1100, trough = 1050 → DD = 50, DD% = 50/1100 ≈ 4.55%
        assert m["max_drawdown"] == 50.0
        assert m["max_drawdown_pct"] == pytest.approx(4.55, abs=0.1)

    def test_per_strategy_breakdown(self) -> None:
        """Per-strategy metrics should group by strategy name."""
        trades = [
            self._make_trade(pnl=2.0, strategy_name="mean_reversion"),
            self._make_trade(pnl=-1.0, strategy_name="mean_reversion"),
            self._make_trade(pnl=3.0, strategy_name="spike_continuation"),
        ]
        result = compute_per_strategy_metrics(trades)
        assert "mean_reversion" in result
        assert "spike_continuation" in result
        assert result["mean_reversion"]["trades"] == 2
        assert result["spike_continuation"]["trades"] == 1
        assert result["mean_reversion"]["net_profit"] == 1.0
        assert result["spike_continuation"]["net_profit"] == 3.0


class TestAdvancedMetrics:
    """Test the Phase 5 informative metrics (MAE/MFE, R-multiple, exit reasons)."""

    def _trade(self, **overrides: object) -> SimPosition:
        values = {
            "symbol": "BTC-USDT-SWAP",
            "direction": "long",
            "size": 0.002,
            "entry_price": 100.0,
            "entry_ts": 1000,
            "tp_price": 110.0,
            "sl_price": 95.0,
            "strategy_name": "test",
            "close_price": 110.0,
            "close_ts": 2000,
            "close_reason": "tp",
            "pnl": 0.02,
            "pnl_pct": 10.0,
            "max_favorable_pct": 12.0,
            "max_adverse_pct": -2.0,
        }
        values.update(overrides)
        return SimPosition(**values)

    def test_r_multiple_computed(self) -> None:
        # SL at 95 → risk_pct = 5%; pnl_pct = 10% → R = 2.0
        m = compute_metrics([self._trade()], [], 1000.0)
        assert m["avg_r_multiple"] == pytest.approx(2.0)

    def test_mae_mfe_aggregated(self) -> None:
        m = compute_metrics([self._trade()], [], 1000.0)
        assert m["max_mfe_pct"] == 12.0
        assert m["max_mae_pct"] == -2.0
        assert m["avg_mfe_pct"] == 12.0
        assert m["avg_mae_pct"] == -2.0
        # giveback = mfe - realized pnl_pct = 12 - 10 = 2
        assert m["avg_giveback_pct"] == pytest.approx(2.0)

    def test_exit_reason_breakdown(self) -> None:
        trades = [
            self._trade(close_reason="tp"),
            self._trade(close_reason="sl", pnl=-0.05, pnl_pct=-5.0),
            self._trade(close_reason="timeout", pnl=0.0, pnl_pct=0.0),
        ]
        m = compute_metrics(trades, [], 1000.0)
        assert m["exit_reasons"] == {"tp": 1, "sl": 1, "timeout": 1}

    def test_time_in_trade(self) -> None:
        trades = [self._trade(candles_held=3), self._trade(candles_held=5)]
        m = compute_metrics(trades, [], 1000.0)
        assert m["avg_candles_held"] == 4.0
        assert m["max_candles_held"] == 5

    def test_annualized_sharpe_scales_with_timeframe(self) -> None:
        curve = [
            EquityPoint(ts=0, equity=1000.0, open_positions=0),
            EquityPoint(ts=1, equity=1001.0, open_positions=0),
            EquityPoint(ts=2, equity=1002.0, open_positions=0),
            EquityPoint(ts=3, equity=1003.0, open_positions=0),
        ]
        raw = compute_metrics([], curve, 1000.0, candles_per_year=0)
        ann = compute_metrics([], curve, 1000.0, candles_per_year=100)
        assert raw["sharpe_per_candle"] > 0
        assert ann["sharpe_annualized"] > raw["sharpe_per_candle"]

    def test_reports_net_costs_and_expectancy_uncertainty(self) -> None:
        trades = [
            self._trade(pnl=2.0, entry_fee=0.1, exit_fee=0.1, funding=0.05, slippage_cost=0.2),
            self._trade(pnl=-1.0, entry_fee=0.1, exit_fee=0.1, funding=0.0, slippage_cost=0.1),
        ]

        metrics = compute_metrics(trades, [], 100.0)

        assert metrics["gross_pnl_before_costs"] == pytest.approx(1.3)
        assert metrics["pnl_after_slippage_before_fees_funding"] == pytest.approx(1.0)
        assert metrics["total_slippage_cost"] == pytest.approx(0.3)
        assert metrics["total_fees"] == pytest.approx(0.4)
        assert metrics["net_profit_after_cost"] == pytest.approx(0.55)
        assert metrics["net_profit_after_cost_pct"] == pytest.approx(0.55)
        assert metrics["net_profit_factor_after_cost"] == pytest.approx(1.4583)
        assert metrics["net_expectancy_after_cost"] == pytest.approx(0.275)
        assert metrics["net_expectancy_ci95_low_normal_approx"] < 0.275
        assert metrics["net_expectancy_ci95_high_normal_approx"] > 0.275
        assert metrics["sharpe_basis"] == "mark_to_market_equity_returns_per_evaluation_bar"

    def test_one_trade_does_not_claim_expectancy_confidence_interval(self) -> None:
        metrics = compute_metrics([self._trade()], [], 1000.0)

        assert metrics["net_expectancy_after_cost"] is not None
        assert metrics["net_expectancy_standard_error"] is None
        assert metrics["net_expectancy_ci95_low_normal_approx"] is None
        assert metrics["net_expectancy_ci95_high_normal_approx"] is None

    def test_drawdown_duration_and_exposure_metrics(self) -> None:
        curve = [
            EquityPoint(ts=1000, equity=1000.0, open_positions=0),
            EquityPoint(ts=2000, equity=1100.0, open_positions=1),
            EquityPoint(ts=3000, equity=1050.0, open_positions=1),
            EquityPoint(ts=4000, equity=1080.0, open_positions=0),
            EquityPoint(ts=5000, equity=1100.0, open_positions=0),
        ]

        metrics = compute_metrics([], curve, 1000.0)

        assert metrics["max_drawdown_duration_ms"] == 3000
        assert metrics["max_drawdown_duration_bars"] == 3
        assert metrics["time_in_market_pct"] == pytest.approx(40.0)
        assert metrics["average_concurrent_positions"] == pytest.approx(0.4)
        assert metrics["max_concurrent_positions"] == 1


class TestBuyAndHold:
    def test_flat_returns_zero(self) -> None:
        candles = [Candle(ts=0, open=100, high=100, low=100, close=100, volume=1.0)] * 5
        m = compute_buy_and_hold(candles, 1000.0)
        assert m["total_return_pct"] == 0.0
        assert m["final_equity"] == 1000.0

    def test_gain_and_drawdown(self) -> None:
        candles = [
            Candle(ts=0, open=100, high=100, low=100, close=100, volume=1.0),
            Candle(ts=1, open=100, high=150, low=100, close=150, volume=1.0),
            Candle(ts=2, open=150, high=150, low=120, close=120, volume=1.0),
        ]
        m = compute_buy_and_hold(candles, 1000.0)
        assert m["total_return_pct"] == pytest.approx(20.0)
        # peak 150 → trough 120 = 20% drawdown
        assert m["max_drawdown_pct"] == pytest.approx(20.0)

    def test_empty_returns_initial(self) -> None:
        m = compute_buy_and_hold([], 1000.0)
        assert m["final_equity"] == 1000.0

    def test_equal_weight_portfolio_benchmark_uses_all_symbols(self) -> None:
        candles = {
            "A-USDT-SWAP": [
                Candle(ts=0, open=100, high=100, low=100, close=100, volume=1),
                Candle(ts=1, open=200, high=200, low=200, close=200, volume=1),
            ],
            "B-USDT-SWAP": [
                Candle(ts=0, open=100, high=100, low=100, close=100, volume=1),
                Candle(ts=1, open=100, high=100, low=100, close=100, volume=1),
            ],
        }

        metrics = compute_equal_weight_buy_and_hold(candles, 1000.0)

        assert metrics["total_return_pct"] == pytest.approx(50.0)
        assert metrics["final_equity"] == pytest.approx(1500.0)
        assert metrics["symbols"] == ["A-USDT-SWAP", "B-USDT-SWAP"]
        assert metrics["costs_included"] is False


# ── SnapshotBuilder tests ────────────────────────────────────────────────────


class TestSnapshotBuilder:
    """Test synthetic snapshot construction from historical candles."""

    def _make_candles(self, n: int, base_price: float = 100.0) -> list[Candle]:
        """Create n synthetic candles with a simple price pattern."""
        candles = []
        for i in range(n):
            ts = 1000 + i * 3600_000  # 1H candles
            price = base_price + i * 0.1
            candles.append(Candle(
                ts=ts, open=price, high=price + 0.5, low=price - 0.5,
                close=price, volume=1000.0,
            ))
        return candles

    def test_build_returns_expected_shape(self) -> None:
        """Snapshot should contain market_data[symbol].indicators."""
        candles = self._make_candles(250)
        builder = SnapshotBuilder("BTC-USDT-SWAP", candles, None, "4H")
        snapshot = builder.build(window_end_idx=249)

        assert "market_data" in snapshot
        assert "BTC-USDT-SWAP" in snapshot["market_data"]
        sym_data = snapshot["market_data"]["BTC-USDT-SWAP"]
        assert "indicators" in sym_data
        indicators = sym_data["indicators"]
        # Key indicators should be present
        assert "rsi" in indicators
        assert "bollinger_bands" in indicators
        assert "adx" in indicators
        assert "structure" in indicators

    def test_build_last_price(self) -> None:
        """Snapshot last_price should match the current candle's close."""
        candles = self._make_candles(250)
        builder = SnapshotBuilder("BTC-USDT-SWAP", candles, None, "4H")
        snapshot = builder.build(window_end_idx=249)
        assert snapshot["last_price"] == candles[249].close

    def test_build_with_htf(self) -> None:
        """Snapshot should include HTF indicators when HTF candles are provided."""
        ltf_candles = self._make_candles(250)
        htf_candles = self._make_candles(100, base_price=100.0)
        # Adjust HTF timestamps to be before LTF timestamps
        htf_candles = [
            Candle(ts=c.ts // 4, open=c.open, high=c.high, low=c.low, close=c.close, volume=c.volume)
            for c in htf_candles
        ]
        builder = SnapshotBuilder("BTC-USDT-SWAP", ltf_candles, htf_candles, "4H")
        snapshot = builder.build(window_end_idx=249)
        indicators = snapshot["market_data"]["BTC-USDT-SWAP"]["indicators"]
        assert "htf_indicators" in indicators
        assert "ohlcv_htf" in indicators
        assert indicators["ohlcv_htf_bar"] == "1D"


# ── DataFetcher helper tests ──────────────────────────────────────────────────


class _FakeOkxCandleApi:
    """OKX-like candle API: ``/market/candles`` serves only the newest 1,440
    candles; ``/market/history-candles`` serves everything older too."""

    def __init__(self, newest_ts: int, count: int, step_ms: int) -> None:
        self.step_ms = step_ms
        self.all_ts = [newest_ts - i * step_ms for i in range(count)]  # newest first
        self.recent_calls = 0
        self.history_calls = 0

    def _page(self, ts_list: list[int], after: str, limit: Any) -> dict[str, Any]:
        rows = [t for t in ts_list if t < int(after)][: int(limit)]
        return {"code": "0", "data": [[str(t), "1", "2", "0.5", "1.5", "10", "0", "15", "1"] for t in rows]}

    def get_candlesticks(self, instId: str, bar: str, limit: Any, after: str) -> dict[str, Any]:
        self.recent_calls += 1
        return self._page(self.all_ts[:1440], after, limit)

    def get_history_candlesticks(self, instId: str, bar: str, limit: Any, after: str) -> dict[str, Any]:
        self.history_calls += 1
        return self._page(self.all_ts, after, limit)


class TestDataFetcherHistoryFallback:
    """Regression: the fetcher only used ``/market/candles``, so every range
    was silently truncated to the newest 1,440 candles (1 day of 1m)."""

    def test_fetch_beyond_1440_candles_uses_history_endpoint(self, tmp_path) -> None:
        import asyncio

        from app.services.backtest import data_fetcher as df

        step = 60_000
        end_ts = 1_800_000_000_000
        api = _FakeOkxCandleApi(newest_ts=end_ts - step, count=5000, step_ms=step)
        fetcher = df.HistoricalDataFetcher(cache_dir=tmp_path)
        fetcher._api = api
        start_ts = end_ts - 4000 * step  # ~2.8 days of 1m
        candles = asyncio.run(fetcher.fetch_candles("BTC-USDT-SWAP", "1m", start_ts, end_ts, warmup_candles=200))
        ts = [c.ts for c in candles]
        assert ts == sorted(set(ts))
        assert ts[0] <= start_ts - 200 * step  # warmup covered
        assert ts[-1] == end_ts - step
        assert len(candles) >= 4200  # far beyond the 1,440 cap
        assert api.recent_calls >= 1 and api.history_calls >= 1

    def test_truncated_cache_from_old_fetcher_is_refetched(self, tmp_path) -> None:
        import asyncio

        from app.services.backtest import data_fetcher as df

        step = 60_000
        end_ts = 1_800_000_000_000
        start_ts = end_ts - 4000 * step
        api = _FakeOkxCandleApi(newest_ts=end_ts - step, count=5000, step_ms=step)
        fetcher = df.HistoricalDataFetcher(cache_dir=tmp_path)
        fetcher._api = api
        # A cache file as the old fetcher wrote it: only the newest 1,440 candles.
        truncated = [
            Candle(ts=end_ts - i * step, open=1, high=2, low=0.5, close=1.5, volume=10)
            for i in range(1440, 0, -1)
        ]
        fetcher._save_cache(fetcher._cache_key("BTC-USDT-SWAP", "1m", start_ts, end_ts, 200), truncated)
        candles = asyncio.run(fetcher.fetch_candles("BTC-USDT-SWAP", "1m", start_ts, end_ts, warmup_candles=200))
        assert len(candles) >= 4200
        assert api.history_calls >= 1
        # The refetched range is cached and served without further requests.
        calls = api.recent_calls + api.history_calls
        again = asyncio.run(fetcher.fetch_candles("BTC-USDT-SWAP", "1m", start_ts, end_ts, warmup_candles=200))
        assert len(again) == len(candles) and api.recent_calls + api.history_calls == calls


class TestDataFetcherHelpers:
    """Test data fetcher utility functions."""

    def test_htf_for_4h(self) -> None:
        assert htf_for("4H") == "1D"

    def test_htf_for_1h(self) -> None:
        assert htf_for("1H") == "4H"

    def test_htf_for_15m(self) -> None:
        assert htf_for("15m") == "1H"

    def test_htf_for_1d_no_htf(self) -> None:
        assert htf_for("1D") == ""

    def test_timeframe_to_ms_minutes(self) -> None:
        assert _timeframe_to_ms("15m") == 900_000

    def test_timeframe_to_ms_hours(self) -> None:
        assert _timeframe_to_ms("4H") == 14_400_000

    def test_timeframe_to_ms_days(self) -> None:
        assert _timeframe_to_ms("1D") == 86_400_000


# ── Engine helper tests ───────────────────────────────────────────────────────


class TestEngineHelpers:
    """Test engine utility functions."""

    def test_available_strategy_names(self) -> None:
        names = available_strategy_names()
        assert "mean_reversion" in names
        assert "spike_continuation" in names

    def test_extract_float_valid(self) -> None:
        assert _extract_float(3.14) == 3.14
        assert _extract_float("2.5") == 2.5
        assert _extract_float(10) == 10.0

    def test_extract_float_none(self) -> None:
        assert _extract_float(None) is None
        assert _extract_float("") is None

    def test_extract_float_invalid(self) -> None:
        assert _extract_float("abc") is None
        assert _extract_float([]) is None


class TestRequestedTfs:
    """``_requested_tfs`` must normalise analysis timeframes to OKX bar form.

    Regression: it previously uppercased the value (``15m`` → ``15M``), which
    (a) OKX rejects with ``51000 Parameter bar error`` (zero candles fetched)
    and (b) never matched the snapshot's ``timeframes[<tf>]`` key that
    strategies look up with their raw ``analysis_timeframe`` — silently
    falling back to the global LTF indicators (a live/backtest parity break).
    """

    def test_normalises_minute_bars_to_lowercase(self) -> None:
        cfg = {
            "strategies": {
                "vwap_reversion": {"enabled": True, "analysis_timeframe": "15m"},
            }
        }
        assert _requested_tfs(cfg) == ["15m"]

    def test_accepts_uppercase_and_alias_input(self) -> None:
        cfg = {
            "strategies": {
                "a": {"enabled": True, "analysis_timeframe": "15M"},
                "b": {"enabled": True, "analysis_timeframe": "15min"},
            }
        }
        assert _requested_tfs(cfg) == ["15m"]

    def test_preserves_hour_bars(self) -> None:
        cfg = {
            "strategies": {
                "a": {"enabled": True, "analysis_timeframe": "1H"},
                "b": {"enabled": True, "analysis_timeframe": "4h"},
            }
        }
        assert _requested_tfs(cfg) == ["1H", "4H"]

    def test_skips_disabled_and_unset(self) -> None:
        cfg = {
            "strategies": {
                "a": {"enabled": False, "analysis_timeframe": "15m"},
                "b": {"enabled": True, "analysis_timeframe": None},
                "c": {"enabled": True},
            }
        }
        assert _requested_tfs(cfg) == []

    def test_deduplicates(self) -> None:
        cfg = {
            "strategies": {
                "a": {"enabled": True, "analysis_timeframe": "15m"},
                "b": {"enabled": True, "analysis_timeframe": "15M"},
            }
        }
        assert _requested_tfs(cfg) == ["15m"]


# ── Model tests ──────────────────────────────────────────────────────────────


class TestModels:
    """Test data model behaviour."""

    def test_candle_dt(self) -> None:
        """Candle.dt should return a UTC datetime."""
        c = Candle(ts=1609459200000, open=100, high=101, low=99, close=100.5, volume=1000)
        # 1609459200000 ms = 2021-01-01 00:00:00 UTC
        assert c.dt.year == 2021
        assert c.dt.month == 1
        assert c.dt.day == 1

    def test_sim_position_unrealised_pnl_long(self) -> None:
        pos = SimPosition(
            symbol="BTC-USDT-SWAP", direction="long", size=0.1,
            entry_price=50000.0, entry_ts=1000,
        )
        # Price up 1000 → PnL = 1000 * 0.1 = 100
        assert pos.unrealised_pnl(51000.0) == 100.0
        assert pos.unrealised_pnl_pct(51000.0) == 2.0

    def test_sim_position_unrealised_pnl_short(self) -> None:
        pos = SimPosition(
            symbol="BTC-USDT-SWAP", direction="short", size=0.1,
            entry_price=50000.0, entry_ts=1000,
        )
        # Price down 1000 → PnL = 1000 * 0.1 = 100 (profit for short)
        assert pos.unrealised_pnl(49000.0) == 100.0
        assert pos.unrealised_pnl_pct(49000.0) == 2.0

    def test_sim_position_is_open(self) -> None:
        pos = SimPosition(
            symbol="BTC-USDT-SWAP", direction="long", size=0.1,
            entry_price=50000.0, entry_ts=1000,
        )
        assert pos.is_open is True
        pos.close_price = 51000.0
        assert pos.is_open is False


# ── Finer-LTF evaluation tests ───────────────────────────────────────────────


class TestFinerLtfHelpers:
    """Test the finer-LTF helper functions in data_fetcher."""

    def test_timeframe_ms_public_alias(self) -> None:
        """Public timeframe_ms should match _timeframe_to_ms."""
        from app.services.backtest.data_fetcher import timeframe_ms
        assert timeframe_ms("1m") == 60_000
        assert timeframe_ms("15m") == 900_000
        assert timeframe_ms("1H") == 3_600_000
        assert timeframe_ms("4H") == 14_400_000

    def test_ltf_bucket_ts_aligned(self) -> None:
        """ltf_bucket_ts should round down to the LTF period boundary."""
        from app.services.backtest.data_fetcher import ltf_bucket_ts
        # 15m bucket: 00:15:00 → 00:15:00 (already aligned)
        assert ltf_bucket_ts(0, "15m") == 0
        # 00:07:30 (450_000 ms) → 00:00:00
        assert ltf_bucket_ts(450_000, "15m") == 0
        # 00:17:30 (1_050_000 ms) → 00:15:00 (900_000 ms)
        assert ltf_bucket_ts(1_050_000, "15m") == 900_000
        # 01:00:00 (3_600_000 ms) → 01:00:00
        assert ltf_bucket_ts(3_600_000, "1H") == 3_600_000

    def test_is_finer_than(self) -> None:
        """is_finer_than should compare timeframe durations."""
        from app.services.backtest.data_fetcher import is_finer_than
        assert is_finer_than("1m", "15m") is True
        assert is_finer_than("5m", "15m") is True
        assert is_finer_than("15m", "1H") is True
        assert is_finer_than("15m", "15m") is False
        assert is_finer_than("1H", "15m") is False


class TestSnapshotBuilderIncompleteLtf:
    """Test SnapshotBuilder.build_with_incomplete_ltf."""

    def _make_candles(self, n: int, base_price: float = 100.0, tf_ms: int = 3_600_000) -> list[Candle]:
        candles = []
        for i in range(n):
            ts = 1000 + i * tf_ms
            price = base_price + i * 0.1
            candles.append(Candle(
                ts=ts, open=price, high=price + 0.5, low=price - 0.5,
                close=price, volume=1000.0,
            ))
        return candles

    def test_build_with_incomplete_returns_expected_shape(self) -> None:
        """Snapshot should contain market_data[symbol].indicators."""
        closed = self._make_candles(250)
        incomplete = Candle(ts=closed[-1].ts + 3_600_000, open=125.0, high=126.0,
                           low=124.0, close=125.5, volume=500.0)
        builder = SnapshotBuilder("BTC-USDT-SWAP", closed, None, "4H")
        snapshot = builder.build_with_incomplete_ltf(
            closed_ltf_window=closed,
            incomplete_candle=incomplete,
            current_ts=incomplete.ts,
        )
        assert "market_data" in snapshot
        assert "BTC-USDT-SWAP" in snapshot["market_data"]
        indicators = snapshot["market_data"]["BTC-USDT-SWAP"]["indicators"]
        assert "rsi" in indicators
        assert "bollinger_bands" in indicators
        assert "adx" in indicators
        assert "structure" in indicators

    def test_build_with_incomplete_last_price_uses_incomplete_close(self) -> None:
        """last_price should be the incomplete candle's close, not the last closed candle."""
        closed = self._make_candles(250)
        incomplete = Candle(ts=closed[-1].ts + 3_600_000, open=125.0, high=126.0,
                           low=124.0, close=125.5, volume=500.0)
        builder = SnapshotBuilder("BTC-USDT-SWAP", closed, None, "4H")
        snapshot = builder.build_with_incomplete_ltf(
            closed_ltf_window=closed,
            incomplete_candle=incomplete,
            current_ts=incomplete.ts,
        )
        assert snapshot["last_price"] == 125.5

    def test_build_with_incomplete_includes_incomplete_in_indicators(self) -> None:
        """The incomplete candle should be part of the indicator window.

        We verify this by checking that the OHLCV compact series in the
        indicators dict has one more entry than the closed window alone.
        """
        closed = self._make_candles(250)
        incomplete = Candle(ts=closed[-1].ts + 3_600_000, open=125.0, high=126.0,
                           low=124.0, close=125.5, volume=500.0)
        builder = SnapshotBuilder("BTC-USDT-SWAP", closed, None, "4H")

        # Build with closed-only (legacy) for comparison.
        snapshot_closed = builder.build(window_end_idx=249)
        ohlcv_closed = snapshot_closed["market_data"]["BTC-USDT-SWAP"]["indicators"]["ohlcv"]

        # Build with incomplete candle appended.
        snapshot_inc = builder.build_with_incomplete_ltf(
            closed_ltf_window=closed,
            incomplete_candle=incomplete,
            current_ts=incomplete.ts,
        )
        ohlcv_inc = snapshot_inc["market_data"]["BTC-USDT-SWAP"]["indicators"]["ohlcv"]

        assert len(ohlcv_inc) == len(ohlcv_closed) + 1
        # The last entry should be the incomplete candle.
        last_row = ohlcv_inc[-1]
        assert last_row["close"] == 125.5
        assert last_row["open"] == 125.0


class TestFinerLtfEngineLoop:
    """Integration test: finer-LTF loop fires signals that closed mode misses."""

    def test_finer_ltf_signal_fires_mid_candle(self) -> None:
        """A signal that fires mid-LTF-candle should be caught in finer_ltf mode.

        We construct a scenario where:
          - 250 warmup candles at a steady price (RSI ~50, no signal).
          - Then a sharp drop on the first eval candle of a new LTF bucket
            that pushes RSI below 30 mid-candle.
          - Then a recovery by the LTF candle close that brings RSI back above 30.

        In finer_ltf mode, the signal should fire on the eval candle where
        RSI < 30.  In closed mode, the LTF candle's close has RSI >= 30, so
        no signal fires.

        This is a regression test for the OPN-USDT divergence.
        """
        from app.services.backtest.engine import BacktestEngine
        from app.services.backtest.models import BacktestConfig

        # Build 1m eval candles: 250 warmup (steady), then a sharp drop,
        # then recovery within the same 15m bucket.
        # 15m bucket = 15 * 1m candles = 900_000 ms.
        tf_ms = 60_000  # 1m
        base_price = 100.0
        eval_candles: list[Candle] = []
        # 250 warmup candles at steady price 100
        for i in range(250):
            ts = i * tf_ms
            eval_candles.append(Candle(
                ts=ts, open=base_price, high=base_price + 0.1,
                low=base_price - 0.1, close=base_price, volume=1000.0,
            ))
        # Now a new 15m bucket starts at ts=250*60_000 = 15_000_000.
        # First eval candle: sharp drop to 90 (RSI should dip below 30).
        eval_candles.append(Candle(
            ts=250 * tf_ms, open=100.0, high=100.0, low=90.0, close=90.0, volume=5000.0,
        ))
        # Remaining 14 eval candles in this 15m bucket: recovery to 99.
        for j in range(1, 15):
            ts = (250 + j) * tf_ms
            eval_candles.append(Candle(
                ts=ts, open=90.0 + j * 0.6, high=91.0 + j * 0.6,
                low=89.0 + j * 0.6, close=90.0 + j * 0.6, volume=1000.0,
            ))

        # Build the corresponding 15m LTF candles.  The warmup 250 1m candles
        # span 250 minutes ≈ 16.67 15m candles, so we need ~17 warmup 15m
        # candles.  We'll build 20 to be safe, all at steady price 100.
        ltf_ms = 900_000  # 15m
        ltf_candles: list[Candle] = []
        for i in range(20):
            ts = i * ltf_ms
            ltf_candles.append(Candle(
                ts=ts, open=base_price, high=base_price + 0.1,
                low=base_price - 0.1, close=base_price, volume=15_000.0,
            ))
        # The 15m bucket starting at ts=15_000_000 (bucket index 16) contains
        # our drop+recovery.  Its closed form: open=100, low=90, close=99.
        ltf_candles.append(Candle(
            ts=16 * ltf_ms, open=100.0, high=100.0, low=90.0, close=99.0, volume=19_000.0,
        ))

        # We need a fake fetcher that returns our candles.  Patch the engine's
        # _fetcher to return the right candles per symbol/timeframe.
        class _FakeFetcher:
            def __init__(self):
                self.last_fetch_provenance = {}

            def _mark_fetch(self, symbol, timeframe, start_ts, end_ts):
                self.last_fetch_provenance = {
                    "symbol": symbol,
                    "timeframe": timeframe,
                    "requested_start_ts": start_ts,
                    "requested_end_ts": end_ts,
                    "content_sha256": f"{timeframe}-fingerprint",
                }

            async def fetch_candles(self, *, symbol, timeframe, start_ts, end_ts,
                                    warmup_candles=0, progress_cb=None):
                self._mark_fetch(symbol, timeframe, start_ts, end_ts)
                if timeframe == "15m":
                    return ltf_candles
                return eval_candles

            async def fetch_htf_candles(self, *, symbol, ltf_timeframe, htf_timeframe,
                                        start_ts, end_ts, warmup_candles=0, progress_cb=None):
                self._mark_fetch(symbol, htf_timeframe, start_ts, end_ts)
                return []

        launcher_config = {
            "notional_usd": 10.0,
            "tp_pct": 5.0,
            "sl_pct": 3.0,
            "strategies": {
                "mean_reversion": {
                    "enabled": True,
                    "rsi_oversold": 30.0,
                    "rsi_overbought": 70.0,
                    "require_htf_trend": False,  # no HTF in this test
                    "require_cmf": False,  # simplify: only RSI gate
                    # Disable default-on confirmation filters so the test
                    # isolates the RSI signal without needing BB/candle data.
                    "require_bb_position": False,
                    "require_candle_rejection": False,
                    "require_vwap_reversion": False,
                    "require_volume_cooling": False,
                    "require_regime": False,
                    "use_atr_sizing": False,
                    "min_atr_pct": 0.0,
                    "max_adx": 0.0,
                    "min_bb_bandwidth": 0.0,
                    "max_bb_bandwidth": 0.0,
                    "bb_proximity_pct": 0.0,
                },
                "spike_continuation": {"enabled": False},
                "liquidity_sweep": {"enabled": False},
            },
        }

        # ── Finer-LTF mode ──
        config_finer = BacktestConfig(
            symbols=["BTC-USDT-SWAP"],
            timeframe="15m",
            start_ts=250 * tf_ms,  # start at the drop
            end_ts=(250 + 15) * tf_ms,
            initial_capital=1000.0,
            strategy_names=["mean_reversion"],
            launcher_config=launcher_config,
            strategy_config={},
            warmup_candles=200,
            evaluation_mode="finer_ltf",
            evaluation_timeframe="1m",
        )
        engine_finer = BacktestEngine(config_finer)
        engine_finer._fetcher = _FakeFetcher()
        result_finer = asyncio_run(engine_finer.run())

        # ── Closed mode ──
        config_closed = BacktestConfig(
            symbols=["BTC-USDT-SWAP"],
            timeframe="15m",
            start_ts=16 * ltf_ms,  # start at the 15m bucket with the drop
            end_ts=17 * ltf_ms,
            initial_capital=1000.0,
            strategy_names=["mean_reversion"],
            launcher_config=launcher_config,
            strategy_config={},
            warmup_candles=200,
            evaluation_mode="closed",
            evaluation_timeframe="15m",
        )
        engine_closed = BacktestEngine(config_closed)
        engine_closed._fetcher = _FakeFetcher()
        result_closed = asyncio_run(engine_closed.run())

        # The finer-LTF mode should have opened at least one trade (the
        # signal fired when RSI dipped below 30 on the 1m drop candle).
        # Closed mode should have opened zero trades (RSI recovered by close).
        # NOTE: this is the core regression test — if it fails, the finer-LTF
        # loop is not replicating live intra-candle behaviour.
        assert len(result_finer.trades) >= 1, (
            f"Finer-LTF mode should have opened a trade on the intra-candle "
            f"RSI dip, but got {len(result_finer.trades)} trades. "
            f"Error: {result_finer.error}"
        )
        assert len(result_closed.trades) == 0, (
            f"Closed mode should have opened 0 trades (RSI recovered by close), "
            f"but got {len(result_closed.trades)} trades."
        )
        assert any(
            item.get("timeframe") == "1m"
            and item.get("content_sha256") == "1m-fingerprint"
            for item in result_finer.data_provenance
        )

    def test_legacy_closed_mode_unchanged(self) -> None:
        """Closed mode should produce the same results as before the finer-LTF change.

        Runs a simple backtest in closed mode and verifies the engine doesn't
        crash and produces a valid result structure.
        """
        from app.services.backtest.engine import BacktestEngine
        from app.services.backtest.models import BacktestConfig

        # 250 steady candles, no signals expected.
        candles: list[Candle] = []
        for i in range(250):
            ts = i * 3_600_000
            candles.append(Candle(
                ts=ts, open=100.0, high=100.1, low=99.9, close=100.0, volume=1000.0,
            ))

        class _FakeFetcher:
            async def fetch_candles(self, *, symbol, timeframe, start_ts, end_ts,
                                    warmup_candles=0, progress_cb=None):
                return candles

            async def fetch_htf_candles(self, *, symbol, ltf_timeframe, htf_timeframe,
                                        start_ts, end_ts, warmup_candles=0, progress_cb=None):
                return []

        config = BacktestConfig(
            symbols=["BTC-USDT-SWAP"],
            timeframe="1H",
            start_ts=0,
            end_ts=250 * 3_600_000,
            initial_capital=1000.0,
            strategy_names=["mean_reversion"],
            launcher_config={
                "notional_usd": 10.0,
                "tp_pct": 5.0,
                "sl_pct": 3.0,
                "strategies": {
                    "mean_reversion": {"enabled": True, "require_htf_trend": False, "require_cmf": False},
                    "spike_continuation": {"enabled": False},
                },
            },
            strategy_config={},
            warmup_candles=200,
            evaluation_mode="closed",
            evaluation_timeframe="1H",
        )
        engine = BacktestEngine(config)
        engine._fetcher = _FakeFetcher()
        result = asyncio_run(engine.run())

        assert result.error is None, f"Closed-mode backtest failed: {result.error}"
        assert result.candles_processed > 0
        assert len(result.trades) == 0  # steady price → no signals


def asyncio_run(coro):
    """Helper to run an async coroutine in a test (no pytest-asyncio needed)."""
    import asyncio as _asyncio
    loop = _asyncio.new_event_loop()
    try:
        return loop.run_until_complete(coro)
    finally:
        loop.close()


class TestSelfSizedMarginCap:
    """2026-11-28: for a strategy that sets its own leverage (wick_rejection),
    max_position_pct caps the *margin*, not the notional — live and backtest."""

    def test_compute_order_size_scales_cap_by_leverage(self) -> None:
        _, notional = compute_order_size(
            requested_notional=250.0, entry_price=100.0, equity=100.0,
            guardrails={"max_position_pct": 0.6}, leverage=5.0,
        )
        assert notional == pytest.approx(250.0)  # 50 margin ≤ 60
        _, notional = compute_order_size(
            requested_notional=250.0, entry_price=100.0, equity=100.0,
            guardrails={"max_position_pct": 0.2}, leverage=5.0,
        )
        assert notional == pytest.approx(100.0)  # 20 margin × 5x

    def test_simulator_wr_entry_not_cut_to_notional_pct(self) -> None:
        from app.services.backtest.simulator import Simulator

        sim = Simulator(initial_capital=100.0, notional_per_trade=10.0,
                        strategy_config={"guardrails": {"max_leverage": 5.0,
                                                        "max_position_pct": 0.2}},
                        timeframe_seconds=60.0)
        pos = sim.open_position(
            symbol="A-USDT-SWAP", direction="short", entry_price=100.0, entry_ts=0,
            tp_price=99.0, sl_price=None, strategy_name="wick_rejection",
            notional=100.0, leverage=5.0, margin=20.0,
        )
        assert pos is not None
        assert pos.size * 100.0 == pytest.approx(100.0)  # 20 margin × 5x, uncut

    def test_simulator_launcher_entry_keeps_notional_cap(self) -> None:
        from app.services.backtest.simulator import Simulator

        sim = Simulator(initial_capital=100.0, notional_per_trade=100.0,
                        strategy_config={"guardrails": {"max_leverage": 5.0,
                                                        "max_position_pct": 0.2}},
                        timeframe_seconds=60.0)
        pos = sim.open_position(
            symbol="A-USDT-SWAP", direction="long", entry_price=100.0, entry_ts=0,
            tp_price=101.0, sl_price=99.0, strategy_name="mean_reversion",
        )
        assert pos is not None
        assert pos.size * 100.0 == pytest.approx(20.0)  # 20% of equity notional


class TestQuantizeContracts:
    """2026-11-30, GIGADEV (lot 0.1): 7.1 / 0.1 = 70.99999999999999 floored to
    70 lots, so the TP/SL algo covered 7 of 7.1 contracts."""

    @pytest.mark.parametrize("size,lot,want", [
        (7.1, 0.1, 7.1),
        (2.3, 0.1, 2.3),
        (0.3, 0.1, 0.3),
        (4.35, 0.01, 4.35),
        (0.07, 0.01, 0.07),
        (7.19, 0.1, 7.1),        # genuine remainder still floors
        (0.0999999, 0.1, 0.0),   # genuinely below one lot
        (123.0, 1.0, 123.0),
    ])
    def test_floors_to_lot_without_float_error(self, size: float, lot: float, want: float) -> None:
        from app.services.backtest.sizing import quantize_contracts

        assert quantize_contracts(size, lot) == want

    def test_compute_order_size_keeps_whole_lots(self) -> None:
        # 7.1 contracts at ct_val 1, lot 0.1 → 7.1, not 7.0.
        base, notional = compute_order_size(
            requested_notional=7.1 * 35.0, entry_price=35.0, equity=1000.0,
            instrument={"ct_val": 1.0, "lot_size": 0.1, "min_size": 0.1},
        )
        assert base == pytest.approx(7.1)

    def test_live_order_size_quantize(self) -> None:
        from app.services.market_service import MarketService

        svc = MarketService.__new__(MarketService)
        svc._instrument_specs = {"GIGADEV-USDT-SWAP": {"lot_size": 0.1, "min_size": 0.1}}
        assert svc._quantize_order_size("GIGADEV-USDT-SWAP", 7.1) == 7.1
        assert MarketService._format_size(svc._quantize_order_size("GIGADEV-USDT-SWAP", 7.1)) == "7.1"
