"""Per-strategy trade management (review-strategies, 2026-12-06).

A launcher strategy may carry its own ``trade_management`` block; its keys are
merged over the global block for that strategy's positions, live and in the
backtest (``effective_trade_management``).  Without a block nothing changes.
"""
from __future__ import annotations

import asyncio
import time
from typing import Any

from app.services.backtest.models import Candle
from app.services.backtest.simulator import Simulator
from app.services.market_service import MarketService
from app.services.trade_management_rules import effective_trade_management

SYM = "TEST-USDT-SWAP"
MIN = 60_000
T0 = 1_700_000_000_000

GLOBAL = {
    "enabled": True, "breakeven_enabled": True, "breakeven_at_r": 0.3,
    "breakeven_buffer_pct": 0.05, "partial_tp_enabled": False, "trailing_enabled": False,
    "time_stop_enabled": False, "software_stop_loss_enabled": False,
    "reentry_cooldown_seconds": 1800,
}
TREND_TM = {"breakeven_at_r": 1.0, "reentry_cooldown_seconds": 300}


def test_merge() -> None:
    assert effective_trade_management(GLOBAL, None) == GLOBAL
    assert effective_trade_management(GLOBAL, {"enabled": True}) == GLOBAL
    merged = effective_trade_management(GLOBAL, {"trade_management": TREND_TM})
    assert merged["breakeven_at_r"] == 1.0 and merged["breakeven_buffer_pct"] == 0.05
    assert GLOBAL["breakeven_at_r"] == 0.3  # global not mutated


# ── Backtest ──────────────────────────────────────────────────────────────────


def _sim(strategies: dict[str, Any]) -> Simulator:
    return Simulator(
        initial_capital=1000.0, notional_per_trade=100.0,
        strategy_config={"trade_management": dict(GLOBAL), "strategies": strategies},
        timeframe_seconds=900.0,
    )


def _candle(minute: int, o: float, h: float, low: float, c: float) -> Candle:
    return Candle(ts=T0 + minute * MIN, open=o, high=h, low=low, close=c, volume=1.0)


def _open(sim: Simulator, strategy: str):
    # Entry 100, SL 98 → 1R = 2%; global breakeven at 0.3R = 100.6.
    return sim.open_position(symbol=SYM, direction="long", entry_price=100.0, entry_ts=T0,
                             tp_price=110.0, sl_price=98.0, strategy_name=strategy)


class TestBacktest:
    def test_strategy_breakeven_override(self) -> None:
        sim = _sim({"trend_pullback": {"enabled": True, "trade_management": TREND_TM}})
        pos = _open(sim, "trend_pullback")
        sim.update_multi({SYM: _candle(1, 100.0, 101.0, 99.9, 100.9)})   # 0.5R
        assert not pos.breakeven_done and pos.sl_price == 98.0
        sim.update_multi({SYM: _candle(2, 100.9, 102.1, 100.8, 102.0)})  # 1.05R
        assert pos.breakeven_done

    def test_other_strategies_keep_the_global_rules(self) -> None:
        sim = _sim({"trend_pullback": {"enabled": True, "trade_management": TREND_TM}})
        pos = _open(sim, "mean_reversion")
        sim.update_multi({SYM: _candle(1, 100.0, 101.0, 99.9, 100.9)})
        assert pos.breakeven_done

    def test_strategy_can_switch_trade_management_off(self) -> None:
        sim = _sim({"trend_pullback": {"trade_management": {"enabled": False}}})
        pos = _open(sim, "trend_pullback")
        sim.update_multi({SYM: _candle(1, 100.0, 103.0, 99.9, 102.9)})
        assert not pos.breakeven_done

    def test_strategy_reentry_cooldown(self) -> None:
        sim = _sim({"trend_pullback": {"trade_management": TREND_TM}})
        _open(sim, "trend_pullback")
        sim.update_multi({SYM: _candle(1, 99.0, 99.0, 97.0, 97.5)})      # stopped out
        closed_ts = sim.closed_positions[0].close_ts
        assert not sim.can_enter(SYM, closed_ts + 299_000)
        assert sim.can_enter(SYM, closed_ts + 300_000)


# ── Live ──────────────────────────────────────────────────────────────────────


class _DummyState:
    async def set_market_snapshot(self, snapshot: dict[str, Any]) -> None:
        pass

    async def get_market_snapshot(self) -> dict[str, Any]:
        return {"positions": []}


def _service(global_tm: dict[str, Any], strategies: dict[str, Any], price: float):
    service = MarketService(
        state_service=_DummyState(), enable_websocket=False,
        trade_api=object(), account_api=object(), market_api=object(),
        public_api=object(), trading_api=object(), funding_api=object(),
    )
    for attr in ("_trade_api", "_account_api", "_market_api", "_market_api_prod",
                 "_public_api", "_trading_api", "_funding_api"):
        setattr(service, attr, None)
    service._strategy_config = {"trade_management": global_tm}
    service._launcher_config = {"strategies": strategies}
    calls: list[dict[str, Any]] = []

    async def record(**kwargs: Any) -> None:
        calls.append(kwargs)

    async def no_submit(**kwargs: Any) -> None:
        raise AssertionError(f"unexpected order submission: {kwargs}")

    service._trade_mgmt_full_close = record  # type: ignore[method-assign]
    service._trade_mgmt_move_sl = record  # type: ignore[method-assign]
    service._trade_mgmt_partial_close = record  # type: ignore[method-assign]
    service._submit_order = no_submit  # type: ignore[method-assign]
    service._emit_debug = lambda *a, **k: None  # type: ignore[method-assign]
    service.get_last_price = lambda sym: price  # type: ignore[method-assign]
    service._last_full_snapshot = {
        "positions": [{"instId": SYM, "pos": "1", "avgPx": "100", "posSide": "long",
                       "mgnMode": "isolated"}],
        "market_data": {},
    }
    return service, calls


def _run_live(global_tm: dict[str, Any], strategies: dict[str, Any], strategy: str,
              price: float) -> tuple[MarketService, list[dict[str, Any]]]:
    async def run():
        service, calls = _service(global_tm, strategies, price)
        service._seed_trade_mgmt_state(symbol=SYM, side="long", strategy_name=strategy,
                                       entry_price=100.0, tp_price=110.0, sl_price=98.0)
        await service._check_trade_management()
        await asyncio.sleep(0)
        return service, calls

    return asyncio.run(run())


class TestLive:
    STRATS = {"trend_pullback": {"enabled": True, "trade_management": TREND_TM}}

    def test_override_delays_breakeven(self) -> None:
        service, calls = _run_live(GLOBAL, self.STRATS, "trend_pullback", 101.0)   # 0.5R
        assert not calls and not service._trade_mgmt_state[SYM].get("breakeven_done")
        service, calls = _run_live(GLOBAL, self.STRATS, "trend_pullback", 102.1)   # 1.05R
        assert service._trade_mgmt_state[SYM].get("breakeven_done")

    def test_global_rules_for_other_strategies(self) -> None:
        service, _ = _run_live(GLOBAL, self.STRATS, "mean_reversion", 101.0)
        assert service._trade_mgmt_state[SYM].get("breakeven_done")

    def test_strategy_enables_trade_management_with_global_off(self) -> None:
        strats = {"trend_pullback": {"trade_management": {**TREND_TM, "enabled": True}}}
        service, _ = _run_live({**GLOBAL, "enabled": False}, strats, "trend_pullback", 102.1)
        assert service._trade_mgmt_state[SYM].get("breakeven_done")

    def test_strategy_switches_trade_management_off(self) -> None:
        strats = {"trend_pullback": {"trade_management": {"enabled": False}}}
        async def run():
            service, calls = _service(GLOBAL, strats, 102.1)
            # Seeding is skipped for a strategy with trade management off;
            # force a state as if it had been tracked before the change.
            service._trade_mgmt_state[SYM] = {"side": "long", "strategy": "trend_pullback",
                                             "entry_price": 100.0, "sl_price": 98.0,
                                             "risk_pct": 2.0, "entry_ts": time.time()}
            await service._check_trade_management()
            await asyncio.sleep(0)
            return service, calls
        service, calls = asyncio.run(run())
        assert not calls and not service._trade_mgmt_state[SYM].get("breakeven_done")


# ── STRATEGY page editor ──────────────────────────────────────────────────────


def _editor(existing: dict[str, Any] | None, global_tm: dict[str, Any]):
    from nicegui import Client
    from nicegui.page import page

    from app.ui.pages import _strategy_tm_editor

    client = Client(page("/strategy-tm-test"))
    with client.content:
        return _strategy_tm_editor("Trend Pullback", existing, global_tm)


class TestEditor:
    def test_no_block_follows_the_global_settings(self) -> None:
        assert _editor(None, GLOBAL)() is None

    def test_existing_block_round_trips_and_fills_from_global(self) -> None:
        block = _editor({"breakeven_at_r": 1.0, "partial_tp_enabled": False}, GLOBAL)()
        assert block is not None
        assert block["breakeven_at_r"] == 1.0 and block["partial_tp_enabled"] is False
        assert block["reentry_cooldown_seconds"] == 1800.0   # from the global block
        assert block["enabled"] is True

    def test_payload_keeps_zero(self) -> None:
        from app.ui.pages import _strategy_tm_payload

        out = _strategy_tm_payload(True, {"reentry_cooldown_seconds": 0, "breakeven_at_r": None})
        assert out is not None
        assert out["reentry_cooldown_seconds"] == 0.0 and out["breakeven_at_r"] == 0.7
        assert _strategy_tm_payload(False, {"breakeven_at_r": 1.0}) is None
