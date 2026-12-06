"""Strategy exits read closed candles (review-strategies, 2026-12-06).

The live MR regime-breakdown and SC momentum-rollover exits read
``_last_full_snapshot``, which still holds each timeframe's in-progress candle:
early in a bar its volume is partial, so "volume RSI falling" was true almost
every time.  Entries and the backtest only see closed candles.  Both exits now
read ``_closed_exit_block`` (closed candles, the strategy's analysis
timeframe), and the backtest MR exit reads the analysis-timeframe block like
the MR entry does.
"""
from __future__ import annotations

import asyncio
import copy
from typing import Any

from app.services.backtest.models import Candle
from app.services.backtest.simulator import Simulator
from app.services.market_service import MarketService

SYM = "TEST-USDT-SWAP"

FADING = {"volume_rsi_series": [60.0, 50.0], "rsi_series": [70.0, 60.0]}
BUILDING = {"volume_rsi_series": [50.0, 60.0], "rsi_series": [60.0, 70.0]}
TRENDING = {"adx_htf": 40.0, "choppiness_htf": 30.0}
CHOP = {"adx_htf": 15.0, "choppiness_htf": 55.0}


class _DummyState:
    async def set_market_snapshot(self, snapshot: dict[str, Any]) -> None:
        pass

    async def get_market_snapshot(self) -> dict[str, Any]:
        return {"positions": []}


def _run(strategy: str, cfg: dict[str, Any], full: dict[str, Any], closed: dict[str, Any],
         entry: float, last: float) -> tuple[list[str], int]:
    """Run the live exit check; return (submitted sides, closed-snapshot builds)."""

    async def scenario() -> tuple[list[str], int]:
        service = MarketService(
            state_service=_DummyState(), enable_websocket=False,
            trade_api=object(), account_api=object(), market_api=object(),
            public_api=object(), trading_api=object(), funding_api=object(),
        )
        for attr in ("_trade_api", "_account_api", "_market_api", "_market_api_prod",
                     "_public_api", "_trading_api", "_funding_api"):
            setattr(service, attr, None)
        service._launcher_config = {"mode": "launcher_only", "strategies": {strategy: cfg}}
        service._launcher_in_position[f"{strategy}:{SYM}"] = {
            "side": "long", "pos_side": "long", "strategy": strategy,
        }
        service._last_full_snapshot = {
            "positions": [{"instId": SYM, "pos": 1.0, "posSide": "long",
                           "avgPx": entry, "mgnMode": "isolated"}],
            "market_data": {SYM: {"indicators": dict(full)}},
        }
        service._latest_ticker[SYM] = {"last": last}
        builds = {"n": 0}

        def fake_closed(snapshot: dict[str, Any], symbol: str, **_: Any) -> dict[str, Any]:
            builds["n"] += 1
            out = copy.deepcopy(snapshot)
            out["market_data"][symbol]["indicators"] = dict(closed)
            return out

        service._build_closed_candle_snapshot = fake_closed  # type: ignore[method-assign]
        sides: list[str] = []

        async def fake_submit(*_: Any, **kw: Any) -> tuple[dict[str, Any], bool]:
            sides.append(str(kw.get("side")))
            return {"ordId": "x"}, True

        service._submit_order = fake_submit  # type: ignore[method-assign]
        check = (service._check_spike_continuation_rollover_exits if strategy == "spike_continuation"
                 else service._check_strategy_regime_exits)
        await check()
        await asyncio.sleep(0.02)
        if not sides:  # second pass: same candles → cached block, no rebuild
            await check()
        return sides, builds["n"]

    return asyncio.run(scenario())


SC_CFG = {"enabled": True, "exit_on_momentum_rollover": True, "analysis_timeframe": None}
MR_CFG = {"enabled": True, "exit_on_regime_breakdown": True,
          "htf_regime_preference": "chop", "analysis_timeframe": None}


class TestLiveExits:
    def test_sc_rollover_ignores_forming_candle_fade(self) -> None:
        sides, builds = _run("spike_continuation", SC_CFG, full=FADING, closed=BUILDING,
                             entry=100.0, last=102.0)
        assert sides == []
        assert builds == 1  # the second check reused the cached closed block

    def test_sc_rollover_exits_on_closed_fade(self) -> None:
        sides, _ = _run("spike_continuation", SC_CFG, full=BUILDING, closed=FADING,
                        entry=100.0, last=102.0)
        assert sides == ["sell"]

    def test_mr_regime_exit_ignores_forming_htf_flip(self) -> None:
        sides, _ = _run("mean_reversion", MR_CFG, full=TRENDING, closed=CHOP,
                        entry=100.0, last=95.0)
        assert sides == []

    def test_mr_regime_exit_on_closed_flip(self) -> None:
        sides, _ = _run("mean_reversion", MR_CFG, full=CHOP, closed=TRENDING,
                        entry=100.0, last=95.0)
        assert sides == ["sell"]


class TestBacktestMrExit:
    def _sim(self) -> Simulator:
        return Simulator(
            initial_capital=1000.0, notional_per_trade=100.0,
            strategy_config={"strategies": {"mean_reversion": {
                "exit_on_regime_breakdown": True, "htf_regime_preference": "chop",
                "analysis_timeframe": "1H",
            }}},
            timeframe_seconds=900.0,
        )

    def test_reads_the_analysis_timeframe_block(self) -> None:
        # Base block says chop, the 1H analysis block (what the entry gated on)
        # says trending → the thesis is broken.
        sim = self._sim()
        sim.open_position(symbol=SYM, direction="long", entry_price=100.0, entry_ts=0,
                          tp_price=110.0, sl_price=90.0, strategy_name="mean_reversion")
        snap = {"market_data": {SYM: {"indicators": dict(CHOP), "timeframes": {"1H": dict(TRENDING)}}}}
        sim.apply_strategy_exits({SYM: snap}, {SYM: Candle(ts=1, open=99, high=99, low=98,
                                                           close=98.0, volume=1.0)})
        assert [p.close_reason for p in sim.closed_positions] == ["regime_breakdown"]
