"""wick_rejection limit take profit (``tp_order_mode = "limit"``) and the
fallback stop behind the exchange stop (``stop_fallback_pct``).

Shared rule, simulator behaviour, and the live order placement / cleanup with
every OKX call stubbed.
"""

from __future__ import annotations

import asyncio
import time
from typing import Any

import pytest

from app.services.backtest.costs import CostModel
from app.services.backtest.models import Candle
from app.services.backtest.simulator import Simulator
from app.services.market_service import MarketService
from app.services.trade_management_rules import (
    StrategyExitParams,
    compute_strategy_exit,
    fallback_stop_price,
)

SYMBOL = "TEST-USDT-SWAP"
MIN = 60_000
FALLBACK = StrategyExitParams(reentry_cooldown_seconds=3300.0, fallback_stop_pct=0.5)


# ── Shared rule ───────────────────────────────────────────────────────────────


class TestFallbackRule:
    def _run(self, params: StrategyExitParams, *, is_long: bool = False,
             high: float = 100.0, low: float = 100.0, held: float = 0.0,
             stop: float | None = None):
        if stop is None:
            stop = 95.0 if is_long else 105.0
        return compute_strategy_exit(params, is_long=is_long, entry_price=100.0,
                                     held_seconds=held, high=high, low=low,
                                     exchange_stop_price=stop)

    def test_short_past_the_exchange_stop(self) -> None:
        assert fallback_stop_price(FALLBACK, is_long=False, exchange_stop_price=105.0) == pytest.approx(105.525)
        assert not self._run(FALLBACK, high=105.5).close
        d = self._run(FALLBACK, high=105.53)
        assert (d.close, d.reason) == (True, "fallback_stop")
        assert d.stop_price == pytest.approx(105.525)

    def test_long(self) -> None:
        d = self._run(FALLBACK, is_long=True, low=94.5)
        assert d.reason == "fallback_stop" and d.stop_price == pytest.approx(94.525)
        assert not self._run(FALLBACK, is_long=True, low=94.6).close

    def test_anchored_on_the_stop_not_the_fill(self) -> None:
        # Fill 0.6% below the signal: the stop (signal + 4.9%) is 5.5% above
        # the fill, and the fallback still sits past it.
        d = compute_strategy_exit(FALLBACK, is_long=False, entry_price=99.4, held_seconds=0,
                                  high=104.95, low=104.95, exchange_stop_price=104.9)
        assert not d.close

    def test_no_exchange_stop_no_fallback(self) -> None:
        d = compute_strategy_exit(FALLBACK, is_long=False, entry_price=100.0, held_seconds=0,
                                  high=200.0, low=200.0, exchange_stop_price=None)
        assert not d.close

    def test_software_stop_first(self) -> None:
        both = StrategyExitParams(software_stop_pct=5.0, fallback_stop_pct=0.5)
        assert self._run(both, high=106.0).reason == "emergency_stop"

    def test_round_trip_and_normalisation(self) -> None:
        p = StrategyExitParams(0.0, None, 3300.0, False, fallback_stop_pct=0.5, tp_order_mode="limit")
        assert StrategyExitParams.from_dict(p.to_dict()) == p
        legacy = StrategyExitParams.from_dict({"max_hold_seconds": 60})
        assert legacy.fallback_stop_pct is None and legacy.tp_order_mode == "market"
        assert StrategyExitParams.from_dict({"tp_order_mode": "LIMIT"}).tp_order_mode == "limit"
        assert StrategyExitParams.from_dict({"tp_order_mode": "bogus"}).tp_order_mode == "market"
        assert StrategyExitParams.from_dict({"fallback_stop_pct": 0}).fallback_stop_pct is None


# ── Simulator ─────────────────────────────────────────────────────────────────


def _candle(ts: int, o: float, h: float, low: float, c: float) -> Candle:
    return Candle(ts=ts, open=o, high=h, low=low, close=c, volume=1.0)


def _sim(cost: CostModel | None = None) -> Simulator:
    return Simulator(initial_capital=1000.0, notional_per_trade=100.0,
                     strategy_config={"guardrails": {"max_leverage": 10.0}},
                     timeframe_seconds=60.0, cost_model=cost)


def _open(sim: Simulator, params: StrategyExitParams, *, sl: float | None):
    pos = sim.open_position(
        symbol=SYMBOL, direction="short", entry_price=100.0, entry_ts=0,
        tp_price=97.9, sl_price=sl, strategy_name="wick_rejection",
        notional=100.0, leverage=5.0, margin=20.0, strategy_exit=params,
    )
    assert pos is not None
    return pos


class TestSimulator:
    def test_exchange_stop_fills_before_fallback(self) -> None:
        sim = _sim()
        pos = _open(sim, FALLBACK, sl=104.9)
        sim.update_multi({SYMBOL: _candle(MIN, 100.0, 110.0, 99.0, 108.0)})
        assert pos.close_reason == "sl"
        assert pos.close_price == pytest.approx(104.9)

    def test_limit_tp_is_maker_without_slippage(self) -> None:
        cost = CostModel(taker_fee_bps=5.0, maker_fee_bps=2.0, slippage_bps=10.0)
        out = {}
        for mode in ("market", "limit"):
            sim = _sim(cost)
            pos = _open(sim, StrategyExitParams(tp_order_mode=mode), sl=104.9)
            sim.update_multi({SYMBOL: _candle(MIN, 99.0, 99.2, 97.5, 98.0)})
            assert pos.close_reason == "tp"
            out[mode] = pos
        assert out["limit"].close_price == pytest.approx(97.9)
        assert out["market"].close_price > 97.9            # slipped
        assert out["limit"].exit_fee == pytest.approx(out["limit"].size * 97.9 * 0.0002)
        assert out["market"].exit_fee > out["limit"].exit_fee

    def test_limit_mode_stop_still_taker(self) -> None:
        cost = CostModel(taker_fee_bps=5.0, maker_fee_bps=2.0)
        sim = _sim(cost)
        pos = _open(sim, StrategyExitParams(tp_order_mode="limit"), sl=104.9)
        sim.update_multi({SYMBOL: _candle(MIN, 100.0, 105.0, 99.9, 104.0)})
        assert pos.close_reason == "sl"
        assert pos.exit_fee == pytest.approx(pos.size * 104.9 * 0.0005)


# ── Live ──────────────────────────────────────────────────────────────────────


class _DummyState:
    async def set_market_snapshot(self, snapshot: dict[str, Any]) -> None:
        pass

    async def get_market_snapshot(self) -> dict[str, Any]:
        return {"positions": []}


class FakeTradeApi:
    """Records calls; never reaches OKX."""

    def __init__(self, *, place_responses: list[Any] | None = None,
                 pending: list[dict[str, Any]] | None = None) -> None:
        self.placed: list[dict[str, Any]] = []
        self.cancelled: list[dict[str, Any]] = []
        self.place_responses = list(place_responses or [])
        self.pending = list(pending or [])

    def place_order(self, **kwargs: Any) -> Any:
        self.placed.append(kwargs)
        if self.place_responses:
            return self.place_responses.pop(0)
        return {"code": "0", "data": [{"ordId": "777", "clOrdId": kwargs.get("clOrdId"), "sCode": "0"}]}

    def list_pending_orders(self, **kwargs: Any) -> Any:
        return {"code": "0", "data": list(self.pending)}

    def cancel_order(self, **kwargs: Any) -> Any:
        self.cancelled.append(kwargs)
        return {"code": "0", "data": [{"ordId": kwargs.get("ordId"), "sCode": "0"}]}


def _service(api: FakeTradeApi) -> tuple[MarketService, list[str], list[dict[str, Any]]]:
    service = MarketService(
        state_service=_DummyState(), enable_websocket=False,
        trade_api=object(), account_api=object(), market_api=object(),
        public_api=object(), trading_api=object(), funding_api=object(),
    )
    for attr in ("_account_api", "_market_api", "_market_api_prod",
                 "_public_api", "_trading_api", "_funding_api"):
        setattr(service, attr, None)
    service._trade_api = api
    log: list[str] = []
    algos: list[dict[str, Any]] = []

    async def fake_wait(symbol: str, **kw: Any) -> float:
        return -3.0

    async def fake_place_algo(**kw: Any) -> dict[str, Any]:
        algos.append(kw)
        return {"algo_id": "a1", "confirmed": True}

    async def fake_cancel_algo(symbol: str) -> None:
        algos.append({"cancel": symbol})

    async def no_submit(**kwargs: Any) -> None:
        raise AssertionError(f"unexpected order submission: {kwargs}")

    service._wait_for_position = fake_wait  # type: ignore[method-assign]
    service._place_position_protection = fake_place_algo  # type: ignore[method-assign]
    service._cancel_position_protection = fake_cancel_algo  # type: ignore[method-assign]
    service._submit_order = no_submit  # type: ignore[method-assign]
    service._emit_debug = lambda msg, *a, **k: log.append(str(msg))  # type: ignore[method-assign]
    return service, log, algos


def _place(service: MarketService, *, pos_side: str | None = "short") -> bool:
    return asyncio.run(service._place_limit_take_profit(
        symbol=SYMBOL, trade_mode="isolated", action="SELL", take_profit_price=97.9,
        dual_side_mode=pos_side is not None, pos_side=pos_side,
    ))


class TestPlaceLimitTakeProfit:
    def test_hedge_mode_payload(self) -> None:
        api = FakeTradeApi()
        service, _, algos = _service(api)
        assert _place(service) is True
        (order,) = api.placed
        assert order["ordType"] == "limit" and order["side"] == "buy"
        assert float(order["px"]) == pytest.approx(97.9)
        assert float(order["sz"]) == pytest.approx(3.0)
        assert order["posSide"] == "short" and "reduceOnly" not in order
        assert order["clOrdId"].startswith("tai2tp")
        assert service._tp_limit_orders[SYMBOL]["ord_id"] == "777"
        assert algos == []  # no fallback algo

    def test_net_mode_is_reduce_only(self) -> None:
        api = FakeTradeApi()
        service, _, _ = _service(api)
        assert _place(service, pos_side=None) is True
        assert api.placed[0]["reduceOnly"] == "true" and "posSide" not in api.placed[0]

    def test_pos_side_error_retries_without_pos_side(self) -> None:
        rejected = {"code": "1", "msg": "", "data": [{"sCode": "51000", "sMsg": "Parameter posSide error"}]}
        api = FakeTradeApi(place_responses=[rejected])
        service, _, _ = _service(api)
        assert _place(service) is True
        assert len(api.placed) == 2
        assert "posSide" not in api.placed[1] and api.placed[1]["reduceOnly"] == "true"

    def test_rejection_falls_back_to_trigger_tp_algo(self) -> None:
        rejected = {"code": "1", "msg": "", "data": [{"sCode": "51006", "sMsg": "price limit"}]}
        api = FakeTradeApi(place_responses=[rejected])
        service, _, algos = _service(api)
        assert _place(service) is False
        assert len(algos) == 1
        assert algos[0]["take_profit_price"] == pytest.approx(97.9)
        assert algos[0]["stop_loss_price"] is None
        assert SYMBOL not in service._tp_limit_orders

    def test_no_position_falls_back(self) -> None:
        api = FakeTradeApi()
        service, _, algos = _service(api)

        async def none(symbol: str, **kw: Any) -> None:
            return None

        service._wait_for_position = none  # type: ignore[method-assign]
        assert _place(service) is False
        assert api.placed == [] and len(algos) == 1

    def test_stale_bot_tp_cancelled_first(self) -> None:
        api = FakeTradeApi(pending=[
            {"instId": SYMBOL, "ordId": "1", "clOrdId": "tai2tp123", "side": "buy", "posSide": "short"},
        ])
        service, _, _ = _service(api)
        assert _place(service) is True
        assert [c["ordId"] for c in api.cancelled] == ["1"]


PENDING = [
    # bot TP limit (hedge mode)
    {"instId": SYMBOL, "ordId": "1", "clOrdId": "tai2tp1", "side": "buy", "posSide": "short"},
    # stop algo's triggered limit order (tagged through algoClOrdId)
    {"instId": SYMBOL, "ordId": "2", "clOrdId": "", "algoClOrdId": "tai2at9", "side": "buy",
     "posSide": "short"},
    # manual closing order: untouched
    {"instId": SYMBOL, "ordId": "3", "clOrdId": "", "side": "buy", "posSide": "short"},
    # bot order that opens a position: untouched
    {"instId": SYMBOL, "ordId": "4", "clOrdId": "tai2x", "side": "sell", "posSide": "short"},
    # net-mode reduce-only bot order
    {"instId": SYMBOL, "ordId": "5", "clOrdId": "tai2tp2", "side": "buy", "reduceOnly": "true"},
]


def _seed(service: MarketService, mode: str) -> None:
    service._seed_trade_mgmt_state(
        symbol=SYMBOL, side="short", strategy_name="wick_rejection",
        entry_price=100.0, tp_price=97.9, sl_price=104.9,
        strategy_exit=StrategyExitParams(reentry_cooldown_seconds=3300.0,
                                         fallback_stop_pct=0.5, tp_order_mode=mode).to_dict(),
    )


class TestCleanupOnClose:
    def _close(self, mode: str, reason: str, *, open_on_okx: bool | None = False):
        api = FakeTradeApi(pending=PENDING)
        service, log, algos = _service(api)
        self.log = log

        async def position_open(symbol: str) -> bool | None:
            return open_on_okx

        service._position_open_on_exchange = position_open  # type: ignore[method-assign]

        async def run() -> None:
            _seed(service, mode)
            service._tp_limit_orders[SYMBOL] = {"ord_id": "1"}
            service._clear_trade_mgmt_state(SYMBOL, reason=reason)
            if service._tp_limit_tasks:
                await asyncio.gather(*service._tp_limit_tasks)

        asyncio.run(run())
        return api, algos, service

    def test_limit_mode_cancels_bot_orders_and_stop_algo(self) -> None:
        api, algos, service = self._close("limit", "position_closed")
        assert sorted(c["ordId"] for c in api.cancelled) == ["1", "2", "5"]
        assert algos == [{"cancel": SYMBOL}]
        assert SYMBOL not in service._tp_limit_orders

    def test_market_mode_untouched(self) -> None:
        api, algos, _ = self._close("market", "position_closed")
        assert api.cancelled == [] and algos == []

    def test_other_reason_untouched(self) -> None:
        api, algos, _ = self._close("limit", "regime_breakdown")
        assert api.cancelled == [] and algos == []

    def test_still_open_on_okx_leaves_tp_and_stop(self) -> None:
        # ZRX 2026-12-29: a stale snapshot reported the new position closed.
        api, algos, service = self._close("limit", "position_closed", open_on_okx=True)
        assert api.cancelled == [] and algos == []
        assert SYMBOL in service._tp_limit_orders
        assert any("skipped: position still open on OKX" in m for m in self.log)

    def test_unknown_position_state_leaves_orders(self) -> None:
        api, algos, _ = self._close("limit", "position_closed", open_on_okx=None)
        assert api.cancelled == [] and algos == []


class FakeAccountApi:
    def __init__(self, response: Any) -> None:
        self.response = response
        self.calls: list[dict[str, Any]] = []

    def get_positions(self, **kwargs: Any) -> Any:
        self.calls.append(kwargs)
        return self.response


class TestPositionOpenOnExchange:
    def _ask(self, response: Any) -> bool | None:
        service, _, _ = _service(FakeTradeApi())
        service._account_api = FakeAccountApi(response)
        return asyncio.run(service._position_open_on_exchange(SYMBOL))

    def test_open(self) -> None:
        assert self._ask({"code": "0", "data": [{"instId": SYMBOL, "posSide": "short", "pos": "545"}]}) is True

    def test_flat_record_is_closed(self) -> None:
        assert self._ask({"code": "0", "data": [{"instId": SYMBOL, "posSide": "short", "pos": "0"}]}) is False
        assert self._ask({"code": "0", "data": []}) is False

    def test_error_is_unknown(self) -> None:
        assert self._ask({"code": "50011", "msg": "rate limit", "data": []}) is None

    def test_no_account_api_is_unknown(self) -> None:
        service, _, _ = _service(FakeTradeApi())
        assert asyncio.run(service._position_open_on_exchange(SYMBOL)) is None


class TestLauncherPrune:
    """``_check_launcher`` drops a launcher position missing from the cached
    list only once OKX confirms it closed (PARTI, Jan 2: the cached list lost
    it when LIGHT opened, and the general time stop closed it)."""

    def _prune(self, opened_ago: float, open_on_okx: Any = False,
               service: MarketService | None = None) -> tuple[MarketService, list[str]]:
        asked: list[str] = []
        if service is None:
            service, _, _ = _service(FakeTradeApi())
            service._launcher_config = {"mode": "launcher_only"}
            service._last_full_snapshot = {"positions": []}
            key = f"wick_rejection:{SYMBOL}"
            service._launcher_in_position[key] = {
                "side": "short", "strategy": "wick_rejection", "opened_at": time.time() - opened_ago,
            }
            _seed(service, "limit")

        async def fake_open(symbol: str) -> bool | None:
            asked.append(symbol)
            if isinstance(open_on_okx, Exception):
                raise open_on_okx
            return open_on_okx

        service._position_open_on_exchange = fake_open  # type: ignore[method-assign]
        asyncio.run(service._check_launcher())
        return service, asked

    @staticmethod
    def _tracked(service: MarketService) -> bool:
        return f"wick_rejection:{SYMBOL}" in service._launcher_in_position

    def test_fresh_entry_is_kept_without_asking(self) -> None:
        service, asked = self._prune(3.0)
        assert self._tracked(service) and SYMBOL in service._trade_mgmt_state
        assert asked == []

    def test_confirmed_closed_is_pruned(self) -> None:
        service, asked = self._prune(120.0, open_on_okx=False)
        assert asked[0] == SYMBOL  # then the limit-TP cleanup asks again
        assert not self._tracked(service)
        assert SYMBOL not in service._trade_mgmt_state

    def test_still_open_on_okx_is_kept(self) -> None:
        service, _ = self._prune(7200.0, open_on_okx=True)
        assert self._tracked(service)
        state = service._trade_mgmt_state[SYMBOL]
        assert state.get("strategy_exit")  # WR exits intact, no general time stop

    @pytest.mark.parametrize("answer", [None, RuntimeError("timeout")])
    def test_unconfirmed_is_kept(self, answer: Any) -> None:
        service, _ = self._prune(7200.0, open_on_okx=answer)
        assert self._tracked(service) and SYMBOL in service._trade_mgmt_state

    def test_recheck_is_throttled(self) -> None:
        service, asked = self._prune(7200.0, open_on_okx=True)
        assert asked == [SYMBOL]
        service, asked = self._prune(7200.0, open_on_okx=False, service=service)
        assert asked == [] and self._tracked(service)  # within the recheck window
        service._launcher_prune_recheck_after[f"wick_rejection:{SYMBOL}"] = 0.0
        service, asked = self._prune(7200.0, open_on_okx=False, service=service)
        assert asked[0] == SYMBOL and not self._tracked(service)
        assert f"wick_rejection:{SYMBOL}" not in service._launcher_prune_recheck_after


class TestPrivateWsPositionsCache:
    """OKX positions pushes have no ``action`` field and an order-triggered
    push lists only the changed position: it must be merged, not replace
    the cache."""

    @staticmethod
    def _pos(inst: str, pos: str, side: str = "short") -> dict[str, Any]:
        return {"instId": inst, "posSide": side, "pos": pos, "avgPx": "1"}

    def _push(self, service: MarketService, data: list[dict[str, Any]], **extra: Any) -> None:
        service._private_ws_patch_pending = True  # no patch task
        msg = {"arg": {"channel": "positions", "instType": "SWAP"}, "data": data, **extra}

        async def run() -> None:
            service._handle_private_ws_message(msg)

        asyncio.run(run())

    def _held(self, service: MarketService) -> dict[str, str]:
        return {p["instId"]: p["pos"] for p in service._latest_positions_raw or []}

    def _service(self) -> MarketService:
        service, _, _ = _service(FakeTradeApi())
        return service

    def test_first_push_sets_the_cache(self) -> None:
        service = self._service()
        assert service._latest_positions_raw is None
        self._push(service, [self._pos("PARTI-USDT-SWAP", "1306"), self._pos("OLD-USDT-SWAP", "0")])
        assert self._held(service) == {"PARTI-USDT-SWAP": "1306"}

    @pytest.mark.parametrize("extra", [{}, {"action": "snapshot"}, {"action": "update"}])
    def test_new_entry_push_keeps_other_positions(self, extra: dict[str, Any]) -> None:
        service = self._service()
        self._push(service, [self._pos("PARTI-USDT-SWAP", "1306")])
        self._push(service, [self._pos("LIGHT-USDT-SWAP", "1245")], **extra)
        assert self._held(service) == {"PARTI-USDT-SWAP": "1306", "LIGHT-USDT-SWAP": "1245"}

    def test_changed_position_is_replaced(self) -> None:
        service = self._service()
        self._push(service, [self._pos("PARTI-USDT-SWAP", "1306"), self._pos("LIGHT-USDT-SWAP", "1245")])
        self._push(service, [self._pos("PARTI-USDT-SWAP", "483")])
        assert self._held(service) == {"PARTI-USDT-SWAP": "483", "LIGHT-USDT-SWAP": "1245"}

    def test_closed_position_is_removed(self) -> None:
        service = self._service()
        service._last_bot_close_recorded["PARTI-USDT-SWAP"] = time.time()  # no close alert
        self._push(service, [self._pos("PARTI-USDT-SWAP", "1306"), self._pos("LIGHT-USDT-SWAP", "1245")])
        self._push(service, [self._pos("PARTI-USDT-SWAP", "0")])
        assert self._held(service) == {"LIGHT-USDT-SWAP": "1245"}

    def test_same_symbol_other_side_is_separate(self) -> None:
        service = self._service()
        self._push(service, [self._pos("PARTI-USDT-SWAP", "1306", "short")])
        self._push(service, [self._pos("PARTI-USDT-SWAP", "10", "long")])
        assert len(service._latest_positions_raw or []) == 2


class TestLiveFallbackStop:
    def _check(self, price: float) -> list[dict[str, Any]]:
        service, _, _ = _service(FakeTradeApi())
        closes: list[dict[str, Any]] = []

        async def fake_close(**kw: Any) -> None:
            closes.append(kw)

        service._trade_mgmt_full_close = fake_close  # type: ignore[method-assign]
        service.get_last_price = lambda sym: price  # type: ignore[method-assign]
        service._strategy_config = {"trade_management": {"enabled": False}}
        service._last_full_snapshot = {
            "positions": [{"instId": SYMBOL, "pos": "-3", "avgPx": "100", "posSide": "short",
                           "mgnMode": "isolated"}],
            "market_data": {},
        }

        async def run() -> None:
            _seed(service, "market")
            service._trade_mgmt_state[SYMBOL]["entry_ts"] = time.time() - 60
            await service._check_trade_management()
            await asyncio.sleep(0)

        asyncio.run(run())
        return closes

    def test_closes_past_fallback(self) -> None:
        closes = self._check(105.5)  # stop 104.9 → fallback 105.42
        assert [c["reason"] for c in closes] == ["fallback_stop"]
        assert closes[0]["close_side"] == "buy"

    def test_waits_between_stop_and_fallback(self) -> None:
        assert self._check(105.3) == []
