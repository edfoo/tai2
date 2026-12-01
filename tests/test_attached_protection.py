"""Confirming a TP/SL attached to an entry order (2026-12-01).

Live, two bugs in ``_confirm_attached_protection`` / ``_fetch_algo_order``:

1. Only ``ordType="conditional"`` was searched, but OKX files a TP and SL
   attached together as an ``oco`` algo, so the attachment was never found and
   a standalone algo was placed on top of it (CRWV: two stops).
2. With no match, the first algo listed for the symbol was accepted — NBIS
   "confirmed" the previous day's finished TP/SL.  Matching by parent order is
   impossible (the algo list carries no parent ``ordId``), so the attachment
   now carries ``attachAlgoClOrdId``, which OKX copies to ``algoClOrdId``.
"""
from __future__ import annotations

import asyncio
import re
from typing import Any

import pytest

from app.services.market_service import MarketService

SYMBOL = "TEST-USDT-SWAP"


class _DummyState:
    async def set_market_snapshot(self, *args: Any, **kwargs: Any) -> None:
        return None

    async def publish(self, *args: Any, **kwargs: Any) -> None:
        return None

    async def get_market_snapshot(self, *args: Any, **kwargs: Any) -> None:
        return None


class _AlgoApi:
    """``list_algo_orders`` returning canned entries per (state, ordType)."""

    def __init__(self, book: dict[tuple[str, str], list[dict[str, Any]]]):
        self.book = book
        self.queries: list[tuple[str, str, str | None]] = []

    def list_algo_orders(self, *, state, instId, ordType, algoClOrdId=None, ordId=None,
                         subAcct=None, history_state=None):
        self.queries.append((state, ordType, algoClOrdId))
        return {"code": "0", "data": list(self.book.get((state, ordType), []))}


def _service(api: Any = None) -> MarketService:
    svc = MarketService(
        state_service=_DummyState(), enable_websocket=False,
        trade_api=api or object(), account_api=None, market_api=None, public_api=None,
    )
    svc._account_api = None
    svc._market_api = None
    svc._public_api = None
    svc._funding_api = None
    svc._instrument_specs[SYMBOL] = {"lot_size": 0.01, "min_size": 0.01, "tick_size": 0.01}
    return svc


OLD = {"algoId": "111", "algoClOrdId": "", "ordType": "conditional", "state": "effective",
       "tpTriggerPx": "94.93", "slTriggerPx": "101.72"}


def _attached(client_id: str) -> dict[str, Any]:
    return {"algoId": "222", "algoClOrdId": client_id, "ordType": "oco", "state": "live",
            "tpTriggerPx": "104.33", "slTriggerPx": "111.79", "linkedOrd": {"ordId": ""}}


class TestAttachPayload:
    def test_attach_carries_a_unique_client_id(self) -> None:
        svc = _service()
        a = svc._build_attach_algo_orders(
            take_profit_price=98.0, stop_loss_price=105.0, symbol=SYMBOL, action="SELL"
        )
        b = svc._build_attach_algo_orders(
            take_profit_price=98.0, stop_loss_price=105.0, symbol=SYMBOL, action="SELL"
        )
        assert a and b
        cid = a[0]["attachAlgoClOrdId"]
        assert re.fullmatch(r"[A-Za-z0-9]{1,32}", cid)
        assert cid != b[0]["attachAlgoClOrdId"]
        assert a[0]["tpTriggerPx"] and a[0]["slTriggerPx"]

    def test_no_targets_no_attach(self) -> None:
        assert _service()._build_attach_algo_orders(
            take_profit_price=None, stop_loss_price=None, symbol=SYMBOL
        ) is None


class TestFetchAlgoOrder:
    def test_finds_attached_oco_by_client_id(self) -> None:
        api = _AlgoApi({("live", "oco"): [_attached("tai2atX")]})
        svc = _service(api)
        entry = asyncio.run(svc._fetch_algo_order(symbol=SYMBOL, algo_client_id="tai2atX"))
        assert entry is not None and entry["algoId"] == "222"
        assert ("live", "oco", "tai2atX") in api.queries

    def test_never_accepts_an_unrelated_algo(self) -> None:
        """The previous trade's algo is listed; it must not confirm this one."""
        api = _AlgoApi({("live", "conditional"): [OLD], ("history", "conditional"): [OLD]})
        svc = _service(api)
        assert asyncio.run(svc._fetch_algo_order(symbol=SYMBOL, algo_client_id="tai2atX")) is None
        assert asyncio.run(svc._fetch_algo_order(symbol=SYMBOL, order_id="999")) is None

    def test_finds_a_triggered_attachment_in_history(self) -> None:
        hit = dict(_attached("tai2atX"), state="effective")
        api = _AlgoApi({("history", "oco"): [hit]})
        entry = asyncio.run(_service(api)._fetch_algo_order(symbol=SYMBOL, algo_client_id="tai2atX"))
        assert entry is not None and entry["_source_state"] == "history"


class TestConfirmAttachedProtection:
    def _confirm(self, api: _AlgoApi, client_id: str | None, monkeypatch) -> tuple[bool, MarketService]:
        svc = _service(api)

        async def _no_sleep(_s: float) -> None:
            return None

        monkeypatch.setattr("app.services.market_service.asyncio.sleep", _no_sleep)
        ok = asyncio.run(svc._confirm_attached_protection(
            symbol=SYMBOL, order_id="555", take_profit_price=104.33, stop_loss_price=111.79,
            attach_client_id=client_id,
        ))
        return ok, svc

    def test_confirms_the_oco_attachment(self, monkeypatch) -> None:
        api = _AlgoApi({("live", "conditional"): [OLD], ("live", "oco"): [_attached("tai2atX")]})
        ok, svc = self._confirm(api, "tai2atX", monkeypatch)
        assert ok is True
        meta = svc._position_protection[SYMBOL]
        assert meta["algo_id"] == "222"
        assert meta["stop_loss"] == pytest.approx(111.79)

    def test_old_algo_does_not_confirm(self, monkeypatch) -> None:
        """Live NBIS 2026-12-01: only yesterday's algo listed → not confirmed,
        so the caller places a standalone algo."""
        api = _AlgoApi({("live", "conditional"): [OLD], ("history", "conditional"): [OLD]})
        ok, svc = self._confirm(api, "tai2atX", monkeypatch)
        assert ok is False
        assert SYMBOL not in svc._position_protection

    def test_without_client_id_cannot_confirm(self, monkeypatch) -> None:
        api = _AlgoApi({("live", "oco"): [_attached("tai2atX")]})
        ok, _ = self._confirm(api, None, monkeypatch)
        assert ok is False
        assert api.queries == []


class TestEntryPassesClientId:
    """handle_llm_decision confirms with the id it attached to the order."""

    def test_confirm_receives_the_attach_client_id(self, monkeypatch) -> None:
        async def scenario() -> tuple[bool, dict[str, Any], dict[str, Any]]:
            svc = _service()
            submitted: dict[str, Any] = {}
            confirm_kwargs: dict[str, Any] = {}

            async def fake_submit_order(**payload: Any):
                submitted.update(payload)
                return {"ordId": "1"}, True

            async def fake_confirm(**kwargs: Any) -> bool:
                confirm_kwargs.update(kwargs)
                return True

            async def fake_noop(*args: Any, **kwargs: Any):
                return None

            monkeypatch.setattr(svc, "_submit_order", fake_submit_order)
            monkeypatch.setattr(svc, "_confirm_attached_protection", fake_confirm)
            monkeypatch.setattr(svc, "_refresh_position_protection", fake_noop)
            monkeypatch.setattr(svc, "_cancel_position_protection", fake_noop)
            monkeypatch.setattr(svc, "_emit_debug", lambda *a, **k: None)
            context = {
                "symbol": SYMBOL,
                "guardrails": {"min_leverage": 0.5, "max_leverage": 10.0,
                               "max_position_pct": 1.0, "require_protection": True},
                "market": {"last_price": 100.0},
                "account": {"account_equity": 150.0, "available_eq_usd": 150.0,
                            "available_balances": {}},
                "execution": {"enabled": True, "trade_mode": "cross",
                              "order_type": "market", "min_size": 0.01},
                "positions": [],
            }
            decision = {
                "action": "SELL", "symbol": SYMBOL, "notional_usd": 100.0,
                "confidence": 1.0, "risk_score": 0.5,
                "take_profit": 98.0, "stop_loss": 105.0,
                "_decision_origin": "launcher", "_strategy_name": "wick_rejection",
                "_skip_rr_guard": True, "_protection": "full",
                "_leverage_override": 5.0, "_margin_usd": 20.0,
            }
            ok = await svc.handle_llm_decision(decision, context)
            return ok, submitted, confirm_kwargs

        ok, submitted, confirm_kwargs = asyncio.run(scenario())
        assert ok is True
        sent_id = submitted["attach_algo_orders"][0]["attachAlgoClOrdId"]
        assert confirm_kwargs["attach_client_id"] == sent_id
