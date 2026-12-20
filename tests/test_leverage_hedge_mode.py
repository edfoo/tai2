"""Isolated set-leverage on a hedge-mode account (2026-12-20).

Before: with no open position the bot could not tell the account is in hedge
mode, so each first entry on a symbol sent posSide="net" (rejected), retried
with the order's side, then set the opposite side — three calls (~1.4 s)
before the order (0G 2026-12-20).  Now hedge mode is remembered once learned
and the opposite side is set in the background after the order.

All OKX APIs are stubs; nothing reaches the network.
"""

from __future__ import annotations

import asyncio
from typing import Any

from app.services.market_service import MarketService


class DummyStateService:
    async def set_market_snapshot(self, snapshot: dict[str, Any]) -> None:  # pragma: no cover
        return None


class FakeAccountApi:
    def __init__(self, hedge: bool = True) -> None:
        self.hedge = hedge
        self.calls: list[str] = []

    def set_leverage(self, **kw: Any) -> dict[str, Any]:
        side = kw["posSide"]
        self.calls.append(f"{kw['instId']}:{side}")
        ok = (side != "net") if self.hedge else (side == "net")
        return {"code": "0" if ok else "51000", "data": []}


def _service(api: FakeAccountApi) -> MarketService:
    svc = MarketService(
        state_service=DummyStateService(),
        enable_websocket=False,
        account_api=api,
        market_api=object(),
        public_api=object(),
        trade_api=object(),
        log_sink=lambda _m: None,
    )
    svc.LEVERAGE_COMPLEMENT_DELAY_SECONDS = 0.05
    return svc


async def _set(svc: MarketService, symbol: str, side: str = "short", dual: bool = False) -> None:
    await svc._ensure_isolated_leverage_setting(
        symbol=symbol, pos_side=side, dual_side_mode=dual, leverage=5.0
    )


def test_hedge_mode_is_learned_and_complement_runs_after() -> None:
    api = FakeAccountApi(hedge=True)
    svc = _service(api)

    async def scenario() -> list[str]:
        await _set(svc, "AAA-USDT-SWAP")
        before_order = list(api.calls)
        await _set(svc, "BBB-USDT-SWAP")
        before_second_order = list(api.calls)
        await asyncio.sleep(0.3)  # let the background complements run
        return before_order + ["|"] + before_second_order + ["|"] + api.calls

    calls = asyncio.run(scenario())
    first, second, final = (" ".join(calls).split(" | "))
    # First symbol: net rejected, then the order's side; no complement yet.
    assert first.split() == ["AAA-USDT-SWAP:net", "AAA-USDT-SWAP:short"]
    # Second symbol: straight to the directional call.
    assert second.split()[2:] == ["BBB-USDT-SWAP:short"]
    # Complements happen afterwards, in the background.
    assert "AAA-USDT-SWAP:long" in final.split() and "BBB-USDT-SWAP:long" in final.split()
    assert svc._account_hedge_mode is True


def test_net_mode_account_stays_on_net() -> None:
    api = FakeAccountApi(hedge=False)
    svc = _service(api)

    async def scenario() -> None:
        await _set(svc, "AAA-USDT-SWAP")
        await _set(svc, "BBB-USDT-SWAP")
        await asyncio.sleep(0.2)

    asyncio.run(scenario())
    assert api.calls == ["AAA-USDT-SWAP:net", "BBB-USDT-SWAP:net"]
    assert svc._account_hedge_mode is False


def test_learned_hedge_mode_resets_when_directional_is_rejected() -> None:
    api = FakeAccountApi(hedge=True)
    svc = _service(api)

    async def scenario() -> None:
        await _set(svc, "AAA-USDT-SWAP")
        api.hedge = False  # account switched to net mode
        await _set(svc, "BBB-USDT-SWAP")
        await _set(svc, "CCC-USDT-SWAP")
        await asyncio.sleep(0.2)

    asyncio.run(scenario())
    assert "BBB-USDT-SWAP:short" in api.calls
    assert "CCC-USDT-SWAP:net" in api.calls
    assert svc._account_hedge_mode is False


def test_cached_leverage_makes_no_call() -> None:
    api = FakeAccountApi(hedge=True)
    svc = _service(api)

    async def scenario() -> None:
        await _set(svc, "AAA-USDT-SWAP")
        await asyncio.sleep(0.2)
        api.calls.clear()
        await _set(svc, "AAA-USDT-SWAP")

    asyncio.run(scenario())
    assert api.calls == []
