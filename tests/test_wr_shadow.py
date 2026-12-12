"""Shadow (log-only) wick_rejection re-entry after a stop-out."""

from __future__ import annotations

import asyncio
import json
from typing import Any

import pytest

from app.services import wr_shadow
from app.services.market_service import MarketService

SYM = "ABC-USDT-SWAP"


class _DummyState:
    async def set_market_snapshot(self, *a: Any, **k: Any) -> None:
        return None


def _service(monkeypatch: pytest.MonkeyPatch, tmp_path, prices: list[float]) -> MarketService:
    svc = MarketService(
        state_service=_DummyState(), enable_websocket=False,
        account_api=object(), market_api=object(), public_api=object(), trade_api=object(),
    )
    for name in ("_trade_api", "_account_api", "_market_api", "_market_api_prod",
                 "_public_api", "_trading_api", "_funding_api"):
        setattr(svc, name, None)

    async def _no_order(*a: Any, **k: Any) -> Any:
        raise AssertionError("shadow mode must never place orders")

    monkeypatch.setattr(svc, "_submit_order", _no_order)
    feed = iter(prices)

    async def _price(symbol: str, *, max_age_seconds: float = 5.0):
        return next(feed), "ws", 0.1

    monkeypatch.setattr(svc, "fetch_trigger_price", _price)
    monkeypatch.setattr(wr_shadow, "SHADOW_LOG", tmp_path / "wr_shadow.jsonl")
    svc.set_launcher_config({"mode": "launcher_only", "strategies": {"wick_rejection": {"enabled": True}}})
    svc._last_full_snapshot = {"positions": [], "market_data": {}}
    svc._launcher_in_position[f"wick_rejection:{SYM}"] = {}
    svc._trade_mgmt_state[SYM] = {
        "side": "short", "strategy": "wick_rejection", "entry_price": 100.0,
        "entry_ts": 1.0, "tp_price": 98.0, "sl_price": 105.0, "strategy_exit": None,
    }
    return svc


def test_is_stop_out() -> None:
    assert wr_shadow.is_stop_out("short", 100.0, 105.2)
    assert not wr_shadow.is_stop_out("short", 100.0, 97.9)
    assert wr_shadow.is_stop_out("long", 100.0, 94.0)
    assert not wr_shadow.is_stop_out("short", None, 105.0)


def test_stop_out_logs_shadow_reentry(monkeypatch: pytest.MonkeyPatch, tmp_path) -> None:
    svc = _service(monkeypatch, tmp_path, prices=[105.3, 106.0])
    asyncio.run(svc._check_launcher())
    assert SYM in svc._wr_shadow_pending
    assert f"wick_rejection:{SYM}" not in svc._launcher_in_position  # tracking still cleared
    rows = asyncio.run(svc.fire_wr_shadow_reentries())
    assert len(rows) == 1 and rows[0]["reentry_price"] == 106.0
    logged = [json.loads(x) for x in (tmp_path / "wr_shadow.jsonl").read_text().splitlines()]
    assert logged[0]["symbol"] == SYM and logged[0]["orig_entry"] == 100.0
    assert not svc._wr_shadow_pending


def test_tp_close_is_not_shadowed(monkeypatch: pytest.MonkeyPatch, tmp_path) -> None:
    svc = _service(monkeypatch, tmp_path, prices=[97.9])
    asyncio.run(svc._check_launcher())
    assert not svc._wr_shadow_pending
    assert asyncio.run(svc.fire_wr_shadow_reentries()) == []


def test_stale_pending_from_earlier_hour_is_dropped(monkeypatch: pytest.MonkeyPatch, tmp_path) -> None:
    svc = _service(monkeypatch, tmp_path, prices=[105.3, 106.0])
    asyncio.run(svc._check_launcher())
    svc._wr_shadow_pending[SYM]["hour"] -= 1
    assert asyncio.run(svc.fire_wr_shadow_reentries()) == []
    assert not (tmp_path / "wr_shadow.jsonl").exists()


def test_disabled_by_config(monkeypatch: pytest.MonkeyPatch, tmp_path) -> None:
    svc = _service(monkeypatch, tmp_path, prices=[105.3])
    svc.set_launcher_config({"mode": "launcher_only", "strategies": {
        "wick_rejection": {"enabled": True, "shadow_reentry_enabled": False}}})
    asyncio.run(svc._check_launcher())
    assert not svc._wr_shadow_pending
