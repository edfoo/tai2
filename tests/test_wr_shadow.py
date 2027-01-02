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

    async def _closed_on_okx(symbol: str) -> bool:
        return False  # the close is real: _check_launcher confirms it over REST

    monkeypatch.setattr(svc, "_position_open_on_exchange", _closed_on_okx)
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


# ── Add-on shadow (2026-12-21) ────────────────────────────────────────────────


def test_addon_limit_and_touch() -> None:
    assert wr_shadow.addon_limit("short", 100.0) == pytest.approx(102.0)
    assert wr_shadow.addon_limit("long", 100.0) == pytest.approx(98.0)
    assert wr_shadow.addon_limit("short", None) is None
    assert wr_shadow.limit_touched("short", 102.0, 102.0)
    assert not wr_shadow.limit_touched("short", 102.0, 101.9)
    assert wr_shadow.limit_touched("long", 98.0, 97.9)


def _c(*bars: tuple[float, float, float, float]) -> list[list[float]]:
    return [[i * 60_000, o, h, lo, c] for i, (o, h, lo, c) in enumerate(bars)]


def _sim(bars: list[list[float]]) -> dict[str, Any]:
    return wr_shadow.simulate_addon(
        bars, side="short", signal_price=100.0, tp_price=98.0, sl_price=105.0, limit=102.0
    )


def test_simulate_addon_no_fill_when_tp_first() -> None:
    res = _sim(_c((100, 100.5, 99, 99), (99, 99.2, 97.9, 98)))
    assert res["base"] == (98.0, "tp") and not res["filled"]
    assert res["addon"] == {"A": None, "B": None, "C": None}


def test_simulate_addon_fill_then_tp() -> None:
    res = _sim(_c((100, 102.5, 100.5, 102), (102, 102.2, 99.5, 99.6), (99.6, 99.8, 97.5, 97.8)))
    assert res["filled"] and res["base"] == (98.0, "tp")
    assert res["addon"]["B"] == (98.0, "tp")
    assert res["addon"]["C"] == (100.0, "tp")
    assert res["addon"]["A"] == (pytest.approx(99.96), "tp")


def test_simulate_addon_fill_then_stop() -> None:
    res = _sim(_c((100, 102.5, 100, 102), (102, 105.5, 101.8, 105.2), (105, 106, 104, 105)))
    # the fill candle also touched the signal price (C's TP): ignored, C rides to the stop
    assert res["base"] == (105.0, "sl")
    assert res["addon"]["B"] == (105.0, "sl") and res["addon"]["C"] == (105.0, "sl")
    assert res["addon"]["A"] == (105.0, "open")  # own stop at 107.1 not reached


def test_simulate_addon_fill_and_tp_in_one_candle_counts_as_no_fill() -> None:
    res = _sim(_c((100, 102.5, 97.5, 98)))
    assert res["base"] == (98.0, "tp") and not res["filled"]


def test_addon_shadow_hooks_log_entry_touch_close(monkeypatch: pytest.MonkeyPatch, tmp_path) -> None:
    svc = _service(monkeypatch, tmp_path, prices=[97.9])
    log = tmp_path / "wr_addon_shadow.jsonl"
    monkeypatch.setattr(wr_shadow, "ADDON_LOG", log)
    svc._note_wr_addon_entry(symbol=SYM, side="short", signal_price=100.0, entry_price=99.9,
                             tp_price=98.0, sl_price=105.0, order_id="42")
    svc._check_wr_addon_touch(SYM, 101.5)   # below the limit: nothing
    svc._check_wr_addon_touch(SYM, 102.1)   # touch: logged once
    svc._check_wr_addon_touch(SYM, 102.5)
    asyncio.run(svc._check_launcher())       # position gone -> close row
    rows = [json.loads(x) for x in log.read_text().splitlines()]
    assert [r["kind"] for r in rows] == ["entry", "touch", "close"]
    assert rows[0]["addon_limit"] == pytest.approx(102.0) and rows[0]["order_id"] == "42"
    assert rows[2]["touched_live"] is True
    assert SYM not in svc._wr_addon_pending


def test_addon_shadow_can_be_disabled(monkeypatch: pytest.MonkeyPatch, tmp_path) -> None:
    svc = _service(monkeypatch, tmp_path, prices=[97.9])
    log = tmp_path / "wr_addon_shadow.jsonl"
    monkeypatch.setattr(wr_shadow, "ADDON_LOG", log)
    svc.set_launcher_config({"mode": "launcher_only", "strategies": {
        "wick_rejection": {"enabled": True, "shadow_addon_enabled": False}}})
    svc._note_wr_addon_entry(symbol=SYM, side="short", signal_price=100.0, entry_price=100.0,
                             tp_price=98.0, sl_price=105.0)
    assert not log.exists() and not svc._wr_addon_pending
