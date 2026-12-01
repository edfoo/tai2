"""Telegram alert delivery: retries, honest result, background send.

Live 2026-12-01 (RIVER open): one Telegram request failed with an httpx error
whose ``str()`` is empty, nothing retried, and the bot still logged
"notification sent OK".  No real network is used here.
"""

from __future__ import annotations

import asyncio
import logging
from types import SimpleNamespace

import httpx
import pytest

from app.services import alert_service


class _FakeClient:
    """Stands in for ``httpx.AsyncClient``; replays a script of outcomes."""

    def __init__(self, script: list, calls: list):
        self._script = script
        self._calls = calls

    async def __aenter__(self):
        return self

    async def __aexit__(self, *exc):
        return False

    async def post(self, url, json=None):
        self._calls.append(json)
        outcome = self._script.pop(0)
        if isinstance(outcome, BaseException):
            raise outcome
        return outcome


def _resp(status: int, body: dict | None = None) -> httpx.Response:
    return httpx.Response(
        status, json=body or {}, request=httpx.Request("POST", "https://api.telegram.org/x")
    )


@pytest.fixture
def telegram(monkeypatch):
    """Configure fake credentials and capture requests and sleeps."""
    calls: list = []
    sleeps: list[float] = []
    script: list = []
    monkeypatch.setattr(
        alert_service,
        "get_settings",
        lambda: SimpleNamespace(telegram_bot_token="tok", telegram_chat_id="123"),
    )
    monkeypatch.setattr(
        alert_service.httpx, "AsyncClient", lambda **kw: _FakeClient(script, calls)
    )

    async def _no_sleep(seconds):
        sleeps.append(seconds)

    monkeypatch.setattr(alert_service.asyncio, "sleep", _no_sleep)
    return SimpleNamespace(calls=calls, sleeps=sleeps, script=script)


def _run(coro):
    return asyncio.run(coro)


def test_success_first_try(telegram):
    telegram.script.append(_resp(200, {"ok": True}))
    assert _run(alert_service.send_alert("hi")) is True
    assert len(telegram.calls) == 1
    assert telegram.calls[0]["text"] == "hi"
    assert telegram.sleeps == []


def test_transient_error_is_retried(telegram):
    # httpx.ReadError("") — the empty-message error seen live.
    telegram.script.extend([httpx.ReadError(""), _resp(200, {"ok": True})])
    assert _run(alert_service.send_alert("hi")) is True
    assert len(telegram.calls) == 2
    assert telegram.sleeps == [1.0]


def test_gives_up_after_three_attempts_and_names_the_error(telegram, caplog):
    telegram.script.extend([httpx.ReadError("")] * 3)
    with caplog.at_level(logging.WARNING, logger=alert_service.__name__):
        assert _run(alert_service.send_alert("hi")) is False
    assert len(telegram.calls) == 3
    assert telegram.sleeps == [1.0, 3.0]
    assert "failed after 3 attempts (ReadError)" in caplog.text


def test_server_error_is_retried(telegram):
    telegram.script.extend([_resp(502), _resp(200, {"ok": True})])
    assert _run(alert_service.send_alert("hi")) is True
    assert len(telegram.calls) == 2


def test_rate_limit_waits_retry_after(telegram):
    telegram.script.extend([
        _resp(429, {"ok": False, "parameters": {"retry_after": 5}}),
        _resp(200, {"ok": True}),
    ])
    assert _run(alert_service.send_alert("hi")) is True
    assert telegram.sleeps == [5.0]


def test_client_error_is_not_retried(telegram):
    telegram.script.append(_resp(400, {"ok": False, "description": "chat not found"}))
    assert _run(alert_service.send_alert("hi")) is False
    assert len(telegram.calls) == 1
    assert telegram.sleeps == []


def test_not_configured_returns_false(monkeypatch):
    monkeypatch.setattr(
        alert_service,
        "get_settings",
        lambda: SimpleNamespace(telegram_bot_token="", telegram_chat_id=""),
    )
    assert _run(alert_service.send_alert("hi")) is False


def test_describe_error_never_blank():
    assert alert_service._describe_error(httpx.ReadError("")) == "ReadError"
    assert alert_service._describe_error(ValueError("boom")) == "ValueError: boom"


# ── MarketService caller ──────────────────────────────────────────────────────

def _market_service():
    from app.services.market_service import MarketService

    svc = MarketService.__new__(MarketService)
    svc._notifications_config = {"trade_open": True, "trade_close": True}
    svc._last_full_snapshot = None
    svc.debug_lines = []
    svc._emit_debug = svc.debug_lines.append
    return svc


@pytest.mark.parametrize("delivered", [True, False])
def test_trade_alert_logs_real_outcome_without_blocking(monkeypatch, delivered):
    svc = _market_service()
    release = asyncio.Event()

    async def _fake_send(text, **kw):
        await release.wait()
        return delivered

    monkeypatch.setattr(alert_service, "send_alert", _fake_send)

    async def _scenario():
        await svc._maybe_send_trade_alert(
            symbol="RIVER-USDT-SWAP", side="sell", price=1.2112, amount=206.0,
            is_close=False, strategy_name="wick_rejection",
        )
        # The caller returned while delivery is still pending.
        assert not any("sent OK" in l or "NOT delivered" in l for l in svc.debug_lines)
        release.set()
        await asyncio.gather(*list(svc._alert_tasks))

    _run(_scenario())
    sent_ok = any("open notification sent OK for RIVER-USDT-SWAP" in l for l in svc.debug_lines)
    not_delivered = any("NOT delivered" in l for l in svc.debug_lines)
    assert sent_ok is delivered
    assert not_delivered is (not delivered)
