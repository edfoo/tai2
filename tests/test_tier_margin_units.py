"""OKX position tiers are in contracts; order sizes are in base tokens.

Regression: a FLOKI short (ctVal 100000) sized at 24.8M FLOKI (248 contracts,
tier 1) was compared as 24.8M *contracts*, matched no tier and was clipped to
the top tier's maxSz read as base tokens (~10 contracts, $15 instead of $375).
"""

from __future__ import annotations

import asyncio
from typing import Any

import pytest

from app.services.market_service import MarketService

SYM = "FLOKI-USDT-SWAP"
TIERS = [
    {"tier": "1", "minSz": "0", "maxSz": "6000", "maxLever": "20", "imr": "0.05"},
    {"tier": "2", "minSz": "6001", "maxSz": "9000", "maxLever": "15", "imr": "0.0666"},
    {"tier": "3", "minSz": "9001", "maxSz": "1000000", "maxLever": "1", "imr": "1"},
]


class _DummyState:
    async def set_market_snapshot(self, *a: Any, **k: Any) -> None:
        return None


def _service(monkeypatch: pytest.MonkeyPatch, ct_val: float) -> MarketService:
    svc = MarketService(
        state_service=_DummyState(), enable_websocket=False,
        account_api=object(), market_api=object(), public_api=object(), trade_api=object(),
    )
    for name in ("_trade_api", "_account_api", "_market_api", "_market_api_prod",
                 "_public_api", "_trading_api", "_funding_api"):
        setattr(svc, name, None)

    async def _no_order(*a: Any, **k: Any) -> Any:
        raise AssertionError("no orders in this test")

    async def _tiers(symbol: str, trade_mode: str) -> list[dict[str, Any]]:
        return TIERS

    monkeypatch.setattr(svc, "_submit_order", _no_order)
    monkeypatch.setattr(svc, "_get_position_tiers", _tiers)
    svc._instrument_specs[SYM] = {"ct_val": ct_val, "lot_size": 1.0, "min_size": 1.0}
    return svc


def _guard(svc: MarketService, *, existing: float, additional: float, price: float) -> dict[str, Any]:
    return asyncio.run(svc._apply_tier_margin_guard(
        symbol=SYM, trade_mode="isolated", pos_side="short",
        existing_side_size=existing, additional_size=additional, last_price=price,
    ))


def test_large_ct_val_order_stays_in_tier_1_unclipped(monkeypatch: pytest.MonkeyPatch) -> None:
    svc = _service(monkeypatch, ct_val=100000.0)
    res = _guard(svc, existing=0.0, additional=24_834_437.0, price=1.51e-05)
    assert not res["clipped"] and not res["blocked"]
    assert res["size"] == pytest.approx(24_834_437.0)
    assert res["tier"]["tier"] == "1"
    assert res["tier_max_leverage"] == 20.0
    # 6000 contracts × 100000 FLOKI × price
    assert res["tier_max_notional_usd"] == pytest.approx(6000 * 100000 * 1.51e-05)


def test_clip_returns_base_tokens_and_counts_existing_contracts(monkeypatch: pytest.MonkeyPatch) -> None:
    svc = _service(monkeypatch, ct_val=100000.0)
    # 999,990 contracts already open + 20 more requested > top tier 1,000,000
    res = _guard(svc, existing=999_990.0, additional=20 * 100000.0, price=1.51e-05)
    assert res["clipped"] and not res["blocked"]
    assert res["size"] == pytest.approx(10 * 100000.0)  # 10 contracts, in base tokens


def test_ct_val_one_unchanged(monkeypatch: pytest.MonkeyPatch) -> None:
    svc = _service(monkeypatch, ct_val=1.0)
    res = _guard(svc, existing=0.0, additional=7000.0, price=2.0)
    assert res["tier"]["tier"] == "2" and not res["clipped"]
    assert res["size"] == pytest.approx(7000.0)
