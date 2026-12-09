"""Shared candle rate limit (2026-12-02).

OKX allows 40 ``/market/candles`` requests per 2s per IP.  The WR vol refresh
(~160 activity fetches at H:58:30 on 4 clients) plus the snapshot poller (8
clients) went over it: ~30 "50011 Too Many Requests" per hour overnight, and a
coin whose activity fetch was rejected was ranked on 24h features.  Every
candle request now waits under one shared cap, trigger fetches first.
"""
from __future__ import annotations

import asyncio
import time
from collections import deque
from typing import Any

import pytest

import app.services.market_service as msmod
from app.services.market_service import MarketService
from app.services.rate_limiter import SlidingWindowRateLimiter


class _FakeClock:
    """Manual clock; ``sleep`` advances it and yields to the loop."""

    def __init__(self) -> None:
        self.now = 0.0

    def __call__(self) -> float:
        return self.now

    async def sleep(self, seconds: float) -> None:
        self.now += seconds
        await asyncio.sleep(0)


def _max_in_window(stamps: list[float], period: float) -> int:
    best = 0
    for i, t in enumerate(stamps):
        best = max(best, sum(1 for u in stamps[i:] if u - t < period))
    return best


class TestSlidingWindowRateLimiter:
    def test_never_more_than_the_cap_in_any_window(self) -> None:
        clock = _FakeClock()
        lim = SlidingWindowRateLimiter(5, 2.0, clock=clock, sleep=clock.sleep)
        stamps: list[float] = []

        async def one() -> None:
            await lim.acquire()
            stamps.append(clock.now)

        async def scenario() -> None:
            await asyncio.gather(*(one() for _ in range(23)))

        asyncio.run(scenario())
        assert len(stamps) == 23
        assert _max_in_window(sorted(stamps), 2.0) <= 5
        # 23 calls at 5 per 2s: the last starts in the fifth window.
        assert 8.0 <= max(stamps) < 10.0

    def test_under_the_cap_nothing_waits(self) -> None:
        clock = _FakeClock()
        lim = SlidingWindowRateLimiter(5, 2.0, clock=clock, sleep=clock.sleep)

        async def scenario() -> list[float]:
            return [await lim.acquire() for _ in range(5)]

        assert asyncio.run(scenario()) == [0.0] * 5
        assert lim.waits == 0

    def test_priority_callers_go_first(self) -> None:
        # Real clock (a shared fake clock would advance on every sleeper).
        lim = SlidingWindowRateLimiter(2, 0.1, poll_seconds=0.005)
        order: list[str] = []

        async def one(name: str, priority: bool) -> None:
            await lim.acquire(priority=priority)
            order.append(name)

        async def scenario() -> None:
            await lim.acquire()
            await lim.acquire()  # window full
            # Normal callers queue first, then the priority ones arrive.
            normal = [asyncio.create_task(one(f"n{i}", False)) for i in range(3)]
            await asyncio.sleep(0.01)
            prio = [asyncio.create_task(one(f"p{i}", True)) for i in range(3)]
            await asyncio.gather(*normal, *prio)

        asyncio.run(scenario())
        assert sorted(order[:3]) == ["p0", "p1", "p2"]
        assert sorted(order[3:]) == ["n0", "n1", "n2"]

    def test_rejects_bad_settings(self) -> None:
        with pytest.raises(ValueError):
            SlidingWindowRateLimiter(0, 2.0)


class _ExchangeApi:
    """Answers like OKX: 50011 when over ``limit`` requests in ``period``."""

    def __init__(self, limit: int, period: float) -> None:
        self.limit, self.period = limit, period
        self.recent: deque[float] = deque()
        self.calls = 0
        self.rejected = 0

    def get_candlesticks(self, instId: str, bar: str, limit: int) -> Any:
        now = time.monotonic()
        self.calls += 1
        while self.recent and now - self.recent[0] >= self.period:
            self.recent.popleft()
        if len(self.recent) >= self.limit:
            self.rejected += 1
            return {"code": "50011", "msg": "Too Many Requests", "data": []}
        self.recent.append(now)
        return {"code": "0", "data": [["1", "2", "3", "1", "2", "10"]]}


def _service(api: _ExchangeApi, limiter: SlidingWindowRateLimiter | None) -> MarketService:
    svc = MarketService.__new__(MarketService)
    svc._candle_pool = [(api, asyncio.Semaphore(1)) for _ in range(8)]
    svc._wr_candle_pool = [(api, asyncio.Semaphore(1)) for _ in range(4)]
    svc._emit_debug = lambda *_a, **_k: None
    if limiter is not None:
        svc._candle_rate_limiter = limiter
    return svc


class TestCandleRequests:
    def _burst(self, limiter: SlidingWindowRateLimiter | None) -> _ExchangeApi:
        # Scaled-down OKX: 20 per 0.5s; a vol-refresh-like burst of 40 plus 16
        # poller requests on both pools.
        api = _ExchangeApi(limit=20, period=0.5)
        svc = _service(api, limiter)

        async def wr(i: int) -> Any:
            with msmod._wr_candle_priority():
                return await svc._request_ohlcv(f"W{i}-USDT-SWAP", "1H", 10)

        async def poller(i: int) -> Any:
            return await svc._request_ohlcv(f"P{i}-USDT-SWAP", "15m", 10)

        async def scenario() -> list[Any]:
            return await asyncio.gather(*(wr(i) for i in range(40)),
                                        *(poller(i) for i in range(16)))

        results = asyncio.run(scenario())
        assert len(results) == 56
        return api

    def test_burst_without_limiter_is_rejected(self) -> None:
        """Control: the same burst unthrottled draws rejections."""
        assert self._burst(None).rejected > 0

    def test_burst_with_limiter_has_no_rejections(self) -> None:
        # 10% under the exchange's cap, like 36 vs OKX's 40: the margin
        # absorbs the delay between taking a slot and the request arriving.
        api = self._burst(SlidingWindowRateLimiter(18, 0.5))
        assert api.rejected == 0
        assert api.calls == 56

    def test_trigger_requests_take_priority(self, monkeypatch: pytest.MonkeyPatch) -> None:
        seen: list[bool] = []

        class _Lim:
            async def acquire(self, *, priority: bool = False) -> float:
                seen.append(priority)
                return 0.0

        svc = _service(_ExchangeApi(100, 1.0), None)
        svc._candle_rate_limiter = _Lim()

        async def scenario() -> None:
            await svc._request_ohlcv("A-USDT-SWAP", "15m", 5)
            with msmod._wr_candle_priority():
                await svc._request_ohlcv("A-USDT-SWAP", "1m", 5)

        asyncio.run(scenario())
        assert seen == [False, True]

    def test_service_has_a_limiter_under_the_okx_cap(self) -> None:
        assert MarketService.CANDLE_RATE_LIMIT_CALLS < 40
        assert MarketService.CANDLE_RATE_LIMIT_PERIOD_SECONDS == 2.0


class TestVolRefreshRetries:
    def _activity(self, monkeypatch: pytest.MonkeyPatch, include_forming: bool) -> list[int]:
        seen: list[int] = []

        async def fake_fetch(self, symbol, bar, cache, *, limit=None, cache_key=None, retries=0):
            seen.append(retries)
            return []

        monkeypatch.setattr(MarketService, "_fetch_ohlcv_bar", fake_fetch)
        monkeypatch.setattr(msmod, "activity_fetch_symbols", lambda c, cfg, **kw: [x["symbol"] for x in c])
        svc = MarketService.__new__(MarketService)
        svc._screener_activity_cache = {}
        svc._screener_activity_candles = {}
        svc._screener_price_history = {}
        svc._emit_debug = lambda *_a, **_k: None
        cfg = {"activity_lookback_hours": 4, "activity_timeframe": "1H"}
        asyncio.run(svc._fetch_recent_activity(
            [{"symbol": "A-USDT-SWAP"}], cfg, include_forming=include_forming
        ))
        return seen

    def test_vol_refresh_fetches_retry(self, monkeypatch: pytest.MonkeyPatch) -> None:
        assert self._activity(monkeypatch, True) == [MarketService.WR_CANDLE_RETRIES]

    def test_screener_fetches_do_not(self, monkeypatch: pytest.MonkeyPatch) -> None:
        assert self._activity(monkeypatch, False) == [0]
