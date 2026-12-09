"""Client-side request rate limiter (sliding window, with a priority lane).

OKX limits public endpoints per IP, e.g. ``/market/candles`` to 40 requests
per 2 seconds.  Requests over the limit are answered with code ``50011`` and no
data, so the caller loses them.  Waiting here for a free slot in the window
turns that loss into a short delay.

Priority callers (the wick_rejection trigger, seconds before the hourly close)
are served first: while any priority caller is waiting, normal callers do not
take a slot.
"""

from __future__ import annotations

import asyncio
import time
from collections import deque
from typing import Awaitable, Callable, Deque


class SlidingWindowRateLimiter:
    """At most ``max_calls`` acquisitions in any ``period`` seconds."""

    def __init__(
        self,
        max_calls: int,
        period: float,
        *,
        clock: Callable[[], float] = time.monotonic,
        sleep: Callable[[float], Awaitable[None]] | None = None,
        poll_seconds: float = 0.05,
    ) -> None:
        if max_calls < 1 or period <= 0:
            raise ValueError("max_calls must be >= 1 and period > 0")
        self.max_calls = int(max_calls)
        self.period = float(period)
        self._clock = clock
        self._sleep = sleep or asyncio.sleep
        self._poll = float(poll_seconds)
        self._stamps: Deque[float] = deque()
        self._priority_waiting = 0
        # Diagnostics: how many acquisitions had to wait, and for how long.
        self.waits = 0
        self.waited_seconds = 0.0

    def _prune(self, now: float) -> None:
        while self._stamps and now - self._stamps[0] >= self.period:
            self._stamps.popleft()

    async def acquire(self, *, priority: bool = False) -> float:
        """Wait for a slot in the window; returns the seconds waited."""
        start = self._clock()
        if priority:
            self._priority_waiting += 1
        try:
            while True:
                now = self._clock()
                self._prune(now)
                free = len(self._stamps) < self.max_calls
                if free and (priority or self._priority_waiting == 0):
                    self._stamps.append(now)
                    waited = now - start
                    if waited > 0:
                        self.waits += 1
                        self.waited_seconds += waited
                    return waited
                if not free:
                    # Sleep until the oldest call leaves the window.
                    delay = self._stamps[0] + self.period - now
                else:
                    # A slot is free but a priority caller goes first.
                    delay = self._poll
                await self._sleep(max(delay, 0.001))
        finally:
            if priority:
                self._priority_waiting -= 1
