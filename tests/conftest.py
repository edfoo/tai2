"""Suite-wide guards: tests never reach the live Postgres or Redis.

``.env`` on the live checkout points at the production database, and code
paths under test (order execution → ``insert_executed_trade``) open the pool
lazily from it.  Without this guard every test run wrote fake rows
(TEST-USDT-SWAP, BTC-USDT-SWAP at 0.03) into the live ``executed_trades``
table.  Tests that need a pool or a Redis client inject a fake (see
``test_db.py``); their own monkeypatches override these.
"""

from __future__ import annotations

import asyncpg
import pytest
import redis.asyncio as redis_asyncio

from app.db import postgres
from app.services import state_service


async def _no_postgres(*args, **kwargs):
    raise RuntimeError("tests must not connect to Postgres (blocked in tests/conftest.py)")


def _no_redis(*args, **kwargs):
    raise RuntimeError("tests must not connect to Redis (blocked in tests/conftest.py)")


@pytest.fixture(autouse=True)
def _block_live_services(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("DATABASE_URL", "")
    monkeypatch.setenv("REDIS_URL", "")
    monkeypatch.setattr(asyncpg, "create_pool", _no_postgres)
    monkeypatch.setattr(asyncpg, "connect", _no_postgres)
    monkeypatch.setattr(postgres, "_POOL", None)
    monkeypatch.setattr(redis_asyncio, "from_url", _no_redis)
    if hasattr(state_service, "_REDIS_CLIENT"):
        monkeypatch.setattr(state_service, "_REDIS_CLIENT", None)
