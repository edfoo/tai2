from __future__ import annotations

import json
import logging
from datetime import datetime, timezone
from typing import Any, Optional
from uuid import uuid4

import asyncpg

from app.core.config import get_settings
from app.models.trade import ExecutedTrade

logger = logging.getLogger(__name__)

_POOL: Optional[asyncpg.Pool] = None

SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS executed_trades (
    id UUID PRIMARY KEY,
    timestamp TIMESTAMPTZ NOT NULL,
    symbol TEXT NOT NULL,
    instrument TEXT NOT NULL DEFAULT '',
    side TEXT NOT NULL CHECK (side IN ('buy', 'sell')),
    size NUMERIC NOT NULL,
    price NUMERIC NOT NULL,
    amount NUMERIC NOT NULL,
    llm_reasoning TEXT,
    pnl NUMERIC,
    fee NUMERIC,
    fee_paid_at TIMESTAMPTZ,
    strategy TEXT
);

CREATE TABLE IF NOT EXISTS prompt_runs (
    id UUID PRIMARY KEY,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    symbol TEXT NOT NULL,
    timeframe TEXT,
    model_id TEXT,
    guardrails JSONB,
    payload JSONB NOT NULL,
    decision JSONB,
    notes TEXT,
    prompt_version_id UUID
);

CREATE TABLE IF NOT EXISTS equity_history (
    id BIGSERIAL,
    observed_at TIMESTAMPTZ NOT NULL,
    account_equity NUMERIC,
    total_account_value NUMERIC,
    total_eq_usd NUMERIC,
    PRIMARY KEY (observed_at, id)
);

CREATE TABLE IF NOT EXISTS prompt_versions (
    id UUID PRIMARY KEY,
    name TEXT NOT NULL,
    system_prompt TEXT NOT NULL,
    decision_prompt TEXT NOT NULL,
    metadata JSONB,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
"""

INSERT_SQL = (
    "INSERT INTO executed_trades (id, timestamp, symbol, instrument, side, size, price, amount, llm_reasoning, pnl, fee, fee_paid_at, strategy, okx_order_id) "
    "VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14)"
)

# The close fee is ADDED to the entry fee already stored on the row (``fee`` is
# the trade's total fees; FETCH_TOTAL_FEES_SQL sums it).  It used to replace it,
# dropping the entry leg's fee.
UPDATE_TRADE_PNL_SQL = (
    "UPDATE executed_trades SET pnl = $1, "
    "fee = CASE WHEN $2::numeric IS NULL THEN fee "
    "ELSE COALESCE(fee, 0) + $2::numeric END, okx_fill_id = $3, "
    "fee_paid_at = COALESCE(fee_paid_at, NOW()) "
    "WHERE id = $4"
)

# Which of the given OKX fill ids are already stored as a row's closing fill.
FETCH_USED_FILL_IDS_SQL = (
    "SELECT okx_fill_id FROM executed_trades WHERE okx_fill_id = ANY($1::text[])"
)

# Back-fill entry-leg fee only (pnl stays NULL until the position closes).
# NOTE: we deliberately do NOT set okx_fill_id here. okx_fill_id is used by the
# PnL reconciler as the "already reconciled with a closing fill" marker
# (FETCH_UNRECONCILED_SQL filters on okx_fill_id IS NULL). Stamping it during the
# entry-fee pass would permanently hide the entry row from PnL reconciliation.
UPDATE_ENTRY_FEE_SQL = (
    "UPDATE executed_trades "
    "SET fee = COALESCE($1, fee), "
    "fee_paid_at = COALESCE(fee_paid_at, NOW()) "
    "WHERE id = $2"
)

FETCH_UNRECONCILED_SQL = """
    SELECT id, timestamp, symbol, side, okx_order_id, strategy
    FROM executed_trades
    WHERE symbol = $1
      AND side = $2
      AND pnl IS NULL
      AND okx_fill_id IS NULL
      AND timestamp >= NOW() - ($3::double precision * INTERVAL '1 hour')
    ORDER BY timestamp ASC
    LIMIT 5
"""

# Same as FETCH_UNRECONCILED_SQL but additionally requires the entry fee to be
# unset.  Used by the entry-fee back-fill pass so a row whose fee has already
# been stored is no longer a candidate — making the pass idempotent (without
# this, the same entry fill was re-stored on every reconcile run).
FETCH_UNRECONCILED_FEE_UNSET_SQL = """
    SELECT id, timestamp, symbol, side, okx_order_id, strategy
    FROM executed_trades
    WHERE symbol = $1
      AND side = $2
      AND pnl IS NULL
      AND okx_fill_id IS NULL
      AND fee IS NULL
      AND timestamp >= NOW() - ($3::double precision * INTERVAL '1 hour')
    ORDER BY timestamp ASC
    LIMIT 5
"""

# Look up a single unreconciled entry by its OWN okx_order_id (matches an entry
# fill to the exact row the bot created for that order), used by the entry-fee
# back-fill pass so fees are not attributed to a neighbouring row of the same
# symbol+side.
FETCH_BY_ORDER_ID_SQL = """
    SELECT id, timestamp, symbol, side, okx_order_id
    FROM executed_trades
    WHERE okx_order_id = $1
      AND pnl IS NULL
      AND okx_fill_id IS NULL
    ORDER BY timestamp ASC
    LIMIT 1
"""

# Same as FETCH_BY_ORDER_ID_SQL but additionally requires the entry fee to be
# unset, so the entry-fee back-fill pass is idempotent.
FETCH_BY_ORDER_ID_FEE_UNSET_SQL = """
    SELECT id, timestamp, symbol, side, okx_order_id
    FROM executed_trades
    WHERE okx_order_id = $1
      AND pnl IS NULL
      AND okx_fill_id IS NULL
      AND fee IS NULL
    ORDER BY timestamp ASC
    LIMIT 1
"""

FETCH_RECENT_SQL = (
    "SELECT id, timestamp, symbol, instrument, side, size, price, amount, llm_reasoning, pnl, fee, strategy "
    "FROM executed_trades ORDER BY timestamp DESC LIMIT $1"
)

INSERT_PROMPT_SQL = (
    """
    INSERT INTO prompt_runs (
        id,
        symbol,
        timeframe,
        model_id,
        guardrails,
        payload,
        decision,
        notes,
        prompt_version_id
    )
    VALUES ($1, $2, $3, $4, $5::jsonb, $6::jsonb, $7::jsonb, $8, $9)
    """
)

INSERT_EQUITY_SQL = (
    """
    INSERT INTO equity_history (observed_at, account_equity, total_account_value, total_eq_usd)
    VALUES ($1, $2, $3, $4)
    """
)

FETCH_EQUITY_SQL = (
    """
    SELECT observed_at, account_equity, total_account_value, total_eq_usd
    FROM equity_history
    ORDER BY observed_at DESC
    LIMIT $1
    """
)

FETCH_EQUITY_WINDOW_SQL = (
    """
    SELECT observed_at, account_equity, total_account_value, total_eq_usd
    FROM equity_history
    WHERE observed_at >= NOW() - ($1::double precision * INTERVAL '1 hour')
    ORDER BY observed_at ASC
    """
)

FETCH_PAIRS_SQL = (
    "SELECT symbol, display_name, enabled, source "
    "FROM trading_pairs {where_clause} ORDER BY symbol"
)

FETCH_PROMPTS_SQL = (
    """
    SELECT
        pr.id,
        pr.created_at,
        pr.symbol,
        pr.timeframe,
        pr.model_id,
        pr.guardrails,
        pr.payload,
        pr.decision,
        pr.notes,
        pr.prompt_version_id,
        pv.name AS prompt_version_name
    FROM prompt_runs pr
    LEFT JOIN prompt_versions pv ON pv.id = pr.prompt_version_id
    ORDER BY pr.created_at DESC
    LIMIT $1
    """
)

FETCH_TOTAL_FEES_SQL = "SELECT COALESCE(SUM(fee), 0) AS total_fee FROM executed_trades"
FETCH_WINDOW_FEES_SQL = (
    "SELECT COALESCE(SUM(fee), 0) AS total_fee "
    "FROM executed_trades "
    "WHERE COALESCE(fee_paid_at, timestamp) >= NOW() - ($1::double precision * INTERVAL '1 hour')"
)

UPSERT_PAIR_SQL = (
    "INSERT INTO trading_pairs (symbol, enabled, display_name, source, updated_at) "
    "VALUES ($1, TRUE, $2, $3, NOW()) "
    "ON CONFLICT(symbol) DO UPDATE SET enabled=EXCLUDED.enabled, display_name=COALESCE(EXCLUDED.display_name, trading_pairs.display_name), "
    "source=EXCLUDED.source, updated_at=NOW()"
)


async def init_postgres_pool(*, min_size: int = 1, max_size: int = 10) -> asyncpg.Pool:
    global _POOL
    if _POOL:
        return _POOL

    settings = get_settings()
    if not settings.database_url:
        msg = "DATABASE_URL environment variable is required for PostgreSQL"
        raise RuntimeError(msg)

    _POOL = await asyncpg.create_pool(dsn=settings.database_url, min_size=min_size, max_size=max_size)
    await _ensure_timescale_extension(_POOL)
    await _ensure_schema(_POOL)
    await _POOL.execute(
        """
        CREATE TABLE IF NOT EXISTS trading_pairs (
            symbol TEXT PRIMARY KEY,
            enabled BOOLEAN NOT NULL DEFAULT TRUE,
            display_name TEXT,
            source TEXT DEFAULT 'OKX',
            created_at TIMESTAMPTZ DEFAULT NOW(),
            updated_at TIMESTAMPTZ DEFAULT NOW()
        );
        """
    )
    await _POOL.execute(
        """
        CREATE TABLE IF NOT EXISTS runtime_settings (
            key TEXT PRIMARY KEY,
            value JSONB NOT NULL,
            updated_at TIMESTAMPTZ DEFAULT NOW()
        );
        """
    )
    # Add okx_fill_id and fee_paid_at columns idempotently (no-op if they already exist).
    await _POOL.execute(
        """
        ALTER TABLE executed_trades
        ADD COLUMN IF NOT EXISTS okx_fill_id TEXT;
        """
    )
    await _POOL.execute(
        """
        ALTER TABLE executed_trades
        ADD COLUMN IF NOT EXISTS fee_paid_at TIMESTAMPTZ;
        """
    )
    await _POOL.execute(
        """
        ALTER TABLE executed_trades
        ADD COLUMN IF NOT EXISTS strategy TEXT;
        """
    )
    await _POOL.execute(
        """
        ALTER TABLE executed_trades
        ADD COLUMN IF NOT EXISTS okx_order_id TEXT;
        """
    )
    logger.info("PostgreSQL pool initialized")
    return _POOL


async def get_postgres_pool() -> asyncpg.Pool:
    if _POOL is None:
        await init_postgres_pool()
    assert _POOL is not None  # for type-checkers
    return _POOL


async def close_postgres_pool() -> None:
    global _POOL
    if _POOL is not None:
        await _POOL.close()
        _POOL = None
        logger.info("PostgreSQL pool closed")


async def insert_executed_trade(trade: ExecutedTrade) -> None:
    pool = await get_postgres_pool()
    await pool.execute(
        INSERT_SQL,
        trade.id,
        trade.timestamp,
        trade.symbol,
        trade.instrument,
        trade.side,
        trade.size,
        trade.price,
        trade.amount,
        trade.llm_reasoning,
        trade.pnl,
        trade.fee,
        # fee_paid_at: set to now when fee is already known (e.g. Alternator close/entry
        # recorded immediately after fill); NULL for LLM entry orders whose fee is
        # back-filled later by the reconciler via UPDATE_TRADE_PNL_SQL.
        datetime.now(timezone.utc) if trade.fee is not None else None,
        trade.strategy,
        trade.okx_order_id,
    )


async def update_trade_pnl(
    trade_id: Any,
    pnl: float,
    fee: float | None,
    okx_fill_id: str | None,
) -> None:
    """Back-fill realized PnL (and optionally fee) on a previously recorded entry trade."""
    pool = await get_postgres_pool()
    await pool.execute(
        UPDATE_TRADE_PNL_SQL,
        pnl,
        fee,
        okx_fill_id,
        trade_id,
    )


async def update_entry_fee(
    trade_id: Any,
    fee: float | None,
) -> None:
    """Back-fill the entry-leg fee before the position closes (pnl remains NULL).

    Does NOT set okx_fill_id — that column is reserved as the PnL reconciler's
    "already reconciled" marker, so the entry row stays eligible for PnL
    back-fill once the position closes.
    """
    pool = await get_postgres_pool()
    await pool.execute(
        UPDATE_ENTRY_FEE_SQL,
        fee,
        trade_id,
    )


async def fetch_unreconciled_trades(
    symbol: str,
    side: str,
    lookback_hours: float = 48.0,
    same_side: bool = False,
    fee_unset_only: bool = False,
) -> list[dict[str, Any]]:
    """Return the most recent trades for *symbol*/*side* that still have no PnL recorded.

    By default *side* is the **closing** side from OKX (e.g. ``"buy"`` means the closing leg
    of a SHORT) and we query the *opposite* direction to find the original entry.

    Pass ``same_side=True`` when you want to look up an entry fill directly (e.g. to
    back-fill a taker fee before the position closes).  Pass ``fee_unset_only=True``
    to additionally require ``fee IS NULL`` — used by the entry-fee back-fill pass so
    a row whose fee is already stored is not re-updated on every reconcile run.
    """
    resolved_side = side.lower() if same_side else ("sell" if side.lower() == "buy" else "buy")
    pool = await get_postgres_pool()
    sql = FETCH_UNRECONCILED_FEE_UNSET_SQL if fee_unset_only else FETCH_UNRECONCILED_SQL
    records = await pool.fetch(
        sql,
        symbol.upper(),
        resolved_side,
        float(lookback_hours),
    )
    return [dict(row) for row in records]


async def fetch_used_fill_ids(fill_ids: list[str]) -> set[str]:
    """Return the subset of *fill_ids* already recorded as some row's ``okx_fill_id``.

    The fill reconciler re-reads the same window of fills every run; a closing
    fill that already settled one entry must never settle another.
    """
    ids = [str(f) for f in fill_ids if f]
    if not ids:
        return set()
    pool = await get_postgres_pool()
    records = await pool.fetch(FETCH_USED_FILL_IDS_SQL, ids)
    return {str(row["okx_fill_id"]) for row in records}


async def fetch_unreconciled_by_order_id(
    order_id: str,
    fee_unset_only: bool = False,
) -> list[dict[str, Any]]:
    """Return the unreconciled entry whose own ``okx_order_id`` matches *order_id*.

    Used by the entry-fee back-fill pass to link an entry fill to the exact row
    the bot created for that order, rather than guessing by symbol+side (which
    can attribute a fee to a neighbouring entry of the same symbol).  Pass
    ``fee_unset_only=True`` to require ``fee IS NULL`` so the pass is idempotent.
    """
    if not order_id:
        return []
    pool = await get_postgres_pool()
    sql = FETCH_BY_ORDER_ID_FEE_UNSET_SQL if fee_unset_only else FETCH_BY_ORDER_ID_SQL
    records = await pool.fetch(sql, str(order_id))
    return [dict(row) for row in records]


async def fetch_recent_trades(limit: int = 200) -> list[dict[str, Any]]:
    pool = await get_postgres_pool()
    records = await pool.fetch(FETCH_RECENT_SQL, limit)
    results: list[dict[str, Any]] = []
    for row in records:
        record = dict(row)
        timestamp = record.get("timestamp")
        results.append(
            {
                "id": str(record.get("id")),
                "timestamp": timestamp.isoformat() if timestamp else None,
                "symbol": record.get("symbol"),
                "instrument": record.get("instrument") or record.get("symbol"),
                "side": record.get("side"),
                "size": float(record.get("size")) if record.get("size") is not None else None,
                "price": float(record.get("price")) if record.get("price") is not None else None,
                "amount": float(record.get("amount")) if record.get("amount") is not None else None,
                "pnl": float(record.get("pnl")) if record.get("pnl") is not None else None,
                "llm_reasoning": record.get("llm_reasoning"),
                "fee": float(record.get("fee")) if record.get("fee") is not None else None,
                "strategy": record.get("strategy"),
            }
        )
    return results


async def fetch_total_okx_fees() -> float:
    pool = await get_postgres_pool()
    row = await pool.fetchrow(FETCH_TOTAL_FEES_SQL)
    if not row:
        return 0.0
    value = row.get("total_fee") if isinstance(row, dict) else row[0]
    try:
        return abs(float(value)) if value is not None else 0.0
    except (TypeError, ValueError):
        return 0.0


async def fetch_okx_fees_window(hours: float = 24.0) -> float:
    pool = await get_postgres_pool()
    window = max(1.0, float(hours or 0.0))
    row = await pool.fetchrow(FETCH_WINDOW_FEES_SQL, window)
    if not row:
        return 0.0
    value = row.get("total_fee") if isinstance(row, dict) else row[0]
    try:
        return abs(float(value)) if value is not None else 0.0
    except (TypeError, ValueError):
        return 0.0


async def fetch_trading_pairs(*, enabled_only: bool = True) -> list[dict[str, Any]]:
    pool = await get_postgres_pool()
    where_clause = "WHERE enabled = TRUE" if enabled_only else ""
    query = FETCH_PAIRS_SQL.format(where_clause=where_clause)
    records = await pool.fetch(query)
    return [
        {
            "symbol": row["symbol"],
            "display_name": row["display_name"] or row["symbol"],
            "enabled": row["enabled"],
            "source": row["source"],
        }
        for row in records
    ]


async def set_enabled_trading_pairs(symbols: list[str], *, source: str = "OKX") -> None:
    pool = await get_postgres_pool()
    normalized = [symbol.strip().upper() for symbol in symbols if symbol.strip()]
    async with pool.acquire() as conn:
        async with conn.transaction():
            if normalized:
                args = [(symbol, symbol, source) for symbol in normalized]
                await conn.executemany(UPSERT_PAIR_SQL, args)
                await conn.execute(
                    "UPDATE trading_pairs SET enabled=FALSE, updated_at=NOW() WHERE symbol <> ALL($1::text[])",
                    normalized,
                )
            else:
                await conn.execute("UPDATE trading_pairs SET enabled=FALSE, updated_at=NOW()")


def _coerce_numeric(value: Any) -> float | None:
    if value is None:
        return None
    try:
        return float(value)
    except (TypeError, ValueError):
        return None


def _serialize_json(value: Any) -> str:
    try:
        return json.dumps(value or {})
    except (TypeError, ValueError):
        return json.dumps({"error": "serialization_failed"})


async def insert_prompt_run(
    *,
    symbol: str,
    timeframe: str | None,
    model_id: str | None,
    guardrails: dict[str, Any] | None,
    payload: dict[str, Any],
    notes: str | None = None,
    decision: dict[str, Any] | None = None,
    prompt_version_id: str | None = None,
) -> str:
    pool = await get_postgres_pool()
    record_id = uuid4()
    await pool.execute(
        INSERT_PROMPT_SQL,
        record_id,
        symbol,
        timeframe,
        model_id,
        _serialize_json(guardrails),
        _serialize_json(payload),
        _serialize_json(decision),
        notes,
        prompt_version_id,
        timeout=10,
    )
    return str(record_id)


async def insert_equity_point(
    *,
    observed_at: datetime | None = None,
    account_equity: Any = None,
    total_account_value: Any = None,
    total_eq_usd: Any = None,
) -> None:
    pool = await get_postgres_pool()
    await pool.execute(
        INSERT_EQUITY_SQL,
        (observed_at or datetime.now(timezone.utc)),
        _coerce_numeric(account_equity),
        _coerce_numeric(total_account_value),
        _coerce_numeric(total_eq_usd),
    )


async def fetch_equity_window(hours: float = 24.0) -> list[dict[str, Any]]:
    pool = await get_postgres_pool()
    window = max(1.0, float(hours or 0.0))
    records = await pool.fetch(FETCH_EQUITY_WINDOW_SQL, window)
    items: list[dict[str, Any]] = []
    for row in records:
        observed = row["observed_at"]
        items.append(
            {
                "observed_at": observed.isoformat() if observed else None,
                "account_equity": float(row["account_equity"]) if row["account_equity"] is not None else None,
                "total_account_value": float(row["total_account_value"]) if row["total_account_value"] is not None else None,
                "total_eq_usd": float(row["total_eq_usd"]) if row["total_eq_usd"] is not None else None,
            }
        )
    return items


async def fetch_equity_history(limit: int = 200) -> list[dict[str, Any]]:
    pool = await get_postgres_pool()
    records = await pool.fetch(FETCH_EQUITY_SQL, limit)
    items: list[dict[str, Any]] = []
    for row in records:
        observed = row["observed_at"]
        items.append(
            {
                "observed_at": observed.isoformat() if observed else None,
                "account_equity": float(row["account_equity"]) if row["account_equity"] is not None else None,
                "total_account_value": float(row["total_account_value"]) if row["total_account_value"] is not None else None,
                "total_eq_usd": float(row["total_eq_usd"]) if row["total_eq_usd"] is not None else None,
            }
        )
    return list(reversed(items))


async def fetch_prompt_runs(limit: int = 100) -> list[dict[str, Any]]:
    pool = await get_postgres_pool()
    records = await pool.fetch(FETCH_PROMPTS_SQL, limit)
    results: list[dict[str, Any]] = []
    for row in records:
        guardrails = json.loads(row["guardrails"] or "{}")
        payload = json.loads(row["payload"] or "{}")
        decision = json.loads(row["decision"] or "{}")
        created = row["created_at"]
        results.append(
            {
                "id": str(row["id"]),
                "created_at": created.isoformat() if created else None,
                "symbol": row["symbol"],
                "timeframe": row["timeframe"],
                "model_id": row["model_id"],
                "guardrails": guardrails,
                "payload": payload,
                "decision": decision,
                "notes": row["notes"],
                "prompt_version_id": str(row["prompt_version_id"]) if row["prompt_version_id"] else None,
                "prompt_version_name": row["prompt_version_name"],
            }
        )
    return results


async def insert_prompt_version(
    *,
    name: str,
    system_prompt: str,
    decision_prompt: str,
    metadata: dict[str, Any] | None = None,
) -> str:
    pool = await get_postgres_pool()
    record_id = uuid4()
    await pool.execute(
        """
        INSERT INTO prompt_versions (id, name, system_prompt, decision_prompt, metadata)
        VALUES ($1, $2, $3, $4, $5::jsonb)
        """,
        record_id,
        name,
        system_prompt,
        decision_prompt,
        _serialize_json(metadata),
    )
    return str(record_id)


async def fetch_prompt_versions(limit: int = 50) -> list[dict[str, Any]]:
    pool = await get_postgres_pool()
    records = await pool.fetch(
        """
        SELECT id, name, system_prompt, decision_prompt, metadata, created_at
        FROM prompt_versions
        ORDER BY created_at DESC
        LIMIT $1
        """,
        limit,
    )
    results: list[dict[str, Any]] = []
    for row in records:
        metadata = row["metadata"]
        if isinstance(metadata, str):
            try:
                metadata = json.loads(metadata)
            except json.JSONDecodeError:
                metadata = {}
        results.append(
            {
                "id": str(row["id"]),
                "name": row["name"],
                "system_prompt": row["system_prompt"],
                "decision_prompt": row["decision_prompt"],
                "metadata": metadata or {},
                "created_at": row["created_at"].isoformat() if row["created_at"] else None,
            }
        )
    return results


async def delete_prompt_version(version_id: str) -> bool:
    """Delete a prompt version by ID. Returns True if a row was deleted."""
    pool = await get_postgres_pool()
    result = await pool.execute(
        "DELETE FROM prompt_versions WHERE id = $1",
        version_id,
    )
    # result is e.g. 'DELETE 1' or 'DELETE 0'
    return result.endswith("1")


async def save_guardrails(config: dict[str, Any]) -> None:
    pool = await get_postgres_pool()
    await pool.execute(
        """
        INSERT INTO runtime_settings (key, value, updated_at)
        VALUES ('guardrails', $1::jsonb, NOW())
        ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value, updated_at = NOW()
        """,
        json.dumps(config or {}),
    )


async def load_guardrails() -> dict[str, Any]:
    pool = await get_postgres_pool()
    row = await pool.fetchrow("SELECT value FROM runtime_settings WHERE key = 'guardrails'")
    if not row:
        return {}
    value = row["value"]
    if isinstance(value, str):
        try:
            return json.loads(value)
        except json.JSONDecodeError:
            return {}
    if isinstance(value, dict):
        return value
    return {}


async def save_screener_config(config: dict[str, Any]) -> None:
    pool = await get_postgres_pool()
    await pool.execute(
        """
        INSERT INTO runtime_settings (key, value, updated_at)
        VALUES ('screener_config', $1::jsonb, NOW())
        ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value, updated_at = NOW()
        """,
        json.dumps(config or {}),
    )


async def load_screener_config() -> dict[str, Any]:
    pool = await get_postgres_pool()
    row = await pool.fetchrow("SELECT value FROM runtime_settings WHERE key = 'screener_config'")
    if not row:
        return {}
    value = row["value"]
    if isinstance(value, str):
        try:
            return json.loads(value)
        except json.JSONDecodeError:
            return {}
    if isinstance(value, dict):
        return value
    return {}


async def save_llm_model(model_id: str | None) -> None:
    pool = await get_postgres_pool()
    payload = json.dumps({"model_id": model_id} if model_id else {})
    await pool.execute(
        """
        INSERT INTO runtime_settings (key, value, updated_at)
        VALUES ('llm_model', $1::jsonb, NOW())
        ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value, updated_at = NOW()
        """,
        payload,
    )


async def load_llm_model(default: str | None = None) -> str | None:
    pool = await get_postgres_pool()
    row = await pool.fetchrow("SELECT value FROM runtime_settings WHERE key = 'llm_model'")
    if not row:
        return default
    value = row["value"]
    if isinstance(value, str):
        try:
            parsed = json.loads(value)
        except json.JSONDecodeError:
            return value or default
    else:
        parsed = value
    if isinstance(parsed, dict):
        candidate = parsed.get("model_id") or parsed.get("value") or parsed.get("id")
        if candidate:
            return str(candidate)
    if isinstance(parsed, str) and parsed:
        return parsed
    return default


async def save_prompt_interval(interval_seconds: int | float) -> None:
    pool = await get_postgres_pool()
    try:
        normalized = int(float(interval_seconds))
    except (TypeError, ValueError):
        normalized = 0
    if normalized <= 0:
        normalized = 30
    payload = json.dumps({"interval": normalized})
    await pool.execute(
        """
        INSERT INTO runtime_settings (key, value, updated_at)
        VALUES ('prompt_interval', $1::jsonb, NOW())
        ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value, updated_at = NOW()
        """,
        payload,
    )


async def load_prompt_interval(default: int | None = None) -> int | None:
    pool = await get_postgres_pool()
    row = await pool.fetchrow("SELECT value FROM runtime_settings WHERE key = 'prompt_interval'")
    if not row:
        return default
    value = row["value"]
    if isinstance(value, str):
        try:
            parsed: Any = json.loads(value)
        except json.JSONDecodeError:
            parsed = value
    else:
        parsed = value
    candidate: Any = None
    if isinstance(parsed, dict):
        candidate = parsed.get("interval") or parsed.get("value")
    elif isinstance(parsed, (int, float)):
        candidate = parsed
    elif isinstance(parsed, str):
        try:
            candidate = float(parsed)
        except ValueError:
            candidate = None
    if candidate is None:
        return default
    try:
        normalized = int(float(candidate))
    except (TypeError, ValueError):
        return default
    return normalized if normalized > 0 else default


async def save_okx_sub_account(
    sub_account: str | None,
    use_master: bool = False,
    api_flag: str | None = None,
) -> None:
    pool = await get_postgres_pool()
    normalized_flag = str(api_flag).strip() if api_flag is not None else None
    if normalized_flag not in {"0", "1"}:
        normalized_flag = None
    payload = json.dumps(
        {
            "sub_account": sub_account,
            "use_master": bool(use_master),
            "api_flag": normalized_flag,
        }
    )
    await pool.execute(
        """
        INSERT INTO runtime_settings (key, value, updated_at)
        VALUES ('okx_sub_account', $1::jsonb, NOW())
        ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value, updated_at = NOW()
        """,
        payload,
    )


async def load_okx_sub_account(
    default: dict[str, Any] | str | None = None,
) -> dict[str, Any]:
    pool = await get_postgres_pool()
    row = await pool.fetchrow("SELECT value FROM runtime_settings WHERE key = 'okx_sub_account'")
    base: dict[str, Any] = {
        "sub_account": None,
        "use_master": False,
        "api_flag": "0",
    }
    if isinstance(default, dict):
        base["sub_account"] = (default.get("sub_account") or default.get("value") or "").strip() or None
        base["use_master"] = bool(default.get("use_master"))
        candidate_flag = str(default.get("api_flag")) if default.get("api_flag") is not None else None
        if candidate_flag in {"0", "1"}:
            base["api_flag"] = candidate_flag
    elif isinstance(default, str):
        base["sub_account"] = default.strip() or None
    if not row:
        return base
    value = row["value"]
    if isinstance(value, str):
        try:
            parsed = json.loads(value)
        except json.JSONDecodeError:
            parsed = {"sub_account": value}
    else:
        parsed = value
    if isinstance(parsed, dict):
        candidate = parsed.get("sub_account") or parsed.get("value")
        if candidate is not None:
            base["sub_account"] = str(candidate).strip() or None
        if "use_master" in parsed:
            base["use_master"] = bool(parsed.get("use_master"))
        if "api_flag" in parsed:
            candidate_flag = str(parsed.get("api_flag") or "").strip()
            if candidate_flag in {"0", "1"}:
                base["api_flag"] = candidate_flag
    elif isinstance(parsed, str) and parsed:
        base["sub_account"] = parsed.strip() or base["sub_account"]
    return base


async def save_execution_settings(config: dict[str, Any]) -> None:
    pool = await get_postgres_pool()
    min_sizes = config.get("min_sizes")
    if isinstance(min_sizes, dict):
        normalized_min_sizes = {}
        for key, value in min_sizes.items():
            try:
                normalized_value = float(value)
            except (TypeError, ValueError):
                continue
            if normalized_value <= 0:
                continue
            normalized_min_sizes[str(key).upper()] = normalized_value
    else:
        normalized_min_sizes = None
    payload = json.dumps(
        {
            "enabled": bool(config.get("enabled")),
            "trade_mode": (config.get("trade_mode") or "cross").lower(),
            "order_type": (config.get("order_type") or "market").lower(),
            "min_size": float(config.get("min_size") or 0.0),
            "min_sizes": normalized_min_sizes,
        }
    )
    await pool.execute(
        """
        INSERT INTO runtime_settings (key, value, updated_at)
        VALUES ('execution', $1::jsonb, NOW())
        ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value, updated_at = NOW()
        """,
        payload,
    )


async def load_execution_settings() -> dict[str, Any]:
    pool = await get_postgres_pool()
    row = await pool.fetchrow("SELECT value FROM runtime_settings WHERE key = 'execution'")
    if not row:
        return {}
    value = row["value"]
    if isinstance(value, str):
        try:
            parsed = json.loads(value)
        except json.JSONDecodeError:
            return {}
    else:
        parsed = value or {}
    if not isinstance(parsed, dict):
        return {}
    result: dict[str, Any] = {}
    if "enabled" in parsed:
        result["enabled"] = bool(parsed["enabled"])
    if "trade_mode" in parsed:
        result["trade_mode"] = str(parsed["trade_mode"] or "cross")
    if "order_type" in parsed:
        result["order_type"] = str(parsed["order_type"] or "market")
    if "min_size" in parsed:
        try:
            result["min_size"] = float(parsed["min_size"])
        except (TypeError, ValueError):
            pass
    min_sizes = parsed.get("min_sizes")
    if isinstance(min_sizes, dict):
        normalized: dict[str, float] = {}
        for key, value in min_sizes.items():
            try:
                normalized_value = float(value)
            except (TypeError, ValueError):
                continue
            if normalized_value <= 0:
                continue
            normalized[str(key).upper()] = normalized_value
        if normalized:
            result["min_sizes"] = normalized
    return result


async def save_strategy_config(config: dict[str, Any]) -> None:
    pool = await get_postgres_pool()
    payload = json.dumps(config or {})
    await pool.execute(
        """
        INSERT INTO runtime_settings (key, value, updated_at)
        VALUES ('strategy_config', $1::jsonb, NOW())
        ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value, updated_at = NOW()
        """,
        payload,
    )


async def load_strategy_config() -> dict[str, Any]:
    pool = await get_postgres_pool()
    row = await pool.fetchrow("SELECT value FROM runtime_settings WHERE key = 'strategy_config'")
    if not row:
        return {}
    value = row["value"]
    if isinstance(value, str):
        try:
            parsed: Any = json.loads(value)
        except json.JSONDecodeError:
            return {}
    else:
        parsed = value
    if isinstance(parsed, dict):
        return parsed
    return {}


async def save_launcher_config(config: dict[str, Any]) -> None:
    pool = await get_postgres_pool()
    await pool.execute(
        """
        INSERT INTO runtime_settings (key, value, updated_at)
        VALUES ('launcher_config', $1::jsonb, NOW())
        ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value, updated_at = NOW()
        """,
        json.dumps(config or {}),
    )


async def load_launcher_config() -> dict[str, Any]:
    pool = await get_postgres_pool()
    row = await pool.fetchrow("SELECT value FROM runtime_settings WHERE key = 'launcher_config'")
    if not row:
        return {}
    value = row["value"]
    if isinstance(value, str):
        try:
            parsed: Any = json.loads(value)
        except json.JSONDecodeError:
            return {}
    else:
        parsed = value
    if isinstance(parsed, dict):
        return parsed
    return {}


async def save_notifications_config(config: dict[str, Any]) -> None:
    pool = await get_postgres_pool()
    await pool.execute(
        """
        INSERT INTO runtime_settings (key, value, updated_at)
        VALUES ('notifications_config', $1::jsonb, NOW())
        ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value, updated_at = NOW()
        """,
        json.dumps(config or {}),
    )


async def load_notifications_config() -> dict[str, Any]:
    pool = await get_postgres_pool()
    row = await pool.fetchrow("SELECT value FROM runtime_settings WHERE key = 'notifications_config'")
    if not row:
        return {}
    value = row["value"]
    if isinstance(value, str):
        try:
            parsed: Any = json.loads(value)
        except json.JSONDecodeError:
            return {}
    else:
        parsed = value
    if isinstance(parsed, dict):
        return parsed
    return {}


async def save_poll_interval(interval_seconds: int) -> None:
    pool = await get_postgres_pool()
    try:
        normalized = max(1, int(interval_seconds))
    except (TypeError, ValueError):
        normalized = 180
    payload = json.dumps({"interval": normalized})
    await pool.execute(
        """
        INSERT INTO runtime_settings (key, value, updated_at)
        VALUES ('poll_interval', $1::jsonb, NOW())
        ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value, updated_at = NOW()
        """,
        payload,
    )


async def load_poll_interval(default: int | None = None) -> int | None:
    pool = await get_postgres_pool()
    row = await pool.fetchrow("SELECT value FROM runtime_settings WHERE key = 'poll_interval'")
    if not row:
        return default
    value = row["value"]
    if isinstance(value, str):
        try:
            parsed: Any = json.loads(value)
        except json.JSONDecodeError:
            parsed = value
    else:
        parsed = value
    candidate: Any = None
    if isinstance(parsed, dict):
        candidate = parsed.get("interval") or parsed.get("value")
    elif isinstance(parsed, (int, float)):
        candidate = parsed
    elif isinstance(parsed, str):
        try:
            candidate = float(parsed)
        except ValueError:
            candidate = None
    if candidate is None:
        return default
    try:
        normalized = int(float(candidate))
    except (TypeError, ValueError):
        return default
    return normalized if normalized > 0 else default


async def save_frontend_timezone(timezone_name: str | None) -> None:
    pool = await get_postgres_pool()
    normalized = (timezone_name or "UTC").strip() or "UTC"
    payload = json.dumps({"timezone": normalized})
    await pool.execute(
        """
        INSERT INTO runtime_settings (key, value, updated_at)
        VALUES ('frontend_timezone', $1::jsonb, NOW())
        ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value, updated_at = NOW()
        """,
        payload,
    )


async def load_frontend_timezone(default: str | None = None) -> str | None:
    pool = await get_postgres_pool()
    row = await pool.fetchrow("SELECT value FROM runtime_settings WHERE key = 'frontend_timezone'")
    if not row:
        return default
    value = row["value"]
    if isinstance(value, str):
        try:
            parsed = json.loads(value)
        except json.JSONDecodeError:
            candidate = value.strip()
            return candidate or default
    else:
        parsed = value
    if isinstance(parsed, dict):
        candidate = parsed.get("timezone") or parsed.get("value")
        if isinstance(candidate, str):
            candidate = candidate.strip()
            if candidate:
                return candidate
    if isinstance(parsed, str):
        candidate = parsed.strip()
        if candidate:
            return candidate
    return default


async def save_ta_timeframe(timeframe: str | None) -> None:
    pool = await get_postgres_pool()
    normalized = (timeframe or "").strip()
    payload = json.dumps({"timeframe": normalized} if normalized else {})
    await pool.execute(
        """
        INSERT INTO runtime_settings (key, value, updated_at)
        VALUES ('ta_timeframe', $1::jsonb, NOW())
        ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value, updated_at = NOW()
        """,
        payload,
    )


async def load_ta_timeframe(default: str | None = None) -> str | None:
    pool = await get_postgres_pool()
    row = await pool.fetchrow("SELECT value FROM runtime_settings WHERE key = 'ta_timeframe'")
    if not row:
        return default
    value = row["value"]
    if isinstance(value, str):
        try:
            parsed = json.loads(value)
        except json.JSONDecodeError:
            parsed = value
    else:
        parsed = value
    if isinstance(parsed, dict):
        candidate = parsed.get("timeframe") or parsed.get("value")
        if isinstance(candidate, str):
            candidate = candidate.strip()
            if candidate:
                return candidate
    if isinstance(parsed, str):
        candidate = parsed.strip()
        if candidate:
            return candidate
    return default


async def get_prompt_version(version_id: str) -> dict[str, Any] | None:
    pool = await get_postgres_pool()
    row = await pool.fetchrow(
        """
        SELECT id, name, system_prompt, decision_prompt, metadata, created_at
        FROM prompt_versions
        WHERE id = $1
        """,
        version_id,
    )
    if not row:
        return None
    metadata = row["metadata"]
    if isinstance(metadata, str):
        try:
            metadata = json.loads(metadata)
        except json.JSONDecodeError:
            metadata = {}
    return {
        "id": str(row["id"]),
        "name": row["name"],
        "system_prompt": row["system_prompt"],
        "decision_prompt": row["decision_prompt"],
        "metadata": metadata or {},
        "created_at": row["created_at"].isoformat() if row["created_at"] else None,
    }


async def _ensure_schema(pool: asyncpg.Pool) -> None:
    await pool.execute(SCHEMA_SQL)
    await pool.execute(
        """
        ALTER TABLE executed_trades
        ADD COLUMN IF NOT EXISTS timestamp TIMESTAMPTZ NOT NULL DEFAULT NOW(),
        ADD COLUMN IF NOT EXISTS symbol TEXT,
        ADD COLUMN IF NOT EXISTS instrument TEXT,
        ADD COLUMN IF NOT EXISTS size NUMERIC,
        ADD COLUMN IF NOT EXISTS side TEXT,
        ADD COLUMN IF NOT EXISTS price NUMERIC,
        ADD COLUMN IF NOT EXISTS amount NUMERIC,
        ADD COLUMN IF NOT EXISTS llm_reasoning TEXT,
        ADD COLUMN IF NOT EXISTS pnl NUMERIC,
        ADD COLUMN IF NOT EXISTS fee NUMERIC
        """
    )
    await _ensure_equity_primary_key(pool)
    await _ensure_equity_hypertable(pool)
    await pool.execute(
        "ALTER TABLE prompt_runs ADD COLUMN IF NOT EXISTS prompt_version_id UUID"
    )
    await _ensure_executed_trade_id_uuid(pool)


async def _ensure_timescale_extension(pool: asyncpg.Pool) -> None:
    try:
        await pool.execute("CREATE EXTENSION IF NOT EXISTS timescaledb;")
    except asyncpg.PostgresError as exc:  # pragma: no cover - depends on DB perms
        logger.warning("TimescaleDB extension unavailable: %s", exc)


async def _ensure_equity_hypertable(pool: asyncpg.Pool) -> None:
    try:
        await pool.execute(
            "SELECT create_hypertable('equity_history', 'observed_at', if_not_exists => TRUE);"
        )
    except asyncpg.PostgresError as exc:  # pragma: no cover - depends on extension support
        logger.warning("Unable to convert equity_history to hypertable: %s", exc)


async def _ensure_equity_primary_key(pool: asyncpg.Pool) -> None:
    try:
        await pool.execute("ALTER TABLE equity_history DROP CONSTRAINT IF EXISTS equity_history_pkey;")
        await pool.execute("ALTER TABLE equity_history ADD PRIMARY KEY (observed_at, id);")
    except asyncpg.PostgresError as exc:  # pragma: no cover - depends on perms/data
        logger.warning("Unable to enforce equity_history primary key: %s", exc)


async def _ensure_executed_trade_id_uuid(pool: asyncpg.Pool) -> None:
    if not hasattr(pool, "fetchrow"):
        return
    row = await pool.fetchrow(
        """
        SELECT udt_name
        FROM information_schema.columns
        WHERE table_schema = 'public'
          AND table_name = 'executed_trades'
          AND column_name = 'id'
        """
    )
    if not row:
        return
    udt_name = row["udt_name"]
    if udt_name == "uuid":
        return
    if udt_name not in {"int8", "int4", "int2"}:
        logger.warning("executed_trades.id has unexpected type %s; skipping uuid migration", udt_name)
        return
    logger.info("Converting executed_trades.id column from %s to UUID", udt_name)
    await pool.execute("ALTER TABLE executed_trades ALTER COLUMN id DROP DEFAULT")
    await pool.execute(
        """
        ALTER TABLE executed_trades
        ALTER COLUMN id TYPE uuid USING (
            (
                substr(md5(id::text), 1, 8) || '-' ||
                substr(md5(id::text), 9, 4) || '-' ||
                substr(md5(id::text), 13, 4) || '-' ||
                substr(md5(id::text), 17, 4) || '-' ||
                substr(md5(id::text), 21, 12)
            )::uuid
        )
        """
    )
    await pool.execute("DROP SEQUENCE IF EXISTS executed_trades_id_seq")


async def save_candle_settings(
    fetch_limit: int,
    snapshot_candles: int,
    snapshot_htf_candles: int,
) -> None:
    pool = await get_postgres_pool()
    payload = json.dumps(
        {
            "fetch_limit": max(50, int(fetch_limit)),
            "snapshot_candles": max(10, int(snapshot_candles)),
            "snapshot_htf_candles": max(5, int(snapshot_htf_candles)),
        }
    )
    await pool.execute(
        """
        INSERT INTO runtime_settings (key, value, updated_at)
        VALUES ('candle_settings', $1::jsonb, NOW())
        ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value, updated_at = NOW()
        """,
        payload,
    )


async def load_candle_settings() -> dict[str, Any]:
    pool = await get_postgres_pool()
    row = await pool.fetchrow("SELECT value FROM runtime_settings WHERE key = 'candle_settings'")
    if not row:
        return {}
    value = row["value"]
    if isinstance(value, str):
        try:
            parsed = json.loads(value)
        except json.JSONDecodeError:
            return {}
    else:
        parsed = value or {}
    if not isinstance(parsed, dict):
        return {}
    result: dict[str, Any] = {}
    for key, default in [("fetch_limit", 200), ("snapshot_candles", 50), ("snapshot_htf_candles", 25)]:
        if key in parsed:
            try:
                result[key] = max(default // 10, int(parsed[key]))
            except (TypeError, ValueError):
                pass
    return result


__all__ = [
    "close_postgres_pool",
    "fetch_prompt_runs",
    "fetch_prompt_versions",
    "fetch_equity_history",
    "fetch_equity_window",
    "fetch_total_okx_fees",
    "fetch_okx_fees_window",
    "fetch_recent_trades",
    "fetch_trading_pairs",
    "fetch_unreconciled_trades",
    "fetch_unreconciled_by_order_id",
    "get_postgres_pool",
    "get_prompt_version",
    "init_postgres_pool",
    "load_screener_config",
    "load_ta_timeframe",
    "load_guardrails",
    "load_llm_model",
    "load_okx_sub_account",
    "insert_equity_point",
    "insert_executed_trade",
    "insert_prompt_run",
    "insert_prompt_version",
    "update_entry_fee",
    "update_trade_pnl",
    "save_okx_sub_account",
    "save_llm_model",
    "save_guardrails",
    "save_screener_config",
    "set_enabled_trading_pairs",
    "save_ta_timeframe",
    "save_frontend_timezone",
    "load_frontend_timezone",
]
