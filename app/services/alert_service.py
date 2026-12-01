"""Alert service — send notifications through configured channels.

Currently supports Telegram. Additional channels (Slack, Discord, email, etc.)
can be added here without changing any callers; they all use ``send_alert()``.

Configuration (.env):
    TELEGRAM_BOT_TOKEN   — bot token from @BotFather
    TELEGRAM_CHAT_ID     — target chat/channel ID (can be negative for groups)

If credentials are absent the service logs a debug message and returns silently,
consistent with how Postgres/Redis degrade gracefully when unconfigured.
"""

from __future__ import annotations

import asyncio
import logging
from typing import Any

import httpx

from app.core.config import get_settings

logger = logging.getLogger(__name__)

_TELEGRAM_API = "https://api.telegram.org/bot{token}/sendMessage"

# A trade alert is sent once per trade, so one dropped connection used to lose
# it (live 2026-12-01, RIVER open: an httpx error with an empty message, ~0.4s
# into the request).  Transient failures are retried after these waits.
_TELEGRAM_ATTEMPTS = 3
_TELEGRAM_RETRY_WAITS = (1.0, 3.0)
_TELEGRAM_TIMEOUT_SECONDS = 10.0


async def send_alert(text: str, *, parse_mode: str = "HTML") -> bool:
    """Send ``text`` through all configured alert channels.

    Args:
        text:        The message body. Supports HTML tags when using the default
                     ``parse_mode="HTML"`` (e.g. ``<b>bold</b>``, ``<code>…</code>``).
        parse_mode:  Telegram parse mode — ``"HTML"`` or ``"Markdown"``.

    Returns True when the message was delivered, False when a channel is not
    configured or delivery failed.  Never raises, so callers need no try/except.
    """
    return await _send_telegram(text, parse_mode=parse_mode)


# ── Telegram ──────────────────────────────────────────────────────────────────

def _retryable_status(status_code: int) -> bool:
    """429 (rate limit) and 5xx are transient; other 4xx (bad token/chat) are not."""
    return status_code == 429 or status_code >= 500


def _describe_error(exc: BaseException) -> str:
    """``ExcType: message`` — some httpx errors have an empty ``str()``."""
    message = str(exc).strip()
    return f"{type(exc).__name__}: {message}" if message else type(exc).__name__


async def _send_telegram(text: str, *, parse_mode: str = "HTML") -> bool:
    settings = get_settings()
    token = settings.telegram_bot_token
    chat_id = settings.telegram_chat_id

    if not token or not chat_id:
        logger.debug("Alert service: Telegram not configured (TELEGRAM_BOT_TOKEN/TELEGRAM_CHAT_ID missing)")
        return False

    url = _TELEGRAM_API.format(token=token)
    payload: dict[str, Any] = {
        "chat_id": chat_id,
        "text": text,
        "parse_mode": parse_mode,
    }

    for attempt in range(1, _TELEGRAM_ATTEMPTS + 1):
        retry_after: float | None = None
        try:
            async with httpx.AsyncClient(timeout=_TELEGRAM_TIMEOUT_SECONDS) as client:
                resp = await client.post(url, json=payload)
        except Exception as exc:
            reason = _describe_error(exc)
        else:
            if resp.is_success:
                logger.debug(
                    "Alert service: Telegram message sent (%d chars, attempt %d)", len(text), attempt
                )
                return True
            reason = f"HTTP {resp.status_code}: {resp.text[:200]}"
            if not _retryable_status(resp.status_code):
                logger.warning("Alert service: Telegram delivery failed, not retrying (%s)", reason)
                return False
            retry_after = _retry_after_seconds(resp)
        if attempt >= _TELEGRAM_ATTEMPTS:
            logger.warning(
                "Alert service: Telegram delivery failed after %d attempts (%s)", attempt, reason
            )
            return False
        wait = _TELEGRAM_RETRY_WAITS[min(attempt - 1, len(_TELEGRAM_RETRY_WAITS) - 1)]
        if retry_after is not None:
            wait = max(wait, min(retry_after, 30.0))
        logger.warning(
            "Alert service: Telegram attempt %d/%d failed (%s) — retrying in %.0fs",
            attempt, _TELEGRAM_ATTEMPTS, reason, wait,
        )
        await asyncio.sleep(wait)
    return False


def _retry_after_seconds(resp: httpx.Response) -> float | None:
    """Telegram's 429 body carries ``parameters.retry_after`` (seconds)."""
    try:
        value = (resp.json().get("parameters") or {}).get("retry_after")
        return float(value) if value is not None else None
    except Exception:
        return None
