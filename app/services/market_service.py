from __future__ import annotations

import asyncio
import contextlib
import contextvars
import functools
import json
import logging
import math
import re
import secrets
import time
from collections import deque
from datetime import datetime, timezone
from decimal import Decimal
from typing import Any, Callable, Deque, Dict, Iterable, Iterator, Optional

import httpx
import inspect

import pandas as pd
from app.services.backtest.sizing import quantize_contracts
import pandas_ta as ta

from app.core.config import get_settings
from app.db.postgres import (
    fetch_unreconciled_trades,
    fetch_unreconciled_by_order_id,
    fetch_used_fill_ids,
    insert_equity_point,
    insert_executed_trade,
    update_entry_fee,
    update_trade_pnl,
)
from app.lib.volume_profile import value_area
from app.models.trade import ExecutedTrade
from app.services.rate_limiter import SlidingWindowRateLimiter
from app.services.launcher_tp_sl import resolve_launcher_tp_sl, snapshot_equity, strategy_exit_params
from app.services.screener import (
    activity_fetch_symbols,
    build_candidates,
    compute_recent_activity,
    fast_lane_candidates,
    merge_candidates,
    score_universe,
    timeframe_to_ms,
    universe_for_strategy,
)
from app.services import wr_shadow
from app.services.trade_management_rules import (
    StrategyExitParams,
    compute_breakeven_sl,
    compute_far_tp,
    compute_strategy_exit,
    compute_trailing_sl,
    effective_trade_management,
    resolve_tm_params,
    should_ratchet_sl,
)
from app.services.okx_metrics import fetch_funding_history, oi_delta_zscore, zscore_latest
from app.services.okx_sdk_adapter import OkxAccountAdapter, OkxTradeAdapter
from app.services.state_service import StateService
from app.services.strategies import Strategy, StrategyHelpers, StrategySignal, resolve_analysis_block
from app.services.strategies.defaults import merged_config
from app.services.strategies.liquidity_sweep import LiquiditySweepStrategy
from app.services.strategies.mean_reversion import MeanReversionStrategy
from app.services.strategies.spike_continuation import SpikeContinuationStrategy
from app.services.strategies.trend_pullback import TrendPullbackStrategy
from app.services.strategies.vwap_reversion import VWAPReversionStrategy
from app.services.strategies.wick_rejection import WickRejectionStrategy, attach_wr_inputs
from app.services.strategies.wr_momentum import MOMENTUM_MISSING, attach_momentum


def _ensure_httpx_proxies_compat() -> None:
    """Allow legacy 'proxies' kwarg with httpx>=0.28."""

    def _patch(cls: type) -> None:
        if cls is None or getattr(cls, "_tai2_proxies_patched", False):
            return
        try:
            signature = inspect.signature(cls.__init__)
        except (TypeError, ValueError):  # pragma: no cover - CPython internals
            return
        if "proxies" in signature.parameters:
            return
        original_init = cls.__init__

        @functools.wraps(original_init)
        def patched_init(self, *args, proxies=None, **kwargs):
            if proxies is not None:
                if "proxy" in kwargs and kwargs["proxy"] is not None:
                    raise TypeError("Cannot supply both 'proxy' and 'proxies'")
                kwargs["proxy"] = proxies
            return original_init(self, *args, **kwargs)

        cls.__init__ = patched_init  # type: ignore[assignment]
        setattr(cls, "_tai2_proxies_patched", True)

    for attr in ("Client", "AsyncClient"):
        _patch(getattr(httpx, attr, None))


_ensure_httpx_proxies_compat()

try:  # pragma: no cover - import guarded for optional dependency
    import okx.Account as OkxAccount
    import okx.Trade as OkxTrade
    import okx.MarketData as OkxMarket
    import okx.PublicData as OkxPublic
    import okx.TradingData as OkxTrading
    import okx.Funding as OkxFunding
    from okx.websocket.WsPublicAsync import WsPublicAsync
    from okx.websocket.WsPrivateAsync import WsPrivateAsync
except ImportError:  # pragma: no cover
    OkxAccount = None
    OkxTrade = None
    OkxMarket = None
    OkxPublic = None
    OkxTrading = None
    OkxFunding = None
    WsPublicAsync = None
    WsPrivateAsync = None

if WsPublicAsync is not None:  # pragma: no cover - exercised only when dependency installed
    class SafeWsPublicAsync(WsPublicAsync):
        async def stop(self) -> None:  # type: ignore[override]
            if getattr(self, "factory", None) is not None:
                await self.factory.close()
            if getattr(self, "websocket", None):
                try:
                    await self.websocket.close()
                except Exception:
                    logger.debug("Websocket close failed", exc_info=True)
            # intentionally avoid stopping the global event loop

    class SafeWsPrivateAsync(WsPrivateAsync):  # type: ignore[misc]
        """WsPrivateAsync subclass that never stops the shared event loop on close."""

        async def stop(self) -> None:  # type: ignore[override]
            if getattr(self, "factory", None) is not None:
                await self.factory.close()
            if getattr(self, "websocket", None):
                try:
                    await self.websocket.close()
                except Exception:
                    logger.debug("Private WS close failed", exc_info=True)
            # intentionally avoid stopping the global event loop


else:  # pragma: no cover - optional dependency
    SafeWsPublicAsync = None
    SafeWsPrivateAsync = None

logger = logging.getLogger(__name__)
logger.setLevel(logging.DEBUG)
PUBLIC_WS_URL = "wss://ws.okx.com:8443/ws/v5/public"
PRIVATE_WS_URL_LIVE = "wss://ws.okx.com:8443/ws/v5/private"
PRIVATE_WS_URL_DEMO = "wss://wspap.okx.com:8443/ws/v5/private?brokerId=9999"
STABLE_CURRENCIES = {"USD", "USDT", "USDC", "USDK", "DAI"}
FUNDING_ACCOUNT_TYPE = "6"
TRADING_ACCOUNT_TYPE = "18"
INSUFFICIENT_MARGIN_CODES = {"59300"}
ORDER_INSUFFICIENT_MARGIN_CODES = {"51008"}

# Client-order-id prefixes emitted by ``_generate_client_order_id`` across the
# entry/close/trade-management helpers.  ``_generate_client_order_id`` strips
# every non-alphanumeric character from the prefix, so the *effective* prefixes
# are the sanitized forms below (e.g. "tm-p" -> "tmp", "cmtr-c" -> "cmtrc").
# The fill reconciler matches fills against these to tell bot-owned fills apart
# from manually-placed ones.
# OKX gives the order a TP/SL (or other) algo triggers the client id "O" + digits.
_ALGO_TRIGGERED_CLORDID_RE = re.compile(r"O\d+")

BOT_CLIENT_ORDER_PREFIXES: tuple[str, ...] = (
    "tai2",
    "gov",
    "shot",
    "skim",
    "tmp",
    "tmt",
    "tmr",
    "tmm",
    "cmtrc",
    "cmtre",
    "altrc",
    "altre",
)


def _sanitize_client_order_prefix(prefix: str) -> str:
    """Return the alphanumeric-only form of *prefix* (mirrors the generator)."""
    return "".join(ch for ch in (prefix or "") if ch.isalnum())


# Set while a wick_rejection trigger fetch runs (vol refresh, 1H refresh, 1m
# candles): ``_acquire_candle_slot`` then serves it from the trigger's own
# candle pool, so the entry never queues behind the snapshot poller.  Tasks
# created inside inherit it (asyncio copies the context).
_WR_CANDLE_PRIORITY: contextvars.ContextVar[bool] = contextvars.ContextVar(
    "wr_candle_priority", default=False
)


@contextlib.contextmanager
def _wr_candle_priority() -> Iterator[None]:
    token = _WR_CANDLE_PRIORITY.set(True)
    try:
        yield
    finally:
        _WR_CANDLE_PRIORITY.reset(token)


class MarketService:
    """Streams OKX market data and publishes normalized snapshots to Redis."""

    _TIMEFRAME_CHOICES = {
        "15m": "15m",
        "1h": "1H",
        "4h": "4H",
        "1d": "1D",
    }
    # Maps each base bar to (higher-TF bar, candle limit).
    # 200 candles gives enough history for EMA_50 and EMA_200 on any HTF.
    # OKX allows up to 300 candles per request.
    _HTF_MAP: dict[str, tuple[str, int]] = {
        "15m": ("1H",  200),
        "1H":  ("4H",  200),
        "4H":  ("1D",  200),
        "1D":  ("",     0),
    }
    SUPPORTED_TIMEFRAMES = set(_TIMEFRAME_CHOICES.values())
    DEFAULT_TIMEFRAME = "4H"
    ISOLATED_WALLET_BOOTSTRAP_PCT = 0.25
    # OKX will reject a new isolated-mode order with 51008 when the required
    # initial margin is below its internal floor.  Block such trades pre-emptively.
    # 5 USDT is a more realistic minimum that prevents pointless downsize retries
    # when the tier-based dynamic floor is unavailable.
    OKX_ISOLATED_BOOT_MIN_NOTIONAL_USD = 5.0
    # After exhausting all 51008 retries for a bootstrap order, block further
    # attempts for this many seconds so we stop hammering OKX.
    BOOTSTRAP_BLOCK_SECONDS = 3600  # 1 hour
    PROTECTION_ERROR_CODES = {
        "51047",
        "51048",
        "51049",
        "51050",
        "51051",
        "51052",
    }
    PROTECTION_MIN_OFFSET_RATIO = 0.001  # 0.1% of entry price
    TIER_CACHE_TTL_SECONDS = 600
    # Number of independent MarketAPI instances used as a pool for candle
    # fetches. Each httpx.Client is NOT thread-safe, so each pool member is
    # guarded by its own asyncio.Semaphore(1); up to this many candle calls
    # run concurrently without any one client being driven from two threads
    # at once. Sized to comfortably cover the typical snapshot fan-out
    # (symbols × 2 candle endpoints) so the 15s per-call timeout is never
    # spent waiting for a free slot.
    CANDLE_CLIENT_POOL_SIZE = 8
    # Separate candle clients reserved for the wick_rejection trigger (vol
    # refresh, 1H refresh and 1m candles seconds before the close).  Sharing
    # the main pool, those calls queued behind the poller for 30-40s.
    WR_CANDLE_CLIENT_POOL_SIZE = 4
    # OKX allows 40 /market/candles requests per 2s per IP.  Both candle pools
    # (12 clients) firing at once went far over it: the WR vol refresh at
    # H:58:30 (~160 activity fetches) on top of the poller drew ~30 "50011
    # Too Many Requests" per hour, and a coin whose activity fetch was
    # rejected was scored on 24h features (could miss the vol list).  Every
    # candle request now waits for a slot under this cap, the trigger's first.
    CANDLE_RATE_LIMIT_CALLS = 36
    CANDLE_RATE_LIMIT_PERIOD_SECONDS = 2.0
    # A rejected or empty candle fetch for the wick_rejection trigger is
    # retried (not after a timeout: 15s already runs past the close).  OKX
    # answers a rate-limited request with an error code and empty data, which
    # used to read as "no candles" (wake profile "avg 1m range unknown").
    WR_CANDLE_RETRIES = 2
    WR_CANDLE_RETRY_DELAY_SECONDS = 0.4
    # Fill reconciler: an entry row may be written this long after a close
    # fill and still be settled by it (the row lands just after its order).
    RECONCILE_ENTRY_TS_TOLERANCE_SECONDS = 5.0
    # Pool size for the long/short-ratio TradingDataAPI clients. The L/S ratio
    # endpoint is fetched once per symbol per refresh (concurrently across
    # symbols), so a smaller pool than candles suffices; 4 keeps latency low
    # without over-allocating httpx connections.
    LS_RATIO_CLIENT_POOL_SIZE = 4
    LONG_SHORT_RATIO_FAILURE_BACKOFF_SECONDS = 60.0
    # httpx.Client default read timeout is 5s, which is too short for some
    # OKX endpoints (candles for obscure symbols, fills-history, long/short
    # ratio). Set a generous read timeout on every OKX client so our outer
    # asyncio.wait_for (15s for candles, 10s for L/S ratio) is the actual
    # ceiling and slow-but-completing responses aren't killed prematurely.
    # 20s read / 10s connect covers the slowest observed OKX responses while
    # still bounding a hung connection.
    OKX_CLIENT_TIMEOUT = httpx.Timeout(timeout=20.0, connect=10.0)
    # Footprint chart: sliding-window price-level volume profile.
    # Window: how far back (seconds) to include trades in the profile.
    # Bucket ticks: number of instrument tick_size units per price bucket
    # (100 ticks ≈ $10 for BTC, $1 for ETH — produces ~30–60 buckets in a
    # typical 15-minute range, which is concise enough to send to the LLM).
    FOOTPRINT_WINDOW_SECONDS: int = 900   # 15-minute sliding window
    FOOTPRINT_BUCKET_TICKS: int = 100     # bucket width = tick_size × 100

    # Volume-profile (value-area) derived from OHLCV for the strategy filters.
    # `value_area_bins` buckets the window; `value_area_pct` is the classic
    # 70 % value-area volume share. Kept small so short intraday windows
    # still produce a meaningful profile, matching `app/lib/volume_profile`.
    value_area_bins: int = 50
    value_area_pct: float = 0.70

    # Funding-rate and open-interest history buffers for rolling z-score.
    # Funding settles every 8 h on OKX; 90 entries ≈ 30 days.
    # OI is fetched every poll cycle (default 180 s); 480 entries ≈ 24 h.
    FUNDING_HISTORY_MAXLEN: int = 90
    OI_HISTORY_MAXLEN: int = 480

    def __init__(
        self,
        *,
        state_service: StateService,
        symbol: str = "BTC-USDT-SWAP",
        symbols: list[str] | None = None,
        sub_account: str | None = None,
        sub_account_use_master: bool = False,
        okx_flag: str | int | None = None,
        account_api: Any | None = None,
        market_api: Any | None = None,
        public_api: Any | None = None,
        trading_api: Any | None = None,
        trade_api: Any | None = None,
        funding_api: Any | None = None,
        websocket_factory: Callable[[str], WsPublicAsync] | None = None,
        enable_websocket: bool = True,
        log_sink: Callable[[str], None] | None = None,
        ohlc_bar: str | None = None,
    ) -> None:
        """Configure in-memory caches, API clients, and symbol set for a service run."""
        self.settings = get_settings()
        self.symbols = self._normalize_symbols(symbols) or [symbol]
        self.symbol = self.symbols[0]
        self._sub_account = (sub_account or self.settings.okx_sub_account or "").strip() or None
        self._sub_account_use_master = bool(sub_account_use_master)
        self._okx_flag = self._normalize_okx_flag(okx_flag or self.settings.okx_api_flag)
        self.state_service = state_service
        self._account_api = account_api or self._build_account_api()
        self._market_api = market_api or self._build_market_api()
        self._market_api_prod: Any | None = (
            OkxMarket.MarketAPI(flag="0") if OkxMarket and self._okx_flag != "0" else None
        )
        if self._market_api_prod is not None:
            self._apply_client_timeout(self._market_api_prod)
        self._public_api = public_api or self._build_public_api()
        self._trading_api = trading_api or self._build_trading_api()
        self._trade_api = trade_api or self._build_trade_api()
        self._funding_api = funding_api or self._build_funding_api()
        # Per-client serializing semaphores. python-okx's OkxClient extends
        # httpx.Client with http2=True, and httpx.Client is NOT thread-safe:
        # its HTTP/2 connection pool keeps a deque that is iterated on every
        # request. Driving one client from multiple asyncio.to_thread workers
        # concurrently raises "deque mutated during iteration" and corrupts
        # HTTP/2 stream state ("ConnectionTerminated error_code:9"). Each
        # shared client therefore gets a Semaphore(1) so only one thread
        # drives it at a time. Cross-client calls (ticker vs candles vs
        # orderbook) still run in parallel.
        self._account_api_sem = asyncio.Semaphore(1)
        self._market_api_sem = asyncio.Semaphore(1)
        self._market_api_prod_sem = asyncio.Semaphore(1)
        self._public_api_sem = asyncio.Semaphore(1)
        self._trading_api_sem = asyncio.Semaphore(1)
        self._trade_api_sem = asyncio.Semaphore(1)
        self._funding_api_sem = asyncio.Semaphore(1)
        # Candle fetch pool: a set of independent MarketAPI instances, each
        # guarded by its own Semaphore(1). This lets N candle calls run in
        # parallel (one per pool member) without any single httpx.Client
        # being driven from two threads at once — restoring the throughput
        # the per-client Semaphore(1) on the shared candle client removed.
        # See CANDLE_CLIENT_POOL_SIZE and _build_candle_pool.
        self._candle_pool: list[tuple[Any, asyncio.Semaphore]] = self._build_candle_pool()
        self._wr_candle_pool: list[tuple[Any, asyncio.Semaphore]] = self._build_candle_pool(
            self.WR_CANDLE_CLIENT_POOL_SIZE
        )
        # Shared by both pools (one IP); WR trigger fetches have priority.
        self._candle_rate_limiter = SlidingWindowRateLimiter(
            self.CANDLE_RATE_LIMIT_CALLS, self.CANDLE_RATE_LIMIT_PERIOD_SECONDS
        )
        # Long/short-ratio fetch pool: same pattern as the candle pool but
        # for TradingDataAPI clients, so the per-symbol L/S ratio calls
        # fetched concurrently each refresh don't serialize behind a single
        # shared _trading_api client and time out at the 10s wait_for.
        # See LS_RATIO_CLIENT_POOL_SIZE and _build_ls_ratio_pool.
        self._ls_ratio_pool: list[tuple[Any, asyncio.Semaphore]] = self._build_ls_ratio_pool()
        default_ws_class = SafeWsPublicAsync or WsPublicAsync
        self._websocket_factory = websocket_factory or default_ws_class
        self._enable_websocket = enable_websocket
        self._poller_task: Optional[asyncio.Task] = None
        self._ws_task: Optional[asyncio.Task] = None
        self._ws_client: Optional[WsPublicAsync] = None
        self._ws_private_task: Optional[asyncio.Task] = None
        self._ws_private_client: Any = None  # SafeWsPrivateAsync when connected
        self._latest_positions_raw: list[dict[str, Any]] | None = None
        self._latest_account_raw: list[Any] | None = None
        # Cache of the most-recent successful REST account balance fetch.
        # Used as a fallback when the live refresh returns empty (e.g. during
        # temporary OKX API auth glitches while the private WS is also down).
        self._last_known_account_balance: dict[str, Any] | None = None
        # Last full snapshot; used by _patch_and_publish_snapshot to avoid a
        # full REST round-trip when the private WS delivers fresh account/position data.
        self._last_full_snapshot: dict[str, Any] | None = None
        self._private_ws_patch_pending: bool = False
        self._latest_order_book: dict[str, dict[str, Any]] = {}
        self._latest_depth_metrics: dict[str, list[float]] = {}
        self._latest_ticker: dict[str, dict[str, Any]] = {}
        self._latest_funding: dict[str, dict[str, Any]] = {}
        self._latest_open_interest: dict[str, dict[str, Any]] = {}
        self._latest_liquidations: dict[str, list[dict[str, Any]]] = {}
        self._latest_ohlcv: dict[str, list[list[Any]]] = {}
        self._latest_ohlcv_htf: dict[str, list[list[Any]]] = {}
        # Per-timeframe OHLCV cache for per-strategy analysis timeframes,
        # keyed by (symbol, bar) → candles.  Separate from the global
        # LTF/HTF caches above so the snapshot's ``timeframes`` map is
        # computed independently of the global execution timeframe.
        self._latest_ohlcv_tf: dict[tuple[str, str], list[list[Any]]] = {}
        self._latest_long_short_ratio: dict[str, dict[str, Any]] = {}
        self._last_long_short_fetch: dict[str, float] = {}
        self._long_short_ratio_backoff_until: dict[str, float] = {}
        self._trade_buffers: dict[str, Deque[dict[str, float]]] = {}
        # Footprint chart: per-symbol deque of timestamped, price-tagged trades.
        # Populated alongside _trade_buffers in _handle_ws_message.
        # Each entry: {"ts": float (epoch s), "px": float, "vol": float, "side": float}
        self._footprint_buffers: dict[str, Deque[dict[str, float]]] = {}
        # Phase 0d: per-symbol rolling histories for funding_z / oi_zscore.
        # Funding history: list of floats (oldest-first), max FUNDING_HISTORY_MAXLEN.
        # OI history: list of floats (oldest-first), max OI_HISTORY_MAXLEN.
        self._funding_history: dict[str, list[float]] = {}
        self._oi_history: dict[str, list[float]] = {}
        self._decision_state: dict[str, dict[str, Any]] = {}
        self._recent_trades: dict[str, Deque[float]] = {}
        self._position_activity: dict[str, float] = {}
        self._position_protection: dict[str, dict[str, Any]] = {}
        self._protection_sync_ts: dict[str, float] = {}
        self._execution_feedback: Deque[dict[str, Any]] = deque(maxlen=50)
        # Fill-reconciliation dedup: fill ids already reported as manual (skipped).
        # The reconciler re-fetches the same trailing window of fills every run,
        # so without this the identical manual fills would be re-logged on every
        # tick (~every 2.5 min) and flood the log.  Bounded FIFO (deque + set kept
        # in sync) so memory stays flat; a fill evicted from the set is simply
        # re-logged once more.
        self._reconciled_manual_fill_ids: Deque[str] = deque()
        self._reconciled_manual_fill_id_set: set[str] = set()
        self._reconciled_manual_fill_id_limit = 2000
        self._latest_execution_limits: dict[str, dict[str, Any]] = {}
        self._last_margin_guidance: dict[str, dict[str, Any]] = {}
        self._isolated_leverage_cache: dict[str, float] = {}
        # Account position mode learned from set-leverage: True once OKX
        # rejects posSide="net" and accepts a directional one (hedge mode).
        # Positions only reveal it while one is open, so without this every
        # first entry on a symbol paid a rejected "net" call first.
        self._account_hedge_mode: bool | None = None
        self._leverage_complement_tasks: set[asyncio.Task[Any]] = set()
        # wick_rejection tp_order_mode "limit": resting reduce-only TP orders
        # (symbol -> {ord_id, cl_ord_id, px}) and their placement/cleanup tasks.
        self._tp_limit_orders: dict[str, dict[str, Any]] = {}
        self._tp_limit_tasks: set[asyncio.Task[Any]] = set()
        self._missing_isolated_wallet_symbols: set[str] = set()
        self._position_tiers: dict[str, dict[str, Any]] = {}
        self._subscribed_symbols: set[str] = set()
        # wick_rejection momentum mode (plan §3.8): per-symbol public trade
        # tape recorded only during the trigger's watch window.  ``_ws_epoch``
        # changes on every public websocket (re)connect/disconnect so a tape
        # that spans one is detected as having a gap.
        self._ws_epoch: int = 0
        self._wr_tape: dict[str, Deque[dict[str, Any]]] = {}
        self._wr_tape_symbols: set[str] = set()
        self._wr_tape_keep_ms: float = 420_000.0
        self._wr_tape_meta: dict[str, Any] = {}
        self._available_symbols: list[str] = []
        self._instrument_specs: dict[str, dict[str, float]] = {}
        self._poll_interval = max(1, self.settings.poll_interval)
        self._ohlcv_fetch_limit: int = 200
        self._ohlc_bar = self._normalize_bar(ohlc_bar)
        self._log_sink = log_sink or (lambda msg: None)
        self._ws_debug_interval = max(5.0, float(self._poll_interval))
        self._ws_last_debug: Dict[str, float] = {}
        self._wait_for_tp_sl = False
        self._flip_llm_decision = False
        # Symbol screener state
        self._screener_config: dict[str, Any] = {}
        self._screener_last_run: float = 0.0
        self._screener_selected_symbols: list[str] = []
        # Dual-universe lists (soft overlap allowed).
        # SC = expansion/momentum; MR = chop/mean-reversion.
        self._screener_sc_symbols: list[str] = []
        self._screener_mr_symbols: list[str] = []
        # Vol universe (speed-ranked, wick_rejection plan §3.5).
        self._screener_vol_symbols: list[str] = []
        # Vol list rescored shortly before the hourly close by the WR trigger
        # (``refresh_wr_vol_list``): {"hour_ts", "symbols", "at"}.  It stands
        # for the rest of that hour, even if the hourly screener runs again.
        self._wr_vol_refresh: dict[str, Any] | None = None
        # Rolling 24h volume history for spike detection (symbol → deque of vol samples).
        self._screener_vol_history: dict[str, deque] = {}
        # Rolling short-window PRICE history for fast-lane discovery
        # (symbol → deque of (ts_epoch_seconds, last_price)).  Populated from
        # the all-SWAP ticker fetch the screener already performs, so the lane
        # costs no additional REST calls.  See ``fast_lane_candidates``.
        # Deque length is derived per-run from ``fast_move_window_minutes`` and
        # the poll cadence (see ``_record_screener_price_samples``).
        self._screener_price_history: dict[str, deque] = {}
        # Recent-activity cache: (symbol, bar) → (fetched_at_epoch, features).
        # Avoids refetching short-window candles on every force=True scheduler
        # tick.  Keyed by bar too so changing activity_timeframe cannot serve
        # stale candles from the previous timeframe.
        self._screener_activity_cache: dict[
            tuple[str, str], tuple[float, dict[str, Any]]
        ] = {}
        # Short-window candle cache for the activity fetch: bar → symbol → rows.
        # Nested per bar because ``_fetch_ohlcv_bar`` keys its cache by symbol.
        self._screener_activity_candles: dict[str, dict[str, list[list[Any]]]] = {}
        self._reconcile_task: Optional[asyncio.Task] = None
        self._positions_refresh_task: Optional[asyncio.Task] = None
        self._positions_refresh_interval: int = 10  # seconds between fast position/equity refreshes
        # Notional (USD) reserved for in-flight orders, keyed by symbol.
        # Concurrent handle_llm_decision coroutines deduct these before sizing
        # so they never collectively over-commit the same USDT pool.
        self._pending_notional: dict[str, float] = {}
        # Symbols whose bootstrap (first isolated-wallet seed) has exhausted all
        # 51008 retries.  Mapped to the epoch time the block was set.  Cleared
        # automatically after BOOTSTRAP_BLOCK_SECONDS so the bot can retry later.
        self._bootstrap_blocked: dict[str, float] = {}
        self._wake_poll: asyncio.Event = asyncio.Event()
        self._strategy_config: dict[str, Any] = {}
        self._footprint_config: dict[str, Any] = {}
        self._skimming_triggered: set[str] = set()
        # Shotgun strategy: equity baseline captured at each prompt run.
        # _check_shotgun() compares current equity against this anchor and
        # closes all (or only losing) positions when a TP/SL threshold is hit.
        self._shotgun_baseline_equity: float | None = None
        self._shotgun_fired: bool = False
        self._shotgun_closing: set[str] = set()  # symbols with in-flight Shotgun close orders
        # Protector strategy: tracks symbols whose SL update task is in-flight
        # so concurrent refresh ticks don't spawn duplicate amendment tasks.
        self._protector_updating: set[str] = set()
        # Trade management (breakeven / partial TP / time stop / re-entry cooldown).
        # Keyed by symbol.  Tracks per-position lifecycle state for launcher trades.
        self._trade_mgmt_state: dict[str, dict[str, Any]] = {}
        self._trade_mgmt_partial_closing: set[str] = set()
        self._trade_mgmt_time_closing: set[str] = set()
        self._trade_mgmt_be_updating: set[str] = set()
        self._trade_mgmt_trailing_updating: set[str] = set()
        self._trade_mgmt_regime_closing: set[str] = set()
        self._trade_mgmt_rollover_closing: set[str] = set()
        # (symbol, strategy) -> (cache key, closed-candle block) for the
        # strategy exits (_closed_exit_block).
        self._closed_exit_block_cache: dict[tuple[str, str], tuple[tuple, dict[str, Any]]] = {}
        self._reentry_cooldown_until: dict[str, float] = {}
        # wick_rejection shadow re-entries pending for this hour (log only).
        self._wr_shadow_pending: dict[str, dict[str, Any]] = {}
        # Add-on shadow (log only): open WR positions with their add-on limit.
        self._wr_addon_pending: dict[str, dict[str, Any]] = {}
        # Debounce state: consecutive polls where the whole positions list was
        # empty (transient OKX API/WS hiccup) — used to avoid wiping all
        # trade-mgmt state on a single empty snapshot.
        self._trade_mgmt_empty_polls: int = 0
        # Per-symbol consecutive polls where a tracked symbol was absent from a
        # non-empty positions list.  Cleared only after the absence persists.
        self._trade_mgmt_absent_polls: dict[str, int] = {}
        # Throttle for exchange-side protection probes (avoids re-querying the
        # algo-orders endpoint every tick for a genuinely manual position).
        self._trade_mgmt_exchange_probe_at: dict[str, float] = {}
        # Commutator strategy: when a position's loss hits the configured threshold,
        # close it and open the reversed side.  Tracks flips per position lifecycle
        # (counts are cleared automatically when the symbol leaves open positions).
        self._commutator_flip_counts: dict[str, int] = {}
        self._commutator_flipping: set[str] = set()
        # Alternator strategy: oscillate between long/short on profit/loss thresholds.
        # Mutually exclusive with Skimming and Commutator.
        self._alternator_flip_counts: dict[str, int] = {}
        self._alternator_flipping: set[str] = set()
        self._alternator_riding: set[str] = set()
        # Trailing-reverse state: track peak PnL once threshold is crossed.
        self._alternator_above_threshold: set[str] = set()
        self._alternator_peak_pnl_pct: dict[str, float] = {}
        self._alternator_peak_pnl_usd: dict[str, float] = {}
        # Trailing close state: track peak PnL for flat-close on pullback.
        self._alternator_close_above_threshold: set[str] = set()
        self._alternator_close_peak_pnl_pct: dict[str, float] = {}
        self._alternator_close_peak_pnl_usd: dict[str, float] = {}
        self._alternator_ws_check_pending: bool = False
        # Continuous LLM supervision (optional, controlled by alternator config).
        # The LLMService instance is injected after construction via set_llm_service().
        self._llm_service: Any = None
        self._llm_mandate: dict[str, dict[str, Any]] = {}  # per-symbol active mandate
        self._llm_supervision_running: set[str] = set()  # prevents concurrent calls
        # Launcher: rule-based entry/exit + optional LLM trade filter.
        # Stored separately from _strategy_config (lives in runtime_config["launcher"]).
        self._launcher_config: dict[str, Any] = {}
        self._guardrails_config: dict[str, Any] = {}
        self._notifications_config: dict[str, Any] = {}
        # Tracks when the bot itself recorded a close (is_close=True) so the WS
        # pos=0 handler can skip a duplicate notification for the same symbol.
        self._last_bot_close_recorded: dict[str, float] = {}
        # _launcher_entering: per-(strategy, symbol) in-flight entry guard.
        #   key → f"{strategy_name}:{symbol}"
        self._launcher_entering: set[str] = set()
        # _launcher_in_position: per-(strategy, symbol) position tracking.
        #   key → f"{strategy_name}:{symbol}"
        #   value → {"side": "long"|"short", "pos_side": str|None, "strategy": str}
        self._launcher_in_position: dict[str, dict[str, Any]] = {}
        # key → time before which _check_launcher won't re-ask OKX whether a
        # position missing from the cached list is still open.
        self._launcher_prune_recheck_after: dict[str, float] = {}
        # Scheduling state (launcher_only mode).
        self._launcher_last_entry_check: float = 0.0
        # on_close mode: symbols that just had a Launcher-close accepted.
        self._launcher_trigger_symbols: set[str] = set()
        # on_close mode: were there any open positions on the previous tick?
        self._launcher_had_positions: bool = False
        # Strategy registry: pluggable signal evaluators.
        # Each strategy reads from config["strategies"][<strategy_name>].
        # All enabled strategies run concurrently — multiple can fire on the
        # same symbol at the same time, each opening its own position.
        self._strategies: list[Strategy] = [
            MeanReversionStrategy(),
            SpikeContinuationStrategy(),
            LiquiditySweepStrategy(),
            VWAPReversionStrategy(),
            TrendPullbackStrategy(),
            WickRejectionStrategy(),
        ]
        self._debug_captures: list[list[str]] = []
        self._strategy_helpers = StrategyHelpers(
            extract_float=self._extract_float,
            emit_debug=self._emit_debug,
            get_last_price=self.get_last_price,
            compute_footprint=self._compute_footprint,
        )

    async def start(self) -> None:
        """Launch the market snapshot poller and websocket consumers if not already running."""
        if self._poller_task:
            return
        await self._hydrate_cached_annotations()
        await self._rehydrate_open_positions()
        if self._enable_websocket:
            self._ws_task = asyncio.create_task(self._run_public_ws(), name="okx-ws")
            self._ws_private_task = asyncio.create_task(self._run_private_ws(), name="okx-ws-private")
        self._poller_task = asyncio.create_task(self._poll_loop(), name="okx-market-poller")
        self._positions_refresh_task = asyncio.create_task(
            self._positions_refresh_loop(), name="okx-positions-refresh"
        )
        # Phase 0d: backfill 30-day funding-rate history in the background so
        # funding_z is available from the very first poll cycle.
        asyncio.create_task(self._seed_funding_history(), name="okx-funding-history-seed")
        logger.info("MarketService started for %s", ", ".join(self.symbols))

    async def stop(self) -> None:
        """Cancel background tasks, tear down websockets, and reset runtime bookkeeping."""
        if self._poller_task:
            self._poller_task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await self._poller_task
            self._poller_task = None
        if self._reconcile_task:
            self._reconcile_task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await self._reconcile_task
            self._reconcile_task = None
        if self._ws_task:
            self._ws_task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await self._ws_task
            self._ws_task = None
        if self._ws_client:
            await self._ws_client.stop()
            self._ws_client = None
            self._subscribed_symbols.clear()
        if self._ws_private_task:
            self._ws_private_task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await self._ws_private_task
            self._ws_private_task = None
        if self._ws_private_client:
            await self._ws_private_client.stop()
            self._ws_private_client = None
        if self._positions_refresh_task:
            self._positions_refresh_task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await self._positions_refresh_task
            self._positions_refresh_task = None
        logger.info("MarketService stopped for %s", ", ".join(self.symbols))

    async def _seed_funding_history(self) -> None:
        """Backfill per-symbol funding-rate history from OKX on startup.

        Fetches up to ``FUNDING_HISTORY_MAXLEN`` historical rates (≈ 30 days at
        OKX's 8-hour settlement cadence) for every tracked symbol so that
        ``funding_z`` is meaningful from the first poll cycle.  Runs as a
        fire-and-forget background task; failures are logged but do not block
        the main poller.
        """
        for symbol in list(self.symbols):
            try:
                rates = await fetch_funding_history(symbol, limit=self.FUNDING_HISTORY_MAXLEN)
                if rates:
                    self._funding_history[symbol] = rates[-self.FUNDING_HISTORY_MAXLEN :]
                    logger.debug(
                        "Seeded %d funding-rate history entries for %s", len(rates), symbol
                    )
            except asyncio.CancelledError:
                raise
            except Exception as exc:  # pragma: no cover - best-effort background task
                logger.warning("Funding history seed failed for %s: %s", symbol, exc)

    async def _poll_loop(self) -> None:
        """Continuously refresh state snapshots on a fixed interval until cancelled."""
        loop_count = 0
        while True:
            interval = max(1, self._poll_interval)
            try:
                await self.refresh_snapshot(reason="poller")
            except asyncio.CancelledError:
                raise
            except Exception as exc:  # pragma: no cover - defensive logging
                logger.exception("Failed to refresh market snapshot: %s", exc)
            loop_count += 1
            # Run fill reconciliation every other poll to keep realized PnL up-to-date
            # without hammering the REST endpoint on every tick.
            if loop_count % 2 == 0 and self.settings.database_url:
                try:
                    await self._reconcile_fills()
                except asyncio.CancelledError:
                    raise
                except Exception as exc:  # pragma: no cover - best-effort
                    logger.warning("Fill reconciliation error: %s", exc)
            # Sleep for the configured interval, but allow set_poll_interval() to
            # interrupt the wait immediately so the new cadence kicks in right away.
            try:
                await asyncio.wait_for(self._wake_poll.wait(), timeout=interval)
                self._wake_poll.clear()
            except asyncio.TimeoutError:
                pass

    async def _run_public_ws(self) -> None:
        """Subscribe to public OKX feeds and stream updates into the in-memory caches.

        Runs a reconnect loop with exponential backoff so transient network errors
        and OKX server-side disconnects do not permanently stop the feed.
        """
        client_factory = self._websocket_factory or WsPublicAsync
        if client_factory is None:
            logger.warning("python-okx websocket modules not available; skipping public WS")
            return
        delay = 5.0
        while True:
            try:
                self._ws_client = client_factory(PUBLIC_WS_URL)
                await self._ws_client.connect()
                channels = self._build_channel_args(self.symbols)
                await self._ws_client.subscribe(channels, self._handle_ws_message)
                self._subscribed_symbols = set(self.symbols)
                self._ws_epoch += 1
                delay = 5.0  # reset backoff on successful connect
                logger.info("Public WS connected and subscribed to %s", list(self._subscribed_symbols))

                # OKX requires an application-level "ping" every ≤25 s or the
                # server closes the connection.  Run a concurrent ping task.
                async def _ping_loop(client: Any) -> None:
                    while True:
                        await asyncio.sleep(20)
                        try:
                            await client.websocket.send("ping")
                        except Exception:
                            break

                ping_task = asyncio.create_task(_ping_loop(self._ws_client))
                try:
                    await self._ws_client.consume()
                finally:
                    ping_task.cancel()
                    with contextlib.suppress(asyncio.CancelledError):
                        await ping_task
                    await self._ws_client.stop()
                    self._ws_client = None
                    self._subscribed_symbols.clear()
                    self._ws_epoch += 1

                logger.warning("Public WS consume() returned; reconnecting in %.0fs", delay)
            except asyncio.CancelledError:
                logger.info("Public WS task cancelled")
                return
            except Exception as exc:
                logger.warning("Public WS error (%s); reconnecting in %.0fs", exc, delay)
                if self._ws_client is not None:
                    try:
                        await self._ws_client.stop()
                    except Exception:
                        pass
                    self._ws_client = None
                    self._subscribed_symbols.clear()
                    self._ws_epoch += 1

            await asyncio.sleep(delay)
            delay = min(delay * 2, 120.0)  # cap at 2 minutes

    async def _run_private_ws(self) -> None:
        """Authenticate and subscribe to private OKX feeds (account, positions).

        Runs a reconnect loop with exponential backoff so transient network errors
        and OKX server-side disconnects do not permanently stop the feed.
        """
        WsPrivateClass = SafeWsPrivateAsync if SafeWsPrivateAsync is not None else None  # type: ignore[name-defined]
        if WsPrivateClass is None:
            logger.warning("WsPrivateAsync not available; private WS stream disabled")
            return
        if not (
            self.settings.okx_api_key
            and self.settings.okx_secret_key
            and self.settings.okx_passphrase
        ):
            logger.warning("OKX credentials missing; private WS stream disabled")
            return
        url = PRIVATE_WS_URL_DEMO if str(self._okx_flag) == "1" else PRIVATE_WS_URL_LIVE
        delay = 5.0
        while True:
            try:
                logger.info("Private WS connecting to %s", url)
                self._ws_private_client = WsPrivateClass(
                    apiKey=self.settings.okx_api_key,
                    passphrase=self.settings.okx_passphrase,
                    secretKey=self.settings.okx_secret_key,
                    url=url,
                    useServerTime=False,
                )
                await self._ws_private_client.connect()
                channels = [
                    {"channel": "account"},
                    {"channel": "positions", "instType": "SWAP"},
                ]
                # subscribe() performs login + 5 s wait + channel subscription internally
                await self._ws_private_client.subscribe(channels, self._handle_private_ws_message)
                delay = 5.0  # reset backoff on successful connect
                logger.info("Private WS connected and subscribed")

                # OKX requires an application-level "ping" every ≤25 s.
                async def _ping_loop_priv(client: Any) -> None:
                    while True:
                        await asyncio.sleep(20)
                        try:
                            await client.websocket.send("ping")
                        except Exception:
                            break

                ping_task = asyncio.create_task(_ping_loop_priv(self._ws_private_client))
                try:
                    await self._ws_private_client.consume()
                finally:
                    ping_task.cancel()
                    with contextlib.suppress(asyncio.CancelledError):
                        await ping_task
                    await self._ws_private_client.stop()
                    self._ws_private_client = None
                    self._latest_positions_raw = None
                    self._latest_account_raw = None

                logger.warning("Private WS consume() returned; reconnecting in %.0fs", delay)
            except asyncio.CancelledError:
                logger.info("Private WS task cancelled")
                return
            except Exception as exc:
                logger.warning("Private WS error (%s); reconnecting in %.0fs", exc, delay)
                if self._ws_private_client is not None:
                    try:
                        await self._ws_private_client.stop()
                    except Exception:
                        pass
                    self._ws_private_client = None
                    self._latest_positions_raw = None
                    self._latest_account_raw = None

            await asyncio.sleep(delay)
            delay = min(delay * 2, 120.0)  # cap at 2 minutes

    def _handle_private_ws_message(self, message: Any) -> None:
        """Route private WS frames into positions and account balance caches."""
        if isinstance(message, (bytes, bytearray)):
            try:
                message = message.decode()
            except Exception:  # pragma: no cover - defensive decoding
                return
        if isinstance(message, str):
            if message == "pong":  # OKX keepalive response — discard
                return
            try:
                message = json.loads(message)
            except json.JSONDecodeError:
                return
        if not isinstance(message, dict):
            return
        # Skip control frames: login acknowledgements, subscribe confirmations, pings.
        if message.get("event"):
            return
        arg = message.get("arg") or {}
        channel = arg.get("channel")
        data = message.get("data") or []
        if channel == "positions" and isinstance(data, list):
            # OKX positions pushes carry no ``action`` field, and an
            # event-triggered push (an order fill) lists only the positions that
            # changed.  Replacing the cache with such a push dropped every other
            # open position (PARTI vanished when LIGHT opened, Jan 2), so only
            # the first push after (re)connecting — the subscribe snapshot —
            # sets the cache; every later push is merged into it.
            if self._latest_positions_raw is None:
                # Filter zero-pos rows that OKX transiently includes for
                # recently-closed positions on subscribe.
                self._latest_positions_raw = [
                    p for p in data
                    if isinstance(p, dict) and self._extract_float(p.get("pos")) != 0
                ]
            else:
                # Upsert by (instId, posSide); remove positions where pos == "0"
                key_to_idx: dict[tuple[str, str], int] = {
                    (str(p.get("instId", "")), str(p.get("posSide", ""))): i
                    for i, p in enumerate(self._latest_positions_raw)
                    if isinstance(p, dict)
                }
                updated: list[dict[str, Any] | None] = list(self._latest_positions_raw)  # type: ignore[assignment]
                for entry in data:
                    if not isinstance(entry, dict):
                        continue
                    k = (str(entry.get("instId", "")), str(entry.get("posSide", "")))
                    pos_val = self._extract_float(entry.get("pos"))
                    if pos_val is not None and pos_val == 0:
                        # Position closed — purge from cache and notify if not bot-initiated.
                        if k in key_to_idx:
                            _closed_pos = self._latest_positions_raw[key_to_idx[k]]
                            updated[key_to_idx[k]] = None
                            _inst = str(entry.get("instId", "")).upper()
                            _recently_closed_by_bot = (
                                time.time() - self._last_bot_close_recorded.get(_inst, 0) < 15
                            )
                            self._emit_debug(
                                f"[alert] WS pos=0 for {_inst}: "
                                f"recently_closed_by_bot={_recently_closed_by_bot}",
                                mirror_logger=False,
                            )
                            if not _recently_closed_by_bot and isinstance(_closed_pos, dict):
                                asyncio.create_task(
                                    self._notify_ws_position_closed(_closed_pos, entry),
                                    name=f"ws-close-notify-{_inst}",
                                )
                    elif k in key_to_idx:
                        updated[key_to_idx[k]] = entry
                    else:
                        updated.append(entry)
                self._latest_positions_raw = [p for p in updated if p is not None]  # type: ignore[misc]
            self._emit_debug(
                f"Private WS: positions cache updated ({len(self._latest_positions_raw)} records)",
                mirror_logger=False,
            )
            if not self._private_ws_patch_pending:
                self._private_ws_patch_pending = True
                asyncio.create_task(
                    self._schedule_patch_publish(), name="okx-ws-private-patch"
                )
            # Trigger high-frequency alternator check for trailing-reverse mode.
            _altr_cfg = self._strategy_config.get("alternator") or {}
            if (
                _altr_cfg.get("enabled")
                and _altr_cfg.get("trailing_reverse")
                and not self._alternator_ws_check_pending
            ):
                self._alternator_ws_check_pending = True
                asyncio.create_task(
                    self._schedule_alternator_ws_check(),
                    name="alternator-ws-check",
                )
        elif channel == "account" and isinstance(data, list) and data:
            # Account channel always delivers a full snapshot of the top-level account
            self._latest_account_raw = list(data)
            _ws_balance = self._normalize_account_balances(self._latest_account_raw)
            if _ws_balance.get("total_eq_usd", 0.0) or _ws_balance.get("total_equity", 0.0):
                self._last_known_account_balance = _ws_balance
            self._emit_debug("Private WS: account balance cache updated", mirror_logger=False)
            if not self._private_ws_patch_pending:
                self._private_ws_patch_pending = True
                asyncio.create_task(
                    self._schedule_patch_publish(), name="okx-ws-private-patch"
                )

    def _handle_ws_message(self, message: Any) -> None:
        """Route websocket frames into ticker/order book/liquidation caches for active symbols."""
        if isinstance(message, (bytes, bytearray)):
            try:
                message = message.decode()
            except Exception:  # pragma: no cover - defensive decoding
                return
        if isinstance(message, str):
            if message == "pong":  # OKX keepalive response — discard
                return
            try:
                message = json.loads(message)
            except json.JSONDecodeError:
                logger.debug("WS message not JSON: %s", message)
                return
        if not isinstance(message, dict):
            return

        arg = message.get("arg") or {}
        channel = arg.get("channel")
        base_symbol = arg.get("instId")
        data = message.get("data") or []
        if not channel or not data:
            return

        for entry in data:
            symbol = (entry.get("instId") if isinstance(entry, dict) else None) or base_symbol
            if not symbol or symbol not in self.symbols:
                continue
            if channel == "tickers" and isinstance(entry, dict):
                self._latest_ticker[symbol] = entry
            elif channel == "books" and isinstance(entry, dict):
                self._latest_order_book[symbol] = self._normalize_order_book(entry)
            elif channel == "trades" and isinstance(entry, dict):
                buffer = self._get_trade_buffer(symbol)
                vol_val = float(entry.get("sz") or entry.get("vol") or 0.0)
                side_val = 1.0 if entry.get("side") == "buy" else -1.0
                buffer.append(
                    {
                        "side": side_val,
                        "volume": vol_val,
                    }
                )
                # Feed the footprint buffer with full price + timestamp data.
                px_val = self._extract_float(entry.get("px"))
                if px_val and vol_val:
                    ts_ms = self._extract_float(entry.get("ts"))
                    ts_epoch = (ts_ms / 1000.0) if ts_ms else time.time()
                    fp_buf = self._get_footprint_buffer(symbol)
                    fp_buf.append(
                        {"ts": ts_epoch, "px": px_val, "vol": vol_val, "side": side_val}
                    )
                if px_val and symbol in self._wr_tape_symbols:
                    self._record_wr_trade(symbol, entry, px_val, vol_val)
            elif channel == "funding-rate" and isinstance(entry, dict):
                self._latest_funding[symbol] = entry
            elif channel == "open-interest" and isinstance(entry, dict):
                self._latest_open_interest[symbol] = entry
            elif channel == "liquidation-orders" and isinstance(entry, dict):
                self._latest_liquidations[symbol] = data if isinstance(data, list) else []
            else:
                continue
            if self._should_emit_ws_debug(channel, symbol):
                self._emit_debug(f"WS update: {channel}::{symbol}", mirror_logger=False)

    # ── wick_rejection momentum tape (plan §3.8) ─────────────────────────

    def start_wr_tape(self, symbols: Iterable[str], keep_seconds: float) -> None:
        """Start recording the public trade tape for ``symbols`` (fresh tapes).

        Symbols not subscribed on the public websocket right now are marked
        as gapped for this recording.
        """
        syms = {str(s) for s in symbols if s}
        self._wr_tape = {s: deque() for s in syms}
        self._wr_tape_symbols = syms
        self._wr_tape_keep_ms = max(60.0, float(keep_seconds)) * 1000.0
        self._wr_tape_meta = {
            "started_ms": time.time() * 1000.0,
            "epoch": self._ws_epoch,
            "subscribed": syms & set(self._subscribed_symbols),
        }

    def stop_wr_tape(self) -> None:
        """Stop recording and drop the tapes."""
        self._wr_tape_symbols = set()
        self._wr_tape = {}
        self._wr_tape_meta = {}

    def _record_wr_trade(self, symbol: str, entry: dict[str, Any], px: float, sz: float) -> None:
        tape = self._wr_tape.get(symbol)
        if tape is None:
            return
        ts_ms = self._extract_float(entry.get("ts")) or time.time() * 1000.0
        tape.append({"ts": int(ts_ms), "px": px, "sz": sz,
                     "side": str(entry.get("side") or "")})
        cutoff = ts_ms - self._wr_tape_keep_ms
        while tape and tape[0]["ts"] < cutoff:
            tape.popleft()

    def wr_tape(self, symbol: str) -> tuple[list[dict[str, Any]], str | None]:
        """Return ``(tape, gap_reason)``; ``gap_reason`` is ``None`` when the
        tape is continuous since recording started."""
        tape = self._wr_tape.get(symbol)
        if tape is None:
            return [], "not recorded"
        meta = self._wr_tape_meta
        if symbol not in meta.get("subscribed", set()):
            return list(tape), "not subscribed at watch start"
        if meta.get("epoch") != self._ws_epoch:
            return list(tape), "websocket reconnected during the watch"
        return list(tape), None

    def _should_emit_ws_debug(self, channel: str, symbol: str) -> bool:
        """Throttle websocket debug logging so repeated updates do not spam the log sink."""
        key = f"{channel}:{symbol}"
        interval = max(1.0, self._ws_debug_interval)
        now = time.time()
        last = self._ws_last_debug.get(key)
        if last is None or now - last >= interval:
            self._ws_last_debug[key] = now
            return True
        return False

    @staticmethod
    def _build_channel_args(symbols: Iterable[str]) -> list[dict[str, str]]:
        """Return the standardized OKX channel subscription payload for the provided symbols."""
        channels: list[dict[str, str]] = []
        for symbol in symbols:
            channels.extend(
                [
                    {"channel": "tickers", "instId": symbol},
                    {"channel": "books", "instId": symbol},
                    {"channel": "trades", "instId": symbol},
                    {"channel": "funding-rate", "instId": symbol},
                    {"channel": "open-interest", "instId": symbol},
                    {"channel": "liquidation-orders", "instId": symbol},
                ]
            )
        return channels

    async def _build_snapshot(self) -> dict[str, Any]:
        """Collect positions, balances, and market data, returning the synced snapshot payload."""
        positions_raw = await self._fetch_positions()
        await self._sync_position_protection_entries(positions_raw)
        positions = self._annotate_positions(positions_raw)
        account_payload = await self._fetch_account_balance()
        self._refresh_execution_limits_from_account(account_payload)
        total_account_value = account_payload.get("total_account_value", 0.0)
        total_equity_value = account_payload.get("total_equity", 0.0)
        total_eq_usd = account_payload.get("total_eq_usd", total_equity_value)
        available_equity = account_payload.get("available_equity")
        available_eq_usd = account_payload.get("available_eq_usd")
        available_balances = account_payload.get("available_balances") or {}
        account = account_payload.get("details", []) or []
        account_equity = float(total_eq_usd or total_equity_value or total_account_value or 0.0)
        market_data: dict[str, dict[str, Any]] = {}
        instrument_specs: dict[str, dict[str, float]] = {}
        # Build the set of symbols to fetch: screener list + any symbol with an open position
        # so that strategies (Skimming, Alternator, etc.) always have indicator data for
        # positions even when the screener has since dropped the symbol.
        position_symbols = {
            str(p.get("instId", "")).upper()
            for p in positions
            if isinstance(p, dict) and self._extract_float(p.get("pos"))
        }
        snapshot_symbols = list(self.symbols) + [
            s for s in sorted(position_symbols) if s not in set(self.symbols)
        ]
        # Distinct analysis timeframes requested by enabled strategies (plus
        # each one's HTF, needed for the per-tf regime gate).  Computed once
        # per snapshot so every symbol fetches the same set.
        requested_tfs = self._requested_analysis_timeframes()
        tf_fetch_bars: list[str] = []
        for tf in requested_tfs:
            if tf not in tf_fetch_bars:
                tf_fetch_bars.append(tf)
            htf_bar, _ = self._HTF_MAP.get(tf, ("", 0))
            if htf_bar and htf_bar not in tf_fetch_bars:
                tf_fetch_bars.append(htf_bar)

        async def _fetch_symbol_data(symbol: str) -> tuple[str, dict[str, Any], dict[str, float] | None]:
            """Fetch all market data for a single symbol concurrently.

            Returns (symbol, market_data_entry, instrument_spec).
            All network calls run in parallel via asyncio.gather so a single
            slow/timeout response doesn't block the other symbols.
            """
            order_book, ticker, funding, open_interest, ohlcv, ohlcv_htf, market_ls_ratio = (
                await asyncio.gather(
                    self._fetch_order_book(symbol),
                    self._fetch_ticker(symbol),
                    self._fetch_funding_rate(symbol),
                    self._fetch_open_interest(symbol),
                    self._fetch_ohlcv(symbol),
                    self._fetch_ohlcv_htf(symbol),
                    self._fetch_long_short_ratio(symbol),
                )
            )
            # Fetch per-strategy analysis timeframe candles (and their HTFs)
            # concurrently, caching into the per-tf cache.
            if tf_fetch_bars:
                await asyncio.gather(
                    *[
                        self._fetch_ohlcv_bar(
                            symbol, bar, self._latest_ohlcv_tf, cache_key=(symbol, bar)
                        )
                        for bar in tf_fetch_bars
                    ]
                )
            indicators = self._compute_indicators(ohlcv)
            indicators["structure"] = self._compute_structure(ohlcv)
            # Phase 0c: flatten the most recent confirmed swing pivot into
            # scalar keys. Strategies and the TP/SL manager consume
            # `swing_high`/`swing_low` (top-level scalars), while
            # `_compute_structure` emits lists of pivots.  Only the last
            # *confirmed* pivot is used (structure requires right-side
            # context to confirm a pivot, so this is fully closed-bar data —
            # no look-ahead).
            _structure: dict[str, Any] = indicators.get("structure") or {}
            _sw_highs = _structure.get("swing_highs") or []
            _sw_lows = _structure.get("swing_lows") or []
            indicators["swing_high"] = (
                _sw_highs[-1].get("price") if _sw_highs and isinstance(_sw_highs[-1], dict) else None
            )
            indicators["swing_low"] = (
                _sw_lows[-1].get("price") if _sw_lows and isinstance(_sw_lows[-1], dict) else None
            )
            if ohlcv_htf:
                htf_bar, _ = self._HTF_MAP.get(self._ohlc_bar, ("", 0))
                indicators["ohlcv_htf"] = ohlcv_htf
                indicators["htf_indicators"] = self._compute_indicators(ohlcv_htf)
                # Phase 0b: flatten HTF regime scalars so `is_trending()`
                # (which reads top-level `adx_htf`/`choppiness_htf`) actually
                # fires instead of silently no-opping. `htf_indicators` is the
                # same shape as `indicators` (ADX under `.adx.value`,
                # choppiness under `.choppiness`).
                _htf = indicators.get("htf_indicators") or {}
                indicators["adx_htf"] = ((_htf.get("adx") or {}).get("value"))
                indicators["choppiness_htf"] = _htf.get("choppiness")
                if htf_bar:
                    indicators["ohlcv_htf_bar"] = htf_bar
            custom_metrics = self._compute_custom_metrics(symbol, order_book)
            if market_ls_ratio:
                custom_metrics["market_long_short_ratio"] = market_ls_ratio
            strategy_signal = self._derive_strategy_signal(indicators, custom_metrics, ticker)
            risk_metrics = self._derive_risk_metrics(indicators, ticker)

            # ── Phase 0d: rolling z-scores for funding_z and oi_zscore ──────
            # Update in-memory history with the latest snapshot values, then
            # derive z-scores so strategies can use real 30-day statistics
            # instead of the absolute-rate proxy.  Histories are capped at
            # their respective maxlens; appending here keeps them current
            # every poll cycle without an extra REST call.
            _fr = funding.get("fundingRate") or funding.get("fundRate")
            if _fr is not None:
                try:
                    _fr_float = float(_fr)
                    hist_f = self._funding_history.setdefault(symbol, [])
                    hist_f.append(_fr_float)
                    if len(hist_f) > self.FUNDING_HISTORY_MAXLEN:
                        del hist_f[: len(hist_f) - self.FUNDING_HISTORY_MAXLEN]
                except (TypeError, ValueError):
                    pass
            _oi_val = open_interest.get("oi") or open_interest.get("oiCcy")
            if _oi_val is not None:
                try:
                    _oi_float = float(_oi_val)
                    hist_oi = self._oi_history.setdefault(symbol, [])
                    hist_oi.append(_oi_float)
                    if len(hist_oi) > self.OI_HISTORY_MAXLEN:
                        del hist_oi[: len(hist_oi) - self.OI_HISTORY_MAXLEN]
                except (TypeError, ValueError):
                    pass
            funding_z = zscore_latest(self._funding_history.get(symbol) or [])
            oi_zscore = oi_delta_zscore(self._oi_history.get(symbol) or [])

            # ── Per-strategy analysis timeframes ─────────────────────────
            # Build a ``timeframes`` map (keyed by bar string) for the distinct
            # set of analysis timeframes requested by enabled strategies.  Each
            # block is the same shape as ``indicators`` (with its own HTF
            # scalars).  Strategies that set ``analysis_timeframe=None`` fall
            # back to the global ``indicators`` block (legacy behaviour).
            timeframes: dict[str, dict[str, Any]] = {}
            for tf in requested_tfs:
                block = self._build_timeframes_block(symbol, tf)
                if block:
                    timeframes[tf] = block

            entry: dict[str, Any] = {
                "order_book": order_book,
                "ticker": ticker,
                "funding_rate": funding,
                "open_interest": open_interest,
                "funding_z": funding_z,
                "oi_zscore": oi_zscore,
                "indicators": indicators,
                "timeframes": timeframes,
                "custom_metrics": custom_metrics,
                "liquidations": self._latest_liquidations.get(symbol, []),
                "strategy_signal": strategy_signal,
                "risk_metrics": risk_metrics,
            }
            spec = self._instrument_specs.get(symbol)
            inst_spec: dict[str, float] | None = None
            if spec:
                inst_spec = {
                    "lot_size": self._extract_float(spec.get("lot_size")),
                    "min_size": self._extract_float(spec.get("min_size")),
                    "tick_size": self._extract_float(spec.get("tick_size")),
                    "ct_val": spec.get("ct_val") or 1.0,
                }
            return symbol, entry, inst_spec

        # Fetch all symbols concurrently — each symbol's 7 API calls run in
        # parallel, and all symbols run in parallel too.  This reduces a
        # 15-symbol × 7-call sequential chain (105 sequential timeouts) to
        # a single concurrent batch.
        symbol_results = await asyncio.gather(
            *[_fetch_symbol_data(s) for s in snapshot_symbols],
            return_exceptions=True,
        )
        for result in symbol_results:
            if isinstance(result, Exception):
                logger.warning("Symbol data fetch error: %s", result)
                continue
            symbol, entry, inst_spec = result
            market_data[symbol] = entry
            if inst_spec is not None:
                instrument_specs[symbol] = inst_spec

        primary_symbol = self.symbols[0]
        primary_market = market_data.get(primary_symbol, {})
        position_activity = {
            symbol: {
                "last_trade": datetime.fromtimestamp(ts, timezone.utc).isoformat()
            }
            for symbol, ts in self._position_activity.items()
            if ts > 0
        }
        position_protection = self._snapshot_position_protection()
        snapshot = {
            "generated_at": datetime.now(timezone.utc).isoformat(),
            "symbol": primary_symbol,
            "symbols": list(self.symbols),
            "positions": positions,
            "account": account,
            "account_equity": account_equity,
            "total_account_value": total_account_value,
            "total_eq_usd": total_eq_usd,
            "available_equity": available_equity,
            "available_eq_usd": available_eq_usd,
            "available_balances": available_balances,
            "order_book": primary_market.get("order_book", {}),
            "ticker": primary_market.get("ticker", {}),
            "funding_rate": primary_market.get("funding_rate", {}),
            "open_interest": primary_market.get("open_interest", {}),
            "liquidations": primary_market.get("liquidations", []),
            "indicators": primary_market.get("indicators", {}),
            "custom_metrics": primary_market.get("custom_metrics", {}),
            "strategy_signal": primary_market.get("strategy_signal", {}),
            "risk_metrics": primary_market.get("risk_metrics", {}),
            "poll_interval": self.settings.poll_interval,
            "market_data": market_data,
            "position_activity": position_activity,
            "position_protection": position_protection,
            "instrument_specs": instrument_specs,
        }
        if self._latest_execution_limits:
            snapshot["execution_limits"] = {
                key: dict(meta)
                for key, meta in self._latest_execution_limits.items()
                if isinstance(meta, dict)
            }
        snapshot["execution_feedback"] = list(self._execution_feedback)
        return snapshot

    def _snapshot_position_protection(self) -> dict[str, Any]:
        """Serialize in-memory TP/SL metadata so it can be persisted with the snapshot."""
        payload: dict[str, Any] = {}
        for symbol, meta in self._position_protection.items():
            payload[symbol] = {
                "take_profit": meta.get("take_profit"),
                "stop_loss": meta.get("stop_loss"),
                "updated_at": meta.get("updated_at"),
                "algo_cl_ord_id": meta.get("algo_cl_ord_id"),
            }
        return payload

    def _annotate_positions(self, positions: list[dict[str, Any]] | None) -> list[dict[str, Any]]:
        """Attach cached TP/SL and last-trade details onto OKX position rows."""
        if not positions:
            return []
        annotated: list[dict[str, Any]] = []
        for entry in positions:
            if not isinstance(entry, dict):
                annotated.append(entry)
                continue
            # Drop stale zero-pos rows OKX may transiently return after position closure.
            if self._extract_float(entry.get("pos")) == 0:
                continue
            symbol_value = entry.get("instId") or entry.get("symbol")
            symbol_key = str(symbol_value).strip().upper() if symbol_value else None
            enriched = dict(entry)
            if symbol_key:
                protection_meta = self._position_protection.get(symbol_key)
                if isinstance(protection_meta, dict):
                    enriched.setdefault("tai2_take_profit", protection_meta.get("take_profit"))
                    enriched.setdefault("tai2_stop_loss", protection_meta.get("stop_loss"))
                    enriched.setdefault("tai2_protection_updated_at", protection_meta.get("updated_at"))
                activity_ts = self._position_activity.get(symbol_key)
                if activity_ts:
                    enriched.setdefault(
                        "tai2_last_trade",
                        datetime.fromtimestamp(activity_ts, timezone.utc).isoformat(),
                    )
            annotated.append(enriched)
        return annotated

    def _position_side_sizes(self, positions: list[dict[str, Any]] | None, symbol: str) -> dict[str, float]:
        """Aggregate long/short exposure for a single instrument from raw OKX position entries."""
        totals = {"long": 0.0, "short": 0.0}
        if not positions:
            return totals
        normalized_symbol = symbol.upper()
        for entry in positions:
            if not isinstance(entry, dict):
                continue
            entry_symbol = str(entry.get("instId") or entry.get("symbol") or "").upper()
            if entry_symbol != normalized_symbol:
                continue
            size_value = self._extract_float(entry.get("pos") or entry.get("size"))
            if size_value is None:
                continue
            side_value = str(entry.get("posSide") or entry.get("side") or "").lower()
            if not side_value:
                side_value = "long" if size_value >= 0 else "short"
            side_key = "long" if side_value == "long" else "short"
            totals[side_key] += abs(size_value)
        return totals

    def _isolated_position_margin(
        self,
        positions: list[dict[str, Any]] | None,
        symbol: str,
        pos_side: str | None = None,
    ) -> tuple[float | None, dict[str, Any] | None]:
        """Return the isolated wallet balance for a symbol/side if OKX reported one."""
        if not positions:
            return None, None
        normalized_symbol = symbol.upper()
        normalized_side = (pos_side or "").lower()
        fallback_entry: dict[str, Any] | None = None
        for entry in positions:
            if not isinstance(entry, dict):
                continue
            entry_symbol = str(entry.get("instId") or entry.get("symbol") or "").upper()
            if entry_symbol != normalized_symbol:
                continue
            mode = str(entry.get("mgnMode") or entry.get("marginMode") or "isolated").lower()
            if mode != "isolated":
                continue
            # Skip closed-position stale entries (pos=0).  OKX retains these in the
            # positions list briefly after closure; attempting to add margin to them
            # returns 59300 "Position does not exist" and would block new entries.
            pos_size = self._extract_float(entry.get("pos"))
            if pos_size is not None and pos_size == 0:
                continue
            entry_side = str(entry.get("posSide") or "").lower()
            if normalized_side and entry_side and entry_side != normalized_side:
                if fallback_entry is None:
                    fallback_entry = entry
                continue
            target_entry = entry
            value = None
            for field in ("margin", "cashBal", "availEq", "equity", "eq", "availBal"):
                candidate = self._extract_float(target_entry.get(field))
                if candidate is not None:
                    value = candidate
                    break
            if value is not None:
                return value, target_entry
            return 0.0, target_entry
        if fallback_entry:
            for field in ("margin", "cashBal", "availEq", "equity", "eq", "availBal"):
                candidate = self._extract_float(fallback_entry.get(field))
                if candidate is not None:
                    return candidate, fallback_entry
            return 0.0, fallback_entry
        return None, None

    def _compute_open_position_notional(
        self,
        positions: list[dict[str, Any]] | None,
        *,
        price_hints: dict[str, float] | None = None,
    ) -> float:
        """Estimate total notional tied up across all open positions using avg/mark prices."""
        if not positions:
            return 0.0
        total = 0.0
        hints = price_hints or {}
        breakdown: list[dict[str, Any]] = []
        for entry in positions:
            if not isinstance(entry, dict):
                continue
            size_value = self._extract_float(entry.get("pos") or entry.get("size"))
            if size_value is None or size_value == 0:
                continue
            abs_size = abs(size_value)
            instrument = str(entry.get("instId") or entry.get("symbol") or "").upper()
            price_value = None
            price_source = None
            for candidate_key in ("avgPx", "markPx", "last", "px"):
                candidate_value = self._extract_float(entry.get(candidate_key))
                if candidate_value is not None and candidate_value > 0:
                    price_value = candidate_value
                    price_source = candidate_key
                    break
            if (price_value is None or price_value <= 0) and instrument:
                hint_value = hints.get(instrument)
                if hint_value is not None and hint_value > 0:
                    price_value = hint_value
                    price_source = "hint"
            if (price_value is None or price_value <= 0) and instrument:
                ticker = self._latest_ticker.get(instrument)
                if isinstance(ticker, dict):
                    ticker_value = self._extract_float(ticker.get("last") or ticker.get("markPx"))
                    if ticker_value is not None and ticker_value > 0:
                        price_value = ticker_value
                        price_source = "ticker"
            if price_value is None or price_value <= 0:
                continue
            notional = abs_size * price_value
            total += notional
            breakdown.append(
                {
                    "symbol": instrument,
                    "abs_size": abs_size,
                    "price": price_value,
                    "notional": notional,
                    "price_source": price_source,
                }
            )
        if breakdown:
            try:
                self._emit_debug(
                    f"Open notional breakdown: {json.dumps({'positions': breakdown, 'total': total})}",
                    mirror_logger=False,
                )
            except Exception:  # pragma: no cover - defensive
                self._emit_debug(
                    f"Open notional breakdown: positions={breakdown} total={total}",
                    mirror_logger=False,
                )
        return total

    async def _sync_position_protection_entries(self, positions: list[dict[str, Any]] | None) -> None:
        """Periodically reconcile cached TP/SL state with OKX Algo order records."""
        if not positions or not self._trade_api:
            return
        symbol_map: dict[str, str | None] = {}
        for entry in positions:
            if not isinstance(entry, dict):
                continue
            symbol_key = self._normalize_symbol_key(entry.get("instId") or entry.get("symbol"))
            if not symbol_key:
                continue
            pos_side = (entry.get("posSide") or entry.get("side") or "").upper() or None
            symbol_map.setdefault(symbol_key, pos_side)
        if not symbol_map:
            return
        now = time.time()
        for symbol, pos_side in symbol_map.items():
            last_sync = self._protection_sync_ts.get(symbol, 0.0)
            if now - last_sync < 15:
                continue
            try:
                remote_entry = await self._fetch_latest_symbol_protection(symbol, pos_side=pos_side)
                self._protection_sync_ts[symbol] = time.time()
            except Exception as exc:  # pragma: no cover - network safety
                self._emit_debug(f"Protection sync failed for {symbol}: {exc}")
                continue
            if remote_entry:
                tp_value = self._extract_float(remote_entry.get("tpTriggerPx"))
                sl_value = self._extract_float(remote_entry.get("slTriggerPx"))
                if tp_value is None and sl_value is None:
                    continue
                updated_at = (
                    self._format_okx_timestamp(
                        remote_entry.get("updateTime")
                        or remote_entry.get("uTime")
                        or remote_entry.get("cTime")
                    )
                    or datetime.now(timezone.utc).isoformat()
                )
                meta: dict[str, Any] = {
                    "take_profit": tp_value,
                    "stop_loss": sl_value,
                    "algo_id": remote_entry.get("algoId"),
                    "algo_cl_ord_id": remote_entry.get("algoClOrdId"),
                    "updated_at": updated_at,
                    "synced": True,
                    "method": "okx-sync",
                }
                remote_side = remote_entry.get("posSide")
                if remote_side:
                    meta["pos_side"] = remote_side
                self._position_protection[symbol] = meta
            else:
                self._position_protection.pop(symbol, None)

    @staticmethod
    def _normalize_symbol_key(symbol: Any) -> str | None:
        """Normalize symbol identifiers to upper-case keys suitable for dict indexing."""
        if symbol is None:
            return None
        value = str(symbol).strip().upper()
        return value or None

    @staticmethod
    def _parse_cached_timestamp(value: Any) -> float | None:
        """Convert cached ISO timestamps into epoch seconds for comparison logic."""
        if value in (None, ""):
            return None
        text = str(value).strip()
        if not text:
            return None
        if text.endswith("Z"):
            text = text[:-1] + "+00:00"
        try:
            parsed = datetime.fromisoformat(text)
        except ValueError:
            return None
        if parsed.tzinfo is None:
            parsed = parsed.replace(tzinfo=timezone.utc)
        return parsed.timestamp()

    @staticmethod
    def _format_okx_timestamp(value: Any) -> str | None:
        """Convert OKX-provided millisecond timestamps into RFC3339 strings."""
        if value in (None, ""):
            return None
        try:
            numeric = float(value)
        except (TypeError, ValueError):
            return None
        if numeric > 1e15:  # guard against seconds vs milliseconds
            numeric /= 1000.0
        elif numeric > 1e12:  # milliseconds typical
            numeric /= 1000.0
        elif numeric > 1e9 * 10:  # microseconds
            numeric /= 1_000_000.0
        if numeric <= 0:
            return None
        return datetime.fromtimestamp(numeric, timezone.utc).isoformat()

    async def _hydrate_cached_annotations(self) -> None:
        """Reload TP/SL and last-trade hints from Redis so warm restarts retain context."""
        try:
            snapshot = await self.state_service.get_market_snapshot()
        except Exception as exc:  # pragma: no cover - Redis/network safety
            self._emit_debug(f"Snapshot hydrate skipped: {exc}")
            return
        if not snapshot:
            return
        restored_protection = 0
        restored_activity = 0

        protection_block = snapshot.get("position_protection")
        if isinstance(protection_block, dict):
            for symbol, meta in protection_block.items():
                symbol_key = self._normalize_symbol_key(symbol)
                if not symbol_key or not isinstance(meta, dict):
                    continue
                if symbol_key in self._position_protection:
                    continue
                tp_value = self._extract_float(
                    meta.get("take_profit")
                    or meta.get("tpTriggerPx")
                    or meta.get("tp")
                )
                sl_value = self._extract_float(
                    meta.get("stop_loss")
                    or meta.get("slTriggerPx")
                    or meta.get("sl")
                )
                hydrated_meta: dict[str, Any] = {}
                if tp_value is not None:
                    hydrated_meta["take_profit"] = tp_value
                if sl_value is not None:
                    hydrated_meta["stop_loss"] = sl_value
                algo_id = meta.get("algo_id") or meta.get("algoId")
                if algo_id:
                    hydrated_meta["algo_id"] = algo_id
                algo_cl_ord_id = meta.get("algo_cl_ord_id") or meta.get("algoClOrdId")
                if algo_cl_ord_id:
                    hydrated_meta["algo_cl_ord_id"] = algo_cl_ord_id
                attached_ord_id = meta.get("attached_ord_id")
                if attached_ord_id:
                    hydrated_meta["attached_ord_id"] = attached_ord_id
                updated_at = meta.get("updated_at") or meta.get("updatedAt")
                if updated_at:
                    hydrated_meta["updated_at"] = updated_at
                if "synced" in meta:
                    hydrated_meta["synced"] = bool(meta.get("synced"))
                method = meta.get("method")
                if method:
                    hydrated_meta["method"] = method
                if not hydrated_meta:
                    continue
                self._position_protection[symbol_key] = hydrated_meta
                restored_protection += 1

        activity_block = snapshot.get("position_activity")
        if isinstance(activity_block, dict):
            for symbol, meta in activity_block.items():
                symbol_key = self._normalize_symbol_key(symbol)
                if not symbol_key:
                    continue
                if symbol_key in self._position_activity:
                    continue
                raw_timestamp = meta.get("last_trade") if isinstance(meta, dict) else meta
                parsed_ts = self._parse_cached_timestamp(raw_timestamp)
                if parsed_ts is None:
                    continue
                self._position_activity[symbol_key] = parsed_ts
                restored_activity += 1

        if restored_protection or restored_activity:
            self._emit_debug(
                f"Hydrated {restored_protection} TP/SL entries and {restored_activity} last-trade marks from cached snapshot"
            )

    async def _rehydrate_open_positions(self) -> None:
        """Re-seed launcher/trade-management tracking for open positions after a restart.

        On a warm restart the in-memory ``_launcher_in_position`` and
        ``_trade_mgmt_state`` dicts are wiped, so a position the bot opened just
        before the restart would otherwise be treated as an untracked/manual
        position: its close (SL/TP) would never be detected, reconciled, or
        logged.  This method rebuilds that tracking for any currently-open
        position that has a matching unreconciled entry in the DB (i.e. a
        position the bot itself opened).

        Manual positions opened directly on OKX are intentionally left alone —
        they have no DB entry, so they are not re-seeded.
        """
        if not self.settings.database_url:
            return
        try:
            positions = await self._fetch_positions()
        except Exception as exc:  # pragma: no cover - network safety
            self._emit_debug(f"Position re-hydration skipped (fetch failed): {exc}")
            return
        if not positions:
            return

        rehydrated = 0
        for pos in positions:
            if not isinstance(pos, dict):
                continue
            symbol = str(pos.get("instId", "")).upper()
            pos_val = self._extract_float(pos.get("pos"))
            if not symbol or not pos_val or pos_val == 0:
                continue
            if symbol in self._trade_mgmt_state:
                continue

            # Determine the open direction from the position.
            pos_side = str(pos.get("posSide", "")).lower()
            if pos_side == "long" or (not pos_side and pos_val > 0):
                side = "long"
                entry_side = "buy"
            elif pos_side == "short" or (not pos_side and pos_val < 0):
                side = "short"
                entry_side = "sell"
            else:
                continue

            # Only re-seed positions the bot opened: there must be an
            # unreconciled entry in the DB for this symbol in the open direction.
            try:
                candidates = await fetch_unreconciled_trades(
                    symbol=symbol,
                    side=entry_side,
                    lookback_hours=48.0,
                    same_side=True,
                )
            except Exception as exc:  # pragma: no cover - best-effort
                self._emit_debug(f"Re-hydration lookup failed for {symbol}: {exc}")
                continue
            if not candidates:
                # No DB entry → manual position (or already reconciled) → skip.
                continue

            avg_px = self._extract_float(pos.get("avgPx"))
            # The most recent unreconciled entry is the one this position came
            # from.  For a strategy that owns its exits (wick_rejection) its
            # ``strategy`` restores the per-strategy key, the exits (time stop
            # measured from the DB entry time, software stop) and the
            # trigger's position and margin counts.  Every other position keeps
            # the legacy symbol-only key: restoring e.g. ``mean_reversion:SYM``
            # would re-enable strategy-specific exits (MR regime breakdown, SC
            # rollover) that have never applied after a restart.
            entry_row = candidates[-1] if isinstance(candidates[-1], dict) else {}
            strategy = str(entry_row.get("strategy") or "").strip()
            if strategy not in {s.name for s in self._strategies}:
                strategy = ""
            entry_ts = self._row_epoch(entry_row.get("timestamp"))
            lever = self._extract_float(pos.get("lever"))
            pos_margin = self._extract_float(pos.get("margin")) or self._extract_float(
                pos.get("imr")
            )
            strategy_exit = None
            if strategy:
                strat_cfg = (self._launcher_config.get("strategies") or {}).get(strategy) or {}
                exit_params = strategy_exit_params(merged_config(strat_cfg, strategy), lever)
                strategy_exit = exit_params.to_dict() if exit_params else None
                if strategy_exit is None:
                    strategy = ""
            strat_key = f"{strategy}:{symbol}" if strategy else f"{symbol}"
            self._launcher_in_position[strat_key] = {
                "side": side,
                "pos_side": pos_side or None,
                "strategy": strategy,
                "margin_usd": pos_margin if strategy else None,
                "opened_at": entry_ts,
            }
            # Recover the live TP/SL from OKX so the re-hydrated position gets
            # full trade-management (breakeven / partial / time-stop all need
            # tp_price/sl_price to compute R-multiples).  Without this, a
            # position re-seeded after a warm restart has tp=None/sl=None and
            # the position-management logic silently does nothing for it.
            # Fall back to the in-memory protection cache when the OKX query
            # is unavailable or returns nothing.
            _tp = None
            _sl = None
            try:
                _prot = await self._fetch_latest_symbol_protection(symbol, pos_side=pos_side or None)
                if _prot:
                    _tp = self._extract_float(
                        _prot.get("tpTriggerPx") or _prot.get("tpOrdPx") or _prot.get("tp")
                    )
                    _sl = self._extract_float(
                        _prot.get("slTriggerPx") or _prot.get("slOrdPx") or _prot.get("sl")
                    )
            except Exception as exc:  # pragma: no cover - network safety
                self._emit_debug(f"Re-hydration TP/SL fetch failed for {symbol}: {exc}")
            if _tp is None or _sl is None:
                _cached = self._position_protection.get(symbol.upper()) or {}
                if _tp is None:
                    _tp = self._extract_float(_cached.get("take_profit"))
                if _sl is None:
                    _sl = self._extract_float(_cached.get("stop_loss"))
            self._seed_trade_mgmt_state(
                symbol=symbol,
                side=side,
                strategy_name=strategy,
                entry_price=avg_px,
                tp_price=_tp,
                sl_price=_sl,
                strategy_exit=strategy_exit,
                entry_ts=entry_ts,
            )
            rehydrated += 1
            _exit_txt = ""
            if strategy_exit:
                _held = time.time() - entry_ts if entry_ts else None
                _exit_txt = (
                    f", strategy exits hold={strategy_exit['max_hold_seconds']:.0f}s "
                    f"held={f'{_held:.0f}s' if _held is not None else 'unknown'} "
                    f"software_stop={strategy_exit['software_stop_pct']}"
                )
            self._emit_debug(
                f"Re-hydrated launcher tracking for open position {symbol} "
                f"[{strategy or 'unknown strategy'}] "
                f"({side}, entry={avg_px}, tp={_tp}, sl={_sl}{_exit_txt})"
            )
            # If neither TP nor SL could be recovered from OKX or the cached
            # protection block, the revived position is UNMANAGED: breakeven /
            # partial / trailing / time-stop all require tp/sl to compute R and
            # will silently skip it.  Surface this loudly so it is not mistaken
            # for normal tracking (a `--reload` restart loop made this spam).
            if (_tp is None or _tp <= 0) and (_sl is None or _sl <= 0):
                self._record_execution_feedback(
                    symbol,
                    "WARNING: re-hydrated open position with no recoverable TP/SL — "
                    "unmanaged (no breakeven/partial/trailing). Avoid --reload restarts.",
                    level="warning",
                    meta={"side": side, "entry": avg_px},
                )

        if rehydrated:
            logger.info("Position re-hydration: re-seeded %d open position(s)", rehydrated)

    def set_strategy_config(self, config: dict[str, Any]) -> None:
        """Apply an updated strategy configuration (e.g. skimming settings)."""
        self._strategy_config = config or {}
        self._emit_debug(f"Strategy config updated: {self._strategy_config}")
        # Guard against a known silent config drift: ``breakeven_buffer_pct`` is
        # a *percentage* buffer used to move the SL just beyond entry once the
        # breakeven rung is reached.  A value ≥ 1.0 (e.g. the drifted 2.0) puts
        # the "breakeven" stop at a TP-like distance (entry ± buffer%), so the
        # exit can never fire at a realistic level and winners give back their
        # whole move.  Warn loudly instead of silently breaking profitability.
        tm = (self._strategy_config.get("trade_management") or {}) if self._strategy_config else {}
        if tm:
            be_buffer = self._extract_float(tm.get("breakeven_buffer_pct"))
            if be_buffer is not None and be_buffer >= 1.0:
                self._record_execution_feedback(
                    "*",
                    f"Config drift: trade_management.breakeven_buffer_pct={be_buffer} "
                    f"(should be ~0.05). The breakeven stop is placed "
                    f"{be_buffer}% beyond entry, so winners give back their profit. "
                    f"Reset to recommended defaults on the STRATEGY page.",
                    level="warning",
                    meta={"breakeven_buffer_pct": be_buffer},
                )

    def set_footprint_config(self, config: dict[str, Any]) -> None:
        """Apply updated footprint guardrail config (e.g. bucket_pct)."""
        self._footprint_config = config or {}

    def set_launcher_config(self, config: dict[str, Any]) -> None:
        """Update the Launcher configuration at runtime (called from CFG save)."""
        self._launcher_config = config or {}
        self._emit_debug(f"Launcher config updated: {self._launcher_config}")

    def set_guardrails(self, config: dict[str, Any]) -> None:
        """Update the guardrails configuration at runtime (called from CFG save)."""
        self._guardrails_config = config or {}

    def set_notifications_config(self, config: dict[str, Any]) -> None:
        """Update the notifications configuration at runtime (called from CFG save)."""
        self._notifications_config = config or {}

    def set_llm_service(self, llm_service: Any) -> None:
        """Inject the shared LLMService instance for continuous supervision calls."""
        self._llm_service = llm_service

    async def _check_skimming(self) -> None:
        """Close any open position whose unrealised PnL ratio meets the skimming threshold.

        Reads positions from the in-memory snapshot that _patch_and_publish_snapshot() just
        wrote (mirrors Redis) — no extra REST or WS fetch is needed.
        """
        skimming = self._strategy_config.get("skimming") or {}
        if not skimming.get("enabled"):
            return
        if (self._strategy_config.get("alternator") or {}).get("enabled"):
            return
        threshold = self._extract_float(skimming.get("threshold_pct"))
        if threshold is None or threshold <= 0:
            self._emit_debug(f"Skimming: invalid threshold ({skimming.get('threshold_pct')!r}) — skipping")
            return
        sl_pct = self._extract_float(skimming.get("stop_loss_pct"))
        sl_ratio = (-abs(sl_pct) / 100.0) if (sl_pct is not None and sl_pct > 0) else None
        snapshot = self._last_full_snapshot
        if not snapshot:
            self._emit_debug("Skimming: no snapshot available yet — skipping")
            return
        positions: list[dict[str, Any]] = snapshot.get("positions") or []
        if not positions:
            self._emit_debug("Skimming: snapshot has no open positions")
            return
        # Remove closed positions from the triggered guard set.
        # Only count symbols with a non-zero pos — OKX transiently returns pos=0 rows
        # for recently-closed positions which would otherwise keep the guard stuck forever.
        active_symbols = {
            str(p.get("instId", "")).upper()
            for p in positions
            if isinstance(p, dict) and self._extract_float(p.get("pos"))
        }
        self._skimming_triggered &= active_symbols
        self._emit_debug(
            f"Skimming: checking {len(positions)} position(s), static_threshold={threshold:.2f}%, "
            f"sl_ratio={sl_ratio}, already-triggered={self._skimming_triggered or 'none'}"
        )
        market_data: dict[str, Any] = snapshot.get("market_data") or {}
        for pos in positions:
            if not isinstance(pos, dict):
                continue
            symbol = str(pos.get("instId", "")).upper()
            if not symbol:
                self._emit_debug("Skimming: skipping position with no instId")
                continue
            if symbol in self._skimming_triggered:
                self._emit_debug(f"Skimming: {symbol} — already triggered, awaiting close confirmation")
                continue
            pos_val = self._extract_float(pos.get("pos"))
            if not pos_val or pos_val == 0:
                self._emit_debug(f"Skimming: {symbol} — position size is zero, skipping")
                continue

            # Use the configured static threshold directly.
            effective_threshold = threshold
            threshold_ratio = effective_threshold / 100.0
            upl_ratio = self._extract_float(pos.get("uplRatio"))
            self._emit_debug(
                f"Skimming: {symbol} uplRatio={upl_ratio!r} ({(upl_ratio * 100) if upl_ratio is not None else 'n/a'}%), "
                f"threshold={effective_threshold:.2f}%, sl_pct={sl_pct!r}, pos={pos_val!r}, "
                f"mgnMode={pos.get('mgnMode')!r}, posSide={pos.get('posSide')!r}"
            )
            if upl_ratio is None:
                self._emit_debug(f"Skimming: {symbol} — uplRatio missing from position data, cannot evaluate")
                continue
            hit_tp = upl_ratio >= threshold_ratio
            hit_sl = sl_ratio is not None and upl_ratio <= sl_ratio
            if not hit_tp and not hit_sl:
                self._emit_debug(
                    f"Skimming: {symbol} — uplRatio {upl_ratio:.4%} within range "
                    f"[{sl_ratio:.4%} .. {threshold_ratio:.4%}], no action"
                    if sl_ratio is not None else
                    f"Skimming: {symbol} — uplRatio {upl_ratio:.4%} below threshold {threshold_ratio:.4%}, no action"
                )
                continue
            trigger_reason = "TP" if hit_tp else "SL"
            pos_side = str(pos.get("posSide", "")).lower()
            trade_mode = str(pos.get("mgnMode") or "").lower() or None
            if pos_side in ("long",):
                close_side, effective_pos_side = "sell", "long"
            elif pos_side in ("short",):
                close_side, effective_pos_side = "buy", "short"
            else:  # "net" or unset — determine direction from sign of pos
                close_side = "sell" if pos_val > 0 else "buy"
                effective_pos_side = None
            contracts = abs(pos_val)
            self._skimming_triggered.add(symbol)
            self._emit_debug(
                f"Skimming {trigger_reason} triggered: {symbol} uplRatio={upl_ratio:.4%} "
                f"({'>='+str(round(threshold_ratio*100,4))+'%' if hit_tp else '<='+str(round(sl_ratio*100,4))+'%'}); "
                f"submitting {close_side} close, contracts={contracts}, posSide={effective_pos_side!r}, tdMode={trade_mode!r}"
            )
            asyncio.create_task(
                self._skim_close_position(symbol, close_side, effective_pos_side, contracts, trade_mode),
                name=f"skim-close-{symbol}",
            )

    async def _shotgun_close_position(
        self,
        symbol: str,
        close_side: str,
        pos_side: str | None,
        contracts: float,
        trade_mode: str | None,
    ) -> None:
        """Submit a market reduce-only order on behalf of the Shotgun strategy.

        On success the symbol stays in ``_shotgun_closing`` until the position
        settles and is pruned by the Alternator's ``active_symbols`` logic.
        On rejection or exception the symbol is removed immediately so the
        Alternator can resume protecting the still-open position.
        """
        coid = self._generate_client_order_id("shot")
        resolved_trade_mode = trade_mode or "cross"
        accepted = False
        try:
            result = await self._submit_order(
                symbol=symbol,
                side=close_side,
                pos_side=pos_side,
                size=contracts,
                trade_mode=resolved_trade_mode,
                order_type="market",
                reduce_only=True,
                client_order_id=coid,
                attach_algo_orders=None,
            )
            if result is None:
                self._emit_debug(f"Shotgun: {symbol} — trade API unavailable")
            else:
                order_result = result[0] if isinstance(result, tuple) else result
                if order_result:
                    self._emit_debug(f"Shotgun: {symbol} close order accepted")
                    accepted = True
                else:
                    self._emit_debug(f"Shotgun: {symbol} close order rejected — Alternator will resume")
        except Exception as exc:
            logger.warning("Shotgun close order error for %s: %s", symbol, exc)
        finally:
            if not accepted:
                self._shotgun_closing.discard(symbol)

    async def _skim_close_position(
        self,
        symbol: str,
        close_side: str,
        pos_side: str | None,
        contracts: float,
        trade_mode: str | None,
    ) -> None:
        """Submit a market reduce-only order to close a position that hit the skimming threshold."""
        coid = self._generate_client_order_id("skim")
        # Honor the margin mode of the position itself (isolated or cross). OKX requires the
        # close order tdMode to match the open position.  Fall back to "cross" only if absent.
        resolved_trade_mode = trade_mode or "cross"
        try:
            result = await self._submit_order(
                symbol=symbol,
                side=close_side,
                pos_side=pos_side,
                size=contracts,
                trade_mode=resolved_trade_mode,
                order_type="market",
                reduce_only=True,
                client_order_id=coid,
                attach_algo_orders=None,
            )
            if result is None:
                self._emit_debug(f"Skimming: {symbol} — trade API unavailable, will retry")
                self._skimming_triggered.discard(symbol)
                return
            order_result = result[0] if isinstance(result, tuple) else result
            if order_result:
                self._emit_debug(f"Skimming: {symbol} close order accepted")
            else:
                self._emit_debug(f"Skimming: {symbol} close order rejected, will retry")
                self._skimming_triggered.discard(symbol)
        except Exception as exc:
            logger.warning("Skimming close order error for %s: %s", symbol, exc)
            self._skimming_triggered.discard(symbol)

    # ── Shotgun strategy ──────────────────────────────────────────────────────

    def record_shotgun_baseline(self, equity: float) -> None:
        """Capture the equity anchor at the start of each prompt-scheduler cycle.

        Called by the prompt scheduler immediately after refreshing the snapshot.
        Always resets ``_shotgun_fired`` so the strategy can fire once per cycle,
        but only re-anchors the baseline equity when the account is flat (no open
        positions).  While positions are open the baseline stays fixed at the
        pre-entry value so that Shotgun always measures from true entry-cycle
        equity rather than resetting to a post-loss low and firing prematurely.
        """
        if equity <= 0:
            return
        # Always allow one Shotgun check per scheduler cycle.
        self._shotgun_fired = False
        # Only move the baseline when the account is flat.
        snapshot = self._last_full_snapshot
        has_open = False
        if snapshot:
            positions: list[dict[str, Any]] = snapshot.get("positions") or []
            has_open = any(
                isinstance(p, dict) and (self._extract_float(p.get("pos")) or 0) != 0
                for p in positions
            )
        if not has_open:
            self._shotgun_baseline_equity = float(equity)
            self._emit_debug(f"Shotgun: baseline equity set to {equity:.4f} USDT")
        else:
            retained = (
                f"{self._shotgun_baseline_equity:.4f} USDT"
                if self._shotgun_baseline_equity is not None
                else "unset"
            )
            self._emit_debug(
                f"Shotgun: baseline retained at {retained} (positions open)"
            )

    async def _check_shotgun(self) -> None:
        """Close positions when total account equity has moved past configured TP/SL thresholds.

        Compares ``account_equity`` in the in-memory snapshot against
        ``_shotgun_baseline_equity`` (set at the last prompt-scheduler run).
        Fires at most once per scheduler cycle (guarded by ``_shotgun_fired``).

        Config keys (under strategy.shotgun):
          enabled            – bool, must be True
          tp_pct             – float | None, close ALL when equity gained ≥ this %
          tp_usd             – float | None, close ALL when equity gained ≥ this USDT
          sl_pct             – float | None, close when equity dropped ≥ this %
          sl_usd             – float | None, close when equity dropped ≥ this USDT
          close_only_negative – bool (default False), on SL: close only positions
                               with uplRatio < 0 instead of all positions
        """
        shotgun = self._strategy_config.get("shotgun") or {}
        if not shotgun.get("enabled"):
            return
        if self._shotgun_fired:
            return
        snapshot = self._last_full_snapshot
        if not snapshot:
            return

        # No point tracking equity when there's nothing to close.
        positions: list[dict[str, Any]] = snapshot.get("positions") or []
        has_open = any(
            isinstance(p, dict) and (self._extract_float(p.get("pos")) or 0) != 0
            for p in positions
        )
        if not has_open:
            self._shotgun_baseline_equity = None
            self._shotgun_fired = False
            return

        current_equity = self._extract_float(snapshot.get("account_equity"))
        if current_equity is None:
            return

        if self._shotgun_baseline_equity is None:
            # Bootstrap baseline from current equity so the strategy starts
            # tracking immediately, even before the scheduler has run a tick.
            self._shotgun_baseline_equity = current_equity
            self._emit_debug(
                f"Shotgun: baseline auto-bootstrapped to {current_equity:.4f} USDT"
            )
            return

        baseline = self._shotgun_baseline_equity
        delta_usd = current_equity - baseline
        delta_pct = (delta_usd / baseline * 100.0) if baseline > 0 else 0.0

        tp_pct = self._extract_float(shotgun.get("tp_pct"))
        tp_usd = self._extract_float(shotgun.get("tp_usd"))
        sl_pct = self._extract_float(shotgun.get("sl_pct"))
        sl_usd = self._extract_float(shotgun.get("sl_usd"))
        close_only_negative = bool(shotgun.get("close_only_negative", False))

        self._emit_debug(
            f"Shotgun: equity baseline={baseline:.4f} current={current_equity:.4f} "
            f"delta={delta_usd:+.4f} USDT ({delta_pct:+.4f}%); "
            f"tp_pct={tp_pct} tp_usd={tp_usd} sl_pct={sl_pct} sl_usd={sl_usd} "
            f"close_only_negative={close_only_negative}"
        )

        hit_tp = (tp_pct is not None and delta_pct >= tp_pct) or (
            tp_usd is not None and delta_usd >= tp_usd
        )
        hit_sl = (sl_pct is not None and delta_pct <= -abs(sl_pct)) or (
            sl_usd is not None and delta_usd <= -abs(sl_usd)
        )

        if not hit_tp and not hit_sl:
            return

        trigger_reason = "TP" if hit_tp else "SL"
        if not positions:
            self._emit_debug(f"Shotgun {trigger_reason}: no open positions to close")
            self._shotgun_fired = True
            return

        self._shotgun_fired = True
        self._emit_debug(
            f"Shotgun {trigger_reason} triggered: delta={delta_usd:+.4f} USDT ({delta_pct:+.4f}%); "
            f"closing {'negative-PnL' if (hit_sl and close_only_negative) else 'all'} positions"
        )

        for pos in positions:
            if not isinstance(pos, dict):
                continue
            symbol = str(pos.get("instId", "")).upper()
            if not symbol:
                continue
            pos_val = self._extract_float(pos.get("pos"))
            if not pos_val or pos_val == 0:
                continue

            # SL + close_only_negative: skip positions with positive unrealized PnL
            if hit_sl and close_only_negative:
                upl_ratio = self._extract_float(pos.get("uplRatio"))
                if upl_ratio is not None and upl_ratio >= 0:
                    self._emit_debug(
                        f"Shotgun SL: skipping {symbol} (uplRatio={upl_ratio:.4%} ≥ 0, close_only_negative=True)"
                    )
                    continue

            pos_side = str(pos.get("posSide", "")).lower()
            trade_mode = str(pos.get("mgnMode") or "").lower() or None
            if pos_side == "long":
                close_side, effective_pos_side = "sell", "long"
            elif pos_side == "short":
                close_side, effective_pos_side = "buy", "short"
            else:
                close_side = "sell" if (pos_val > 0) else "buy"
                effective_pos_side = None

            contracts = abs(pos_val)
            self._emit_debug(
                f"Shotgun {trigger_reason}: closing {symbol} side={close_side} "
                f"contracts={contracts} posSide={effective_pos_side!r}"
            )
            self._shotgun_closing.add(symbol)
            asyncio.create_task(
                self._shotgun_close_position(symbol, close_side, effective_pos_side, contracts, trade_mode),
                name=f"shotgun-close-{symbol}",
            )

    # ── Protector strategy ───────────────────────────────────────────────────

    async def _check_protector(self) -> None:
        """Ratchet each position's stop-loss into profit as unrealised PnL climbs.

        Runs every ``_positions_refresh_interval`` seconds inside
        ``_positions_refresh_loop``.  Fires an amendment task for a symbol at
        most once at a time (guarded by ``_protector_updating``).

        Config keys (under strategy.protector):
          enabled      – bool, must be True
          activate_pct – float, minimum uplRatio % before the strategy activates
          step_pct     – float, PnL % increment at which SL is re-evaluated
          lock_ratio   – float, fraction of the reached step to lock in as SL

        Formula (long example, activate=10, step=10, lock=0.5):
          uplRatio 12 % → step 1 → effective_lock=50%  → SL at entry × (1 + 5 %)
          uplRatio 22 % → step 2 → effective_lock=75%  → SL at entry × (1 + 15 %)
          uplRatio 32 % → step 3 → effective_lock=83%  → SL at entry × (1 + 25 %)
        SL only ever moves in the profitable direction (ratchet).
        effective_lock = 1 − (1 − lock_ratio) / step_number
        """
        protector = self._strategy_config.get("protector") or {}
        if not protector.get("enabled"):
            return
        activate_pct = self._extract_float(protector.get("activate_pct"))
        step_pct = self._extract_float(protector.get("step_pct"))
        lock_ratio = self._extract_float(protector.get("lock_ratio"))
        if not activate_pct or not step_pct or not lock_ratio:
            self._emit_debug(
                f"Protector: invalid config (activate_pct={activate_pct!r}, "
                f"step_pct={step_pct!r}, lock_ratio={lock_ratio!r}) — skipping"
            )
            return
        if activate_pct <= 0 or step_pct <= 0 or lock_ratio <= 0:
            self._emit_debug(
                f"Protector: config values must be > 0 "
                f"(activate_pct={activate_pct}, step_pct={step_pct}, lock_ratio={lock_ratio}) — skipping"
            )
            return

        snapshot = self._last_full_snapshot
        if not snapshot:
            self._emit_debug("Protector: no snapshot available yet — skipping")
            return
        positions: list[dict[str, Any]] = snapshot.get("positions") or []
        if not positions:
            self._emit_debug("Protector: snapshot has no open positions")
            return

        self._emit_debug(
            f"Protector: checking {len(positions)} position(s), "
            f"activate_pct={activate_pct}%, step_pct={step_pct}%, lock_ratio={lock_ratio}"
        )
        for pos in positions:
            if not isinstance(pos, dict):
                continue
            symbol = str(pos.get("instId", "")).upper()
            if not symbol:
                continue
            if symbol in self._protector_updating:
                self._emit_debug(f"Protector: {symbol} update already in-flight — skipping")
                continue
            pos_val = self._extract_float(pos.get("pos"))
            if not pos_val or pos_val == 0:
                continue
            upl_ratio = self._extract_float(pos.get("uplRatio"))
            upl_pct = upl_ratio * 100.0 if upl_ratio is not None else None
            self._emit_debug(
                f"Protector: {symbol} uplRatio={upl_ratio!r} "
                f"({f'{upl_pct:.2f}%' if upl_pct is not None else 'n/a'}), "
                f"activate_pct={activate_pct}%, avgPx={pos.get('avgPx')!r}"
            )
            if upl_ratio is None or upl_ratio <= 0:
                continue
            if upl_pct < activate_pct:
                continue

            # Snap down to the nearest step boundary.
            step_level = math.floor(upl_pct / step_pct) * step_pct
            if step_level <= 0:
                continue
            # Progressive lock: at step N the effective lock ratio grows towards 1.0
            # so the SL trails price more tightly as profits compound.
            # Formula: effective_lock = 1 - (1 - lock_ratio) / step_number
            # At step 1: lock_ratio (base); at step 2: midpoint; approaches 1.0.
            step_number = step_level / step_pct  # e.g. 1.0, 2.0, 3.0 …
            effective_lock = 1.0 - (1.0 - lock_ratio) / step_number
            new_sl_pct = step_level * effective_lock

            avg_px = self._extract_float(pos.get("avgPx"))
            if not avg_px or avg_px <= 0:
                continue

            pos_side = str(pos.get("posSide", "")).lower()
            if pos_side == "long" or (not pos_side and pos_val > 0):
                new_sl_price = avg_px * (1.0 + new_sl_pct / 100.0)
                is_long = True
            elif pos_side == "short" or (not pos_side and pos_val < 0):
                new_sl_price = avg_px * (1.0 - new_sl_pct / 100.0)
                is_long = False
            else:
                continue

            # Ratchet: only update if the new SL is strictly better than current.
            current_protection = self._position_protection.get(symbol) or {}
            current_sl = self._extract_float(current_protection.get("stop_loss"))
            if current_sl is not None:
                if is_long and new_sl_price <= current_sl:
                    self._emit_debug(
                        f"Protector: {symbol} SL already at {current_sl:.6f} "
                        f"\u2265 new {new_sl_price:.6f} \u2014 no update"
                    )
                    continue
                if not is_long and new_sl_price >= current_sl:
                    self._emit_debug(
                        f"Protector: {symbol} SL already at {current_sl:.6f} "
                        f"\u2264 new {new_sl_price:.6f} \u2014 no update"
                    )
                    continue

            trade_mode = str(pos.get("mgnMode") or "").lower() or "cross"
            action = "BUY" if is_long else "SELL"
            resolved_pos_side = pos_side if pos_side in ("long", "short") else None
            self._emit_debug(
                f"Protector: {symbol} uplRatio={upl_pct:.2f}% step={step_level:.1f}% "
                f"lock={effective_lock:.2%} (base={lock_ratio:.2%}) \u2192 new SL {new_sl_pct:.2f}% above entry "
                f"({avg_px:.6f}) = {new_sl_price:.6f}"
            )
            self._protector_updating.add(symbol)
            asyncio.create_task(
                self._protector_update_sl(
                    symbol=symbol,
                    new_sl_price=new_sl_price,
                    pos_side=resolved_pos_side,
                    trade_mode=trade_mode,
                    action=action,
                ),
                name=f"protector-sl-{symbol}",
            )

    async def _protector_update_sl(
        self,
        *,
        symbol: str,
        new_sl_price: float,
        pos_side: str | None,
        trade_mode: str,
        action: str,
    ) -> None:
        """Cancel the existing TP/SL algo and re-place it with the ratcheted SL price."""
        symbol_key = symbol.upper()
        try:
            # Capture TP before cancellation removes the protection cache entry.
            current_protection = self._position_protection.get(symbol_key) or {}
            current_tp = self._extract_float(current_protection.get("take_profit"))
            await self._cancel_position_protection(symbol)
            # Brief pause so OKX registers the cancellation before the new order arrives.
            await asyncio.sleep(0.5)
            result = await self._place_position_protection(
                symbol=symbol,
                trade_mode=trade_mode,
                action=action,
                take_profit_price=current_tp,
                stop_loss_price=new_sl_price,
                dual_side_mode=bool(pos_side),
                pos_side=pos_side,
            )
            if result:
                self._emit_debug(
                    f"Protector: {symbol_key} SL moved to {new_sl_price:.6f} "
                    f"(tp preserved={current_tp}, algo={result.get('algo_cl_ord_id')})"
                )
            else:
                self._emit_debug(
                    f"Protector: failed to place updated SL for {symbol_key}"
                )
        except Exception as exc:  # pragma: no cover - network safety
            logger.warning("Protector SL update error for %s: %s", symbol_key, exc)
        finally:
            self._protector_updating.discard(symbol_key)

    # ── Trade management (breakeven / partial TP / time stop / cooldown) ────

    def _trade_mgmt_config(self) -> dict[str, Any]:
        """Return the trade_management config block (under strategy.trade_management)."""
        return (self._strategy_config.get("trade_management") or {}) if self._strategy_config else {}

    def _trade_mgmt_config_for(self, strategy_name: str | None) -> dict[str, Any]:
        """Trade management for a position of *strategy_name*: the global block
        with that launcher strategy's ``trade_management`` overrides merged in."""
        strat_cfg = None
        if strategy_name:
            strat_cfg = (self._launcher_config.get("strategies") or {}).get(strategy_name)
        return effective_trade_management(self._trade_mgmt_config(), strat_cfg)

    def _any_strategy_tm_enabled(self) -> bool:
        """True when some launcher strategy enables trade management itself."""
        for cfg in (self._launcher_config.get("strategies") or {}).values():
            ov = cfg.get("trade_management") if isinstance(cfg, dict) else None
            if isinstance(ov, dict) and bool(ov.get("enabled")):
                return True
        return False

    def _seed_trade_mgmt_state(
        self,
        *,
        symbol: str,
        side: str,
        strategy_name: str = "",
        attach_algo_orders: list[dict[str, Any]] | None = None,
        entry_price: float | None = None,
        tp_price: float | None = None,
        sl_price: float | None = None,
        strategy_exit: dict[str, Any] | None = None,
        entry_ts: float | None = None,
    ) -> None:
        """Initialise trade-management state for a newly opened launcher position.

        ``strategy_exit`` (``StrategyExitParams.to_dict()``) marks a position
        whose strategy owns its exits (wick_rejection §3.2): it is seeded even
        when global trade management is disabled, and
        ``_check_trade_management`` applies ``compute_strategy_exit`` to it
        instead of (or, with ``use_global_trade_management``, as well as) the
        global rules.
        """
        symbol_key = symbol.upper()
        tm = self._trade_mgmt_config_for(strategy_name)
        exit_params = StrategyExitParams.from_dict(strategy_exit)
        if not tm.get("enabled") and exit_params is None:
            return
        # Prefer explicit prices; fall back to attached algo orders / protection cache.
        if tp_price is None or sl_price is None:
            for algo in attach_algo_orders or []:
                if not isinstance(algo, dict):
                    continue
                if tp_price is None:
                    tp_price = self._extract_float(algo.get("tpTriggerPx") or algo.get("tpOrdPx"))
                if sl_price is None:
                    sl_price = self._extract_float(algo.get("slTriggerPx") or algo.get("slOrdPx"))
        if tp_price is None or sl_price is None:
            prot = self._position_protection.get(symbol_key) or {}
            if tp_price is None:
                tp_price = self._extract_float(prot.get("take_profit"))
            if sl_price is None:
                sl_price = self._extract_float(prot.get("stop_loss"))
        if entry_price is None or entry_price <= 0:
            entry_price = self.get_last_price(symbol_key)
        risk_pct: float | None = None
        if entry_price and entry_price > 0 and sl_price and sl_price > 0:
            if side == "long":
                risk_pct = (entry_price - sl_price) / entry_price * 100.0
            else:
                risk_pct = (sl_price - entry_price) / entry_price * 100.0
            if risk_pct is not None and risk_pct <= 0:
                risk_pct = None
        self._trade_mgmt_state[symbol_key] = {
            "side": side,
            "strategy": strategy_name,
            "entry_price": entry_price,
            # Re-hydration passes the DB entry time so a time stop keeps
            # counting from the real entry, not from the restart.
            "entry_ts": entry_ts if entry_ts and entry_ts > 0 else time.time(),
            "tp_price": tp_price,
            "sl_price": sl_price,
            "risk_pct": risk_pct,
            "breakeven_done": False,
            "partial_done": False,
            "strategy_exit": exit_params.to_dict() if exit_params else None,
            "initial_contracts": None,
            # Peak favorable excursion (best unrealized PnL reached during the
            # trade), tracked so the performance summary can flag stop-outs
            # that were once in profit.
            "peak_pnl_pct": None,
            "peak_pnl_usd": None,
        }
        self._emit_debug(
            f"TradeMgmt: seeded {symbol_key} side={side} entry={entry_price} "
            f"tp={tp_price} sl={sl_price} risk_pct={risk_pct}"
        )

    def _clear_trade_mgmt_state(self, symbol: str, *, reason: str = "") -> None:
        """Clear trade-management state and optionally start a re-entry cooldown."""
        symbol_key = symbol.upper()
        had_state = symbol_key in self._trade_mgmt_state
        old_state = self._trade_mgmt_state.pop(symbol_key, None) or {}
        self._trade_mgmt_partial_closing.discard(symbol_key)
        self._trade_mgmt_time_closing.discard(symbol_key)
        self._trade_mgmt_be_updating.discard(symbol_key)
        self._trade_mgmt_trailing_updating.discard(symbol_key)
        self._trade_mgmt_regime_closing.discard(symbol_key)
        self._trade_mgmt_rollover_closing.discard(symbol_key)
        if not had_state:
            return
        # A strategy that owns its exits uses its own re-entry cooldown
        # (wick_rejection ``reentry_cooldown_minutes``) instead of the global one.
        owned = StrategyExitParams.from_dict(old_state.get("strategy_exit"))
        if (
            owned is not None
            and owned.tp_order_mode == "limit"
            and reason in self._POSITION_GONE_REASONS
        ):
            self._schedule_tp_limit_cleanup(symbol_key)
        if owned is not None:
            cooldown_sec = owned.reentry_cooldown_seconds
        else:
            tm = self._trade_mgmt_config_for(old_state.get("strategy"))
            cooldown_sec = self._extract_float(tm.get("reentry_cooldown_seconds")) or 0.0
        if cooldown_sec > 0:
            self._reentry_cooldown_until[symbol_key] = time.time() + cooldown_sec
            self._emit_debug(
                f"TradeMgmt: {symbol_key} cleared ({reason}); "
                f"re-entry cooldown {cooldown_sec:.0f}s"
            )
        else:
            self._emit_debug(f"TradeMgmt: {symbol_key} cleared ({reason})")

    def _is_reentry_blocked(self, symbol: str) -> bool:
        """Return True if *symbol* is still inside the re-entry cooldown window."""
        symbol_key = symbol.upper()
        until = self._reentry_cooldown_until.get(symbol_key)
        if until is None:
            return False
        if time.time() >= until:
            self._reentry_cooldown_until.pop(symbol_key, None)
            return False
        return True

    async def _check_trade_management(self) -> None:
        """Apply breakeven stop, partial take-profit, trailing stop, software-stop loss, and time-stop rules.

        Config lives under ``strategy.trade_management``:
          enabled                  – bool
          breakeven_enabled        – bool (default True)
          breakeven_at_r           – float, move SL to entry after this R (default 0.7)
          breakeven_buffer_pct     – float, tiny buffer beyond entry (default 0.05)
          partial_tp_enabled       – bool (default True)
          partial_tp_at_r          – float, take partial at this R (default 0.8)
          partial_tp_fraction      – float, fraction of position to close (default 0.5)
          time_stop_enabled        – bool (default True)
          time_stop_seconds        – float, max hold time (default 2700 = 45m)
          time_stop_min_r          – float, only time-stop if progress < this R (default 0.3)
          reentry_cooldown_seconds – float, block re-entry after close (default 1800)
          trailing_enabled         – bool (default True), trail the remainder after partial TP
          trailing_activate_r      – float, start trailing after this R (default 0.8)
          trailing_distance_atr    – float, trail SL this many ATR% behind price (default 1.5)
          trailing_floor_r         – float, never let trailing SL go below this R (default 0.5)
          trailing_floor_profit_pct – float, profit floor as a % of notional (default 0.5);
                                      locks the runner's stop that far in profit.
                                      0/negative → legacy R floor.
          trailing_step_r          – float, only re-place SL when improvement exceeds this R (default 0.2)
          software_stop_loss_enabled – bool (default True), market-close when pnl_pct <= -sl_pct
        """
        tm = self._trade_mgmt_config()
        global_enabled = bool(tm.get("enabled"))
        # Strategy-owned exits (wick_rejection §3.2) run even when global
        # trade management is off, and so do strategies that enable their own
        # ``trade_management`` block.
        if (
            not global_enabled
            and not self._any_strategy_tm_enabled()
            and not any(
                isinstance(st, dict) and st.get("strategy_exit")
                for st in self._trade_mgmt_state.values()
            )
        ):
            return
        snapshot = self._last_full_snapshot
        if not snapshot:
            return
        positions: list[dict[str, Any]] = snapshot.get("positions") or []
        if not positions:
            # No open positions reported.  A single empty snapshot is very
            # likely a transient OKX API/WS hiccup (a real close delivers a
            # pos=0 update, not an empty list), so debounce before clearing.
            self._trade_mgmt_empty_polls += 1
            # 3 consecutive empty polls (~30s at the 10s refresh cadence)
            # before we trust it and clear orphaned state.
            if self._trade_mgmt_empty_polls < 3:
                self._emit_debug(
                    f"TradeMgmt: positions list empty "
                    f"({self._trade_mgmt_empty_polls}/3) — deferring state clear"
                )
                return
            for sym in list(self._trade_mgmt_state):
                self._clear_trade_mgmt_state(sym, reason="flat")
            self._trade_mgmt_absent_polls.clear()
            return
        # Positions came back non-empty — reset the empty-snapshot debounce.
        self._trade_mgmt_empty_polls = 0

        active_symbols = {
            str(p.get("instId", "")).upper()
            for p in positions
            if isinstance(p, dict) and self._extract_float(p.get("pos"))
        }
        # Drop state for symbols that are no longer open, but only after the
        # symbol has been absent for a few consecutive polls (debounce against
        # a transient partial positions list).
        for sym in list(self._trade_mgmt_state):
            if sym not in active_symbols:
                absent = self._trade_mgmt_absent_polls.get(sym, 0) + 1
                self._trade_mgmt_absent_polls[sym] = absent
                if absent < 3:
                    continue
                self._clear_trade_mgmt_state(sym, reason="position_closed")
                self._trade_mgmt_absent_polls.pop(sym, None)
            else:
                self._trade_mgmt_absent_polls.pop(sym, None)

        # Rule parameters are resolved per position (below): a launcher
        # strategy may override the global block with its own
        # ``trade_management`` (``effective_trade_management``).

        for pos in positions:
            if not isinstance(pos, dict):
                continue
            symbol = str(pos.get("instId", "")).upper()
            if not symbol:
                continue
            pos_val = self._extract_float(pos.get("pos"))
            if not pos_val or pos_val == 0:
                continue
            state = self._trade_mgmt_state.get(symbol)
            if state is None and not global_enabled:
                continue
            if state is None:
                # Auto-seed for positions that opened before trade_mgmt was enabled,
                # or for positions whose launcher tracking was lost.
                pos_side = str(pos.get("posSide", "")).lower()
                if pos_side == "long" or (not pos_side and pos_val > 0):
                    side = "long"
                elif pos_side == "short" or (not pos_side and pos_val < 0):
                    side = "short"
                else:
                    continue
                # Only manage symbols that are (or were) launcher-tracked.
                is_launcher = any(
                    k.endswith(f":{symbol}") or k == symbol
                    for k in self._launcher_in_position
                )
                # Also manage positions that carry live TP/SL protection on the
                # exchange — evidence the bot opened them (the launcher places
                # TP/SL algos on entry).  This covers the case where launcher
                # tracking was cleared on a close but the position re-opened
                # (e.g. a manual re-open, or a close/re-open race) and the
                # position-alignment guardrail then blocks a fresh launcher
                # entry, leaving the open position unmanaged.
                has_protection = bool(
                    (self._position_protection.get(symbol) or {}).get("stop_loss")
                    or (self._position_protection.get(symbol) or {}).get("take_profit")
                )
                # Fallback: probe the exchange for a live reduce-only TP/SL
                # algo.  The in-memory ``_position_protection`` cache is lost on
                # a state wipe (e.g. the transient empty-snapshot bug), so a
                # still-open, still-protected position would otherwise look
                # "manual" and be left unmanaged.  A live conditional algo is
                # definitive evidence the bot opened the position.
                if not is_launcher and not has_protection:
                    has_protection = await self._probe_exchange_protection(symbol)
                if not is_launcher and not has_protection:
                    continue
                avg_px = self._extract_float(pos.get("avgPx"))
                self._seed_trade_mgmt_state(
                    symbol=symbol,
                    side=side,
                    entry_price=avg_px,
                )
                state = self._trade_mgmt_state.get(symbol)
                if state is None:
                    continue

            # ── This position's rules: global + its strategy's overrides ──
            _pos_tm = self._trade_mgmt_config_for(state.get("strategy"))
            _p = resolve_tm_params(_pos_tm)
            # ``enabled`` defaults OFF here, as the global switch always did
            # (resolve_tm_params defaults it on).
            pos_tm_enabled = bool(_pos_tm.get("enabled"))
            be_enabled = _p.breakeven_enabled
            be_at_r = _p.breakeven_at_r
            be_buffer_pct = _p.breakeven_buffer_pct
            partial_enabled = _p.partial_tp_enabled
            partial_at_r = _p.partial_tp_at_r
            partial_frac = _p.partial_tp_fraction
            time_stop_enabled = _p.time_stop_enabled
            time_stop_seconds = _p.time_stop_seconds
            time_stop_min_r = _p.time_stop_min_r
            # Time-stops fire only on UNDERWATER positions by default.
            time_stop_underwater_only = _p.time_stop_underwater_only
            trailing_enabled = _p.trailing_enabled
            trailing_activate_r = _p.trailing_activate_r
            trailing_distance_atr = _p.trailing_distance_atr
            trailing_floor_r = _p.trailing_floor_r
            trailing_floor_profit_pct = _p.trailing_floor_profit_pct
            trailing_step_r = _p.trailing_step_r
            trailing_remove_tp = _p.trailing_remove_tp
            trailing_far_tp_mult = _p.trailing_far_tp_mult
            software_stop_loss_enabled = _p.software_stop_loss_enabled

            # Capture initial contracts on first observation.
            if state.get("initial_contracts") is None:
                state["initial_contracts"] = abs(pos_val)

            avg_px = self._extract_float(pos.get("avgPx")) or state.get("entry_price")
            if avg_px and avg_px > 0:
                state["entry_price"] = avg_px
            entry_price = state.get("entry_price")
            if not entry_price or entry_price <= 0:
                continue

            last_price = self.get_last_price(symbol)
            if last_price is None or last_price <= 0:
                last_price = self._extract_float(pos.get("markPx") or pos.get("last"))
            if last_price is None or last_price <= 0:
                continue

            side = state.get("side") or ("long" if pos_val > 0 else "short")
            if symbol in self._wr_addon_pending:
                self._check_wr_addon_touch(symbol, last_price)
            is_long = side == "long"
            if is_long:
                pnl_pct = (last_price - entry_price) / entry_price * 100.0
            else:
                pnl_pct = (entry_price - last_price) / entry_price * 100.0

            risk_pct = state.get("risk_pct")
            if risk_pct is None or risk_pct <= 0:
                sl_price = state.get("sl_price") or self._extract_float(
                    (self._position_protection.get(symbol) or {}).get("stop_loss")
                )
                if sl_price and sl_price > 0:
                    if is_long:
                        risk_pct = (entry_price - sl_price) / entry_price * 100.0
                    else:
                        risk_pct = (sl_price - entry_price) / entry_price * 100.0
                    if risk_pct and risk_pct > 0:
                        state["risk_pct"] = risk_pct
                        state["sl_price"] = sl_price
            r_multiple = (pnl_pct / risk_pct) if (risk_pct and risk_pct > 0) else None

            # ── Peak favorable excursion tracking ───────────────────────────
            # Track the best unrealized PnL reached during the trade so the
            # performance summary can flag stop-outs that were once in profit.
            # Uses the exchange-reported unrealized PnL (upl / uplRatio).
            upl_ratio = self._extract_float(pos.get("uplRatio"))
            upl_usd = self._extract_float(pos.get("upl"))
            upl_pct = upl_ratio * 100.0 if upl_ratio is not None else None
            peak_pct = state.get("peak_pnl_pct")
            peak_usd = state.get("peak_pnl_usd")
            peak_updated = False
            if upl_pct is not None and (peak_pct is None or upl_pct > peak_pct):
                state["peak_pnl_pct"] = upl_pct
                peak_pct = upl_pct
                peak_updated = True
            if upl_usd is not None and (peak_usd is None or upl_usd > peak_usd):
                state["peak_pnl_usd"] = upl_usd
                peak_usd = upl_usd
                peak_updated = True

            # ── Trough unfavorable excursion tracking ──────────────────────
            # Track the WORST (most negative) unrealized PnL reached during the
            # trade so the performance summary can flag take-profits that were
            # once deep underwater (i.e. the trade nearly stopped out before
            # recovering to TP).  Mirrors the peak tracking above.
            trough_pct = state.get("trough_pnl_pct")
            trough_usd = state.get("trough_pnl_usd")
            trough_updated = False
            if upl_pct is not None and (trough_pct is None or upl_pct < trough_pct):
                state["trough_pnl_pct"] = upl_pct
                trough_pct = upl_pct
                trough_updated = True
            if upl_usd is not None and (trough_usd is None or upl_usd < trough_usd):
                state["trough_pnl_usd"] = upl_usd
                trough_usd = upl_usd
                trough_updated = True

            if peak_updated or trough_updated:
                self._emit_debug(
                    f"TradeMgmt: {symbol} peak_pct={peak_pct!r} current_pct={upl_pct!r} "
                    f"peak_usd={peak_usd!r} current_usd={upl_usd!r} "
                    f"trough_pct={trough_pct!r} trough_usd={trough_usd!r}"
                )

            pos_side = str(pos.get("posSide", "")).lower()
            resolved_pos_side = pos_side if pos_side in ("long", "short") else None
            trade_mode = str(pos.get("mgnMode") or "").lower() or "isolated"
            action = "BUY" if is_long else "SELL"
            close_side = "sell" if is_long else "buy"

            # ── Strategy-owned exits (wick_rejection §3.2) ───────────────
            # Time stop + software emergency stop from the params fixed at
            # entry.  The global rules are skipped unless the strategy sets
            # ``use_global_trade_management``.
            owned_exit = StrategyExitParams.from_dict(state.get("strategy_exit"))
            if owned_exit is not None:
                if symbol in self._trade_mgmt_time_closing:
                    continue
                entry_ts = state.get("entry_ts") or 0.0
                held_sec = time.time() - entry_ts if entry_ts else 0.0
                exit_decision = compute_strategy_exit(
                    owned_exit,
                    is_long=is_long,
                    entry_price=entry_price,
                    held_seconds=held_sec,
                    high=last_price,
                    low=last_price,
                    exchange_stop_price=self._extract_float(state.get("sl_price")),
                )
                if exit_decision.close:
                    if exit_decision.reason == "emergency_stop":
                        detail = (
                            f"price {last_price:g} crossed software stop "
                            f"{exit_decision.stop_price:g} ({owned_exit.software_stop_pct:g}% "
                            f"from entry {entry_price:g})"
                        )
                    elif exit_decision.reason == "fallback_stop":
                        detail = (
                            f"price {last_price:g} is past the fallback stop "
                            f"{exit_decision.stop_price:g} ({owned_exit.fallback_stop_pct:g}% "
                            f"past the exchange stop {state.get('sl_price')}) and the position "
                            f"is still open: the exchange stop did not close it"
                        )
                        self._record_execution_feedback(
                            symbol,
                            "Fallback stop: exchange stop did not close the position; closing at market",
                            level="warning",
                            meta={"last_price": last_price, "fallback_stop": exit_decision.stop_price},
                        )
                    else:
                        detail = (
                            f"held {held_sec:.0f}s >= {owned_exit.max_hold_seconds:.0f}s "
                            f"(pnl {pnl_pct:+.2f}%)"
                        )
                    strat_label = state.get("strategy") or "strategy"
                    self._emit_debug(
                        f"TradeMgmt {exit_decision.reason}: {symbol} [{strat_label}] "
                        f"{detail} — closing"
                    )
                    self._trade_mgmt_time_closing.add(symbol)
                    asyncio.create_task(
                        self._trade_mgmt_full_close(
                            symbol=symbol,
                            close_side=close_side,
                            pos_side=resolved_pos_side,
                            contracts=abs(pos_val),
                            trade_mode=trade_mode,
                            reason=str(exit_decision.reason),
                        ),
                        name=f"trade-mgmt-{exit_decision.reason}-{symbol}",
                    )
                    continue
                if not (pos_tm_enabled and owned_exit.use_global_trade_management):
                    continue

            # Trade management off for this position (globally, or by its
            # strategy's override).  Previously a tracked position was managed
            # by the global rules whenever any strategy-owned exit was open,
            # even with global trade management off.
            if not pos_tm_enabled:
                continue

            # ── Software-stop loss ────────────────────────────────────────
            # Market-close when the monitored PnL crosses the SL threshold instead
            # of relying on a visible resting SL algo order. This hides the real
            # exit level from the order book (anti stop-hunting). A wide structural
            # disaster SL in the book remains as the safety net for process death /
            # disconnect / flash crashes.
            if (
                software_stop_loss_enabled
                and risk_pct is not None
                and risk_pct > 0
                and pnl_pct <= -risk_pct
                and symbol not in self._trade_mgmt_time_closing
                and symbol not in self._trade_mgmt_regime_closing
            ):
                self._emit_debug(
                    f"TradeMgmt software-stop: {symbol} pnl_pct={pnl_pct:.2f}% "
                    f"<= -risk_pct={-risk_pct:.2f}% (R={r_multiple:.2f}) — closing"
                )
                self._trade_mgmt_time_closing.add(symbol)
                asyncio.create_task(
                    self._trade_mgmt_full_close(
                        symbol=symbol,
                        close_side=close_side,
                        pos_side=resolved_pos_side,
                        contracts=abs(pos_val),
                        trade_mode=trade_mode,
                    ),
                    name=f"trade-mgmt-softstop-{symbol}",
                )
                continue

            # ── Breakeven stop ──────────────────────────────────────────
            if (
                be_enabled
                and not state.get("breakeven_done")
                and r_multiple is not None
                and r_multiple >= be_at_r
                and symbol not in self._trade_mgmt_be_updating
            ):
                new_sl = compute_breakeven_sl(
                    is_long=is_long,
                    entry_price=entry_price,
                    breakeven_buffer_pct=be_buffer_pct,
                )
                current_sl = self._extract_float(
                    (self._position_protection.get(symbol) or {}).get("stop_loss")
                ) or state.get("sl_price")
                should_move = True
                if current_sl is not None:
                    if is_long and new_sl <= current_sl:
                        should_move = False
                    if not is_long and new_sl >= current_sl:
                        should_move = False
                if should_move:
                    self._emit_debug(
                        f"TradeMgmt BE: {symbol} R={r_multiple:.2f} ≥ {be_at_r:.2f} "
                        f"→ move SL to {new_sl:.6f} (entry={entry_price:.6f})"
                    )
                    state["breakeven_done"] = True
                    state["sl_price"] = new_sl
                    self._trade_mgmt_be_updating.add(symbol)
                    asyncio.create_task(
                        self._trade_mgmt_move_sl(
                            symbol=symbol,
                            new_sl_price=new_sl,
                            pos_side=resolved_pos_side,
                            trade_mode=trade_mode,
                            action=action,
                        ),
                        name=f"trade-mgmt-be-{symbol}",
                    )

            # ── Partial take-profit ─────────────────────────────────────
            if (
                partial_enabled
                and not state.get("partial_done")
                and r_multiple is not None
                and r_multiple >= partial_at_r
                and partial_frac > 0
                and partial_frac < 1.0
                and symbol not in self._trade_mgmt_partial_closing
            ):
                contracts = abs(pos_val)
                close_sz = contracts * partial_frac
                if close_sz > 0:
                    self._emit_debug(
                        f"TradeMgmt partial TP: {symbol} R={r_multiple:.2f} ≥ {partial_at_r:.2f} "
                        f"→ close {partial_frac:.0%} ({close_sz:.4f} of {contracts:.4f})"
                    )
                    state["partial_done"] = True
                    self._trade_mgmt_partial_closing.add(symbol)
                    asyncio.create_task(
                        self._trade_mgmt_partial_close(
                            symbol=symbol,
                            close_side=close_side,
                            pos_side=resolved_pos_side,
                            contracts=close_sz,
                            trade_mode=trade_mode,
                        ),
                        name=f"trade-mgmt-partial-{symbol}",
                    )

            # ── Trailing stop (asymmetric exit on the remainder) ─────────
            # After the partial TP, let the remainder run and trail the SL behind
            # price instead of capping it at a fixed TP. The trailing SL only ever
            # moves in the profitable direction (ratchet) and never goes below the
            # floor R, so a winner that reverses closes at no worse than the floor.
            if (
                trailing_enabled
                and trailing_distance_atr > 0
                and r_multiple is not None
                and r_multiple >= trailing_activate_r
                and risk_pct is not None
                and risk_pct > 0
                and symbol not in self._trade_mgmt_trailing_updating
                and symbol not in self._trade_mgmt_time_closing
                and symbol not in self._trade_mgmt_regime_closing
            ):
                # ATR% for the trade timeframe, from the snapshot indicators.
                atr_tf_pct = self._extract_float(
                    ((snapshot.get("market_data") or {}).get(symbol) or {})
                    .get("indicators", {})
                    .get("atr_pct")
                )
                if atr_tf_pct is None or atr_tf_pct <= 0:
                    atr_tf_pct = risk_pct  # fallback: use the SL distance as ATR proxy

                # Trailing SL distance behind price (in price units).
                new_sl, floor_sl = compute_trailing_sl(
                    is_long=is_long,
                    entry_price=entry_price,
                    mark_price=last_price,
                    risk_pct=risk_pct,
                    atr_pct=atr_tf_pct,
                    trailing_distance_atr=trailing_distance_atr,
                    trailing_floor_r=trailing_floor_r,
                    trailing_floor_profit_pct=trailing_floor_profit_pct,
                )

                # Ratchet: only update if strictly better than the current SL by
                # at least trailing_step_r * risk_pct (avoids re-placing every tick).
                current_sl = self._extract_float(
                    (self._position_protection.get(symbol) or {}).get("stop_loss")
                ) or state.get("sl_price")
                step_dist = trailing_step_r * risk_pct / 100.0 * entry_price
                should_update = should_ratchet_sl(
                    is_long=is_long,
                    current_sl=current_sl,
                    new_sl=new_sl,
                    step_distance=step_dist,
                )
                if should_update:
                    # Asymmetric exit: once the partial has fired, drop the fixed
                    # TP on the runner (unless a far-out safety TP is configured)
                    # so the trailing stop is the profit-taker.
                    _remove_tp = trailing_remove_tp and state.get("partial_done")
                    _far_tp = None
                    if not _remove_tp and trailing_far_tp_mult is not None and risk_pct > 0:
                        _far_tp = compute_far_tp(
                            is_long=is_long,
                            entry_price=entry_price,
                            risk_pct=risk_pct,
                            trailing_far_tp_mult=trailing_far_tp_mult,
                        )
                    self._emit_debug(
                        f"TradeMgmt trailing: {symbol} R={r_multiple:.2f} ≥ "
                        f"{trailing_activate_r:.2f} → SL {current_sl if current_sl is not None else 'n/a'} "
                        f"→ {new_sl:.6f} (floor {floor_sl:.6f}, atr_pct={atr_tf_pct:.2f}, "
                        f"remove_tp={_remove_tp})"
                    )
                    state["sl_price"] = new_sl
                    self._trade_mgmt_trailing_updating.add(symbol)
                    asyncio.create_task(
                        self._trade_mgmt_move_sl(
                            symbol=symbol,
                            new_sl_price=new_sl,
                            pos_side=resolved_pos_side,
                            trade_mode=trade_mode,
                            action=action,
                            remove_tp=_remove_tp,
                            take_profit_price=_far_tp,
                        ),
                        name=f"trade-mgmt-trailing-{symbol}",
                    )

            # ── Time stop ───────────────────────────────────────────────
            if (
                time_stop_enabled
                and time_stop_seconds > 0
                and symbol not in self._trade_mgmt_time_closing
            ):
                entry_ts = state.get("entry_ts") or 0.0
                held_sec = time.time() - entry_ts if entry_ts else 0.0
                progress_ok = (
                    r_multiple is None
                    or r_multiple < time_stop_min_r
                )
                # Underwater-only gate: don't churn a position that is not
                # actually losing money (see `time_stop_underwater_only`).
                underwater_ok = (not time_stop_underwater_only) or pnl_pct < 0.0
                if held_sec >= time_stop_seconds and progress_ok and underwater_ok:
                    self._emit_debug(
                        f"TradeMgmt time-stop: {symbol} held {held_sec:.0f}s ≥ "
                        f"{time_stop_seconds:.0f}s with R="
                        f"{f'{r_multiple:.2f}' if r_multiple is not None else 'n/a'} "
                        f"< {time_stop_min_r:.2f} — closing"
                    )
                    self._trade_mgmt_time_closing.add(symbol)
                    asyncio.create_task(
                        self._trade_mgmt_full_close(
                            symbol=symbol,
                            close_side=close_side,
                            pos_side=resolved_pos_side,
                            contracts=abs(pos_val),
                            trade_mode=trade_mode,
                        ),
                        name=f"trade-mgmt-timeout-{symbol}",
                    )

    async def _trade_mgmt_move_sl(
        self,
        *,
        symbol: str,
        new_sl_price: float,
        pos_side: str | None,
        trade_mode: str,
        action: str,
        remove_tp: bool = False,
        take_profit_price: float | None = None,
    ) -> None:
        """Move stop-loss to breakeven (or better), preserving or dropping existing TP.

        When ``remove_tp`` is True, the fixed take-profit is omitted from the
        re-placed protection so the trailing stop becomes the profit-taker on the
        runner (asymmetric exit).  ``take_profit_price``, when set, overrides the
        preserved TP (e.g. a far-out safety TP from ``trailing_far_tp_mult``).
        """
        symbol_key = symbol.upper()
        try:
            current_protection = self._position_protection.get(symbol_key) or {}
            current_tp = self._extract_float(current_protection.get("take_profit"))
            if remove_tp:
                new_tp = take_profit_price
            else:
                new_tp = take_profit_price if take_profit_price is not None else current_tp
            await self._cancel_position_protection(symbol)
            await asyncio.sleep(0.5)
            result = await self._place_position_protection(
                symbol=symbol,
                trade_mode=trade_mode,
                action=action,
                take_profit_price=new_tp,
                stop_loss_price=new_sl_price,
                dual_side_mode=bool(pos_side),
                pos_side=pos_side,
            )
            if result:
                tp_desc = f"{new_tp}" if new_tp else "removed"
                self._emit_debug(
                    f"TradeMgmt BE: {symbol_key} SL moved to {new_sl_price:.6f} "
                    f"(tp={tp_desc})"
                )
            else:
                self._emit_debug(f"TradeMgmt BE: failed to place SL for {symbol_key}")
                # Allow retry on next tick.
                state = self._trade_mgmt_state.get(symbol_key)
                if state is not None:
                    state["breakeven_done"] = False
        except Exception as exc:  # pragma: no cover - network safety
            logger.warning("TradeMgmt BE SL update error for %s: %s", symbol_key, exc)
            state = self._trade_mgmt_state.get(symbol_key)
            if state is not None:
                state["breakeven_done"] = False
        finally:
            self._trade_mgmt_be_updating.discard(symbol_key)
            self._trade_mgmt_trailing_updating.discard(symbol_key)

    async def _trade_mgmt_partial_close(
        self,
        *,
        symbol: str,
        close_side: str,
        pos_side: str | None,
        contracts: float,
        trade_mode: str,
    ) -> None:
        """Close a fraction of the position at market (partial TP)."""
        symbol_key = symbol.upper()
        # Snap the partial-close size to the instrument's lot size (floor).  The
        # caller passes `contracts * partial_frac`, which for odd contract counts
        # yields a fractional size (e.g. 37 * 0.5 = 18.5).  OKX rejects
        # fractional SWAP sizes, causing the close to fail and `partial_done` to
        # reset, so the bot hammers the exchange every tick and the winner never
        # banks its partial.  Quantizing here (single choke point) fixes that.
        quantized = self._quantize_order_size(symbol, contracts)
        if quantized is None or quantized <= 0:
            self._emit_debug(
                f"TradeMgmt partial: {symbol_key} position too small to partially "
                f"close ({contracts:.4f} → <1 contract)"
            )
            state = self._trade_mgmt_state.get(symbol_key)
            if state is not None:
                # Mark done to avoid re-entering every tick for a position that
                # can never be partially closed (floors below one whole contract).
                state["partial_done"] = True
            self._trade_mgmt_partial_closing.discard(symbol_key)
            return
        coid = self._generate_client_order_id("tm-p")
        try:
            result = await self._submit_order(
                symbol=symbol,
                side=close_side,
                pos_side=pos_side,
                size=quantized,
                trade_mode=trade_mode or "isolated",
                order_type="market",
                reduce_only=True,
                client_order_id=coid,
                attach_algo_orders=None,
            )
            if result is None:
                self._emit_debug(f"TradeMgmt partial: {symbol_key} — trade API unavailable")
                state = self._trade_mgmt_state.get(symbol_key)
                if state is not None:
                    state["partial_done"] = False
            else:
                order_result = result[0] if isinstance(result, tuple) else result
                if order_result:
                    self._emit_debug(
                        f"TradeMgmt partial: {symbol_key} closed {quantized:.4f} contracts"
                    )
                else:
                    self._emit_debug(f"TradeMgmt partial: {symbol_key} close rejected")
                    state = self._trade_mgmt_state.get(symbol_key)
                    if state is not None:
                        state["partial_done"] = False
        except Exception as exc:
            logger.warning("TradeMgmt partial close error for %s: %s", symbol_key, exc)
            state = self._trade_mgmt_state.get(symbol_key)
            if state is not None:
                state["partial_done"] = False
        finally:
            self._trade_mgmt_partial_closing.discard(symbol_key)

    async def _trade_mgmt_full_close(
        self,
        *,
        symbol: str,
        close_side: str,
        pos_side: str | None,
        contracts: float,
        trade_mode: str,
        reason: str = "time_stop",
    ) -> None:
        """Fully close a position (time-stop, software stop, strategy exits)."""
        symbol_key = symbol.upper()
        coid = self._generate_client_order_id("tm-t")
        try:
            result = await self._submit_order(
                symbol=symbol,
                side=close_side,
                pos_side=pos_side,
                size=contracts,
                trade_mode=trade_mode or "isolated",
                order_type="market",
                reduce_only=True,
                client_order_id=coid,
                attach_algo_orders=None,
            )
            if result is None:
                self._emit_debug(f"TradeMgmt time-stop: {symbol_key} — trade API unavailable")
            else:
                order_result = result[0] if isinstance(result, tuple) else result
                if order_result:
                    self._emit_debug(f"TradeMgmt time-stop: {symbol_key} close accepted")
                    self._clear_trade_mgmt_state(symbol_key, reason=reason)
                else:
                    self._emit_debug(f"TradeMgmt time-stop: {symbol_key} close rejected")
        except Exception as exc:
            logger.warning("TradeMgmt time-stop close error for %s: %s", symbol_key, exc)
        finally:
            self._trade_mgmt_time_closing.discard(symbol_key)

    def _closed_exit_block(
        self, snapshot: dict[str, Any], symbol: str, strategy: str, cfg: dict[str, Any]
    ) -> dict[str, Any]:
        """Closed-candle indicator block a strategy exit reads (entry parity).

        ``cfg`` is the strategy's merged config.  The full snapshot still holds
        each timeframe's in-progress candle (partial volume, moving close),
        which the entries never see (``_build_closed_candle_snapshot``) and
        the backtest never sees either.  The rebuild runs pandas-ta, so the
        block is cached until a bar closes or new candles arrive.
        """
        tf = str(cfg.get("analysis_timeframe") or self._ohlc_bar)
        sym_data = (snapshot.get("market_data") or {}).get(symbol) or {}
        base_rows = (sym_data.get("indicators") or {}).get("ohlcv") or []
        tf_rows = self._latest_ohlcv_tf.get((symbol, tf)) or []

        def _tail(rows: list) -> tuple:
            last = rows[-1] if rows else None
            return (len(rows), last.get("ts") if isinstance(last, dict) else None)

        try:
            bar_idx = int(time.time() * 1000.0 // timeframe_to_ms(tf))
        except Exception:  # pragma: no cover - defensive
            bar_idx = 0
        key = (tf, _tail(base_rows), _tail(tf_rows), bar_idx)
        cached = self._closed_exit_block_cache.get((symbol, strategy))
        if cached is not None and cached[0] == key:
            return cached[1]
        closed = self._build_closed_candle_snapshot(
            snapshot, symbol,
            ensure_timeframes=(tf,) if cfg.get("analysis_timeframe") else (),
        )
        block = resolve_analysis_block((closed.get("market_data") or {}).get(symbol) or {}, cfg)
        self._closed_exit_block_cache[(symbol, strategy)] = (key, block)
        return block

    async def _check_strategy_regime_exits(self) -> None:
        """Flatten open Mean-Reversion positions when the HTF regime breaks down.

        MR enters into chop and fades overextension.  When the HTF regime flips
        from chop to trend while an MR position is open and underwater, the
        reversion thesis is invalidated — the bot would otherwise hold the
        losing fade to the time-stop.  This flattens such positions early.

        Config (per-strategy, under ``launcher.strategies.mean_reversion``):
          exit_on_regime_breakdown – bool (default False, opt-in)

        Only applies to positions opened by the ``mean_reversion`` strategy and
        only when the position is below breakeven.  It runs *after* the
        breakeven / partial-TP / time-stop logic in ``_check_trade_management``
        so it never conflicts with those (a position already being closed by
        them is skipped).
        """
        strategies_cfg = (self._launcher_config.get("strategies") or {})
        mr_cfg = strategies_cfg.get("mean_reversion") or {}
        if not bool(mr_cfg.get("exit_on_regime_breakdown", False)):
            return
        mr_merged = merged_config(mr_cfg, "mean_reversion")
        snapshot = self._last_full_snapshot
        if not snapshot:
            return
        positions: list[dict[str, Any]] = snapshot.get("positions") or []
        if not positions:
            return

        from app.services.indicator_service import htf_regime_allows  # local import to avoid circulars

        htf_pref = str(mr_merged.get("htf_regime_preference", "chop"))
        # Only meaningful when the strategy gates on a chop HTF.
        if htf_pref != "chop":
            return

        for pos in positions:
            if not isinstance(pos, dict):
                continue
            symbol = str(pos.get("instId", "")).upper()
            if not symbol:
                continue
            pos_val = self._extract_float(pos.get("pos"))
            if not pos_val or pos_val == 0:
                continue
            # Only manage launcher-tracked MR positions.
            strat_key = f"mean_reversion:{symbol}"
            tracked = self._launcher_in_position.get(strat_key)
            if tracked is None:
                continue
            # Skip if trade-management is already closing this symbol.
            if symbol in self._trade_mgmt_time_closing or symbol in self._trade_mgmt_regime_closing:
                continue

            # Read the HTF regime from the block the MR entry gated on
            # (analysis timeframe, closed candles only — entry/backtest parity).
            indicators = self._closed_exit_block(snapshot, symbol, "mean_reversion", mr_merged)
            adx_htf = self._extract_float(indicators.get("adx_htf"))
            chop_htf = self._extract_float(indicators.get("choppiness_htf"))
            if not htf_regime_allows(adx_htf, chop_htf, htf_pref):
                # HTF is now trending → gate blocks → thesis invalidated.
                # Only flatten when the position is below breakeven.
                entry_price = self._extract_float(pos.get("avgPx"))
                last_price = self.get_last_price(symbol)
                if last_price is None or last_price <= 0:
                    last_price = self._extract_float(pos.get("markPx") or pos.get("last"))
                if entry_price is None or entry_price <= 0 or last_price is None or last_price <= 0:
                    continue
                pos_side = str(pos.get("posSide", "")).lower()
                is_long = pos_side == "long" or (not pos_side and pos_val > 0)
                if is_long:
                    underwater = last_price < entry_price
                else:
                    underwater = last_price > entry_price
                if not underwater:
                    continue

                resolved_pos_side = pos_side if pos_side in ("long", "short") else None
                trade_mode = str(pos.get("mgnMode") or "").lower() or "isolated"
                close_side = "sell" if is_long else "buy"
                self._emit_debug(
                    f"TradeMgmt regime-breakdown: {symbol} HTF flipped to trend "
                    f"(adx_htf={adx_htf}, chop_htf={chop_htf}) while underwater "
                    f"(entry={entry_price:.6f}, last={last_price:.6f}) — flattening"
                )
                self._trade_mgmt_regime_closing.add(symbol)
                asyncio.create_task(
                    self._trade_mgmt_regime_close(
                        symbol=symbol,
                        close_side=close_side,
                        pos_side=resolved_pos_side,
                        contracts=abs(pos_val),
                        trade_mode=trade_mode,
                    ),
                    name=f"trade-mgmt-regime-{symbol}",
                )

    async def _trade_mgmt_regime_close(
        self,
        *,
        symbol: str,
        close_side: str,
        pos_side: str | None,
        contracts: float,
        trade_mode: str,
    ) -> None:
        """Fully close a position on HTF regime breakdown (reduce-only)."""
        symbol_key = symbol.upper()
        coid = self._generate_client_order_id("tm-r")
        try:
            result = await self._submit_order(
                symbol=symbol,
                side=close_side,
                pos_side=pos_side,
                size=contracts,
                trade_mode=trade_mode or "isolated",
                order_type="market",
                reduce_only=True,
                client_order_id=coid,
                attach_algo_orders=None,
            )
            if result is None:
                self._emit_debug(f"TradeMgmt regime-breakdown: {symbol_key} — trade API unavailable")
            else:
                order_result = result[0] if isinstance(result, tuple) else result
                if order_result:
                    self._emit_debug(f"TradeMgmt regime-breakdown: {symbol_key} close accepted")
                    self._clear_trade_mgmt_state(symbol_key, reason="regime_breakdown")
                else:
                    self._emit_debug(f"TradeMgmt regime-breakdown: {symbol_key} close rejected")
        except Exception as exc:
            logger.warning("TradeMgmt regime-breakdown close error for %s: %s", symbol_key, exc)
        finally:
            self._trade_mgmt_regime_closing.discard(symbol_key)

    async def _check_spike_continuation_rollover_exits(self) -> None:
        """Flatten open Spike-Continuation positions when momentum rolls over.

        SC rides a fresh volume-driven impulse and is supposed to exit *before*
        exhaustion signs appear.  The fixed ATR TP/SL are price-based, so they
        do not encode the strategy's own "momentum is fading" thesis.  When
        enabled, this flattens an SC position once BOTH momentum signals roll
        over against the trade direction:

          - volume-RSI falls below the prior bar (volume momentum fading), AND
          - RSI rolls over against the trade (RSI falls for longs / rises for
            shorts).

        This exits before the reversion the strategy anticipates, instead of
        holding to a fixed price and giving the move back.

        Config (per-strategy, under ``launcher.strategies.spike_continuation``):
          exit_on_momentum_rollover – bool (default False, opt-in)

        Only applies to positions opened by ``spike_continuation`` and only
        when the position is above breakeven (we do NOT want to exit a loser
        on a momentum fade — the SL/time-stop already own that).  Runs *after*
        the breakeven / partial-TP / time-stop / regime-exit logic in the
        refresh loop, so a position already being closed by them is skipped.
        """
        strategies_cfg = (self._launcher_config.get("strategies") or {})
        sc_cfg = strategies_cfg.get("spike_continuation") or {}
        if not bool(sc_cfg.get("exit_on_momentum_rollover", False)):
            return
        snapshot = self._last_full_snapshot
        if not snapshot:
            return
        positions: list[dict[str, Any]] = snapshot.get("positions") or []
        if not positions:
            return

        for pos in positions:
            if not isinstance(pos, dict):
                continue
            symbol = str(pos.get("instId", "")).upper()
            if not symbol:
                continue
            pos_val = self._extract_float(pos.get("pos"))
            if not pos_val or pos_val == 0:
                continue
            # Only manage launcher-tracked SC positions.
            strat_key = f"spike_continuation:{symbol}"
            tracked = self._launcher_in_position.get(strat_key)
            if tracked is None:
                continue
            # Skip if trade-management is already closing this symbol.
            if (
                symbol in self._trade_mgmt_time_closing
                or symbol in self._trade_mgmt_regime_closing
                or symbol in self._trade_mgmt_rollover_closing
            ):
                continue

            pos_side = str(pos.get("posSide", "")).lower()
            is_long = pos_side == "long" or (not pos_side and pos_val > 0)

            # Only exit when above breakeven — fading momentum is a profit-
            # protection signal, not a stop-loss replacement.
            entry_price = self._extract_float(pos.get("avgPx"))
            last_price = self.get_last_price(symbol)
            if last_price is None or last_price <= 0:
                last_price = self._extract_float(pos.get("markPx") or pos.get("last"))
            if entry_price is None or entry_price <= 0 or last_price is None or last_price <= 0:
                continue
            if is_long and last_price <= entry_price:
                continue
            if not is_long and last_price >= entry_price:
                continue

            # Read volume-RSI and RSI series from the SAME indicator block the
            # SC entry logic uses (resolve_analysis_block), so a non-default
            # analysis_timeframe does not mix bars between entry and exit.
            # Closed candles only: the forming bar's partial volume would read
            # as "volume fading" early in every bar (backtest parity).
            indicators = self._closed_exit_block(
                snapshot, symbol, "spike_continuation", merged_config(sc_cfg, "spike_continuation")
            )
            vrsi_series = indicators.get("volume_rsi_series") or []
            rsi_series = indicators.get("rsi_series") or []

            vrsi_cur: float | None = None
            vrsi_prev: float | None = None
            if len(vrsi_series) >= 2:
                vrsi_cur = self._extract_float(vrsi_series[-1])
                vrsi_prev = self._extract_float(vrsi_series[-2])
            rsi_cur: float | None = None
            rsi_prev: float | None = None
            if len(rsi_series) >= 2:
                rsi_cur = self._extract_float(rsi_series[-1])
                rsi_prev = self._extract_float(rsi_series[-2])

            if vrsi_cur is None or vrsi_prev is None or rsi_cur is None or rsi_prev is None:
                continue

            volume_fading = vrsi_cur < vrsi_prev
            if is_long:
                rsi_rolled = rsi_cur < rsi_prev
            else:
                rsi_rolled = rsi_cur > rsi_prev

            if not (volume_fading and rsi_rolled):
                continue

            resolved_pos_side = pos_side if pos_side in ("long", "short") else None
            trade_mode = str(pos.get("mgnMode") or "").lower() or "isolated"
            close_side = "sell" if is_long else "buy"
            self._emit_debug(
                f"TradeMgmt momentum-rollover: {symbol} {'long' if is_long else 'short'} "
                f"volume-RSI {vrsi_prev:.1f}→{vrsi_cur:.1f} and RSI "
                f"{rsi_prev:.1f}→{rsi_cur:.1f} rolled over against the trade — flattening"
            )
            self._trade_mgmt_rollover_closing.add(symbol)
            asyncio.create_task(
                self._trade_mgmt_rollover_close(
                    symbol=symbol,
                    close_side=close_side,
                    pos_side=resolved_pos_side,
                    contracts=abs(pos_val),
                    trade_mode=trade_mode,
                ),
                name=f"trade-mgmt-rollover-{symbol}",
            )

    async def _trade_mgmt_rollover_close(
        self,
        *,
        symbol: str,
        close_side: str,
        pos_side: str | None,
        contracts: float,
        trade_mode: str,
    ) -> None:
        """Fully close an SC position on momentum rollover (reduce-only)."""
        symbol_key = symbol.upper()
        coid = self._generate_client_order_id("tm-m")
        try:
            result = await self._submit_order(
                symbol=symbol,
                side=close_side,
                pos_side=pos_side,
                size=contracts,
                trade_mode=trade_mode or "isolated",
                order_type="market",
                reduce_only=True,
                client_order_id=coid,
                attach_algo_orders=None,
            )
            if result is None:
                self._emit_debug(f"TradeMgmt momentum-rollover: {symbol_key} — trade API unavailable")
            else:
                order_result = result[0] if isinstance(result, tuple) else result
                if order_result:
                    self._emit_debug(f"TradeMgmt momentum-rollover: {symbol_key} close accepted")
                    self._clear_trade_mgmt_state(symbol_key, reason="momentum_rollover")
                else:
                    self._emit_debug(f"TradeMgmt momentum-rollover: {symbol_key} close rejected")
        except Exception as exc:
            logger.warning("TradeMgmt momentum-rollover close error for %s: %s", symbol_key, exc)
        finally:
            self._trade_mgmt_rollover_closing.discard(symbol_key)

    # ── Commutator strategy ──────────────────────────────────────────────────

    async def _check_commutator(self) -> None:
        """Reverse a losing position when its unrealised PnL drops past a threshold.

        Runs every ``_positions_refresh_interval`` seconds inside
        ``_positions_refresh_loop``.  Fires a flip task for a symbol at most once
        at a time (guarded by ``_commutator_flipping``).

        Config keys (under strategy.commutator):
          enabled               – bool, must be True
          reverse_at_loss_pct   – float | None, flip when uplRatio ≤ -abs(X)%
          reverse_at_loss_usd   – float | None, flip when upl ≤ -abs(X) USDT
          max_flips             – int, max reversals (0 = close without reversing)
          post_reversal_tp_pct  – float | None, after flip: TP at last_price ± X%
        """
        commutator = self._strategy_config.get("commutator") or {}
        if not commutator.get("enabled"):
            return
        if (self._strategy_config.get("alternator") or {}).get("enabled"):
            return

        loss_pct = self._extract_float(commutator.get("reverse_at_loss_pct"))
        loss_usd = self._extract_float(commutator.get("reverse_at_loss_usd"))
        max_flips_raw = commutator.get("max_flips")
        max_flips = int(max_flips_raw) if max_flips_raw is not None else 1
        post_tp_pct = self._extract_float(commutator.get("post_reversal_tp_pct"))

        if loss_pct is None and loss_usd is None:
            self._emit_debug(
                "Commutator: no threshold configured "
                "(both reverse_at_loss_pct and reverse_at_loss_usd are blank) — skipping"
            )
            return
        if max_flips < 0:
            self._emit_debug(f"Commutator: invalid max_flips ({max_flips}) — skipping")
            return

        snapshot = self._last_full_snapshot
        if not snapshot:
            self._emit_debug("Commutator: no snapshot available yet — skipping")
            return
        positions: list[dict[str, Any]] = snapshot.get("positions") or []
        if not positions:
            self._emit_debug("Commutator: snapshot has no open positions")
            return

        # Prune flip counts for symbols that are no longer open.
        active_symbols = {
            str(p.get("instId", "")).upper()
            for p in positions
            if isinstance(p, dict) and self._extract_float(p.get("pos"))
        }
        for gone in set(self._commutator_flip_counts) - active_symbols:
            del self._commutator_flip_counts[gone]
            self._emit_debug(f"Commutator: {gone} no longer open — flip count cleared")

        self._emit_debug(
            f"Commutator: checking {len(positions)} position(s), "
            f"loss_pct={loss_pct}% loss_usd={loss_usd} "
            f"max_flips={max_flips} post_tp_pct={post_tp_pct}"
        )
        for pos in positions:
            if not isinstance(pos, dict):
                continue
            symbol = str(pos.get("instId", "")).upper()
            if not symbol:
                continue
            if symbol in self._commutator_flipping:
                self._emit_debug(f"Commutator: {symbol} flip already in-flight — skipping")
                continue
            pos_val = self._extract_float(pos.get("pos"))
            if not pos_val or pos_val == 0:
                continue

            upl_ratio = self._extract_float(pos.get("uplRatio"))
            upl_usd = self._extract_float(pos.get("upl"))
            upl_pct = upl_ratio * 100.0 if upl_ratio is not None else None
            flip_count = self._commutator_flip_counts.get(symbol, 0)
            self._emit_debug(
                f"Commutator: {symbol} uplRatio={upl_ratio!r} "
                f"({f'{upl_pct:.2f}%' if upl_pct is not None else 'n/a'}), "
                f"upl_usd={upl_usd!r}, flip_count={flip_count}/{max_flips}, "
                f"posSide={pos.get('posSide')!r}"
            )

            hit_pct = loss_pct is not None and upl_pct is not None and upl_pct <= -abs(loss_pct)
            hit_usd = loss_usd is not None and upl_usd is not None and upl_usd <= -abs(loss_usd)
            if not hit_pct and not hit_usd:
                continue

            will_flip = flip_count < max_flips
            trigger_reason = (
                f"loss_pct={upl_pct:.2f}%" if hit_pct else f"upl_usd={upl_usd:.4f}"
            )
            self._emit_debug(
                f"Commutator triggered: {symbol} {trigger_reason} "
                f"flip_count={flip_count}/{max_flips} "
                f"action={'FLIP' if will_flip else 'CLOSE'}"
            )

            pos_side = str(pos.get("posSide", "")).lower()
            trade_mode = str(pos.get("mgnMode") or "").lower() or None
            contracts = abs(pos_val)
            if pos_side == "long":
                close_side, close_pos_side = "sell", "long"
                new_entry_side, new_entry_pos_side = "sell", "short"
            elif pos_side == "short":
                close_side, close_pos_side = "buy", "short"
                new_entry_side, new_entry_pos_side = "buy", "long"
            else:
                # Net mode: infer from sign of pos
                close_side = "sell" if pos_val > 0 else "buy"
                close_pos_side = None
                new_entry_side = close_side
                new_entry_pos_side = None

            self._commutator_flipping.add(symbol)
            asyncio.create_task(
                self._commutator_flip(
                    symbol=symbol,
                    close_side=close_side,
                    close_pos_side=close_pos_side,
                    new_entry_side=new_entry_side if will_flip else None,
                    new_entry_pos_side=new_entry_pos_side if will_flip else None,
                    contracts=contracts,
                    trade_mode=trade_mode,
                    post_tp_pct=post_tp_pct,
                    flip_count=flip_count,
                ),
                name=f"commutator-flip-{symbol}",
            )

    async def _commutator_flip(
        self,
        *,
        symbol: str,
        close_side: str,
        close_pos_side: str | None,
        new_entry_side: str | None,
        new_entry_pos_side: str | None,
        contracts: float,
        trade_mode: str | None,
        post_tp_pct: float | None,
        flip_count: int,
    ) -> None:
        """Close a losing position and optionally open the reversed entry.

        When ``new_entry_side`` is None (max_flips exhausted) only the close
        order is submitted and no reversal is attempted.
        """
        symbol_key = symbol.upper()
        resolved_trade_mode = trade_mode or "cross"
        try:
            # Step 1: close existing position
            close_coid = self._generate_client_order_id("cmtr-c")
            close_result = await self._submit_order(
                symbol=symbol,
                side=close_side,
                pos_side=close_pos_side,
                size=contracts,
                trade_mode=resolved_trade_mode,
                order_type="market",
                reduce_only=True,
                client_order_id=close_coid,
                attach_algo_orders=None,
            )
            if close_result is None:
                self._emit_debug(
                    f"Commutator: {symbol_key} close order failed (no trade API)"
                )
                return
            close_ok = close_result[0] if isinstance(close_result, tuple) else close_result
            if not close_ok:
                self._emit_debug(
                    f"Commutator: {symbol_key} close order rejected — aborting"
                )
                return
            self._emit_debug(
                f"Commutator: {symbol_key} close order submitted "
                f"(side={close_side}, contracts={contracts})"
            )

            if new_entry_side is None:
                # max_flips exhausted: close only, no reversal
                self._emit_debug(
                    f"Commutator: {symbol_key} max_flips reached — "
                    "position closed without reversal"
                )
                return

            # Step 2: brief pause to let OKX register the close
            await asyncio.sleep(1.0)

            # Step 3: compute post-reversal TP if configured
            attach: list[dict[str, Any]] | None = None
            if post_tp_pct is not None and post_tp_pct > 0:
                ticker = self._latest_ticker.get(symbol_key) or {}
                last_price = self._extract_float(
                    ticker.get("last") or ticker.get("lastPr")
                )
                if last_price and last_price > 0:
                    is_new_long = new_entry_pos_side == "long" or (
                        new_entry_pos_side is None and new_entry_side == "buy"
                    )
                    tp_price = (
                        last_price * (1.0 + post_tp_pct / 100.0)
                        if is_new_long
                        else last_price * (1.0 - post_tp_pct / 100.0)
                    )
                    attach = self._build_attach_algo_orders(
                        take_profit_price=tp_price,
                        stop_loss_price=None,
                        symbol=symbol,
                    )
                    self._emit_debug(
                        f"Commutator: {symbol_key} post-reversal TP at {tp_price:.6f} "
                        f"({'+' if is_new_long else '-'}{post_tp_pct:.2f}% "
                        f"from last {last_price:.6f})"
                    )
                else:
                    self._emit_debug(
                        f"Commutator: {symbol_key} cannot compute TP — "
                        "no last price in ticker cache"
                    )

            # Step 4: open reversed position
            entry_coid = self._generate_client_order_id("cmtr-e")
            entry_result = await self._submit_order(
                symbol=symbol,
                side=new_entry_side,
                pos_side=new_entry_pos_side,
                size=contracts,
                trade_mode=resolved_trade_mode,
                order_type="market",
                reduce_only=False,
                client_order_id=entry_coid,
                attach_algo_orders=attach,
            )
            new_flip_count = flip_count + 1
            self._commutator_flip_counts[symbol_key] = new_flip_count
            entry_ok = entry_result[0] if isinstance(entry_result, tuple) else entry_result
            if entry_ok:
                new_side_label = (
                    "long"
                    if new_entry_pos_side == "long" or new_entry_side == "buy"
                    else "short"
                )
                self._emit_debug(
                    f"Commutator: {symbol_key} reversed to {new_side_label} "
                    f"(flip #{new_flip_count}, contracts={contracts}"
                    f"{', TP attached' if attach else ''})"
                )
            else:
                self._emit_debug(
                    f"Commutator: {symbol_key} reversed-entry order rejected "
                    f"(flip #{new_flip_count})"
                )
        except Exception as exc:
            logger.warning("Commutator flip error for %s: %s", symbol_key, exc)
        finally:
            self._commutator_flipping.discard(symbol_key)

    # ── Alternator strategy ──────────────────────────────────────────────────

    def _compute_avg_amplitude_pct(self, symbol: str, lookback: int = 20) -> float | None:
        """Average candle amplitude as a % of mid-price over the last ``lookback`` HTF candles.

        Formula per candle: (H − L) / ((H + L) / 2) × 100.
        The average over the lookback window equals the typical % swing per bar
        and is used as an adaptive reversal threshold for the Alternator when
        ``dynamic_threshold`` is enabled.

        Falls back to LTF candles when HTF data is unavailable.
        Returns ``None`` when there are fewer than 3 usable candles.
        """
        candles: list[list[Any]] = self._latest_ohlcv_htf.get(symbol) or []
        if len(candles) < 3:
            candles = self._latest_ohlcv.get(symbol) or []
        if len(candles) < 3:
            return None
        recent = candles[-lookback:]
        amplitudes: list[float] = []
        for c in recent:
            try:
                high = float(c[2])
                low = float(c[3])
                mid = (high + low) * 0.5
                if mid > 0 and high > low:
                    amplitudes.append((high - low) / mid * 100.0)
            except (IndexError, TypeError, ValueError):
                continue
        return sum(amplitudes) / len(amplitudes) if amplitudes else None

    def _compute_range_position(self, symbol: str, lookback: int = 20) -> float | None:
        """Return where the current last_price sits within the N-bar LTF closed-candle range.

        Uses the last ``lookback`` *closed* LTF bars (excludes the live bar at
        index -1).  Returns a value in [0.0, 1.0] where 0.0 = range low and
        1.0 = range high.  Returns ``None`` when data is insufficient or the
        range is flat.

        Used by the Alternator candle-position filter to avoid entering a LONG
        near the top of the recent range or a SHORT near the bottom.
        """
        candles: list[list[Any]] = self._latest_ohlcv.get(symbol) or []
        # Exclude the live (incomplete) bar — skip index -1
        closed = candles[:-1]
        if len(closed) < 2:
            return None
        window = closed[-lookback:]
        highs: list[float] = []
        lows: list[float] = []
        for c in window:
            try:
                highs.append(float(c[2]))
                lows.append(float(c[3]))
            except (IndexError, TypeError, ValueError):
                continue
        if not highs or not lows:
            return None
        range_high = max(highs)
        range_low = min(lows)
        if range_high <= range_low:
            return None
        # Use the most recent close as the reference price
        try:
            last_price = float(candles[-1][4])  # close of live bar ≈ current price
        except (IndexError, TypeError, ValueError):
            return None
        return (last_price - range_low) / (range_high - range_low)

    # ── Launcher ──────────────────────────────────────────────────────────────

    def _strategy_allowed_on_symbol(self, strategy_name: str, symbol: str) -> bool:
        """Return True if *strategy_name* may evaluate *symbol* under dual-universe routing.

        When the screener is disabled, or dual-universe lists are empty, all
        strategies may evaluate every active symbol (legacy behaviour).
        When dual-universe mode is on and lists are populated, each strategy
        is restricted to its own universe (soft overlap allowed if a symbol
        appears in both lists).
        """
        cfg = self._screener_config or {}
        if not cfg.get("enabled"):
            return True
        symbol_u = (symbol or "").upper()
        name = (strategy_name or "").strip().lower()
        # Vol universe (wick_rejection §3.5), in dual and legacy mode.  WR is
        # restricted to it (falling back to the combined list when empty);
        # symbols only on the vol list are not evaluated by other strategies.
        vol = {s.upper() for s in self._screener_vol_symbols}
        if name == "wick_rejection":
            universe = self._screener_vol_symbols or self._screener_selected_symbols
            if not universe:
                return True
            return symbol_u in {s.upper() for s in universe}
        if vol and symbol_u in vol and symbol_u not in {
            s.upper() for s in (*self._screener_sc_symbols, *self._screener_mr_symbols)
        }:
            return False
        if not bool(cfg.get("dual_universe", True)):
            return True
        if name == "spike_continuation":
            universe = self._screener_sc_symbols or self._screener_selected_symbols
            if not universe:
                return True
            return symbol_u in {s.upper() for s in universe}
        # Trend Pullback shares the SC (trending) universe — it enters pullbacks
        # in established trends, the same names SC trades breakouts on.
        if name == "trend_pullback":
            universe = self._screener_sc_symbols or self._screener_selected_symbols
            if not universe:
                return True
            return symbol_u in {s.upper() for s in universe}
        if name == "mean_reversion":
            universe = self._screener_mr_symbols or self._screener_selected_symbols
            if not universe:
                return True
            return symbol_u in {s.upper() for s in universe}
        # Liquidity Sweep shares the MR (chop) universe — sweeps are most
        # common in ranging alt-coins where stops accumulate at visible levels.
        if name == "liquidity_sweep":
            universe = self._screener_mr_symbols or self._screener_selected_symbols
            if not universe:
                return True
            return symbol_u in {s.upper() for s in universe}
        # VWAP Reversion shares the MR (chop) universe — VWAP is a magnet in
        # ranging alts where intraday deviations mean-revert hardest.
        if name == "vwap_reversion":
            universe = self._screener_mr_symbols or self._screener_selected_symbols
            if not universe:
                return True
            return symbol_u in {s.upper() for s in universe}
        # Unknown strategies: allow on the combined list / all symbols.
        return True

    def _requested_analysis_timeframes(self) -> list[str]:
        """Return the distinct, normalized analysis timeframes requested by enabled strategies.

        Reads each enabled strategy's ``analysis_timeframe`` from the launcher
        config, merged with that strategy's defaults.  ``None``/empty means "use the global LTF" and is skipped here
        (the global LTF is always computed anyway).  Returns normalized OKX bar
        strings (e.g. ``"15m"``, ``"1H"``) in a stable order.
        """
        strategies_cfg = self._launcher_config.get("strategies") or {}
        requested: list[str] = []
        for name, strat_cfg in strategies_cfg.items():
            if not isinstance(strat_cfg, dict):
                continue
            if not bool(strat_cfg.get("enabled", False)):
                continue
            # Merged with the defaults, as the strategy itself reads it: the
            # saved config may omit the key (the STRATEGY page does not save
            # wick_rejection's), and the raw read then skipped WR's 1H block,
            # so WR measured the 15m base candle and never fired (2026-11-28).
            tf = merged_config(strat_cfg, str(name)).get("analysis_timeframe")
            if not tf:
                continue
            bar = self._normalize_bar(str(tf))
            if bar and bar not in requested:
                requested.append(bar)
        return requested

    def _build_timeframes_block(self, symbol: str, bar: str) -> dict[str, Any] | None:
        """Build a per-timeframe indicator block for ``bar`` (same shape as ``indicators``).

        Fetches candles for ``bar`` (cached in ``_latest_ohlcv_tf``), computes
        indicators + structure, and attaches the HTF of ``bar`` (its own
        ``htf_indicators`` / ``adx_htf`` / ``choppiness_htf`` from
        ``_HTF_MAP[bar]``).  Returns ``None`` when no candles are available.
        """
        ohlcv = self._latest_ohlcv_tf.get((symbol, bar))
        if not ohlcv:
            return None
        block = self._compute_indicators(ohlcv)
        block["structure"] = self._compute_structure(ohlcv)
        _structure = block.get("structure") or {}
        _sw_highs = _structure.get("swing_highs") or []
        _sw_lows = _structure.get("swing_lows") or []
        block["swing_high"] = (
            _sw_highs[-1].get("price") if _sw_highs and isinstance(_sw_highs[-1], dict) else None
        )
        block["swing_low"] = (
            _sw_lows[-1].get("price") if _sw_lows and isinstance(_sw_lows[-1], dict) else None
        )
        htf_bar, _ = self._HTF_MAP.get(bar, ("", 0))
        if htf_bar:
            htf_ohlcv = self._latest_ohlcv_tf.get((symbol, htf_bar))
            if htf_ohlcv:
                block["ohlcv_htf"] = htf_ohlcv
                block["htf_indicators"] = self._compute_indicators(htf_ohlcv)
                block["ohlcv_htf_bar"] = htf_bar
                _htf = block.get("htf_indicators") or {}
                block["adx_htf"] = ((_htf.get("adx") or {}).get("value"))
                block["choppiness_htf"] = _htf.get("choppiness")
        return block

    def _launcher_symbol_conflict(
        self,
        symbol: str,
        strategy_name: str | None,
        positions: list[dict[str, Any]] | None,
    ) -> str | None:
        """Return why a launcher entry on *symbol* must be blocked, or None.

        A launcher entry is only allowed on a symbol with no open position and
        no other launcher strategy tracking it.  Without this guard an
        opposite-direction signal from a second strategy reaches
        ``handle_llm_decision``, which sees the symbol as LONG/SHORT and turns
        the "entry" into a ``reduce_only`` close of the first strategy's
        position (cancelling its TP/SL first).  Blocking matches the backtest's
        default ``allow_concurrent_strategies_per_symbol=False``.
        """
        symbol_u = (symbol or "").upper()
        own = (strategy_name or "").strip().lower()
        for key, tracked in self._launcher_in_position.items():
            key_u = str(key).upper()
            if key_u != symbol_u and not key_u.endswith(f":{symbol_u}"):
                continue
            holder = str((tracked or {}).get("strategy") or "").strip().lower()
            if not holder and ":" in key_u:
                holder = key_u.split(":", 1)[0].lower()
            if holder == own and own:
                return f"already tracked by {own}"
            return f"held by launcher strategy {holder or 'unknown'}"
        side = self._detect_position_side(positions or [], symbol_u)
        if side != "FLAT":
            return f"open {side} position on symbol"
        return None

    def _launcher_evaluate_signals(
        self,
        symbol: str,
        strategies: Iterable[str] | None = None,
        *,
        forming_price: float | None = None,
        momentum: Any = None,
        candles_1m: Any = None,
    ) -> list[StrategySignal]:
        """Return all strategy signals for a symbol (concurrent evaluation).

        All enabled strategies are evaluated; each can fire independently.
        Each strategy reads its own namespaced config from
        ``_launcher_config["strategies"][<name>]``.

        Dual-universe routing: when the screener is enabled with dual lists,
        Spike Continuation only evaluates SC-universe symbols and Mean
        Reversion only evaluates MR-universe symbols.

        Strategies are evaluated on the **previous closed candle**, not the
        incomplete forming candle.  This aligns live evaluation with the
        backtest engine and eliminates the intra-candle indicator bias where
        RSI/ADX hit transient extremes mid-candle that revert by candle close
        (see /memories/repo/backtest_live_divergence.md).  The real-time
        ``last_price`` from the ticker is still used for TP/SL placement.

        ``strategies`` limits evaluation to those strategy names (the
        wick_rejection trigger evaluates only itself).  ``forming_price``
        patches the forming candles with the trigger's current price (see
        ``_build_closed_candle_snapshot``).
        """
        snapshot = self._last_full_snapshot
        if not snapshot:
            return []
        # Build a snapshot trimmed to closed candles so strategies see the
        # same indicator values the backtest would compute.
        if forming_price is not None:
            snapshot = self._build_closed_candle_snapshot(
                snapshot, symbol, forming_price=forming_price,
                ensure_timeframes=self._requested_analysis_timeframes(),
            )
        else:
            snapshot = self._build_closed_candle_snapshot(snapshot, symbol)
        if momentum is not None:
            # wick_rejection momentum mode: ``momentum`` is a MomentumMeasures
            # or MOMENTUM_MISSING (tape gap) — see wr_momentum.attach_momentum.
            snapshot = attach_momentum(
                snapshot, symbol, None if momentum is MOMENTUM_MISSING else momentum
            )
        if candles_1m is not None:
            # wick_rejection wake profile: 1m candles + contract size (OKX
            # candle volume is in contracts) — see wick_rejection.attach_wr_inputs.
            spec = self._instrument_specs.get(symbol.upper()) or {}
            snapshot = attach_wr_inputs(
                snapshot, symbol, ct_val=spec.get("ct_val"), candles_1m=candles_1m
            )
        strategies_cfg = self._launcher_config.get("strategies") or {}
        only = {str(n) for n in strategies} if strategies is not None else None
        signals: list[StrategySignal] = []
        for strategy in self._strategies:
            if only is not None and strategy.name not in only:
                continue
            if not self._strategy_allowed_on_symbol(strategy.name, symbol):
                continue
            strat_cfg = strategies_cfg.get(strategy.name) or {}
            signal = strategy.evaluate(symbol, snapshot, strat_cfg, self._strategy_helpers)
            if signal is not None:
                signal.strategy_name = strategy.name
                signals.append(signal)
        return signals

    @staticmethod
    def _split_forming_candle(
        rows: list[Any] | None, bar_ms: int, now_ms: float
    ) -> tuple[list[list[Any]], dict[str, Any] | None]:
        """Split candle rows into (closed rows oldest-first, forming candle | None).

        Accepts raw OKX rows (``[ts, o, h, l, c, vol, ...]``, strings, newest
        first) or compact dicts (``{ts, open, ...}``), in any order.  A candle
        is forming while ``now_ms < ts + bar_ms`` (OKX ``ts`` is the bar's open
        time).  The closed rows are ``[ts, o, h, l, c, v]`` as floats, ready
        for ``_compute_indicators`` / ``_compute_structure``.
        """
        parsed: list[list[float]] = []
        for row in rows or []:
            try:
                if isinstance(row, dict):
                    values = [row.get("ts"), row.get("open"), row.get("high"),
                              row.get("low"), row.get("close"), row.get("volume")]
                else:
                    values = list(row[:6])
                    if len(values) < 6:
                        continue
                parsed.append([float(v) for v in values])
            except (TypeError, ValueError):
                continue
        parsed.sort(key=lambda r: r[0])
        if not parsed or bar_ms <= 0:
            return parsed, None
        last = parsed[-1]
        if now_ms >= last[0] + bar_ms:
            return parsed, None
        forming = {
            "ts": int(last[0]),
            "open": last[1],
            "high": last[2],
            "low": last[3],
            "close": last[4],
            "volume": last[5],
        }
        return parsed[:-1], forming

    def _closed_htf_layer(
        self, block: dict[str, Any], htf_rows: list[Any] | None, htf_bar: str, now_ms: float
    ) -> None:
        """Set ``block``'s HTF layer from the HTF candles closed by ``now_ms``.

        Live HTF rows include the in-progress HTF candle; the backtest only
        ever sees closed HTF candles, so it is trimmed here for parity.
        """
        if not htf_rows or not htf_bar:
            return
        closed, forming = self._split_forming_candle(htf_rows, timeframe_to_ms(htf_bar), now_ms)
        if forming is None and closed and block.get("htf_indicators") is not None:
            return  # nothing to trim — keep the already-computed layer
        if not closed:
            for key in ("ohlcv_htf", "htf_indicators", "adx_htf", "choppiness_htf"):
                block.pop(key, None)
            return
        htf_indicators = self._compute_indicators(closed)
        block["ohlcv_htf"] = closed
        block["htf_indicators"] = htf_indicators
        block["ohlcv_htf_bar"] = htf_bar
        block["adx_htf"] = (htf_indicators.get("adx") or {}).get("value")
        block["choppiness_htf"] = htf_indicators.get("choppiness")

    def _closed_indicator_block(self, closed_rows: list[list[Any]]) -> dict[str, Any]:
        """Indicators + structure + flattened swing scalars over closed rows."""
        block = self._compute_indicators(closed_rows)
        block["structure"] = self._compute_structure(closed_rows)
        _structure = block.get("structure") or {}
        _sw_highs = _structure.get("swing_highs") or []
        _sw_lows = _structure.get("swing_lows") or []
        block["swing_high"] = (
            _sw_highs[-1].get("price") if _sw_highs and isinstance(_sw_highs[-1], dict) else None
        )
        block["swing_low"] = (
            _sw_lows[-1].get("price") if _sw_lows and isinstance(_sw_lows[-1], dict) else None
        )
        return block

    @staticmethod
    def _row_epoch(value: Any) -> float | None:
        """Epoch seconds from a DB timestamp (datetime, ISO string or number)."""
        if value is None:
            return None
        if hasattr(value, "timestamp"):
            try:
                return float(value.timestamp())
            except (TypeError, ValueError, OSError):
                return None
        if isinstance(value, (int, float)):
            return float(value) / 1000.0 if value > 1e12 else float(value)
        try:
            return datetime.fromisoformat(str(value).replace("Z", "+00:00")).timestamp()
        except ValueError:
            return None

    @staticmethod
    def _patch_forming(
        forming: dict[str, Any] | None, price: float | None
    ) -> dict[str, Any] | None:
        """Return ``forming`` with ``close = price`` and high/low widened to it."""
        if forming is None or price is None or price <= 0:
            return forming
        patched = dict(forming)
        patched["close"] = price
        try:
            patched["high"] = max(float(forming.get("high")), price)
            patched["low"] = min(float(forming.get("low")), price)
        except (TypeError, ValueError):
            patched["high"] = patched["low"] = price
        return patched

    def _build_closed_candle_snapshot(
        self,
        snapshot: dict[str, Any],
        symbol: str,
        *,
        now_ms: float | None = None,
        forming_price: float | None = None,
        ensure_timeframes: Iterable[str] = (),
    ) -> dict[str, Any]:
        """Return a shallow-copied snapshot whose candles are all closed at ``now_ms``.

        For the base timeframe, every per-strategy ``timeframes[<tf>]`` block,
        and each of their HTF layers, the in-progress candle (``now < ts +
        bar_ms``) is dropped and the indicators are recomputed on the closed
        candles, so live strategies see what the backtest sees at the same
        moment.  Each timeframe is decided on its own timestamps.

        The dropped candle is exposed as ``forming_candle`` (``{ts, open,
        high, low, close, volume}``, ``None`` when the bar has closed) on the
        base ``indicators`` and on each ``timeframes`` block, for strategies
        that measure the bar in progress (wick_rejection).

        Only the target symbol's ``market_data`` entry is modified; all other
        symbols and top-level snapshot keys (positions, account, etc.) are
        preserved, plus ``as_of_ts`` (the split moment).  The real-time
        ticker / last_price are NOT changed — they are used downstream for
        TP/SL placement and order sizing.

        ``forming_price`` (the wick_rejection trigger's current price) becomes
        each forming candle's close, with its high/low widened to include it,
        so the candle reflects the price at the trigger moment rather than at
        the last candle fetch.  ``ensure_timeframes`` builds a ``timeframes``
        block from the cached candles when the snapshot has none for that bar
        yet (a symbol that just joined the universe).
        """
        market_data: dict[str, Any] = snapshot.get("market_data") or {}
        sym_data = market_data.get(symbol) or {}
        indicators = sym_data.get("indicators") or {}
        if not indicators:
            return snapshot
        now = float(now_ms if now_ms is not None else time.time() * 1000.0)

        # ── Base timeframe ────────────────────────────────────────────
        new_indicators: dict[str, Any] = dict(indicators)
        closed_rows, forming = self._split_forming_candle(
            indicators.get("ohlcv") or [], timeframe_to_ms(self._ohlc_bar), now
        )
        if forming is not None and len(closed_rows) >= 3:
            try:
                new_indicators = self._closed_indicator_block(closed_rows)
            except Exception as exc:  # pragma: no cover - defensive
                self._emit_debug(f"Closed-candle recompute failed for {symbol}: {exc}")
                new_indicators = dict(indicators)
            for key in ("ohlcv_htf", "htf_indicators", "ohlcv_htf_bar", "adx_htf", "choppiness_htf"):
                if key in indicators:
                    new_indicators[key] = indicators[key]
        new_indicators["forming_candle"] = self._patch_forming(forming, forming_price)
        htf_bar, _ = self._HTF_MAP.get(self._ohlc_bar, ("", 0))
        try:
            self._closed_htf_layer(new_indicators, indicators.get("ohlcv_htf"), htf_bar, now)
        except Exception as exc:  # pragma: no cover - defensive
            self._emit_debug(f"Closed-candle HTF recompute failed for {symbol}: {exc}")

        # ── Per-strategy analysis timeframe blocks ────────────────────
        # Each ``timeframes[<tf>]`` block is rebuilt from that bar's cached
        # candles (``_latest_ohlcv_tf[(symbol, tf)]``) with its own forming
        # candle removed, plus that bar's own closed HTF layer.
        new_timeframes: dict[str, dict[str, Any]] = {}
        tf_blocks: dict[str, Any] = dict(sym_data.get("timeframes") or {})
        for tf in ensure_timeframes:
            if tf and tf not in tf_blocks and self._latest_ohlcv_tf.get((symbol, tf)):
                tf_blocks[tf] = {}
        for tf, block in tf_blocks.items():
            new_block: dict[str, Any] = dict(block or {})
            tf_rows = self._latest_ohlcv_tf.get((symbol, tf)) or []
            tf_closed, tf_forming = self._split_forming_candle(tf_rows, timeframe_to_ms(tf), now)
            try:
                if tf_forming is not None and len(tf_closed) >= 3:
                    new_block = self._closed_indicator_block(tf_closed)
                    for key in ("ohlcv_htf", "htf_indicators", "ohlcv_htf_bar", "adx_htf", "choppiness_htf"):
                        if key in (block or {}):
                            new_block[key] = block[key]
                tf_htf_bar, _ = self._HTF_MAP.get(tf, ("", 0))
                if tf_htf_bar:
                    self._closed_htf_layer(
                        new_block, self._latest_ohlcv_tf.get((symbol, tf_htf_bar)), tf_htf_bar, now
                    )
            except Exception as exc:  # pragma: no cover - defensive
                self._emit_debug(f"Closed-candle tf recompute failed for {symbol} ({tf}): {exc}")
                new_block = dict(block or {})
            new_block["forming_candle"] = self._patch_forming(tf_forming, forming_price)
            new_timeframes[tf] = new_block

        # Shallow-copy the snapshot and patch only the target symbol's indicators.
        trimmed = dict(snapshot)
        trimmed_market = dict(market_data)
        trimmed_sym = dict(sym_data)
        trimmed_sym["indicators"] = new_indicators
        if new_timeframes:
            trimmed_sym["timeframes"] = new_timeframes
        trimmed_market[symbol] = trimmed_sym
        trimmed["market_data"] = trimmed_market
        # The moment the candles were split at (ms epoch); the backtest sets
        # the same key, so time-of-bar logic reads one field in both.
        trimmed["as_of_ts"] = int(now)
        return trimmed

    # Seconds after an entry before _check_launcher may drop its tracking.
    _LAUNCHER_PRUNE_GRACE_SECONDS = 60.0
    # After OKX says a missing position is still open, wait this long before asking again.
    _LAUNCHER_PRUNE_RECHECK_SECONDS = 15.0

    async def _check_launcher(self) -> None:
        """Update Launcher position-tracking state for the scheduler's on_close trigger.

        Entry decisions for launcher_only mode are now driven by
        PromptScheduler._tick() via build_launcher_decision().  This method
        only prunes _launcher_in_position and updates _launcher_had_positions
        so the on_close trigger can detect the transition to no open positions.
        """
        gov = self._launcher_config
        mode = str(gov.get("mode") or "disabled").lower()
        if mode != "launcher_only":
            return

        snapshot = self._last_full_snapshot
        if not snapshot:
            return

        positions: list[dict[str, Any]] = snapshot.get("positions") or []
        active_symbols = {
            str(p.get("instId", "")).upper()
            for p in positions
            if isinstance(p, dict) and self._extract_float(p.get("pos"))
        }

        # Prune stale tracking (position settled externally).
        # Keys are "strategy_name:SYMBOL" — extract the symbol part to check.
        for strat_key in list(self._launcher_in_position):
            # strat_key format: "strategy_name:SYMBOL-USDT-SWAP"
            _parts = strat_key.split(":", 1)
            _sym = _parts[1] if len(_parts) > 1 else strat_key
            if _sym not in active_symbols:
                # A snapshot taken just before the entry filled lacks the new
                # position: give fresh entries a grace period.
                _opened = self._extract_float((self._launcher_in_position.get(strat_key) or {}).get("opened_at"))
                if _opened and time.time() - _opened < self._LAUNCHER_PRUNE_GRACE_SECONDS:
                    continue
                # The cached list can miss an open position: confirm over REST
                # before dropping it.  Dropping it cost PARTI and JELLYJELLY
                # their WR exits (the general time stop closed them instead).
                _now = time.time()
                if _now < self._launcher_prune_recheck_after.get(strat_key, 0.0):
                    continue
                try:
                    _still_open = await self._position_open_on_exchange(_sym)
                except Exception as exc:
                    self._emit_debug(f"Launcher: {strat_key} open check failed: {exc}")
                    _still_open = None
                if _still_open is not False:
                    self._launcher_prune_recheck_after[strat_key] = (
                        _now + self._LAUNCHER_PRUNE_RECHECK_SECONDS
                    )
                    self._emit_debug(
                        f"Launcher: {strat_key} missing from the positions list but "
                        f"{'still open on OKX' if _still_open else 'not confirmed closed'} "
                        f"— keeping tracking"
                    )
                    continue
                self._launcher_prune_recheck_after.pop(strat_key, None)
                self._emit_debug(f"Launcher: {strat_key} no longer in positions — clearing tracking")
                self._launcher_in_position.pop(strat_key, None)
                if _parts[0] == "wick_rejection":
                    try:
                        await self._note_wr_shadow_close(_sym)
                    except Exception as exc:  # research hook must never block tracking
                        self._emit_debug(f"WR shadow: {_sym} close check failed: {exc}")
                    try:
                        self._note_wr_addon_close(_sym)
                    except Exception as exc:  # research hook must never block tracking
                        self._emit_debug(f"WR add-on shadow: {_sym} close note failed: {exc}")
                # Clear trade-management state and start re-entry cooldown.
                self._clear_trade_mgmt_state(_sym, reason="position_closed")

        self._launcher_had_positions = bool(active_symbols)

    def _wr_shadow_enabled(self) -> bool:
        from app.services.strategies.defaults import merged_config

        strat = (self._launcher_config.get("strategies") or {}).get("wick_rejection")
        return bool(merged_config(strat, "wick_rejection").get("shadow_reentry_enabled"))

    async def _note_wr_shadow_close(self, symbol: str) -> None:
        """Keep a closed wick_rejection stop-out pending for a shadow re-entry."""
        if not self._wr_shadow_enabled():
            return
        state = self._trade_mgmt_state.get(symbol.upper()) or {}
        entry = self._extract_float(state.get("entry_price"))
        side = str(state.get("side") or "short")
        price, _src, _age = await self.fetch_trigger_price(symbol, max_age_seconds=10.0)
        if not wr_shadow.is_stop_out(side, entry, price):
            return
        now = time.time()
        self._wr_shadow_pending[symbol.upper()] = {
            "symbol": symbol.upper(),
            "side": side,
            "orig_entry": entry,
            "orig_sl": self._extract_float(state.get("sl_price")),
            "orig_entry_ts": state.get("entry_ts"),
            "stop_detected_ts": now,
            "stop_price_seen": price,
            "hour": int(now // 3600),
        }
        self._emit_debug(
            f"WR shadow: {symbol} stopped out (entry {entry:g}, price {price:g}) — "
            f"shadow re-entry pending at the next trigger this hour"
        )

    def _wr_addon_enabled(self) -> bool:
        from app.services.strategies.defaults import merged_config

        strat = (self._launcher_config.get("strategies") or {}).get("wick_rejection")
        return bool(merged_config(strat, "wick_rejection").get("shadow_addon_enabled"))

    def _note_wr_addon_entry(
        self,
        *,
        symbol: str,
        side: str,
        signal_price: float | None,
        entry_price: float | None,
        tp_price: float | None,
        sl_price: float | None,
        order_id: Any = None,
    ) -> None:
        """Log a WR entry for the add-on shadow and start watching its limit (no orders)."""
        if not self._wr_addon_enabled():
            return
        limit = wr_shadow.addon_limit(side, signal_price)
        if limit is None:
            return
        now = time.time()
        row = {
            "kind": "entry", "symbol": symbol.upper(), "side": side, "ts": now,
            "signal_price": signal_price, "entry_price": entry_price,
            "tp_price": tp_price, "sl_price": sl_price,
            "addon_limit": limit, "addon_pct": wr_shadow.ADDON_PCT,
            "order_id": str(order_id) if order_id else None,
        }
        wr_shadow.record_addon(row)
        self._wr_addon_pending[symbol.upper()] = {
            "side": side, "limit": limit, "entry_ts": now, "touched": False,
        }
        self._emit_debug(
            f"WR add-on shadow: {symbol} watching sell limit {limit:g} "
            f"(+{wr_shadow.ADDON_PCT:g}% vs signal {signal_price:g}; log only)"
        )

    def _check_wr_addon_touch(self, symbol: str, price: float | None) -> None:
        """Log the first time an open WR position's add-on limit is reached."""
        pend = self._wr_addon_pending.get(symbol.upper())
        if not pend or pend.get("touched"):
            return
        if not wr_shadow.limit_touched(pend.get("side", "short"), pend.get("limit"), price):
            return
        pend["touched"] = True
        now = time.time()
        wr_shadow.record_addon({
            "kind": "touch", "symbol": symbol.upper(), "ts": now, "price": price,
            "addon_limit": pend.get("limit"), "secs_after_entry": round(now - pend["entry_ts"], 1),
        })
        self._emit_debug(
            f"WR add-on shadow: {symbol} reached the add-on limit {pend.get('limit'):g} "
            f"(price {price:g}) — add-on would fill (log only)"
        )

    def _note_wr_addon_close(self, symbol: str) -> None:
        """Log the original WR position's close for the add-on shadow."""
        pend = self._wr_addon_pending.pop(symbol.upper(), None)
        if not pend:
            return
        wr_shadow.record_addon({
            "kind": "close", "symbol": symbol.upper(), "ts": time.time(),
            "touched_live": bool(pend.get("touched")),
            "last_price": self.get_last_price(symbol.upper()),
        })

    async def fire_wr_shadow_reentries(self) -> list[dict[str, Any]]:
        """Record a shadow re-short for each stop-out pending this hour (no orders)."""
        if not self._wr_shadow_pending:
            return []
        now = time.time()
        hour = int(now // 3600)
        rows: list[dict[str, Any]] = []
        for sym, pend in list(self._wr_shadow_pending.items()):
            self._wr_shadow_pending.pop(sym, None)
            if pend.get("hour") != hour:
                self._emit_debug(f"WR shadow: {sym} stop-out came after its hour's trigger — no shadow re-entry")
                continue
            price, src, age = await self.fetch_trigger_price(sym, max_age_seconds=5.0)
            if not price:
                self._emit_debug(f"WR shadow: {sym} no price ({src}) — no shadow re-entry")
                continue
            row = {**pend, "reentry_ts": now, "reentry_price": price, "price_source": src}
            row.pop("hour", None)
            try:
                wr_shadow.record(row)
            except Exception as exc:  # pragma: no cover - disk safety
                self._emit_debug(f"WR shadow: could not write log: {exc}")
            rows.append(row)
            orig = pend.get("orig_entry") or 0.0
            self._emit_debug(
                f"WR shadow re-entry (log only): {sym} SELL @ {price:g} "
                f"({(price / orig - 1) * 100 if orig else 0:+.1f}% vs orig entry {orig:g})"
            )
        return rows

    async def _launcher_open_position(
        self,
        symbol: str,
        side: str,
        pos_side: str | None,
        contracts: float,
        trade_mode: str,
        attach_algo_orders: list[dict[str, Any]] | None,
        strategy_name: str = "",
    ) -> None:
        """Submit a Launcher entry order and record position tracking on success."""
        coid = self._generate_client_order_id("gov")
        strat_key = f"{strategy_name}:{symbol.upper()}" if strategy_name else symbol.upper()
        try:
            result = await self._submit_order(
                symbol=symbol,
                side=side,
                pos_side=pos_side,
                size=contracts,
                trade_mode=trade_mode,
                order_type="market",
                reduce_only=False,
                client_order_id=coid,
                attach_algo_orders=attach_algo_orders,
            )
            if result is None:
                self._emit_debug(f"Launcher: {symbol} — trade API unavailable")
                return
            order_result = result[0] if isinstance(result, tuple) else result
            if order_result:
                self._emit_debug(f"Launcher: {symbol} [{strategy_name}] entry accepted ({side})")
                entry_side = "long" if side == "buy" else "short"
                self._launcher_in_position[strat_key] = {
                    "side": entry_side,
                    "pos_side": pos_side,
                    "strategy": strategy_name,
                }
                # Seed trade-management state for BE / partial / time-stop.
                self._seed_trade_mgmt_state(
                    symbol=symbol,
                    side=entry_side,
                    strategy_name=strategy_name,
                    attach_algo_orders=attach_algo_orders,
                )
            else:
                self._emit_debug(f"Launcher: {symbol} [{strategy_name}] entry rejected")
        except Exception as exc:
            logger.warning("Launcher entry error for %s: %s", symbol, exc)
        finally:
            self._launcher_entering.discard(strat_key)

    async def _launcher_close_position(
        self,
        symbol: str,
        close_side: str,
        pos_side: str | None,
        contracts: float,
        trade_mode: str,
    ) -> None:
        """Submit a Launcher TP/SL close order."""
        coid = self._generate_client_order_id("gov-c")
        try:
            result = await self._submit_order(
                symbol=symbol,
                side=close_side,
                pos_side=pos_side,
                size=contracts,
                trade_mode=trade_mode or "isolated",
                order_type="market",
                reduce_only=True,
                client_order_id=coid,
                attach_algo_orders=None,
            )
            if result is None:
                self._emit_debug(f"Launcher: {symbol} close — trade API unavailable")
            else:
                order_result = result[0] if isinstance(result, tuple) else result
                if order_result:
                    self._emit_debug(f"Launcher: {symbol} close accepted")
                else:
                    self._emit_debug(f"Launcher: {symbol} close rejected")
        except Exception as exc:
            logger.warning("Launcher close error for %s: %s", symbol, exc)

    def build_launcher_decisions(
        self,
        symbol: str,
        strategies: Iterable[str] | None = None,
        *,
        price: float | None = None,
        momentum: Any = None,
        candles_1m: Any = None,
    ) -> list[dict[str, Any]]:
        """Build decision dicts for all strategies that fire on a symbol.

        Called by PromptScheduler._tick() in launcher_only mode.  Returns a
        list of decisions compatible with handle_llm_decision(), one per
        firing strategy.  Multiple strategies can fire concurrently.
        ``strategies`` limits evaluation to those strategy names.

        Strategies with their own sizing (``leverage`` + margin, see
        ``launcher_tp_sl.resolve_strategy_sizing``) override
        ``launcher.notional_usd`` and carry ``_leverage_override`` /
        ``_margin_usd``; ``_protection`` says which protection orders apply.

        ``price`` (wick_rejection trigger) is the current price measured by the
        caller: it replaces the cached last price and becomes the forming
        candle's close.  ``momentum`` (wick_rejection momentum mode) attaches
        the trigger's momentum measures — or ``MOMENTUM_MISSING`` — so the
        strategy applies its momentum gate and window.  ``candles_1m``
        (wick_rejection wake profile, from ``fetch_wr_1m_candles``) attaches
        the recent 1m candles and the contract size.
        """
        gov = self._launcher_config
        snapshot = self._last_full_snapshot
        if not snapshot:
            return []

        positions: list[dict[str, Any]] = snapshot.get("positions") or []
        active_symbols = {
            str(p.get("instId", "")).upper()
            for p in positions
            if isinstance(p, dict) and self._extract_float(p.get("pos"))
        }
        symbol_upper = symbol.upper()

        launcher_notional = self._extract_float(gov.get("notional_usd"))

        last_price = price if price is not None and price > 0 else self.get_last_price(symbol)
        if not last_price or last_price <= 0:
            self._emit_debug(f"Launcher: {symbol} no last price — skipping")
            return []

        signals = self._launcher_evaluate_signals(
            symbol, strategies, forming_price=price if price and price > 0 else None,
            momentum=momentum, candles_1m=candles_1m,
        )
        if not signals:
            return []

        # Equity sits at the top of the snapshot; "account" is the details list.
        account_equity = snapshot_equity(snapshot)

        decisions: list[dict[str, Any]] = []
        for signal in signals:
            strat_key = f"{signal.strategy_name}:{symbol_upper}"

            # Per-strategy position guard: skip if this strategy already has
            # an open or in-flight position on this symbol.
            if strat_key in self._launcher_entering:
                self._emit_debug(f"Launcher: {symbol} [{signal.strategy_name}] entry in-flight — skipping")
                continue
            if strat_key in self._launcher_in_position:
                self._emit_debug(f"Launcher: {symbol} [{signal.strategy_name}] already tracked — skipping")
                continue
            # One launcher position per symbol: an entry while another
            # strategy (or an untracked position) holds the symbol would be
            # executed as a close of that position.  Re-checked at execution
            # time in handle_llm_decision, since every decision in a tick is
            # built before any of them executes.
            conflict = self._launcher_symbol_conflict(symbol_upper, signal.strategy_name, positions)
            if conflict:
                self._emit_debug(
                    f"Launcher: {symbol} [{signal.strategy_name}] {conflict} — skipping"
                )
                continue
            # Re-entry cooldown after a recent close (trade management).
            if self._is_reentry_blocked(symbol_upper):
                until = self._reentry_cooldown_until.get(symbol_upper, 0.0)
                remaining = max(0.0, until - time.time())
                self._emit_debug(
                    f"Launcher: {symbol} [{signal.strategy_name}] re-entry cooldown "
                    f"({remaining:.0f}s remaining) — skipping"
                )
                continue

            # TP/SL resolution (static/ATR/structural fallback, PnL%-mode,
            # dynamic-TP, direction-flip) is shared with the backtest engine
            # via ``resolve_launcher_tp_sl`` — see app/services/launcher_tp_sl.py.
            sym_data = ((self._last_full_snapshot or {}).get("market_data") or {}).get(symbol) or {}
            resolved = resolve_launcher_tp_sl(
                strategy_name=signal.strategy_name,
                direction=signal.direction,
                signal_tp_pct=signal.tp_pct,
                signal_sl_pct=signal.sl_pct,
                last_price=last_price,
                launcher_config=gov,
                guardrails_config=self._guardrails_config,
                sym_data=sym_data,
                equity=account_equity,
            )
            for line in resolved.debug_lines:
                self._emit_debug(f"Launcher {line}: {symbol} [{signal.strategy_name}]")
            if resolved.sizing_failed:
                self._emit_debug(
                    f"Launcher: {symbol} [{signal.strategy_name}] strategy sizing unresolved — skipping"
                )
                continue
            notional_usd = resolved.notional_override or launcher_notional
            if not notional_usd or notional_usd <= 0:
                self._emit_debug(f"Launcher: notional_usd not configured — skipping {symbol}")
                continue
            action = resolved.action
            tp_price = resolved.tp_price
            sl_price = resolved.sl_price
            _disable_protection = resolved.disable_protection

            self._emit_debug(
                f"Launcher signal: {symbol} {action} [{signal.strategy_name}] "
                f"last={last_price} notional={notional_usd} tp={tp_price} sl={sl_price} "
                f"flipped={resolved.flipped} flip_tp_sl={resolved.flip_tp_sl_active} "
                f"[{resolved.dynamic_tp_source}]"
            )

            decisions.append({
                "action": action,
                "symbol": symbol,
                "notional_usd": notional_usd,
                "confidence": 1.0,
                "risk_score": 0.5,
                "take_profit": tp_price,
                "stop_loss": sl_price,
                "rationale": signal.rationale or f"Launcher signal: {action}",
                "_decision_origin": "launcher",
                "_strategy_name": signal.strategy_name,
                "_disable_protection": _disable_protection,
                "_skip_rr_guard": resolved.skip_rr_guard,
                "_protection": resolved.protection,
                "_leverage_override": resolved.leverage_override,
                "_margin_usd": resolved.margin_usd,
                "_rank_score": signal.rank_score,
                # Price the TP/SL were computed from (the add-on shadow anchors on it).
                "_signal_price": last_price,
                "_strategy_exit": (
                    resolved.strategy_exit.to_dict() if resolved.strategy_exit else None
                ),
            })

        return decisions

    async def _check_alternator(self) -> None:
        """Oscillate between long/short positions on profit and loss thresholds.

        Runs every ``_positions_refresh_interval`` seconds inside
        ``_positions_refresh_loop``.  Mutually exclusive with Skimming and
        Commutator (enforced at the config layer; also checked defensively here).

        Check order per position (highest priority first):
          1. Ride condition: if profit ≥ ride threshold → hand off to Protector,
             stop reversing for this position lifecycle.
          2. Hard stop: if loss ≥ stop threshold → close without reversal.
          3. Reverse at profit: if profit ≥ reverse threshold → flip side,
             track count against max_reversals.
          4. Restart at loss: if loss ≥ restart threshold → flip back,
             track count against max_reversals.

        Config keys (under strategy.alternator):
          enabled                – bool, must be True
          reverse_at_profit_pct  – float | None, flip when uplRatio ≥ X%
          reverse_at_profit_usd  – float | None, flip when upl ≥ X USDT
          max_reversals          – int | None, max total flips (None = unlimited)
          restart_at_loss_pct    – float | None, flip back when uplRatio ≤ -abs(X)%
          restart_at_loss_usd    – float | None, flip back when upl ≤ -abs(X) USDT
          ride_at_profit_pct     – float | None, hand to Protector; stop reversing
          ride_at_profit_usd     – float | None, same, USD basis
          stop_at_loss_pct       – float | None, hard close, no flip
          stop_at_loss_usd       – float | None, hard close, USD basis
        """
        alternator = self._strategy_config.get("alternator") or {}
        if not alternator.get("enabled"):
            return
        # Defensive mutual-exclusion guard (UI enforces this, but check here too)
        strategy = self._strategy_config
        if (strategy.get("skimming") or {}).get("enabled") or (
            strategy.get("commutator") or {}
        ).get("enabled"):
            self._emit_debug(
                "Alternator: skipped — Skimming or Commutator is also enabled (config conflict)"
            )
            return


        trailing_reverse = bool(alternator.get("trailing_reverse", False))
        trailing_pullback_pct = abs(self._extract_float(alternator.get("trailing_pullback_pct")) or 0.0)
        dynamic_threshold = bool(alternator.get("dynamic_threshold", False))
        dynamic_factor = abs(self._extract_float(alternator.get("dynamic_threshold_factor")) or 1.0)
        dynamic_lookback = int(alternator.get("dynamic_threshold_lookback") or 20)
        dynamic_loss_threshold = bool(alternator.get("dynamic_loss_threshold", False))
        dynamic_loss_factor = abs(self._extract_float(alternator.get("dynamic_loss_factor")) or 1.0)
        dynamic_loss_lookback = int(alternator.get("dynamic_loss_lookback") or 20)
        candle_position_filter = bool(alternator.get("candle_position_filter", False))
        candle_position_long_max = float(alternator.get("candle_position_long_max") or 0.75)
        candle_position_short_min = float(alternator.get("candle_position_short_min") or 0.25)
        candle_position_lookback = int(alternator.get("candle_position_lookback") or 20)
        footprint_delta_filter = bool(alternator.get("footprint_delta_filter", False))
        footprint_delta_min_ratio = float(alternator.get("footprint_delta_min_ratio") or 0.0)
        ob_wall_suppress = bool(alternator.get("ob_wall_suppress", False))
        ob_wall_proximity_pct = self._extract_float(alternator.get("ob_wall_proximity_pct")) or 1.0
        ob_wall_ratio = self._extract_float(alternator.get("ob_wall_ratio")) or 3.0
        continuous_llm = bool(alternator.get("continuous_llm", False))
        trailing_close = bool(alternator.get("trailing_close", False))
        trailing_close_activate_pct = abs(
            self._extract_float(alternator.get("trailing_close_activate_pct")) or 0.0
        )
        trailing_close_activate_usd = abs(
            self._extract_float(alternator.get("trailing_close_activate_usd")) or 0.0
        )
        trailing_close_pullback_pct = abs(
            self._extract_float(alternator.get("trailing_close_pullback_pct")) or 0.0
        )
        _rev_profit_pct_static = self._extract_float(alternator.get("reverse_at_profit_pct"))
        rev_profit_pct = _rev_profit_pct_static  # may be overridden per-symbol in the loop below
        rev_profit_usd = self._extract_float(alternator.get("reverse_at_profit_usd"))
        max_reversals_raw = alternator.get("max_reversals")
        max_reversals: int | None = (
            int(max_reversals_raw) if max_reversals_raw is not None else None
        )
        close_on_max_reversals = bool(alternator.get("close_on_max_reversals", False))
        restart_loss_pct = self._extract_float(alternator.get("restart_at_loss_pct"))
        restart_loss_usd = self._extract_float(alternator.get("restart_at_loss_usd"))
        ride_profit_pct = self._extract_float(alternator.get("ride_at_profit_pct"))
        ride_profit_usd = self._extract_float(alternator.get("ride_at_profit_usd"))
        stop_loss_pct = self._extract_float(alternator.get("stop_at_loss_pct"))
        stop_loss_usd = self._extract_float(alternator.get("stop_at_loss_usd"))

        if (
            _rev_profit_pct_static is None
            and rev_profit_usd is None
            and restart_loss_pct is None
            and restart_loss_usd is None
            and not dynamic_threshold
            and not dynamic_loss_threshold
            and not trailing_close
            and not close_on_max_reversals
        ):
            self._emit_debug("Alternator: no trigger thresholds configured — skipping")
            return

        snapshot = self._last_full_snapshot
        if not snapshot:
            self._emit_debug("Alternator: no snapshot available yet — skipping")
            return
        positions: list[dict[str, Any]] = snapshot.get("positions") or []
        if not positions:
            self._emit_debug("Alternator: snapshot has no open positions")
            return

        # Prune state for symbols no longer open.
        active_symbols = {
            str(p.get("instId", "")).upper()
            for p in positions
            if isinstance(p, dict) and self._extract_float(p.get("pos"))
        }
        for gone in set(self._alternator_flip_counts) - active_symbols:
            del self._alternator_flip_counts[gone]
            self._emit_debug(f"Alternator: {gone} no longer open — flip count cleared")
        self._alternator_riding &= active_symbols
        stale_trailing = set(self._alternator_peak_pnl_pct) | set(self._alternator_peak_pnl_usd) | self._alternator_above_threshold
        for gone in stale_trailing - active_symbols:
            self._alternator_above_threshold.discard(gone)
            self._alternator_peak_pnl_pct.pop(gone, None)
            self._alternator_peak_pnl_usd.pop(gone, None)
        stale_trailing_close = (
            set(self._alternator_close_peak_pnl_pct)
            | set(self._alternator_close_peak_pnl_usd)
            | self._alternator_close_above_threshold
        )
        for gone in stale_trailing_close - active_symbols:
            self._alternator_close_above_threshold.discard(gone)
            self._alternator_close_peak_pnl_pct.pop(gone, None)
            self._alternator_close_peak_pnl_usd.pop(gone, None)
        # Prune stale Shotgun-closing entries for positions that have settled.
        self._shotgun_closing &= active_symbols

        if not active_symbols:
            return

        self._emit_debug(
            f"Alternator: checking {len(active_symbols)} position(s), "
            f"rev_profit_pct={_rev_profit_pct_static!r} dyn={dynamic_threshold} rev_profit_usd={rev_profit_usd} "
            f"max_reversals={max_reversals} restart_loss_pct={restart_loss_pct} "
            f"restart_loss_usd={restart_loss_usd} ride_profit_pct={ride_profit_pct} "
            f"stop_loss_pct={stop_loss_pct}"
        )

        for pos in positions:
            if not isinstance(pos, dict):
                continue
            symbol = str(pos.get("instId", "")).upper()
            if not symbol:
                continue
            if symbol in self._alternator_flipping:
                self._emit_debug(f"Alternator: {symbol} flip already in-flight — skipping")
                continue
            if symbol in self._alternator_riding:
                self._emit_debug(f"Alternator: {symbol} handed to Protector — skipping")
                continue
            if symbol in self._shotgun_closing:
                self._emit_debug(f"Alternator: {symbol} Shotgun close in-flight — skipping")
                continue
            pos_val = self._extract_float(pos.get("pos"))
            if not pos_val or pos_val == 0:
                continue

            # ── Per-symbol effective profit threshold ────────────────────────
            rev_profit_pct = _rev_profit_pct_static
            if dynamic_threshold:
                _dyn_amp = self._compute_avg_amplitude_pct(symbol, lookback=dynamic_lookback)
                if _dyn_amp is not None:
                    rev_profit_pct = _dyn_amp * dynamic_factor
                    self._emit_debug(
                        f"Alternator: {symbol} dynamic rev_profit_pct = {rev_profit_pct:.3f}% "
                        f"(avg_amplitude={_dyn_amp:.3f}% \u00d7 factor={dynamic_factor})"
                    )
                else:
                    self._emit_debug(
                        f"Alternator: {symbol} dynamic threshold: insufficient candle data, "
                        f"using static ({_rev_profit_pct_static!r}%)"
                    )

            # ── Per-symbol effective loss threshold ──────────────────────────
            _restart_loss_pct_effective = restart_loss_pct
            if dynamic_loss_threshold:
                _dyn_loss_amp = self._compute_avg_amplitude_pct(symbol, lookback=dynamic_loss_lookback)
                if _dyn_loss_amp is not None:
                    _restart_loss_pct_effective = _dyn_loss_amp * dynamic_loss_factor
                    self._emit_debug(
                        f"Alternator: {symbol} dynamic restart_loss_pct = {_restart_loss_pct_effective:.3f}% "
                        f"(avg_amplitude={_dyn_loss_amp:.3f}% \u00d7 factor={dynamic_loss_factor})"
                    )
                else:
                    self._emit_debug(
                        f"Alternator: {symbol} dynamic loss threshold: insufficient candle data, "
                        f"using static ({restart_loss_pct!r}%)"
                    )

            upl_ratio = self._extract_float(pos.get("uplRatio"))
            upl_usd = self._extract_float(pos.get("upl"))
            upl_pct = upl_ratio * 100.0 if upl_ratio is not None else None
            flip_count = self._alternator_flip_counts.get(symbol, 0)

            self._emit_debug(
                f"Alternator: {symbol} uplRatio={upl_ratio!r} "
                f"({f'{upl_pct:.2f}%' if upl_pct is not None else 'n/a'}), "
                f"upl_usd={upl_usd!r}, flip_count={flip_count}, "
                f"posSide={pos.get('posSide')!r}"
            )

            pos_side = str(pos.get("posSide", "")).lower()
            trade_mode = str(pos.get("mgnMode") or "").lower() or None
            contracts = abs(pos_val)
            if pos_side == "long":
                close_side, close_pos_side = "sell", "long"
                new_entry_side, new_entry_pos_side = "sell", "short"
            elif pos_side == "short":
                close_side, close_pos_side = "buy", "short"
                new_entry_side, new_entry_pos_side = "buy", "long"
            else:
                # Net mode: infer from sign of pos
                close_side = "sell" if pos_val > 0 else "buy"
                close_pos_side = None
                new_entry_side = "buy" if pos_val > 0 else "sell"
                new_entry_pos_side = None

            # ── Continuous LLM supervision (optional) ─────────────────────────
            if continuous_llm and self._llm_service is not None:
                mandate = self._llm_mandate.get(symbol) or {}
                mandate_valid = mandate.get("_expires_at", 0.0) > time.monotonic()
                # Fire fresh supervision in background if mandate is absent or expired.
                if not mandate_valid and symbol not in self._llm_supervision_running:
                    asyncio.create_task(
                        self._run_llm_supervision(
                            symbol,
                            {
                                "pos_side": pos_side,
                                "upl_pct": upl_pct,
                                "upl_usd": upl_usd,
                                "flip_count": flip_count,
                            },
                        ),
                        name=f"altr-supervision-{symbol}",
                    )
                # Apply mandate if still valid (mandate from a previous call).
                if mandate_valid:
                    m_action = str(mandate.get("action") or "continue").lower()
                    if m_action == "close":
                        self._emit_debug(
                            f"Alternator: {symbol} LLM mandate=close — closing without reversal"
                        )
                        self._alternator_flipping.add(symbol)
                        asyncio.create_task(
                            self._alternator_flip(
                                symbol=symbol,
                                close_side=close_side,
                                close_pos_side=close_pos_side,
                                new_entry_side=None,
                                new_entry_pos_side=None,
                                contracts=contracts,
                                trade_mode=trade_mode,
                                flip_count=flip_count,
                                trigger="llm_close",
                            ),
                            name=f"alternator-flip-{symbol}",
                        )
                        continue
                    if m_action == "pause":
                        self._emit_debug(
                            f"Alternator: {symbol} LLM mandate=pause — skipping reversals this cycle"
                        )
                        continue
                    # Override max_reversals if the LLM mandated a tighter cap.
                    m_max_rev = mandate.get("max_reversals_override")
                    if m_max_rev is not None:
                        max_reversals = int(m_max_rev)
                    # Soft stop: close if loss exceeds the LLM-set threshold.
                    m_soft_stop = mandate.get("soft_stop_pct")
                    if (
                        m_soft_stop is not None
                        and upl_pct is not None
                        and upl_pct <= -abs(float(m_soft_stop))
                    ):
                        self._emit_debug(
                            f"Alternator: {symbol} LLM soft_stop={m_soft_stop:.2f}% triggered "
                            f"(upl_pct={upl_pct:.2f}%) — closing"
                        )
                        self._alternator_flipping.add(symbol)
                        asyncio.create_task(
                            self._alternator_flip(
                                symbol=symbol,
                                close_side=close_side,
                                close_pos_side=close_pos_side,
                                new_entry_side=None,
                                new_entry_pos_side=None,
                                contracts=contracts,
                                trade_mode=trade_mode,
                                flip_count=flip_count,
                                trigger="llm_soft_stop",
                            ),
                            name=f"alternator-flip-{symbol}",
                        )
                        continue

            # ── Priority 0.5: Close flat when max reversals exhausted ─────────
            # When close_on_max_reversals is enabled and flip_count has reached
            # the configured cap, close immediately without waiting for a
            # profit or loss threshold to fire again.
            if (
                close_on_max_reversals
                and max_reversals is not None
                and flip_count >= max_reversals
            ):
                self._emit_debug(
                    f"Alternator: {symbol} max reversals exhausted "
                    f"(flip_count={flip_count} >= max_reversals={max_reversals}) — "
                    "closing flat"
                )
                self._alternator_flipping.add(symbol)
                asyncio.create_task(
                    self._alternator_flip(
                        symbol=symbol,
                        close_side=close_side,
                        close_pos_side=close_pos_side,
                        new_entry_side=None,
                        new_entry_pos_side=None,
                        contracts=contracts,
                        trade_mode=trade_mode,
                        flip_count=flip_count,
                        trigger="max_reversals_exhausted",
                    ),
                    name=f"alternator-flip-{symbol}",
                )
                continue

            # ── Priority 1: Ride condition ────────────────────────────────────
            hit_ride_pct = (
                ride_profit_pct is not None
                and upl_pct is not None
                and upl_pct >= abs(ride_profit_pct)
            )
            hit_ride_usd = (
                ride_profit_usd is not None
                and upl_usd is not None
                and upl_usd >= abs(ride_profit_usd)
            )
            if hit_ride_pct or hit_ride_usd:
                ride_trigger = (
                    f"upl_pct={upl_pct:.2f}% >= {abs(ride_profit_pct):.2f}%"
                    if hit_ride_pct
                    else f"upl_usd={upl_usd:.4f} >= {abs(ride_profit_usd):.4f}"
                )
                self._emit_debug(
                    f"Alternator: {symbol} RIDE triggered ({ride_trigger}) — "
                    "handing off to Protector, no further reversals"
                )
                self._alternator_riding.add(symbol)
                continue

            # ── Priority 2: Hard stop ─────────────────────────────────────────
            hit_stop_pct = (
                stop_loss_pct is not None
                and upl_pct is not None
                and upl_pct <= -abs(stop_loss_pct)
            )
            hit_stop_usd = (
                stop_loss_usd is not None
                and upl_usd is not None
                and upl_usd <= -abs(stop_loss_usd)
            )
            if hit_stop_pct or hit_stop_usd:
                stop_trigger = (
                    f"upl_pct={upl_pct:.2f}% <= -{abs(stop_loss_pct):.2f}%"
                    if hit_stop_pct
                    else f"upl_usd={upl_usd:.4f} <= -{abs(stop_loss_usd):.4f}"
                )
                self._emit_debug(
                    f"Alternator: {symbol} HARD STOP triggered ({stop_trigger}) — "
                    "closing without reversal"
                )
                self._alternator_flipping.add(symbol)
                asyncio.create_task(
                    self._alternator_flip(
                        symbol=symbol,
                        close_side=close_side,
                        close_pos_side=close_pos_side,
                        new_entry_side=None,
                        new_entry_pos_side=None,
                        contracts=contracts,
                        trade_mode=trade_mode,
                        flip_count=flip_count,
                        trigger="stop",
                    ),
                    name=f"alternator-flip-{symbol}",
                )
                continue

            # ── Priority 2.5: Trailing close (flat exit in profit) ────────────
            # When enabled, positive PnL is allowed to run and closes on a
            # pullback from the peak — no reversal, just a flat close.
            # Takes priority over Priority 3 (reverse at profit) so the two
            # mechanisms don't compete on the profit side.
            if trailing_close and trailing_close_pullback_pct > 0:
                activate_close_pct = trailing_close_activate_pct if trailing_close_activate_pct > 0 else None
                activate_close_usd = trailing_close_activate_usd if trailing_close_activate_usd > 0 else None
                hit_close_activate_pct = (
                    activate_close_pct is not None
                    and upl_pct is not None
                    and upl_pct >= activate_close_pct
                )
                hit_close_activate_usd = (
                    activate_close_usd is not None
                    and upl_usd is not None
                    and upl_usd >= activate_close_usd
                )
                in_trailing_close = symbol in self._alternator_close_above_threshold
                if hit_close_activate_pct or hit_close_activate_usd or in_trailing_close:
                    # Mark that we are in trailing-close territory.
                    if hit_close_activate_pct or hit_close_activate_usd:
                        self._alternator_close_above_threshold.add(symbol)
                    # Update peak PnL (only upward).
                    if upl_pct is not None:
                        self._alternator_close_peak_pnl_pct[symbol] = max(
                            self._alternator_close_peak_pnl_pct.get(symbol, upl_pct), upl_pct
                        )
                    if upl_usd is not None:
                        self._alternator_close_peak_pnl_usd[symbol] = max(
                            self._alternator_close_peak_pnl_usd.get(symbol, upl_usd), upl_usd
                        )
                    # Check pullback from peak.
                    tc_pullback_factor = 1.0 - trailing_close_pullback_pct / 100.0
                    tc_peak_pct = self._alternator_close_peak_pnl_pct.get(symbol)
                    tc_peak_usd = self._alternator_close_peak_pnl_usd.get(symbol)
                    tc_pullback_by_pct = (
                        tc_peak_pct is not None
                        and upl_pct is not None
                        and activate_close_pct is not None
                        and upl_pct < tc_peak_pct * tc_pullback_factor
                    )
                    tc_pullback_by_usd = (
                        tc_peak_usd is not None
                        and upl_usd is not None
                        and activate_close_usd is not None
                        and upl_usd < tc_peak_usd * tc_pullback_factor
                    )
                    if tc_pullback_by_pct or tc_pullback_by_usd:
                        tc_trigger = (
                            f"upl_pct={upl_pct:.2f}% < peak {tc_peak_pct:.2f}% × {tc_pullback_factor:.3f}"
                            if tc_pullback_by_pct
                            else f"upl_usd={upl_usd:.4f} < peak {tc_peak_usd:.4f} × {tc_pullback_factor:.3f}"
                        )
                        self._emit_debug(
                            f"Alternator: {symbol} TRAILING CLOSE triggered ({tc_trigger}) — "
                            "closing flat (no reversal)"
                        )
                        # Clean up trailing-close state.
                        self._alternator_close_above_threshold.discard(symbol)
                        self._alternator_close_peak_pnl_pct.pop(symbol, None)
                        self._alternator_close_peak_pnl_usd.pop(symbol, None)
                        self._alternator_flipping.add(symbol)
                        asyncio.create_task(
                            self._alternator_flip(
                                symbol=symbol,
                                close_side=close_side,
                                close_pos_side=close_pos_side,
                                new_entry_side=None,
                                new_entry_pos_side=None,
                                contracts=contracts,
                                trade_mode=trade_mode,
                                flip_count=flip_count,
                                trigger="trailing_close",
                            ),
                            name=f"alternator-flip-{symbol}",
                        )
                    else:
                        self._emit_debug(
                            f"Alternator: {symbol} trailing close — "
                            f"peak_pct={tc_peak_pct!r} current_pct={upl_pct!r} "
                            f"peak_usd={tc_peak_usd!r} current_usd={upl_usd!r} "
                            f"pullback_needed={trailing_close_pullback_pct}% — waiting"
                        )
                    # Whether we fired or are still waiting, skip Priority 3 (reverse at profit)
                    # to prevent the profit side from triggering a reversal instead of a close.
                    continue

            # ── Priority 3: Reverse at profit ─────────────────────────────────
            hit_rev_profit_pct = (
                rev_profit_pct is not None
                and upl_pct is not None
                and upl_pct >= abs(rev_profit_pct)
            )
            hit_rev_profit_usd = (
                rev_profit_usd is not None
                and upl_usd is not None
                and upl_usd >= abs(rev_profit_usd)
            )
            in_trailing = symbol in self._alternator_above_threshold

            if hit_rev_profit_pct or hit_rev_profit_usd or in_trailing:
                if not trailing_reverse:
                    # ── Immediate mode (original behaviour) ──────────────────
                    if hit_rev_profit_pct or hit_rev_profit_usd:
                        will_flip = max_reversals is None or flip_count < max_reversals
                        rev_trigger = (
                            f"upl_pct={upl_pct:.2f}% >= {abs(rev_profit_pct):.2f}%"
                            if hit_rev_profit_pct
                            else f"upl_usd={upl_usd:.4f} >= {abs(rev_profit_usd):.4f}"
                        )
                        self._emit_debug(
                            f"Alternator: {symbol} PROFIT triggered ({rev_trigger}), "
                            f"flip_count={flip_count} max_reversals={max_reversals} "
                            f"action={'FLIP' if will_flip else 'CLOSE'}"
                        )
                        if candle_position_filter and will_flip and new_entry_side is not None:
                            _rp = self._compute_range_position(symbol, candle_position_lookback)
                            _cpf_blocked = _rp is not None and (
                                (new_entry_side == "buy" and _rp > candle_position_long_max)
                                or (new_entry_side == "sell" and _rp < candle_position_short_min)
                            )
                            if _cpf_blocked:
                                _cpf_dir = "LONG" if new_entry_side == "buy" else "SHORT"
                                self._emit_debug(
                                    f"Alternator: {symbol} {_cpf_dir} reversal blocked by "
                                    f"candle-position filter — range_pos={_rp:.3f} "
                                    f"(long_max={candle_position_long_max}, "
                                    f"short_min={candle_position_short_min}) — waiting"
                                )
                                continue
                        if footprint_delta_filter and will_flip and new_entry_side is not None:
                            _fp = self._compute_footprint(symbol)
                            _fp_ask = float(_fp.get("total_ask_vol") or 0.0)
                            _fp_bid = float(_fp.get("total_bid_vol") or 0.0)
                            _fp_total = _fp_ask + _fp_bid
                            if _fp_total > 0:
                                _fp_delta = float(_fp.get("net_delta") or 0.0)
                                _fp_ratio = abs(_fp_delta) / _fp_total
                                _fp_dir_conflict = (
                                    (new_entry_side == "buy" and _fp_delta < 0)
                                    or (new_entry_side == "sell" and _fp_delta > 0)
                                )
                                if _fp_dir_conflict and _fp_ratio >= footprint_delta_min_ratio:
                                    _fp_entry_dir = "LONG" if new_entry_side == "buy" else "SHORT"
                                    self._emit_debug(
                                        f"Alternator: {symbol} {_fp_entry_dir} reversal blocked by "
                                        f"footprint delta filter — net_delta={_fp_delta:+.4f} "
                                        f"(ask={_fp_ask:.4f}, bid={_fp_bid:.4f}, "
                                        f"ratio={_fp_ratio:.3f}) — waiting"
                                    )
                                    continue
                            else:
                                self._emit_debug(
                                    f"Alternator: {symbol} footprint delta filter — "
                                    "no trade data in window, skipping"
                                )
                        if ob_wall_suppress and will_flip and new_entry_side is not None:
                            _ob_ticker = self._latest_ticker.get(symbol) or {}
                            _ob_price = self._extract_float(
                                _ob_ticker.get("last") or _ob_ticker.get("lastPr")
                            )
                            if _ob_price and _ob_price > 0:
                                _snap_altr = self._last_full_snapshot
                                _altr_ob_book = (
                                    ((_snap_altr.get("market_data") or {}).get(symbol) or {})
                                    .get("order_book", {})
                                    if _snap_altr else {}
                                )
                                _altr_ob_levels = (
                                    _altr_ob_book.get("asks") if new_entry_side == "buy"
                                    else _altr_ob_book.get("bids")
                                ) or []
                                _altr_ob_nearby = [
                                    s for p, s in _altr_ob_levels
                                    if (
                                        _ob_price <= p <= _ob_price * (1 + ob_wall_proximity_pct / 100.0)
                                        if new_entry_side == "buy"
                                        else _ob_price * (1 - ob_wall_proximity_pct / 100.0) <= p <= _ob_price
                                    )
                                ]
                                if _altr_ob_levels and _altr_ob_nearby:
                                    _altr_avg = sum(s for _, s in _altr_ob_levels) / len(_altr_ob_levels)
                                    _altr_wall = max(_altr_ob_nearby)
                                    if _altr_avg > 0 and _altr_wall >= ob_wall_ratio * _altr_avg:
                                        _wall_dir = "LONG" if new_entry_side == "buy" else "SHORT"
                                        self._emit_debug(
                                            f"Alternator: {symbol} {_wall_dir} profit reversal "
                                            f"blocked by OB wall — wall_size={_altr_wall:.2f} "
                                            f"({_altr_wall / _altr_avg:.1f}x avg={_altr_avg:.2f}) "
                                            f"within {ob_wall_proximity_pct}% of price — waiting"
                                        )
                                        continue
                        self._alternator_flipping.add(symbol)
                        asyncio.create_task(
                            self._alternator_flip(
                                symbol=symbol,
                                close_side=close_side,
                                close_pos_side=close_pos_side,
                                new_entry_side=new_entry_side if will_flip else None,
                                new_entry_pos_side=new_entry_pos_side if will_flip else None,
                                contracts=contracts,
                                trade_mode=trade_mode,
                                flip_count=flip_count,
                                trigger="profit",
                            ),
                            name=f"alternator-flip-{symbol}",
                        )
                        continue
                    if hit_rev_profit_pct or hit_rev_profit_usd:
                        self._alternator_above_threshold.add(symbol)
                    # Update peak PnL (only upward)
                    if upl_pct is not None:
                        self._alternator_peak_pnl_pct[symbol] = max(
                            self._alternator_peak_pnl_pct.get(symbol, upl_pct), upl_pct
                        )
                    if upl_usd is not None:
                        self._alternator_peak_pnl_usd[symbol] = max(
                            self._alternator_peak_pnl_usd.get(symbol, upl_usd), upl_usd
                        )
                    # Check whether PnL has pulled back enough from peak
                    pullback_factor = 1.0 - trailing_pullback_pct / 100.0
                    peak_pct = self._alternator_peak_pnl_pct.get(symbol)
                    peak_usd = self._alternator_peak_pnl_usd.get(symbol)
                    pullback_by_pct = (
                        peak_pct is not None
                        and upl_pct is not None
                        and rev_profit_pct is not None
                        and upl_pct < peak_pct * pullback_factor
                    )
                    pullback_by_usd = (
                        peak_usd is not None
                        and upl_usd is not None
                        and rev_profit_usd is not None
                        and upl_usd < peak_usd * pullback_factor
                    )
                    if pullback_by_pct or pullback_by_usd:
                        will_flip = max_reversals is None or flip_count < max_reversals
                        rev_trigger = (
                            f"upl_pct={upl_pct:.2f}% < peak {peak_pct:.2f}% × {pullback_factor:.3f}"
                            if pullback_by_pct
                            else f"upl_usd={upl_usd:.4f} < peak {peak_usd:.4f} × {pullback_factor:.3f}"
                        )
                        self._emit_debug(
                            f"Alternator: {symbol} TRAILING PROFIT triggered ({rev_trigger}), "
                            f"flip_count={flip_count} max_reversals={max_reversals} "
                            f"action={'FLIP' if will_flip else 'CLOSE'}"
                        )
                        if candle_position_filter and will_flip and new_entry_side is not None:
                            _rp = self._compute_range_position(symbol, candle_position_lookback)
                            _cpf_blocked = _rp is not None and (
                                (new_entry_side == "buy" and _rp > candle_position_long_max)
                                or (new_entry_side == "sell" and _rp < candle_position_short_min)
                            )
                            if _cpf_blocked:
                                _cpf_dir = "LONG" if new_entry_side == "buy" else "SHORT"
                                self._emit_debug(
                                    f"Alternator: {symbol} {_cpf_dir} trailing reversal blocked by "
                                    f"candle-position filter — range_pos={_rp:.3f} "
                                    f"(long_max={candle_position_long_max}, "
                                    f"short_min={candle_position_short_min}) — waiting"
                                )
                                continue
                        if footprint_delta_filter and will_flip and new_entry_side is not None:
                            _fp = self._compute_footprint(symbol)
                            _fp_ask = float(_fp.get("total_ask_vol") or 0.0)
                            _fp_bid = float(_fp.get("total_bid_vol") or 0.0)
                            _fp_total = _fp_ask + _fp_bid
                            if _fp_total > 0:
                                _fp_delta = float(_fp.get("net_delta") or 0.0)
                                _fp_ratio = abs(_fp_delta) / _fp_total
                                _fp_dir_conflict = (
                                    (new_entry_side == "buy" and _fp_delta < 0)
                                    or (new_entry_side == "sell" and _fp_delta > 0)
                                )
                                if _fp_dir_conflict and _fp_ratio >= footprint_delta_min_ratio:
                                    _fp_entry_dir = "LONG" if new_entry_side == "buy" else "SHORT"
                                    self._emit_debug(
                                        f"Alternator: {symbol} {_fp_entry_dir} trailing reversal "
                                        f"blocked by footprint delta filter — "
                                        f"net_delta={_fp_delta:+.4f} "
                                        f"(ask={_fp_ask:.4f}, bid={_fp_bid:.4f}, "
                                        f"ratio={_fp_ratio:.3f}) — waiting"
                                    )
                                    continue
                            else:
                                self._emit_debug(
                                    f"Alternator: {symbol} footprint delta filter — "
                                    "no trade data in window, skipping"
                                )
                        if ob_wall_suppress and will_flip and new_entry_side is not None:
                            _ob_ticker = self._latest_ticker.get(symbol) or {}
                            _ob_price = self._extract_float(
                                _ob_ticker.get("last") or _ob_ticker.get("lastPr")
                            )
                            if _ob_price and _ob_price > 0:
                                _snap_altr = self._last_full_snapshot
                                _altr_ob_book = (
                                    ((_snap_altr.get("market_data") or {}).get(symbol) or {})
                                    .get("order_book", {})
                                    if _snap_altr else {}
                                )
                                _altr_ob_levels = (
                                    _altr_ob_book.get("asks") if new_entry_side == "buy"
                                    else _altr_ob_book.get("bids")
                                ) or []
                                _altr_ob_nearby = [
                                    s for p, s in _altr_ob_levels
                                    if (
                                        _ob_price <= p <= _ob_price * (1 + ob_wall_proximity_pct / 100.0)
                                        if new_entry_side == "buy"
                                        else _ob_price * (1 - ob_wall_proximity_pct / 100.0) <= p <= _ob_price
                                    )
                                ]
                                if _altr_ob_levels and _altr_ob_nearby:
                                    _altr_avg = sum(s for _, s in _altr_ob_levels) / len(_altr_ob_levels)
                                    _altr_wall = max(_altr_ob_nearby)
                                    if _altr_avg > 0 and _altr_wall >= ob_wall_ratio * _altr_avg:
                                        _wall_dir = "LONG" if new_entry_side == "buy" else "SHORT"
                                        self._emit_debug(
                                            f"Alternator: {symbol} {_wall_dir} trailing reversal "
                                            f"blocked by OB wall — wall_size={_altr_wall:.2f} "
                                            f"({_altr_wall / _altr_avg:.1f}x avg={_altr_avg:.2f}) "
                                            f"within {ob_wall_proximity_pct}% of price — waiting"
                                        )
                                        continue
                        self._alternator_above_threshold.discard(symbol)
                        self._alternator_peak_pnl_pct.pop(symbol, None)
                        self._alternator_peak_pnl_usd.pop(symbol, None)
                        self._alternator_flipping.add(symbol)
                        asyncio.create_task(
                            self._alternator_flip(
                                symbol=symbol,
                                close_side=close_side,
                                close_pos_side=close_pos_side,
                                new_entry_side=new_entry_side if will_flip else None,
                                new_entry_pos_side=new_entry_pos_side if will_flip else None,
                                contracts=contracts,
                                trade_mode=trade_mode,
                                flip_count=flip_count,
                                trigger="profit_trailing",
                            ),
                            name=f"alternator-flip-{symbol}",
                        )
                    else:
                        self._emit_debug(
                            f"Alternator: {symbol} trailing profit — "
                            f"peak_pct={peak_pct!r} current_pct={upl_pct!r} "
                            f"peak_usd={peak_usd!r} current_usd={upl_usd!r} "
                            f"pullback_needed={trailing_pullback_pct}% — waiting"
                        )
                    continue

            # ── Priority 4: Restart at loss ───────────────────────────────────
            hit_restart_pct = (
                _restart_loss_pct_effective is not None
                and upl_pct is not None
                and upl_pct <= -abs(_restart_loss_pct_effective)
            )
            hit_restart_usd = (
                restart_loss_usd is not None
                and upl_usd is not None
                and upl_usd <= -abs(restart_loss_usd)
            )
            if hit_restart_pct or hit_restart_usd:
                will_flip = max_reversals is None or flip_count < max_reversals
                restart_trigger = (
                    f"upl_pct={upl_pct:.2f}% <= -{abs(_restart_loss_pct_effective):.2f}%"
                    if hit_restart_pct
                    else f"upl_usd={upl_usd:.4f} <= -{abs(restart_loss_usd):.4f}"
                )
                self._emit_debug(
                    f"Alternator: {symbol} LOSS triggered ({restart_trigger}), "
                    f"flip_count={flip_count} max_reversals={max_reversals} "
                    f"action={'FLIP' if will_flip else 'CLOSE'}"
                )
                if candle_position_filter and will_flip and new_entry_side is not None:
                    _rp = self._compute_range_position(symbol, candle_position_lookback)
                    _cpf_blocked = _rp is not None and (
                        (new_entry_side == "buy" and _rp > candle_position_long_max)
                        or (new_entry_side == "sell" and _rp < candle_position_short_min)
                    )
                    if _cpf_blocked:
                        _cpf_dir = "LONG" if new_entry_side == "buy" else "SHORT"
                        self._emit_debug(
                            f"Alternator: {symbol} {_cpf_dir} loss-restart blocked by "
                            f"candle-position filter — range_pos={_rp:.3f} "
                            f"(long_max={candle_position_long_max}, "
                            f"short_min={candle_position_short_min}) — waiting"
                        )
                        continue
                if footprint_delta_filter and will_flip and new_entry_side is not None:
                    _fp = self._compute_footprint(symbol)
                    _fp_ask = float(_fp.get("total_ask_vol") or 0.0)
                    _fp_bid = float(_fp.get("total_bid_vol") or 0.0)
                    _fp_total = _fp_ask + _fp_bid
                    if _fp_total > 0:
                        _fp_delta = float(_fp.get("net_delta") or 0.0)
                        _fp_ratio = abs(_fp_delta) / _fp_total
                        _fp_dir_conflict = (
                            (new_entry_side == "buy" and _fp_delta < 0)
                            or (new_entry_side == "sell" and _fp_delta > 0)
                        )
                        if _fp_dir_conflict and _fp_ratio >= footprint_delta_min_ratio:
                            _fp_entry_dir = "LONG" if new_entry_side == "buy" else "SHORT"
                            self._emit_debug(
                                f"Alternator: {symbol} {_fp_entry_dir} loss-restart blocked by "
                                f"footprint delta filter — net_delta={_fp_delta:+.4f} "
                                f"(ask={_fp_ask:.4f}, bid={_fp_bid:.4f}, "
                                f"ratio={_fp_ratio:.3f}) — waiting"
                            )
                            continue
                    else:
                        self._emit_debug(
                            f"Alternator: {symbol} footprint delta filter — "
                            "no trade data in window, skipping"
                        )
                if ob_wall_suppress and will_flip and new_entry_side is not None:
                    _ob_ticker = self._latest_ticker.get(symbol) or {}
                    _ob_price = self._extract_float(
                        _ob_ticker.get("last") or _ob_ticker.get("lastPr")
                    )
                    if _ob_price and _ob_price > 0:
                        _snap_altr = self._last_full_snapshot
                        _altr_ob_book = (
                            ((_snap_altr.get("market_data") or {}).get(symbol) or {})
                            .get("order_book", {})
                            if _snap_altr else {}
                        )
                        _altr_ob_levels = (
                            _altr_ob_book.get("asks") if new_entry_side == "buy"
                            else _altr_ob_book.get("bids")
                        ) or []
                        _altr_ob_nearby = [
                            s for p, s in _altr_ob_levels
                            if (
                                _ob_price <= p <= _ob_price * (1 + ob_wall_proximity_pct / 100.0)
                                if new_entry_side == "buy"
                                else _ob_price * (1 - ob_wall_proximity_pct / 100.0) <= p <= _ob_price
                            )
                        ]
                        if _altr_ob_levels and _altr_ob_nearby:
                            _altr_avg = sum(s for _, s in _altr_ob_levels) / len(_altr_ob_levels)
                            _altr_wall = max(_altr_ob_nearby)
                            if _altr_avg > 0 and _altr_wall >= ob_wall_ratio * _altr_avg:
                                _wall_dir = "LONG" if new_entry_side == "buy" else "SHORT"
                                self._emit_debug(
                                    f"Alternator: {symbol} {_wall_dir} loss-restart blocked by OB wall "
                                    f"— wall_size={_altr_wall:.2f} "
                                    f"({_altr_wall / _altr_avg:.1f}x avg={_altr_avg:.2f}) "
                                    f"within {ob_wall_proximity_pct}% of price — waiting"
                                )
                                continue
                self._alternator_flipping.add(symbol)
                asyncio.create_task(
                    self._alternator_flip(
                        symbol=symbol,
                        close_side=close_side,
                        close_pos_side=close_pos_side,
                        new_entry_side=new_entry_side if will_flip else None,
                        new_entry_pos_side=new_entry_pos_side if will_flip else None,
                        contracts=contracts,
                        trade_mode=trade_mode,
                        flip_count=flip_count,
                        trigger="loss",
                    ),
                    name=f"alternator-flip-{symbol}",
                )

    async def _alternator_flip(
        self,
        *,
        symbol: str,
        close_side: str,
        close_pos_side: str | None,
        new_entry_side: str | None,
        new_entry_pos_side: str | None,
        contracts: float,
        trade_mode: str | None,
        flip_count: int,
        trigger: str,
    ) -> None:
        """Close the current position and optionally open the reversed entry.

        When ``new_entry_side`` is None (hard stop or max_reversals exhausted)
        only the close order is submitted and no reversal is attempted.
        """
        symbol_key = symbol.upper()
        resolved_trade_mode = trade_mode or "cross"
        try:
            # Step 1: close existing position
            close_coid = self._generate_client_order_id("altr-c")
            close_result = await self._submit_order(
                symbol=symbol,
                side=close_side,
                pos_side=close_pos_side,
                size=contracts,
                trade_mode=resolved_trade_mode,
                order_type="market",
                reduce_only=True,
                client_order_id=close_coid,
                attach_algo_orders=None,
            )
            if close_result is None:
                self._emit_debug(
                    f"Alternator: {symbol_key} close order failed (no trade API)"
                )
                return
            close_ok = close_result[0] if isinstance(close_result, tuple) else close_result
            if not close_ok:
                self._emit_debug(
                    f"Alternator: {symbol_key} close order rejected — aborting"
                )
                return
            # Record the close leg so the fee card and history page include it.
            _close_ticker = self._latest_ticker.get(symbol_key) or {}
            _close_price = self._price_from_ticker(_close_ticker) or 0.0
            _close_fee_raw = self._extract_float(
                close_ok.get("fee") or close_ok.get("fillFee")
                if isinstance(close_ok, dict) else None
            )
            _close_fee = abs(_close_fee_raw) if _close_fee_raw is not None else None
            await self._record_trade_execution(
                symbol=symbol,
                side=close_side,
                price=_close_price,
                amount=contracts,
                rationale=f"Alternator close (trigger={trigger})",
                fee=_close_fee,
                is_close=True,
                strategy_name="alternator",
            )
            self._emit_debug(
                f"Alternator: {symbol_key} close order submitted "
                f"(side={close_side}, contracts={contracts}, trigger={trigger})"
            )

            if new_entry_side is None:
                action_label = "hard stop" if trigger == "stop" else "max_reversals reached"
                self._emit_debug(
                    f"Alternator: {symbol_key} {action_label} — "
                    "position closed without reversal"
                )
                return

            # Step 2: brief pause to let OKX register the close
            await asyncio.sleep(1.0)

            # Step 3: open reversed position
            entry_coid = self._generate_client_order_id("altr-e")
            entry_result = await self._submit_order(
                symbol=symbol,
                side=new_entry_side,
                pos_side=new_entry_pos_side,
                size=contracts,
                trade_mode=resolved_trade_mode,
                order_type="market",
                reduce_only=False,
                client_order_id=entry_coid,
                attach_algo_orders=None,
            )
            new_flip_count = flip_count + 1
            self._alternator_flip_counts[symbol_key] = new_flip_count
            entry_ok = entry_result[0] if isinstance(entry_result, tuple) else entry_result
            if entry_ok:
                new_side_label = (
                    "long"
                    if new_entry_pos_side == "long" or new_entry_side == "buy"
                    else "short"
                )
                self._emit_debug(
                    f"Alternator: {symbol_key} reversed to {new_side_label} "
                    f"(flip #{new_flip_count}, trigger={trigger}, contracts={contracts})"
                )
                # Record the entry leg; fee will be back-filled by the reconciler.
                _entry_ticker = self._latest_ticker.get(symbol_key) or {}
                _entry_price = self._price_from_ticker(_entry_ticker) or 0.0
                await self._record_trade_execution(
                    symbol=symbol,
                    side=new_entry_side,
                    price=_entry_price,
                    amount=contracts,
                    rationale=f"Alternator entry (trigger={trigger}, flip=#{new_flip_count})",
                    fee=None,
                    is_close=False,
                    strategy_name="alternator",
                )
            else:
                self._emit_debug(
                    f"Alternator: {symbol_key} reversed-entry order rejected "
                    f"(flip #{new_flip_count}, trigger={trigger})"
                )
        except Exception as exc:
            logger.warning("Alternator flip error for %s: %s", symbol_key, exc)
        finally:
            self._alternator_flipping.discard(symbol_key)

    async def _run_llm_supervision(
        self,
        symbol: str,
        pos_info: dict[str, Any],
    ) -> None:
        """Fire a stripped LLM call to produce a supervision mandate for a live Alternator position.

        Runs as a fire-and-forget background task.  The mandate is stored in
        ``self._llm_mandate[symbol]`` and read on the *next* ``_check_alternator()`` cycle
        so execution is never blocked waiting for the LLM.

        The payload is deliberately compact — labeled signal summary only, no raw candle
        series — so the round trip is fast (~1–3 s with Grok 4 Fast).
        """
        symbol_key = symbol.upper()
        self._llm_supervision_running.add(symbol_key)
        try:
            # Gather labeled signals from the stored snapshot via PromptBuilder.
            market_signals: dict[str, Any] = {}
            pre_computed: dict[str, Any] = {}
            try:
                snapshot = await self.state_service.get_market_snapshot()
                if snapshot:
                    from app.services.prompt_builder import PromptBuilder
                    pb = PromptBuilder(snapshot=snapshot)
                    full_ctx = (pb.build(symbol=symbol_key) or {}).get("context") or {}
                    market_signals = full_ctx.get("market_signals") or {}
                    pre_computed = full_ctx.get("pre_computed_modifiers") or {}
            except Exception as exc:  # pragma: no cover - best-effort
                logger.debug("Supervision signal extraction failed for %s: %s", symbol_key, exc)

            ticker = self._latest_ticker.get(symbol_key) or {}
            last_price = self._price_from_ticker(ticker) or 0.0

            supervision_context = {
                "symbol": symbol_key,
                "last_price": last_price,
                "position": {
                    "side": pos_info.get("pos_side"),
                    "upl_pct": pos_info.get("upl_pct"),
                    "upl_usd": pos_info.get("upl_usd"),
                    "flip_count": pos_info.get("flip_count"),
                },
                "market": {
                    "regime": market_signals.get("market_regime"),
                    "htf_alignment": pre_computed.get("htf_alignment_class"),
                    "obv_trend": market_signals.get("obv_trend"),
                    "cvd_trend": market_signals.get("cvd_trend"),
                    "funding_rate_pct": market_signals.get("funding_rate_pct"),
                    "rsi_zone": market_signals.get("rsi_zone"),
                    "adx": market_signals.get("adx"),
                    "atr_pct": market_signals.get("atr_pct"),
                },
            }

            supervision_system = (
                "You are a real-time position supervisor for a crypto perpetual futures Alternator bot. "
                "The Alternator oscillates between long and short positions on configurable profit/loss "
                "thresholds. Your job is to decide whether it should keep running, pause, or close now. "
                "Respond with ONLY a valid JSON object — no markdown, no explanation outside the JSON."
            )

            supervision_prompt = (
                "Given the position state and labeled market signals below, choose ONE action:\n"
                "  continue  — Alternator runs normally (default when signals are mixed or unclear)\n"
                "  pause     — skip reversals this cycle; re-evaluate next cycle\n"
                "  close     — close position immediately without reversing (only for high-conviction reversal signals)\n\n"
                "You may also set:\n"
                "  max_reversals_override: int or null — cap total future flips; null = use bot config\n"
                "  soft_stop_pct: float or null — close if PnL drops below -X% from here; null = disabled\n"
                "  expires_in_seconds: 60–600 — how long this mandate stays valid\n\n"
                f"Context:\n{json.dumps(supervision_context, default=str)}"
            )

            supervision_schema = {
                "type": "object",
                "additionalProperties": False,
                "properties": {
                    "action": {
                        "type": "string",
                        "enum": ["continue", "pause", "close"],
                    },
                    "max_reversals_override": {
                        "anyOf": [{"type": "integer", "minimum": 0}, {"type": "null"}]
                    },
                    "soft_stop_pct": {
                        "anyOf": [{"type": "number", "minimum": 0}, {"type": "null"}]
                    },
                    "rationale": {"type": "string"},
                    "expires_in_seconds": {
                        "type": "integer",
                        "minimum": 60,
                        "maximum": 600,
                    },
                },
                "required": [
                    "action",
                    "max_reversals_override",
                    "soft_stop_pct",
                    "rationale",
                    "expires_in_seconds",
                ],
            }

            payload = {
                "system": supervision_system,
                "prompt": supervision_prompt,
                "response_schema": supervision_schema,
            }

            decision = await self._llm_service.run(payload)

            action = str(decision.get("action") or "continue").lower()
            if action not in ("continue", "pause", "close"):
                action = "continue"
            expires_in = max(60, min(600, int(decision.get("expires_in_seconds") or 300)))

            mandate: dict[str, Any] = {
                "action": action,
                "max_reversals_override": decision.get("max_reversals_override"),
                "soft_stop_pct": decision.get("soft_stop_pct"),
                "rationale": str(decision.get("rationale") or ""),
                "_expires_at": time.monotonic() + expires_in,
            }
            self._llm_mandate[symbol_key] = mandate
            self._emit_debug(
                f"Alternator LLM supervision: {symbol_key} → action={action} "
                f"expires_in={expires_in}s | {mandate['rationale'][:120]}"
            )

        except Exception as exc:  # pragma: no cover - best-effort; never crash the alternator
            logger.warning("LLM supervision call failed for %s: %s", symbol_key, exc)
        finally:
            self._llm_supervision_running.discard(symbol_key)

    @property
    def ws_connection_status(self) -> tuple[bool, bool, bool]:
        """Return (enabled, public_connected, private_connected) for the OKX WebSocket."""
        if not self._enable_websocket:
            return False, False, False
        pub = (
            self._ws_client is not None
            and self._ws_task is not None
            and not self._ws_task.done()
        )
        priv = (
            self._ws_private_client is not None
            and self._ws_private_task is not None
            and not self._ws_private_task.done()
        )
        return True, pub, priv

    def set_poll_interval(self, seconds: int) -> None:
        """Update the REST polling cadence and matching websocket debug interval."""
        self._poll_interval = max(1, seconds)
        self._ws_debug_interval = max(5.0, float(self._poll_interval))
        self._emit_debug(f"Poll interval updated to {self._poll_interval}s")
        self._wake_poll.set()  # interrupt the current sleep so the new interval takes effect immediately

    def set_ohlcv_fetch_limit(self, limit: int) -> None:
        """Update how many OHLCV candles are fetched from OKX per poll cycle."""
        self._ohlcv_fetch_limit = max(50, int(limit))
        self._emit_debug(f"OHLCV fetch limit updated to {self._ohlcv_fetch_limit}")

    def set_wait_for_tp_sl(self, enabled: bool) -> None:
        """Toggle the guardrail that delays new entries until TP/SL anchors exist."""
        flag = bool(enabled)
        if flag == self._wait_for_tp_sl:
            return
        self._wait_for_tp_sl = flag
        state = "enabled" if flag else "disabled"
        self._emit_debug(f"Wait-for-TP/SL guard {state}")

    def set_flip_llm_decision(self, enabled: bool) -> None:
        """Toggle the flag that inverts BUY/SELL and swaps TP/SL before opening a trade."""
        flag = bool(enabled)
        if flag == self._flip_llm_decision:
            return
        self._flip_llm_decision = flag
        state = "enabled" if flag else "disabled"
        self._emit_debug(f"Flip-LLM-decision {state}")

    def set_screener_config(self, config: dict[str, Any]) -> None:
        """Update the symbol screener configuration at runtime."""
        self._screener_config = dict(config or {})
        dual = bool(self._screener_config.get("dual_universe", True))
        self._emit_debug(
            f"Symbol screener config updated: enabled={self._screener_config.get('enabled')} "
            f"dual_universe={dual} "
            f"max={self._screener_config.get('max_symbols')} "
            f"sc_max={self._screener_config.get('sc_max_symbols')} "
            f"mr_max={self._screener_config.get('mr_max_symbols')} "
            f"interval={self._screener_config.get('interval_minutes')}min"
        )

    def get_screener_universe(self, strategy_name: str = "") -> list[str]:
        """Return the active screener universe for a strategy.

        Delegates to the shared :func:`app.services.screener.universe_for_strategy`
        so the backtest routes strategies to the same SC/MR lists live uses.
        """
        return universe_for_strategy(
            strategy_name,
            sc_symbols=self._screener_sc_symbols,
            mr_symbols=self._screener_mr_symbols,
            selected_symbols=self._screener_selected_symbols,
            fallback_symbols=self.symbols,
            dual_universe=bool((self._screener_config or {}).get("dual_universe", True)),
            vol_symbols=self._screener_vol_symbols,
        )

    async def _fetch_all_swap_tickers(self) -> list[dict[str, Any]]:
        """Batch-fetch all SWAP tickers from OKX for screener scoring."""
        if not self._market_api:
            return []
        try:
            response = await self._guarded_to_thread(self._market_api_sem, self._market_api.get_tickers, "SWAP")
            return self._safe_data(response)
        except Exception as exc:
            self._emit_debug(f"Screener ticker fetch failed: {exc}")
            return []

    def _record_screener_price_samples(self, tickers: list[dict[str, Any]]) -> None:
        """Append this poll's price to the rolling per-symbol price deque.

        Feeds :func:`fast_lane_candidates`, which needs a short-window move
        signal that does not depend on the lagging 24h volume aggregates.  Runs
        against the full all-SWAP ticker list, so a symbol is sampled even while
        it is far below ``min_volume_usd`` — that is the whole point of the lane.

        The deque is bounded by ``history_maxlen`` derived from the configured
        window and poll cadence, so memory stays flat (~240 entries per symbol).
        """
        now = time.time()
        cfg = self._screener_config or {}
        window_minutes = max(1.0, float(cfg.get("fast_move_window_minutes") or 60.0))
        # Cover the window at poll cadence, plus 2x margin for missed polls.
        samples_needed = int(window_minutes * 60 / max(1, self._poll_interval)) + 8
        maxlen = max(16, min(600, samples_needed * 2))
        history = self._screener_price_history
        for ticker in tickers:
            if not isinstance(ticker, dict):
                continue
            inst_id = str(ticker.get("instId") or "").upper()
            if not inst_id:
                continue
            last = self._extract_float(ticker.get("last"))
            if not last or last <= 0:
                continue
            samples = history.get(inst_id)
            if samples is None or samples.maxlen != maxlen:
                samples = deque(samples or (), maxlen=maxlen)
                history[inst_id] = samples
            samples.append((now, last))

    async def _fetch_recent_activity(
        self,
        candidates: list[dict[str, Any]],
        cfg: dict[str, Any],
        *,
        include_forming: bool = False,
    ) -> dict[str, dict[str, Any]]:
        """Fetch short-window candles for the prefiltered candidates.

        The 24h ticker fields cannot distinguish "moving now" from "moved 20
        hours ago", so the screener ranks on features derived from the last
        ``activity_lookback_hours`` of candles.  Fetching candles for the whole
        SWAP universe every tick would be wasteful, so this runs on the
        already-prefiltered candidate list, capped at
        ``activity_prefilter_top_n`` symbols (highest 24h volume first).

        Results are cached for ``activity_cache_seconds`` so repeated
        ``force=True`` scheduler ticks inside the same window do not refetch.

        Which symbols get candles is decided by the shared
        :func:`activity_fetch_symbols` (the backtest applies the same choice).

        ``include_forming`` (WR vol refresh) keeps the candle in progress and
        bypasses the cache.

        Returns ``symbol → compute_recent_activity()`` (symbols whose fetch
        failed are simply absent, and the scorer falls back to 24h features).
        """
        lookback_hours = float(cfg.get("activity_lookback_hours") or 0.0)
        if lookback_hours <= 0 or not candidates:
            return {}
        bar = self._normalize_bar(str(cfg.get("activity_timeframe") or "1H"))
        cache_ttl = max(0.0, float(cfg.get("activity_cache_seconds") or 300.0))
        if include_forming:
            cache_ttl = 0.0

        # The ``activity_prefilter_top_n`` highest-volume names, every fast-lane
        # admission (bounded by ``fast_lane_max_symbols``) and, for the vol
        # list, the fastest thin (``vol_only``) coins.
        now = time.time()
        wanted = set(activity_fetch_symbols(
            candidates, cfg, price_history=self._screener_price_history, now_ts=now,
        ))
        ranked = [c for c in candidates if c["symbol"] in wanted]

        cache = self._screener_activity_cache
        # Drop expired entries so the cache cannot grow unbounded.
        if cache_ttl > 0:
            for stale in [
                key for key, (ts, _) in cache.items() if now - ts > cache_ttl
            ]:
                del cache[stale]

        # Candles needed: enough bars to cover the lookback window, plus one
        # for the window's opening reference.  OKX caps a request at 300.
        tf_ms = timeframe_to_ms(bar)
        bars_needed = int(round(lookback_hours * 3_600_000 / max(1, tf_ms))) + 2
        limit = max(3, min(300, bars_needed))

        # WR vol refresh: a rejected fetch would score the coin on 24h
        # features, so it is retried like the trigger's own fetches.
        retry_kw = {"retries": self.WR_CANDLE_RETRIES} if include_forming else {}

        async def _one(c: dict[str, Any]) -> tuple[str, dict[str, Any] | None]:
            symbol = c["symbol"]
            key = (symbol, bar)
            if cache_ttl > 0:
                hit = cache.get(key)
                if hit is not None and now - hit[0] <= cache_ttl:
                    return symbol, hit[1]
            rows = await self._fetch_ohlcv_bar(
                symbol,
                bar,
                self._screener_activity_candles.setdefault(bar, {}),
                limit=limit,
                **retry_kw,
            )
            if not rows:
                return symbol, None
            act = compute_recent_activity(
                rows,
                lookback_hours=lookback_hours,
                timeframe_ms=tf_ms,
                vol_ccy_24h=c.get("vol_ccy_24h"),
                hl_range_pct=c.get("hl_range_pct"),
                include_forming=include_forming,
            )
            if act is not None and cache_ttl > 0:
                cache[key] = (now, act)
            return symbol, act

        results = await asyncio.gather(
            *(_one(c) for c in ranked), return_exceptions=True
        )
        activity: dict[str, dict[str, Any]] = {}
        failures = 0
        for item in results:
            if isinstance(item, BaseException):
                failures += 1
                continue
            symbol, act = item
            if act is not None:
                activity[symbol] = act
        if failures:
            self._emit_debug(
                f"Screener: recent-activity fetch failed for {failures} symbol(s); "
                "falling back to 24h features for those"
            )
        return activity

    async def run_screener_if_due(self, *, force: bool = False) -> bool:
        """Run the symbol screener if enabled and its interval has elapsed.

        Dual-universe mode (default)
        ----------------------------
        Builds **two** ranked lists from the same ticker snapshot:

        **SC (expansion / momentum)**
          recent_vol_ratio (45%) + recent_range (25%) + recent_momentum (30%)
          Filters: min volume, min recent momentum, min recent HL range.
          Goal: early expansion candidates for Spike Continuation.

        **MR (chop / mean reversion)**
          recent_range (45%) + inverse_recent_momentum (35%) + recent_vol (20%)
          Filters: min volume, min recent HL range, **max** recent momentum.
          Goal: oscillatory names for Mean Reversion.

        Recent-window features come from ``compute_recent_activity`` over the
        last ``activity_lookback_hours`` (default 4h) of candles, so a coin that
        pumped hours ago and has since gone quiet no longer ranks.  When the
        activity window is disabled (``activity_lookback_hours=0``) or a
        symbol's candles are unavailable, the 24h aggregates are used instead.

        Soft overlap is allowed.  The active fetch list is the **union** of both
        lists (plus open-position symbols are always retained at snapshot time).

        Legacy single-list mode
        -----------------------
        When ``dual_universe=False``, falls back to the original combined score:
        vol 50% + range 30% + momentum 20%.

        Returns True when the active symbol list was modified.

        When *force* is True the interval gate is skipped — the screener runs on
        every call regardless of when it last fired.  Use this from the prompt
        scheduler so the active symbol list is always fresh before each LLM tick.
        """
        cfg = self._screener_config
        if not cfg or not cfg.get("enabled"):
            return False
        now = time.time()
        if not force:
            interval_secs = max(300, int(cfg.get("interval_minutes") or 60) * 60)
            if now - self._screener_last_run < interval_secs:
                return False

        tickers = await self._fetch_all_swap_tickers()
        if not tickers:
            self._emit_debug("Screener: no tickers returned from OKX")
            return False

        # Record the short-window price samples the fast lane reads.  This runs
        # on every screener tick (including force=True from the scheduler), so
        # the deque stays fresh at poll cadence even between interval runs.
        self._record_screener_price_samples(tickers)

        # Stage 1: cheap ticker prefilter (pattern / volume / spread).  Shared
        # with score_universe so the candidate set is identical either way.
        # OKX's raw volCcy24h is base-currency volume, so build_candidates
        # converts it to USDT (× last) before comparing against min_volume_usd.
        candidates = build_candidates(
            tickers,
            cfg,
            vol_history=self._screener_vol_history,
            update_vol_history=True,
            vol_ccy_is_quote=False,
        )

        # Stage 1b: fast-lane discovery.  Admits symbols moving sharply in the
        # recent window that the 24h volume gate would not reach until the pump
        # is already over (SHELL: crossed the 10M floor 4h/+72% late).  These
        # join the pool but still have to win SC/MR scoring to be selected.
        fast_lane = fast_lane_candidates(
            tickers,
            self._screener_price_history,
            cfg,
            vol_ccy_is_quote=False,
        )
        candidates = merge_candidates(candidates, fast_lane)

        # Stage 2: recent-activity features for the prefiltered candidates.
        activity = await self._fetch_recent_activity(candidates, cfg)

        # Stage 3: scoring is delegated to the shared core
        # (app/services/screener.py) so the backtest can select the same
        # universe from reconstructed historical tickers using the exact same
        # code path.  The stage-1 candidates are passed through so the
        # prefilter (and its vol_history append) does not run twice.
        result = score_universe(
            tickers,
            cfg,
            vol_history=self._screener_vol_history,
            update_vol_history=False,
            activity=activity,
            candidates=candidates,
            fast_lane=fast_lane,
            # Rolling price samples give the vol list's fast_speed term (the
            # only one that sees the current hour).
            price_history=self._screener_price_history,
            now_ts=now,
        )
        for line in result["diagnostics"]:
            self._emit_debug(line)

        selected: list[str] = result["selected"]
        sc_selected: list[str] = result["sc"]
        mr_selected: list[str] = result["mr"]
        vol_selected = list(result.get("vol") or [])
        refreshed = self._current_wr_vol_refresh(now)
        if refreshed is not None:
            # The WR trigger rescored the vol list for this hour with the hour
            # in progress; a closed-candle list must not replace it.
            core = set(sc_selected) | set(mr_selected)
            vol_selected = refreshed
            selected = list(dict.fromkeys([*(s for s in selected if s in core), *refreshed]))

        self._screener_last_run = now
        self._screener_selected_symbols = selected
        self._screener_sc_symbols = sc_selected
        self._screener_mr_symbols = mr_selected
        self._screener_vol_symbols = vol_selected

        # Prune vol history and activity caches for symbols no longer in universe.
        active_universe = {str(t.get("instId", "")).upper() for t in tickers if isinstance(t, dict)}
        for gone in set(self._screener_vol_history) - active_universe:
            del self._screener_vol_history[gone]
        for gone in set(self._screener_price_history) - active_universe:
            del self._screener_price_history[gone]
        for key in [k for k in self._screener_activity_cache if k[0] not in active_universe]:
            del self._screener_activity_cache[key]
        for bar_cache in self._screener_activity_candles.values():
            for gone in set(bar_cache) - active_universe:
                del bar_cache[gone]

        if not selected:
            return False
        if set(selected) == set(self.symbols):
            return False
        await self.update_symbols(selected)
        return True

    def _current_wr_vol_refresh(self, now: float | None = None) -> list[str] | None:
        """The vol list refreshed for the current hour, or None."""
        r = self._wr_vol_refresh
        if not r:
            return None
        t = time.time() if now is None else float(now)
        if int(r.get("hour_ts") or -1) != int(t // 3600) * 3600:
            return None
        return list(r.get("symbols") or [])

    async def refresh_wr_vol_list(self) -> dict[str, Any] | None:
        """Rescore the vol list with the hour in progress (WR trigger, §3.5).

        Called by ``WickRejectionTrigger`` ``vol_refresh_seconds_before_close``
        before the hourly close.  Same pipeline as ``run_screener_if_due``
        (tickers → candidates → activity → ``score_universe``), but the
        activity candles keep the forming candle, so a coin pumping in this
        hour can make the list before WR evaluates it.  Only the vol list
        changes; SC/MR are untouched.  Coins new to the list get a snapshot
        (``update_symbols``) so the trigger can evaluate them.

        Returns ``{"symbols", "added", "removed", "seconds"}`` or None when the
        screener or the vol list is off or no tickers came back.
        """
        cfg = self._screener_config or {}
        if not cfg.get("enabled") or not cfg.get("vol_enabled"):
            return None
        t0 = time.time()
        tickers = await self._fetch_all_swap_tickers()
        if not tickers:
            self._emit_debug("WR vol refresh: no tickers returned from OKX")
            return None
        self._record_screener_price_samples(tickers)
        candidates = build_candidates(
            tickers, cfg, vol_history=self._screener_vol_history,
            update_vol_history=False, vol_ccy_is_quote=False,
        )
        fast_lane = fast_lane_candidates(
            tickers, self._screener_price_history, cfg, vol_ccy_is_quote=False,
        )
        candidates = merge_candidates(candidates, fast_lane)
        with _wr_candle_priority():
            activity = await self._fetch_recent_activity(candidates, cfg, include_forming=True)
        now = time.time()
        result = score_universe(
            tickers, cfg, vol_history=self._screener_vol_history,
            update_vol_history=False, activity=activity, candidates=candidates,
            fast_lane=fast_lane, price_history=self._screener_price_history, now_ts=now,
        )
        vol = list(result.get("vol") or [])
        previous = list(self._screener_vol_symbols)
        self._wr_vol_refresh = {"hour_ts": int(now // 3600) * 3600, "symbols": vol, "at": now}
        self._screener_vol_symbols = vol
        core = set(self._screener_sc_symbols) | set(self._screener_mr_symbols)
        selected = list(dict.fromkeys(
            [*(s for s in self._screener_selected_symbols if s in core), *vol]
        ))
        self._screener_selected_symbols = selected
        added = [s for s in vol if s not in previous]
        removed = [s for s in previous if s not in vol]
        for line in result["diagnostics"]:
            if "VOL" in line:
                self._emit_debug(f"WR vol refresh: {line}")
        if selected and any(s not in self.symbols for s in vol):
            await self.update_symbols(selected)
        out = {"symbols": vol, "added": added, "removed": removed,
               "seconds": round(time.time() - t0, 2)}
        self._emit_debug(
            f"WR vol refresh: {len(vol)} symbols in {out['seconds']:.1f}s "
            f"(+{added or '[]'} -{removed or '[]'})"
        )
        return out

    def is_symbol_blocked(self, symbol: str, guardrails: dict[str, Any] | None = None) -> str | None:
        """Return a human-readable reason string if the symbol cannot be traded right now
        due to cooldown or trade-rate-limit guardrails, or None if clear.
        This is a cheap synchronous read of in-memory state, used to skip the LLM
        call entirely when execution would be blocked regardless of the decision.
        """
        g: dict[str, Any] = guardrails or {}
        cooldown_seconds = int(
            self._extract_float(
                g.get("min_hold_seconds") or g.get("cooldown_seconds")
            )
            or self._poll_interval
        )
        cooldown_seconds = max(0, cooldown_seconds)
        trade_limit = int(self._extract_float(g.get("max_trades_per_hour")) or 0)
        trade_window = int(self._extract_float(g.get("trade_window_seconds")) or 3600)
        now = time.time()
        if cooldown_seconds > 0:
            last_decision = self._decision_state.get(symbol)
            if last_decision:
                last_ts = last_decision.get("timestamp")
                if isinstance(last_ts, (int, float)) and now - float(last_ts) < cooldown_seconds:
                    remaining = cooldown_seconds - (now - float(last_ts))
                    return f"cooldown active ({remaining:.0f}s remaining)"
        if trade_limit > 0:
            history = self._recent_trades.get(symbol)
            if history:
                cutoff = now - max(60, trade_window)
                recent_count = sum(1 for ts in history if ts >= cutoff)
                if recent_count >= trade_limit:
                    return f"trade rate limit reached ({recent_count}/{trade_limit} in window)"
        # Check whether the isolated-wallet bootstrap for this symbol was
        # recently exhausted (all 51008 retries burned through).  We block for
        # BOOTSTRAP_BLOCK_SECONDS so we don't hammer OKX with guaranteed-failing
        # orders.  The block lifts automatically after the TTL expires.
        if symbol in self._bootstrap_blocked:
            blocked_at = self._bootstrap_blocked[symbol]
            remaining = self.BOOTSTRAP_BLOCK_SECONDS - (now - blocked_at)
            if remaining > 0:
                mins = remaining / 60
                return (
                    f"bootstrap blocked ({mins:.0f}m remaining — add USDT to the account "
                    "or reduce isolated_wallet_bootstrap_pct in guardrails)"
                )
            else:
                # TTL expired — remove stale entry and allow retry
                del self._bootstrap_blocked[symbol]
        return None

    async def set_websocket_enabled(self, enabled: bool) -> None:
        """Enable or disable websocket streaming at runtime, rebuilding tasks as needed."""
        flag = bool(enabled)
        if flag == self._enable_websocket:
            return
        self._enable_websocket = flag
        if not flag:
            self._emit_debug("Websocket streaming disabled; relying on REST poller")
            if self._ws_task:
                self._ws_task.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await self._ws_task
                self._ws_task = None
            if self._ws_client:
                await self._ws_client.stop()
                self._ws_client = None
            self._subscribed_symbols.clear()
            if self._ws_private_task:
                self._ws_private_task.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await self._ws_private_task
                self._ws_private_task = None
            if self._ws_private_client:
                await self._ws_private_client.stop()
                self._ws_private_client = None
            self._latest_positions_raw = None
            self._latest_account_raw = None
            return
        self._emit_debug("Websocket streaming enabled; starting listener")
        if not self._poller_task:
            return
        if self._ws_task:
            return
        self._ws_task = asyncio.create_task(self._run_public_ws(), name="okx-ws")
        if not self._ws_private_task or self._ws_private_task.done():
            self._ws_private_task = asyncio.create_task(self._run_private_ws(), name="okx-ws-private")

    async def set_sub_account(self, value: str | None, use_master: bool | None = None) -> None:
        """Update the sub-account routing preferences and publish a fresh snapshot."""
        normalized = (value or "").strip() or None
        updated = False
        if normalized != self._sub_account:
            self._sub_account = normalized
            updated = True
        if use_master is not None and bool(use_master) != self._sub_account_use_master:
            self._sub_account_use_master = bool(use_master)
            updated = True
        if not updated:
            return
        label = normalized or "<primary>"
        mode = "master routing" if self._sub_account_use_master else "scoped credentials"
        self._emit_debug(f"Sub-account preference updated to {label} ({mode})")
        await self._publish_snapshot()

    async def refresh_snapshot(self, reason: str | None = None) -> dict[str, Any] | None:
        """Force a snapshot rebuild, push it to Redis, and record latest equity metrics."""
        snapshot = await self._build_snapshot()
        if not snapshot:
            return None
        self._last_full_snapshot = snapshot
        await self.state_service.set_market_snapshot(snapshot)
        await self._persist_equity(snapshot)
        ticker = snapshot.get("ticker") or {}
        price = ticker.get("last") or ticker.get("px") or "n/a"
        label = reason or "manual"
        self._emit_debug(
            f"Snapshot[{label}] @ {snapshot.get('generated_at')} price={price}"
        )
        return snapshot

    @staticmethod
    def _normalize_okx_flag(flag: str | int | None) -> str:
        """Ensure the OKX environment flag is either "0" (live) or "1" (paper)."""
        if isinstance(flag, str) and flag.strip() == "1":
            return "1"
        if isinstance(flag, int) and flag == 1:
            return "1"
        return "0"

    async def set_okx_flag(self, value: str | int | None) -> None:
        """Switch between live and paper API environments and rebuild API clients."""
        normalized = self._normalize_okx_flag(value)
        if normalized == self._okx_flag:
            return
        self._okx_flag = normalized
        env_label = "LIVE" if normalized == "0" else "PAPER"
        self._emit_debug(f"OKX API environment set to {env_label} (flag={normalized})")
        self._rebuild_okx_clients()
        await self._publish_snapshot()

    async def update_symbols(self, symbols: list[str]) -> None:
        """Replace the tracked symbol list, syncing caches and websocket subscriptions."""
        cleaned = self._normalize_symbols(symbols)
        if not cleaned:
            return
        if cleaned == self.symbols:
            return
        previous = list(self.symbols)
        cache_added = [symbol for symbol in cleaned if symbol not in previous]
        cache_removed = [symbol for symbol in previous if symbol not in cleaned]
        self.symbols = cleaned
        self.symbol = cleaned[0]
        if self._available_symbols:
            merged = set(self._available_symbols)
            merged.update(cleaned)
            self._available_symbols = sorted(merged)
        affected = list({*cache_added, *cache_removed})
        if affected:
            self._reset_symbol_state(affected)
        ws_added = [symbol for symbol in cleaned if symbol not in self._subscribed_symbols]
        ws_removed = [symbol for symbol in self._subscribed_symbols if symbol not in cleaned]
        if self._enable_websocket and self._ws_client:
            await self._update_ws_subscriptions(ws_added, ws_removed)
        self._emit_debug(f"Symbols updated: {', '.join(self.symbols)}")
        await self._publish_snapshot()

    async def _update_ws_subscriptions(self, added: list[str], removed: list[str]) -> None:
        """Resubscribe the websocket client to reflect symbol changes."""
        if not self._ws_client:
            return
        if removed:
            args = self._build_channel_args(removed)
            await self._ws_client.unsubscribe(args, self._handle_ws_message)
        if added:
            args = self._build_channel_args(added)
            await self._ws_client.subscribe(args, self._handle_ws_message)
        self._subscribed_symbols = set(self.symbols)

    def _reset_symbol_state(self, symbols: list[str] | None = None) -> None:
        """Clear cached market and execution data for the provided symbol set."""
        if symbols:
            targets = set(symbols)
        else:
            targets = set().union(
                self._latest_order_book.keys(),
                self._latest_ticker.keys(),
                self._latest_funding.keys(),
                self._latest_open_interest.keys(),
                self._latest_liquidations.keys(),
                self._trade_buffers.keys(),
            )
        for symbol in targets:
            self._latest_order_book.pop(symbol, None)
            self._latest_ticker.pop(symbol, None)
            self._latest_funding.pop(symbol, None)
            self._latest_open_interest.pop(symbol, None)
            self._latest_liquidations.pop(symbol, None)
            self._latest_ohlcv.pop(symbol, None)
            self._latest_ohlcv_htf.pop(symbol, None)
            # Drop any per-strategy timeframe cache entries for this symbol.
            for _key in [k for k in self._latest_ohlcv_tf if k[0] == symbol]:
                self._latest_ohlcv_tf.pop(_key, None)
            self._trade_buffers.pop(symbol, None)
            self._footprint_buffers.pop(symbol, None)
            self._recent_trades.pop(symbol, None)
            self._decision_state.pop(symbol, None)
            self._position_activity.pop(symbol, None)
            self._latest_long_short_ratio.pop(symbol, None)
            self._last_long_short_fetch.pop(symbol, None)
            self._long_short_ratio_backoff_until.pop(symbol, None)
            self._latest_execution_limits.pop(symbol, None)

    def get_cached_ticker(self, symbol: str | None) -> dict[str, Any] | None:
        """Return the latest known ticker for a symbol without triggering a network call."""
        normalized = self._normalize_symbols([symbol]) if symbol else []
        if not normalized:
            return None
        return self._latest_ticker.get(normalized[0])

    def get_last_price(self, symbol: str | None) -> float | None:
        """Shortcut helper to fetch the cached last-traded price for a symbol."""
        ticker = self.get_cached_ticker(symbol)
        return self._price_from_ticker(ticker)

    async def _publish_snapshot(self) -> None:
        """Build and persist a snapshot, logging but ignoring publish failures."""
        try:
            snapshot = await self._build_snapshot()
        except Exception as exc:  # pragma: no cover - defensive
            logger.error("Failed to publish snapshot: %s", exc)
            return
        if snapshot:
            self._last_full_snapshot = snapshot
            await self.state_service.set_market_snapshot(snapshot)
            await self._persist_equity(snapshot)

    async def _positions_refresh_loop(self) -> None:
        """Lightweight loop that refreshes positions, equity and ticker prices every few seconds.

        This runs independently of both the 180-second full poll and the private WS
        event callbacks, providing a reliable heartbeat so the LIVE page always shows
        fresh data even when WebSocket events are sparse.
        """
        # Wait for the first full snapshot before starting to patch.
        await asyncio.sleep(self._positions_refresh_interval)
        while True:
            try:
                await self._patch_and_publish_snapshot()
            except asyncio.CancelledError:
                raise
            except Exception as exc:  # pragma: no cover - best-effort
                logger.debug("Positions fast-refresh error: %s", exc)
            try:
                await self._check_skimming()
            except asyncio.CancelledError:
                raise
            except Exception as exc:  # pragma: no cover - best-effort
                logger.debug("Skimming check error: %s", exc)
            try:
                await self._check_protector()
            except asyncio.CancelledError:
                raise
            except Exception as exc:  # pragma: no cover - best-effort
                logger.debug("Protector check error: %s", exc)
            try:
                await self._check_trade_management()
            except asyncio.CancelledError:
                raise
            except Exception as exc:  # pragma: no cover - best-effort
                logger.debug("Trade management check error: %s", exc)
            try:
                await self._check_strategy_regime_exits()
            except asyncio.CancelledError:
                raise
            except Exception as exc:  # pragma: no cover - best-effort
                logger.debug("Strategy regime-exit check error: %s", exc)
            try:
                await self._check_spike_continuation_rollover_exits()
            except asyncio.CancelledError:
                raise
            except Exception as exc:  # pragma: no cover - best-effort
                logger.debug("Spike-continuation rollover-exit check error: %s", exc)
            try:
                await self._check_commutator()
            except asyncio.CancelledError:
                raise
            except Exception as exc:  # pragma: no cover - best-effort
                logger.debug("Commutator check error: %s", exc)
            try:
                await self._check_alternator()
            except asyncio.CancelledError:
                raise
            except Exception as exc:  # pragma: no cover - best-effort
                logger.debug("Alternator check error: %s", exc)
            try:
                await self._check_launcher()
            except asyncio.CancelledError:
                raise
            except Exception as exc:  # pragma: no cover - best-effort
                logger.debug("Launcher check error: %s", exc)
            try:
                await self._check_ob_wall_stops()
            except asyncio.CancelledError:
                raise
            except Exception as exc:  # pragma: no cover - best-effort
                logger.debug("OB wall stops check error: %s", exc)
            await asyncio.sleep(self._positions_refresh_interval)

    async def _check_ob_wall_stops(self) -> None:
        """Dynamically anchor stop-losses to the nearest supporting OB wall.

        For LONG positions: scans the bid side for a dominant wall within
        ``proximity_pct``% below the current price and places the stop just
        below it (wall_price × (1 − sl_buffer_pct/100)), using the large
        resting orders as a physical barrier.  For SHORT positions: scans the
        ask side for a dominant wall above price and places the stop just above.

        The SL is only updated when:
          1. The proposed SL is tighter than the current one (moves toward
             profit — never loosens an existing stop).
          2. The improvement ≥ min_sl_improvement_pct of current price
             (prevents micro-churning of OKX algo orders).

        Config lives under strategy.ob_wall_stops:
          enabled                 – bool
          proximity_pct           – % below/above price to scan (default 2.0)
          wall_ratio              – N× avg level size to call it a wall (default 3.0)
          min_sl_improvement_pct  – min % price improvement before re-placing (default 0.1)
          sl_buffer_pct           – % behind the wall where stop is placed (default 0.1)
        """
        ob_stops_cfg = self._strategy_config.get("ob_wall_stops") or {}
        if not ob_stops_cfg.get("enabled"):
            return
        proximity_pct = self._extract_float(ob_stops_cfg.get("proximity_pct")) or 2.0
        wall_ratio = self._extract_float(ob_stops_cfg.get("wall_ratio")) or 3.0
        min_improvement_pct = self._extract_float(ob_stops_cfg.get("min_sl_improvement_pct")) or 0.1
        sl_buffer_pct = self._extract_float(ob_stops_cfg.get("sl_buffer_pct")) or 0.1

        snapshot = self._last_full_snapshot
        if not snapshot:
            return
        positions: list[dict[str, Any]] = snapshot.get("positions") or []
        if not positions:
            return

        for pos in positions:
            if not isinstance(pos, dict):
                continue
            symbol = str(pos.get("instId", "")).upper()
            if not symbol:
                continue
            pos_val = self._extract_float(pos.get("pos"))
            if not pos_val or pos_val == 0:
                continue
            pos_side = str(pos.get("posSide", "")).lower()
            trade_mode = str(pos.get("mgnMode") or "").lower() or "cross"

            # Determine position direction
            if pos_side == "long":
                is_long = True
            elif pos_side == "short":
                is_long = False
            else:
                # Net-mode: infer from sign of pos
                is_long = pos_val > 0

            # Current market price
            ticker = self._latest_ticker.get(symbol) or {}
            last_price = self._extract_float(ticker.get("last") or ticker.get("lastPr"))
            if not last_price or last_price <= 0:
                continue

            # Current protection state
            symbol_key = symbol.upper()
            protection = self._position_protection.get(symbol_key) or {}
            current_sl = self._extract_float(protection.get("stop_loss"))
            current_tp = self._extract_float(protection.get("take_profit"))

            # Order book for this symbol
            ob_book = (
                (snapshot.get("market_data") or {}).get(symbol, {}).get("order_book", {})
            )
            if is_long:
                # Bid walls BELOW current price provide support
                levels = ob_book.get("bids") or []
                nearby = [
                    (p, s) for p, s in levels
                    if last_price * (1 - proximity_pct / 100.0) <= p < last_price
                ]
            else:
                # Ask walls ABOVE current price act as resistance / ceiling
                levels = ob_book.get("asks") or []
                nearby = [
                    (p, s) for p, s in levels
                    if last_price < p <= last_price * (1 + proximity_pct / 100.0)
                ]

            if not levels or not nearby:
                continue
            avg_size = sum(s for _, s in levels) / len(levels)
            if avg_size <= 0:
                continue

            # Find the single dominant wall (largest level in range)
            wall_price, wall_size = max(nearby, key=lambda x: x[1])
            if wall_size < wall_ratio * avg_size:
                continue  # no wall significant enough to anchor to

            # Place stop just behind the wall
            if is_long:
                proposed_sl = wall_price * (1 - sl_buffer_pct / 100.0)
            else:
                proposed_sl = wall_price * (1 + sl_buffer_pct / 100.0)

            # Only update if it meaningfully tightens the stop
            if current_sl is not None:
                if is_long and proposed_sl <= current_sl:
                    continue  # would loosen stop — never downgrade
                if not is_long and proposed_sl >= current_sl:
                    continue
                improvement = abs(proposed_sl - current_sl) / last_price * 100.0
                if improvement < min_improvement_pct:
                    continue  # improvement too small to justify a re-place

            action = "BUY" if is_long else "SELL"
            dual_side = pos_side in {"long", "short"}
            effective_pos_side = pos_side if dual_side else None

            self._emit_debug(
                f"OB wall stops: {symbol} {'LONG' if is_long else 'SHORT'} — "
                f"wall at {wall_price:.4f} "
                f"(size={wall_size:.2f}, {wall_size / avg_size:.1f}× avg={avg_size:.2f}) "
                f"— moving SL {current_sl!r} → {proposed_sl:.4f}"
            )
            success = await self._refresh_position_protection(
                symbol=symbol,
                trade_mode=trade_mode,
                action=action,
                take_profit_price=current_tp,
                stop_loss_price=proposed_sl,
                dual_side_mode=dual_side,
                pos_side=effective_pos_side,
            )
            if not success:
                self._emit_debug(
                    f"OB wall stops: {symbol} SL update to {proposed_sl:.4f} failed"
                )

    async def _schedule_patch_publish(self) -> None:
        """Debounce helper: coalesce rapid private-WS frames before patching Redis."""
        await asyncio.sleep(0.3)
        await self._patch_and_publish_snapshot()

    async def _schedule_alternator_ws_check(self) -> None:
        """Run _check_alternator shortly after a private WS position update settles.

        Triggered from ``_handle_private_ws_message`` when the positions channel
        delivers fresh data and the Alternator trailing-reverse mode is active.
        The 0.5 s delay ensures ``_patch_and_publish_snapshot`` has updated
        ``_last_full_snapshot`` before the check reads it.
        """
        await asyncio.sleep(0.5)
        self._alternator_ws_check_pending = False
        try:
            await self._check_alternator()
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            logger.debug("Alternator WS-triggered check error: %s", exc)

    async def _patch_and_publish_snapshot(self) -> None:
        """Republish the cached snapshot with fresh positions/account from the private WS.

        This is a lightweight path that avoids a full REST round-trip for OHLCV,
        indicators, and other market data.  It only replaces the fields that the
        private WS channel owns: positions, account balance, and equity figures.
        """
        self._private_ws_patch_pending = False
        snapshot = self._last_full_snapshot
        if not snapshot:
            # No baseline yet — wait for the first full poll to run.
            return
        try:
            positions_raw = await self._fetch_positions()
            positions = self._annotate_positions(positions_raw)
            account_payload = await self._fetch_account_balance()
            self._refresh_execution_limits_from_account(account_payload)
        except Exception as exc:  # pragma: no cover - best-effort
            logger.debug("Private WS snapshot patch failed: %s", exc)
            return
        patched = dict(snapshot)
        patched["generated_at"] = datetime.now(timezone.utc).isoformat()
        patched["positions"] = positions
        patched["account"] = account_payload.get("details", [])
        patched["account_equity"] = float(
            account_payload.get("total_eq_usd")
            or account_payload.get("total_equity")
            or 0.0
        )
        patched["total_account_value"] = float(account_payload.get("total_account_value") or 0.0)
        patched["total_eq_usd"] = float(account_payload.get("total_eq_usd") or 0.0)
        patched["available_equity"] = account_payload.get("available_equity")
        patched["available_eq_usd"] = account_payload.get("available_eq_usd")
        patched["available_balances"] = account_payload.get("available_balances") or {}
        if self._latest_execution_limits:
            patched["execution_limits"] = {
                key: dict(meta)
                for key, meta in self._latest_execution_limits.items()
                if isinstance(meta, dict)
            }
        # Always carry the latest feedback so the UI reflects entries generated
        # since the last full snapshot build (execution_limits gets the same treatment).
        patched["execution_feedback"] = list(self._execution_feedback)
        # Inject live ticker prices so current-price and PnL columns stay fresh.
        if self._latest_ticker and "market_data" in patched:
            patched["market_data"] = dict(patched["market_data"])
            for symbol, ticker in self._latest_ticker.items():
                if symbol in patched["market_data"] and ticker:
                    patched["market_data"][symbol] = dict(patched["market_data"][symbol])
                    patched["market_data"][symbol]["ticker"] = ticker
            # Also refresh the top-level ticker shortcut used by single-pair layouts.
            primary = self.symbols[0] if self.symbols else None
            if primary and self._latest_ticker.get(primary):
                patched["ticker"] = self._latest_ticker[primary]
        self._last_full_snapshot = patched
        await self.state_service.set_market_snapshot(patched)
        try:
            await self._check_shotgun()
        except asyncio.CancelledError:
            raise
        except Exception as exc:  # pragma: no cover - best-effort
            logger.debug("Shotgun check error (patch): %s", exc)

    @staticmethod
    def _normalize_symbols(symbols: list[str] | None) -> list[str]:
        """Deduplicate and upper-case user-provided instrument identifiers."""
        if not symbols:
            return []
        cleaned: list[str] = []
        seen = set()
        for symbol in symbols:
            value = str(symbol).strip().upper()
            if not value or value in seen:
                continue
            seen.add(value)
            cleaned.append(value)
        return cleaned

    async def list_available_symbols(self) -> list[str]:
        """Return cached OKX instrument list, fetching from the API once if needed."""
        if self._available_symbols:
            return list(self._available_symbols)
        symbols = await self._fetch_available_symbols()
        self._available_symbols = symbols
        return list(self._available_symbols)

    async def _fetch_available_symbols(self) -> list[str]:
        """Call the public instruments endpoint and hydrate instrument specs cache."""
        if not self._public_api:
            return list(self.symbols)
        response = await self._guarded_to_thread(
            self._public_api_sem,
            self._public_api.get_instruments,
            instType="SWAP",
        )
        data = self._safe_data(response)
        pairs: list[str] = []
        for entry in data:
            if not isinstance(entry, dict):
                continue
            inst_id = entry.get("instId")
            if inst_id:
                symbol = str(inst_id).upper()
                pairs.append(symbol)
                lot_size = self._extract_float(entry.get("lotSz"))
                min_size = self._extract_float(entry.get("minSz"))
                tick_size = self._extract_float(entry.get("tickSz"))
                max_market_size = self._extract_float(entry.get("maxMktSz"))
                max_limit_size = self._extract_float(entry.get("maxLmtSz"))
                # ctVal: how many units of the base asset constitute one OKX contract.
                # For BTC-USDT-SWAP this is 0.01 (so 100 contracts = 1 BTC).
                # For micro-priced tokens like NEIRO/BONK it can be in the hundreds or
                # thousands so that each contract has a reasonable USD value.
                # CRITICAL: the order `sz` field is in CONTRACTS, not base-token units.
                # Notional = sz × ctVal × last_price (NOT sz × last_price).
                ct_val = self._extract_float(entry.get("ctVal"))
                self._instrument_specs[symbol] = {
                    "lot_size": lot_size or 0.0,
                    "min_size": min_size or 0.0,
                    "tick_size": tick_size or 0.0,
                    "max_market_size": max_market_size or 0.0,
                    "max_limit_size": max_limit_size or 0.0,
                    "ct_val": ct_val if ct_val and ct_val > 0 else 1.0,
                }
        if not pairs:
            return list(self.symbols)
        return sorted(set(pairs))

    def _tier_cache_key(self, symbol: str, trade_mode: str) -> str:
        """Key helper for memoizing tier metadata per instrument and trade mode."""
        normalized_symbol = (symbol or "").upper()
        normalized_mode = (trade_mode or "isolated").lower()
        return f"{normalized_mode}:{normalized_symbol}"

    @staticmethod
    def _instrument_family(symbol: str | None) -> str | None:
        """Reduce an instrument ID into its family identifier (e.g., BTC-USDT)."""
        if not symbol:
            return None
        parts = str(symbol).upper().split("-")
        if len(parts) >= 2:
            return "-".join(parts[:2])
        return None

    @staticmethod
    def _quote_currency_from_symbol(symbol: str | None) -> str | None:
        """Extract the quote currency (middle segment) from an OKX instrument ID."""
        if not symbol:
            return None
        parts = str(symbol).upper().split("-")
        if len(parts) >= 2 and parts[1]:
            return parts[1]
        return None

    async def _get_position_tiers(self, symbol: str, trade_mode: str = "isolated") -> list[dict[str, Any]]:
        """Return cached or freshly fetched OKX position tier definitions."""
        cache_key = self._tier_cache_key(symbol, trade_mode)
        cached = self._position_tiers.get(cache_key)
        now = time.time()
        if cached and now - cached.get("timestamp", 0.0) < self.TIER_CACHE_TTL_SECONDS:
            tiers = cached.get("tiers")
            if isinstance(tiers, list):
                return tiers
        tiers = await self._fetch_position_tiers(symbol, trade_mode=trade_mode)
        if tiers:
            self._position_tiers[cache_key] = {"tiers": tiers, "timestamp": now}
        return tiers or []

    async def _fetch_position_tiers(self, symbol: str, trade_mode: str = "isolated") -> list[dict[str, Any]]:
        """Hit the OKX public tier endpoint and normalize its payload."""
        if not self._public_api or not hasattr(self._public_api, "get_position_tiers"):
            return []
        kwargs: dict[str, Any] = {
            "instType": "SWAP",
            "tdMode": trade_mode,
        }
        if symbol:
            kwargs["instId"] = symbol
            family = self._instrument_family(symbol)
            if family:
                kwargs["instFamily"] = family
        try:
            response = await self._guarded_to_thread(
                self._public_api_sem,
                self._public_api.get_position_tiers,
                **kwargs,
            )
        except Exception as exc:  # pragma: no cover - network dependent
            self._emit_debug(f"Position tier fetch failed for {symbol}: {exc}")
            return []
        data = self._safe_data(response)
        if not data and isinstance(response, dict):
            code = response.get("code") or response.get("sCode")
            msg = response.get("msg") or response.get("sMsg")
            detail = f" code={code} msg={msg}" if (code or msg) else ""
            self._emit_debug(f"Position tier fetch returned no data for {symbol}{detail}")
        return data

    def _select_position_tier(
        self,
        tiers: list[dict[str, Any]],
        size: float,
    ) -> dict[str, Any] | None:
        """Pick the tier whose [min,max] bracket would include the contemplated position size."""
        if not tiers or size is None:
            return None
        target = abs(size)
        fallback: dict[str, Any] | None = None
        for tier in tiers:
            min_size = self._extract_float(tier.get("minSz"))
            max_size = self._extract_float(tier.get("maxSz"))
            if min_size is not None and target < min_size:
                continue
            if max_size not in (None, 0.0) and target > max_size:
                fallback = tier
                continue
            return tier
        return fallback or (tiers[-1] if tiers else None)

    async def _apply_tier_margin_guard(
        self,
        *,
        symbol: str,
        trade_mode: str,
        pos_side: str,
        existing_side_size: float,
        additional_size: float,
        last_price: float,
    ) -> dict[str, Any]:
        """Clamp requested size against tier-defined size limits while surfacing IMR metadata."""
        tiers = await self._get_position_tiers(symbol, trade_mode)
        if not tiers or last_price is None or last_price <= 0:
            return {"size": additional_size}
        # OKX tier minSz/maxSz and position ``pos`` are in contracts;
        # ``additional_size`` is in base tokens.  Compare in contracts.
        ct_val = self._contract_value(symbol)
        existing_ct = max(0.0, existing_side_size)
        additional_ct = max(0.0, additional_size) / ct_val
        resulting_size = existing_ct + additional_ct
        tier = self._select_position_tier(tiers, resulting_size)
        if not tier:
            return {"size": additional_size}
        imr = self._extract_float(tier.get("imr"))
        tier_max_leverage = self._extract_float(tier.get("maxLever"))
        if (imr is None or imr <= 0) and tier_max_leverage:
            if tier_max_leverage > 0:
                imr = 1.0 / tier_max_leverage
        if (tier_max_leverage is None or tier_max_leverage <= 0) and imr and imr > 0:
            tier_max_leverage = 1.0 / imr
        tier_max_size = self._extract_float(tier.get("maxSz"))
        tier_max_notional = None
        if tier_max_size and tier_max_size > 0:
            tier_max_notional = tier_max_size * ct_val * last_price
        final_size = additional_size
        clipped = False
        blocked = False
        if tier_max_size and tier_max_size > 0:
            max_side_allowance = max(tier_max_size - existing_ct, 0.0)
            if resulting_size - 1e-9 > tier_max_size:
                final_size = max_side_allowance * ct_val
                clipped = True
                if max_side_allowance <= 0:
                    blocked = True
        required_margin = (additional_size * last_price * imr) if (imr and imr > 0) else None
        return {
            "size": final_size,
            "tier": tier,
            "tier_max_leverage": tier_max_leverage,
            "tier_imr": imr,
            "required_margin": required_margin,
            "tier_max_notional_usd": tier_max_notional,
            "clipped": clipped,
            "blocked": blocked,
            "pos_side": pos_side,
        }

    async def _fetch_positions(self, symbol: str | None = None) -> list[dict[str, Any]]:
        """Pull current SWAP positions from the account API, optionally filtering by instrument."""
        # Use private WS cache when populated, unless master-key sub-account routing is
        # active (in that case the WS connection reflects the master account, not the sub).
        _master_routing = bool(self._sub_account and self._sub_account_use_master)
        if self._enable_websocket and not _master_routing and self._latest_positions_raw is not None:
            if symbol:
                normalized_sym = symbol.upper()
                return [
                    p for p in self._latest_positions_raw
                    if isinstance(p, dict) and str(p.get("instId", "")).upper() == normalized_sym
                ]
            return list(self._latest_positions_raw)
        if not self._account_api:
            return []
        kwargs = {"instType": "SWAP"}
        if self._sub_account and self._sub_account_use_master:
            kwargs["subAcct"] = self._sub_account
        if symbol:
            kwargs["instId"] = symbol
        response = await self._guarded_to_thread(
            self._account_api_sem,
            self._account_api.get_positions,
            **kwargs,
        )
        data = self._safe_data(response)
        return data

    async def _position_size(self, symbol: str, pos_side: str | None = None) -> float | None:
        """Return the numeric position size for a given instrument/side if one exists."""
        records = await self._fetch_positions(symbol)
        normalized = symbol.upper()
        normalized_side = (pos_side or "").lower()
        for entry in records:
            inst_id = str(entry.get("instId") or "").upper()
            if inst_id != normalized:
                continue
            entry_side = str(entry.get("posSide") or "").lower()
            if normalized_side and entry_side != normalized_side:
                continue
            size = self._extract_float(entry.get("pos") or entry.get("size"))
            if size is not None:
                return size
        return None

    async def _wait_for_position(
        self,
        symbol: str,
        *,
        pos_side: str | None = None,
        attempts: int = 10,
        delay: float = 0.5,
    ) -> float | None:
        """Retry position lookups for a short window to confirm execution took effect."""
        normalized = symbol.upper()
        for attempt in range(attempts):
            size = await self._position_size(normalized, pos_side=pos_side)
            if size is not None and abs(size) > 0:
                return size
            if attempt < attempts - 1:
                await asyncio.sleep(delay)
        return None

    async def _fetch_account_balance(self) -> dict[str, Any]:
        """Fetch account balances (respecting sub-account routing) and normalize the payload."""
        # Use private WS cache when populated, unless master-key sub-account routing is active.
        _master_routing = bool(self._sub_account and self._sub_account_use_master)
        if self._enable_websocket and not _master_routing and self._latest_account_raw is not None:
            return self._normalize_account_balances(self._latest_account_raw)
        if not self._account_api:
            return {
                "details": [],
                "total_equity": 0.0,
                "total_account_value": 0.0,
                "total_eq_usd": 0.0,
            }
        if self._sub_account and self._sub_account_use_master:
            response = await self._guarded_to_thread(
                self._account_api_sem,
                self._account_api.get_account_balance,
                subAcct=self._sub_account,
            )
        else:
            response = await self._guarded_to_thread(self._account_api_sem, self._account_api.get_account_balance)
        if isinstance(response, dict) and response.get("code") not in (None, "0", 0):
            _err_code = response.get("code")
            _err_msg = response.get("msg") or ""
            logger.warning(
                "Account balance REST API error (code=%s%s) — balance unavailable; "
                "will use last-known-good cache if available",
                _err_code,
                f" {_err_msg}" if _err_msg else "",
            )
            if self._last_known_account_balance is not None:
                return self._last_known_account_balance
        data = self._safe_data(response)
        result = self._normalize_account_balances(data)
        # Cache if the result carries meaningful equity data so we can fall back
        # to it when the next REST call fails.
        if result.get("total_eq_usd", 0.0) or result.get("total_equity", 0.0):
            self._last_known_account_balance = result
        return result

    async def _fetch_order_book(self, symbol: str) -> dict[str, Any]:
        """Return the cached order book or fetch the latest depth snapshot for a symbol."""
        cached = self._latest_order_book.get(symbol)
        if cached:
            return cached
        if not self._market_api:
            return {}
        response = await self._guarded_to_thread(
            self._market_api_sem,
            self._market_api.get_orderbook,
            instId=symbol,
            sz=20,
        )
        data = self._safe_data(response)
        if not data:
            return {}
        normalized = self._normalize_order_book(data[0])
        self._latest_order_book[symbol] = normalized
        return normalized

    async def _fetch_ticker(self, symbol: str) -> dict[str, Any]:
        """Return the cached ticker or fetch the most recent OKX ticker for a symbol."""
        cached = self._latest_ticker.get(symbol)
        if cached:
            return cached
        if not self._market_api:
            return {}
        response = await self._guarded_to_thread(self._market_api_sem, self._market_api.get_ticker, symbol)
        data = self._safe_data(response)
        if not data:
            return {}
        self._latest_ticker[symbol] = data[0]
        return data[0]

    async def fetch_trigger_price(
        self, symbol: str, *, max_age_seconds: float = 5.0
    ) -> tuple[float | None, str, float | None]:
        """Return ``(price, source, age_seconds)`` for a time-critical entry.

        Uses the public-websocket ticker (``_latest_ticker``) when its ``ts`` is
        at most ``max_age_seconds`` old, otherwise one REST ``/market/ticker``
        call (which also refreshes the cache).  ``(None, reason, age)`` when
        neither is available.
        """
        now = time.time()
        cached = self._latest_ticker.get(symbol) or {}
        ws_px = self._extract_float(cached.get("last"))
        ws_ts = self._extract_float(cached.get("ts"))
        ws_age = (now - ws_ts / 1000.0) if ws_ts else None
        if ws_px and ws_px > 0 and ws_age is not None and ws_age <= max_age_seconds:
            return ws_px, "ws", ws_age
        if not self._market_api:
            return None, "no_market_api", ws_age
        try:
            response = await self._guarded_to_thread(
                self._market_api_sem, self._market_api.get_ticker, symbol
            )
        except Exception as exc:  # pragma: no cover - network safety
            self._emit_debug(f"Trigger price REST fetch failed for {symbol}: {exc}")
            return None, "rest_failed", ws_age
        data = self._safe_data(response)
        if not data or not isinstance(data[0], dict):
            return None, "rest_empty", ws_age
        px = self._extract_float(data[0].get("last"))
        if not px or px <= 0:
            return None, "rest_empty", ws_age
        self._latest_ticker[symbol] = data[0]
        rest_ts = self._extract_float(data[0].get("ts"))
        return px, "rest", (time.time() - rest_ts / 1000.0) if rest_ts else None

    async def fetch_wr_1m_candles(self, symbol: str, limit: int = 20) -> list[Any]:
        """The newest ``limit`` 1m candles (raw OKX rows) for the wick_rejection
        wake profile.  Never falls back to a cache: a failed fetch returns
        ``[]`` and the strategy vetoes, rather than measuring stale candles.
        """
        with _wr_candle_priority():
            return await self._fetch_ohlcv_bar(
                symbol, "1m", {}, limit=max(1, int(limit)), retries=self.WR_CANDLE_RETRIES
            )

    async def refresh_timeframe_candles(self, symbol: str, bar: str) -> int:
        """Refetch ``bar`` candles for ``symbol`` into ``_latest_ohlcv_tf``.

        Returns the number of rows now cached (the fetch falls back to the
        previous cache on error).
        """
        with _wr_candle_priority():
            rows = await self._fetch_ohlcv_bar(
                symbol, bar, self._latest_ohlcv_tf, cache_key=(symbol, bar),
                retries=self.WR_CANDLE_RETRIES,
            )
        return len(rows or [])

    async def _fetch_funding_rate(self, symbol: str) -> dict[str, Any]:
        """Return current funding-rate metadata for the provided instrument."""
        cached = self._latest_funding.get(symbol)
        if cached:
            return cached
        if not self._public_api:
            return {}
        response = await self._guarded_to_thread(self._public_api_sem, self._public_api.get_funding_rate, symbol)
        data = self._safe_data(response)
        if not data:
            return {}
        self._latest_funding[symbol] = data[0]
        return data[0]

    async def _fetch_open_interest(self, symbol: str) -> dict[str, Any]:
        """Return open-interest stats, preferring cached values when fresh."""
        cached = self._latest_open_interest.get(symbol)
        if cached:
            return cached
        if not self._public_api:
            return {}
        response = await self._guarded_to_thread(
            self._public_api_sem,
            self._public_api.get_open_interest,
            "SWAP",
            instId=symbol,
        )
        data = self._safe_data(response)
        if not data:
            return {}
        self._latest_open_interest[symbol] = data[0]
        return data[0]

    async def _fetch_ohlcv(self, symbol: str) -> list[list[Any]]:
        """Fetch OHLCV candles (cached fallback) for use in indicator calculations.

        Candle data is public — always uses the production endpoint regardless of
        trading mode so that paper-trading sessions get accurate market history.

        Uses a pool of independent MarketAPI clients (``_candle_pool``) so that
        many candle calls run concurrently without any single non-thread-safe
        ``httpx.Client`` being driven from two threads at once. Falls back to the
        shared ``_market_api_prod`` / ``_market_api`` client (serialized by its
        own semaphore) when the pool is unavailable.
        """
        return await self._fetch_ohlcv_bar(symbol, self._ohlc_bar, self._latest_ohlcv)

    async def _fetch_ohlcv_htf(self, symbol: str) -> list[list[Any]]:
        """Fetch OHLCV candles at the next-higher timeframe for the same wall-clock window.

        Always uses the production endpoint — candle data is public. Shares the
        same pool-based concurrency strategy as ``_fetch_ohlcv``.
        """
        htf_bar, _ = self._HTF_MAP.get(self._ohlc_bar, ("", 0))
        if not htf_bar:
            return []
        return await self._fetch_ohlcv_bar(symbol, htf_bar, self._latest_ohlcv_htf)

    async def _fetch_ohlcv_bar(
        self,
        symbol: str,
        bar: str,
        cache: dict[str, list[list[Any]]],
        *,
        limit: int | None = None,
        cache_key: Any = None,
        retries: int = 0,
    ) -> list[list[Any]]:
        """Fetch OHLCV candles for an explicit ``bar`` timeframe with cached fallback.

        Shared implementation behind ``_fetch_ohlcv`` (global LTF) and
        ``_fetch_ohlcv_htf`` (global HTF), and reused for per-strategy analysis
        timeframes.  ``cache`` is the dict to read/write the cached candles for
        this bar (callers pass the appropriate per-bar cache).

        ``limit`` overrides the default ``_ohlcv_fetch_limit`` — the screener's
        recent-activity fetch only needs a handful of bars and should not pull
        200 per symbol.

        ``retries`` re-requests a rejected or empty response after
        ``WR_CANDLE_RETRY_DELAY_SECONDS`` (never after a timeout).  When every
        attempt fails the cached candles (or ``[]``) are returned.
        """
        fetch_limit = max(1, int(limit or self._ohlcv_fetch_limit))
        # Per-bar caches are keyed by symbol; the shared multi-bar cache
        # (``_latest_ohlcv_tf``) is keyed by ``(symbol, bar)``.
        key = cache_key if cache_key is not None else symbol
        attempts = max(0, int(retries)) + 1
        for attempt in range(1, attempts + 1):
            data, reason = await self._request_ohlcv(symbol, bar, fetch_limit)
            if data:
                cache[key] = data
                if attempt > 1:
                    self._emit_debug(
                        f"OHLCV fetch for {symbol} ({bar}) succeeded on attempt {attempt}"
                    )
                return data
            if reason == "timeout" or attempt >= attempts:
                break
            self._emit_debug(
                f"OHLCV fetch for {symbol} ({bar}) failed ({reason}); "
                f"retry {attempt}/{attempts - 1} in {self.WR_CANDLE_RETRY_DELAY_SECONDS:g}s"
            )
            await asyncio.sleep(self.WR_CANDLE_RETRY_DELAY_SECONDS)
        return cache.get(key) or []

    async def _request_ohlcv(
        self, symbol: str, bar: str, limit: int
    ) -> tuple[list[list[Any]], str | None]:
        """One candle request: ``(rows, None)`` on success, else ``([], reason)``.

        python-okx returns the JSON body whatever the HTTP status, so a
        rejected request (e.g. 50011 rate limit) arrives as a dict with a
        non-zero ``code`` and empty ``data``; it is logged with its code here
        instead of passing silently as "no candles".
        """
        slot = await self._acquire_candle_slot()
        if slot is not None:
            candle_api, candle_sem = slot
            call = asyncio.to_thread(
                candle_api.get_candlesticks, instId=symbol, bar=bar, limit=limit
            )
        else:
            # Pool unavailable (python-okx missing) — fall back to the shared
            # client path, serialized by its per-client semaphore.
            candle_api = self._market_api_prod or self._market_api
            if not candle_api:
                return [], "no client"
            candle_sem = None
            sem = self._market_api_prod_sem if self._market_api_prod else self._market_api_sem
            call = self._guarded_to_thread(
                sem, candle_api.get_candlesticks, instId=symbol, bar=bar, limit=limit
            )
        try:
            limiter = getattr(self, "_candle_rate_limiter", None)
            if limiter is not None:
                await limiter.acquire(priority=_WR_CANDLE_PRIORITY.get())
            response = await asyncio.wait_for(call, timeout=15.0)
        except asyncio.TimeoutError:
            logger.warning("OHLCV fetch timed out for %s (%s) (15s)", symbol, bar)
            self._emit_debug(f"OHLCV fetch fallback for {symbol} ({bar}): timeout (15s)")
            return [], "timeout"
        except Exception as exc:  # pragma: no cover - network failures
            logger.warning("OHLCV fetch failed for %s (%s): %s", symbol, bar, exc)
            self._emit_debug(f"OHLCV fetch fallback for {symbol} ({bar}): {exc}")
            return [], f"{type(exc).__name__}: {exc}"
        finally:
            if candle_sem is not None:
                candle_sem.release()
        if isinstance(response, dict):
            code = str(response.get("code", "0") or "0")
            if code != "0":
                msg = str(response.get("msg") or "")[:200]
                logger.warning(
                    "OHLCV fetch rejected for %s (%s): OKX code %s %s", symbol, bar, code, msg
                )
                self._emit_debug(f"OHLCV fetch rejected for {symbol} ({bar}): OKX code {code} {msg}")
                return [], f"OKX code {code}"
        data = self._safe_data(response)
        if data:
            return data, None
        return [], "empty response"

    def _compute_custom_metrics(self, symbol: str, order_book: dict[str, Any]) -> dict[str, Any]:
        """Derive proprietary metrics (CVD/OFI/footprint/etc.) from cached trades and current depth."""
        cvd = self._calculate_cvd(symbol)
        ofi = self._calculate_ofi(symbol, order_book)
        cvd_series = self._build_cvd_series(symbol)
        ofi_ratio_series = self._latest_depth_metrics.get(symbol, [])[-200:]
        metrics: dict[str, Any] = {
            "cumulative_volume_delta": cvd,
            "order_flow_imbalance": ofi,
            "cvd_series": cvd_series,
            "ofi_ratio_series": ofi_ratio_series,
        }
        footprint = self._compute_footprint(symbol)
        if footprint:
            metrics["footprint"] = footprint
        return metrics

    @staticmethod
    def session_vwap(df: pd.DataFrame, session: str = "day") -> float | None:
        """Compute the *current session's* cumulative volume-weighted average price.

        ``pandas_ta.vwap`` is cumulative over the entire input window, which
        for a rolling ~200-bar analysis block is a ~50-hour blend — *not* today's
        intraday magnet.  VWAP reversion needs to fade a level institutions
        actually defend intraday, so this helper re-anchors the cumulative mean
        at each ``session`` boundary and returns the volume-weighted average of
        the **current** (most recent) session.

        Because the anchor restarts every session, a large-volume bar from an
        older session drops out cleanly and can never step the current-session
        VWAP as old bars roll out of the window.

        Parameters
        ----------
        df:
            Candle frame with a ``datetime`` index and ``high/low/close/volume``
            columns (as built inside ``_compute_indicators``).
        session:
            Session anchor granularity. ``"day"`` groups by UTC calendar day.
            Other pandas-compatible groupings (e.g. ``"week"``) are accepted but
            ``"day"`` matches the OKX funding day most clusters defend.

        Returns
        -------
        The current session's cumulative VWAP, or ``None`` when the session has
        no usable bars (or volume is non-positive).
        """
        if df is None or df.empty:
            return None
        df = df.sort_index()
        try:
            groups = list(df.groupby(df.index.date if session == "day" else df.index.to_period(session)))
        except (TypeError, ValueError):  # pragma: no cover - unusual session strings
            return None
        if not groups:
            return None
        # Most recent session = the last bucket.
        _, last_group = groups[-1]
        if last_group.empty:
            return None
        typ = (last_group["high"] + last_group["low"] + last_group["close"]) / 3.0
        pv = float((typ * last_group["volume"]).sum())
        vol = float(last_group["volume"].sum())
        if vol <= 0:
            return None
        return pv / vol

    @staticmethod
    def _empty_indicators() -> dict[str, Any]:
        """Return the degenerate indicator bundle for empty/short windows."""
        return {
            "bollinger_bands": {},
            "stoch_rsi": {},
            "adx": {},
            "choppiness": None,
            "obv": {},
            "cmf": {},
            "vwap": None,
            "volume": {},
            "vpoc": None,
            "value_area_high": None,
            "value_area_low": None,
            "value_area_width": None,
        }

    @staticmethod
    def _compute_indicator_series(df: pd.DataFrame) -> dict[str, Any]:
        """Compute the causal pandas-ta series over *df* (indexed by ts).

        Every series here is causal (value at index ``i`` depends only on data
        at indices ``<= i``), so a series precomputed over the full candle
        array can be sliced to ``[:i+1]`` to reproduce a prefix recompute
        exactly.  This is what lets the backtest engine precompute once and
        serve per-step blocks by slicing (see
        ``app/services/backtest/indicator_cache.py``).
        """
        if df is None or df.empty:
            return {}
        return {
            "bb": ta.bbands(close=df["close"], length=20),
            "stoch": ta.stochrsi(close=df["close"]),
            "rsi": ta.rsi(df["close"], length=14),
            "macd": ta.macd(df["close"]),
            "ema_50": ta.ema(df["close"], length=50),
            "ema_200": ta.ema(df["close"], length=200),
            "ema_21": ta.ema(df["close"], length=21),
            "adx": ta.adx(high=df["high"], low=df["low"], close=df["close"], length=14),
            "obv": ta.obv(close=df["close"], volume=df["volume"]),
            "cmf": ta.cmf(high=df["high"], low=df["low"], close=df["close"], volume=df["volume"], length=20),
            "cmf_14": ta.cmf(high=df["high"], low=df["low"], close=df["close"], volume=df["volume"], length=14),
            "vwap": ta.vwap(high=df["high"], low=df["low"], close=df["close"], volume=df["volume"]),
            "volume_rsi": ta.rsi(df["volume"], length=14),
            "atr": ta.atr(high=df["high"], low=df["low"], close=df["close"], length=14),
            "chop": ta.chop(high=df["high"], low=df["low"], close=df["close"], length=14),
        }

    @staticmethod
    def _assemble_indicators(
        df: pd.DataFrame,
        series: dict[str, Any],
        ohlcv_compact: list[dict[str, Any]] | None = None,
    ) -> dict[str, Any]:
        """Assemble the indicator bundle from a frame + precomputed series.

        ``df`` is the (possibly sliced) candle frame; ``series`` holds the
        causal pandas-ta series aligned to ``df`` (from
        :meth:`_compute_indicator_series`).  Window-dependent quantities
        (value area, session VWAP) are recomputed here from ``df``.

        ``ohlcv_compact``, when provided, is used verbatim as the ``ohlcv``
        key — the backtest cache precomputes it once and slices, avoiding an
        O(n) dict rebuild per step.  When ``None`` it is built from ``df``.
        """
        if df is None or df.empty:
            return MarketService._empty_indicators()

        bb = series.get("bb")
        stoch = series.get("stoch")
        rsi_series = series.get("rsi")
        macd_df = series.get("macd")
        ema_50 = series.get("ema_50")
        ema_200 = series.get("ema_200")
        ema_21 = series.get("ema_21")
        adx_df = series.get("adx")
        obv_series = series.get("obv")
        cmf_series = series.get("cmf")
        cmf_14_series = series.get("cmf_14")
        vwap_series = series.get("vwap")
        volume_rsi_series = series.get("volume_rsi")
        atr_series = series.get("atr")
        chop_series = series.get("chop")
        volume_avg = float(df["volume"].tail(20).mean()) if not df.empty else 0.0
        tail_df = df
        last_close = float(df["close"].iloc[-1]) if not df.empty else None
        atr_value = float(atr_series.iloc[-1]) if atr_series is not None and not atr_series.empty else None
        atr_pct = (atr_value / last_close * 100) if atr_value and last_close else None

        # ── Volume Profile / Value Area (Phase 0a) ─────────────────────────
        # POC + 70 % value area derived from the OHLCV window (typical price
        # weighted by volume). These feed the liquidity-aware entry filters
        # and the unified TP/SL manager. Computed here so the keys are
        # available in both live and backtest paths (the footprint tape is
        # live-only). Degenerate/short windows fall back to None rather than
        # raising, matching the `atr`/`atr_pct` style.
        vpoc: float | None = None
        va_high: float | None = None
        va_low: float | None = None
        va_width: float | None = None
        if len(df) >= MarketService.value_area_bins:
            _typ = (df["high"] + df["low"] + df["close"]) / 3.0
            try:
                _poc, _vah, _val = value_area(
                    _typ, df["volume"], bins=MarketService.value_area_bins, va_pct=MarketService.value_area_pct
                )
                vpoc = _poc
                va_high = _vah
                va_low = _val
                if _vah is not None and _val is not None and _vah >= _val:
                    va_width = _vah - _val
            except (ValueError, TypeError):
                # Non-positive volume or degenerate input — leave VA keys None.
                pass

        if ohlcv_compact is None:
            ohlcv_compact = [
                {
                    "ts": int(ts.timestamp() * 1000),
                    "open": float(o),
                    "high": float(h),
                    "low": float(l),
                    "close": float(c),
                    "volume": float(v),
                }
                for ts, o, h, l, c, v in zip(
                    tail_df.index,
                    tail_df["open"],
                    tail_df["high"],
                    tail_df["low"],
                    tail_df["close"],
                    tail_df["volume"],
                )
            ]
        _session_vwap = MarketService.session_vwap(df)
        indicators = {
            "bollinger_bands": {
                "lower": MarketService._column_value(bb, ["BBL_20_2.0", "BBL_20_2.0_2.0"]),
                "middle": MarketService._column_value(bb, ["BBM_20_2.0", "BBM_20_2.0_2.0"]),
                "upper": MarketService._column_value(bb, ["BBU_20_2.0", "BBU_20_2.0_2.0"]),
            },
            "stoch_rsi": {
                "k": MarketService._last_value(stoch, "STOCHRSIk_14_14_3_3"),
                "d": MarketService._last_value(stoch, "STOCHRSId_14_14_3_3"),
            },
            "rsi": float(rsi_series.iloc[-1]) if rsi_series is not None and not rsi_series.empty else None,
            "rsi_series": MarketService._series_to_list(rsi_series),
            "macd": {
                "value": MarketService._last_value(macd_df, "MACD_12_26_9"),
                "signal": MarketService._last_value(macd_df, "MACDs_12_26_9"),
                "hist": MarketService._last_value(macd_df, "MACDh_12_26_9"),
                "series": MarketService._frame_column_to_list(macd_df, "MACD_12_26_9"),
            }
            if macd_df is not None
            else {},
            "adx": {
                "value": MarketService._last_value(adx_df, "ADX_14"),
                "di_plus": MarketService._last_value(adx_df, "DMP_14"),
                "di_minus": MarketService._last_value(adx_df, "DMN_14"),
                "series": MarketService._frame_column_to_list(adx_df, "ADX_14"),
            }
            if adx_df is not None
            else {},
            "choppiness": float(chop_series.iloc[-1])
            if chop_series is not None and not chop_series.empty
            else None,
            "choppiness_series": MarketService._series_to_list(chop_series),
            "obv": {
                "value": float(obv_series.iloc[-1]) if obv_series is not None and not obv_series.empty else None,
                "series": MarketService._series_to_list(obv_series),
            },
            "cmf": {
                "value": float(cmf_series.iloc[-1]) if cmf_series is not None and not cmf_series.empty else None,
                "series": MarketService._series_to_list(cmf_series),
            },
            "cmf_14": {
                "value": float(cmf_14_series.iloc[-1]) if cmf_14_series is not None and not cmf_14_series.empty else None,
                "series": MarketService._series_to_list(cmf_14_series),
            },
            "moving_averages": {
                "ema_21": float(ema_21.iloc[-1]) if ema_21 is not None and not ema_21.empty else None,
                "ema_50": float(ema_50.iloc[-1]) if ema_50 is not None and not ema_50.empty else None,
                "ema_200": float(ema_200.iloc[-1]) if ema_200 is not None and not ema_200.empty else None,
            },
            "vwap": _session_vwap,
            # Legacy rolling-window cumulative VWAP, preserved for display and
            # any consumer that still wants the multi-session blend.
            "vwap_series": MarketService._series_to_list(vwap_series),
            "vwap_session": _session_vwap,
            "volume": {
                "last": float(df["volume"].iloc[-1]) if not df.empty else 0.0,
                "average": volume_avg,
                "series": MarketService._series_to_list(df["volume"]),
            },
            "volume_rsi_series": MarketService._series_to_list(volume_rsi_series),
            "ohlcv": ohlcv_compact,
            "atr": atr_value,
            "atr_pct": atr_pct,
            "vpoc": vpoc,
            "value_area_high": va_high,
            "value_area_low": va_low,
            "value_area_width": va_width,
        }
        return indicators

    @staticmethod
    def _compute_indicators(ohlcv: list[list[Any]]) -> dict[str, Any]:
        """Build the technical indicator bundle consumed by downstream strategy logic.

        Thin wrapper: normalise rows → frame → compute causal series → assemble.
        The backtest engine bypasses this and precomputes the series once via
        :meth:`_compute_indicator_series` + :meth:`_assemble_indicators`
        (see ``app/services/backtest/indicator_cache.py``).
        """
        if not ohlcv:
            return MarketService._empty_indicators()

        normalized_rows = [row[:6] for row in ohlcv if len(row) >= 6]
        if not normalized_rows:
            return MarketService._empty_indicators()

        df = pd.DataFrame(normalized_rows, columns=["ts", "open", "high", "low", "close", "volume"])
        df["ts"] = pd.to_numeric(df["ts"], errors="coerce")
        df["ts"] = pd.to_datetime(df["ts"], unit="ms", errors="coerce")
        for column in ["open", "high", "low", "close", "volume"]:
            df[column] = pd.to_numeric(df[column], errors="coerce")
        df = df.sort_values("ts").set_index("ts")
        series = MarketService._compute_indicator_series(df)
        return MarketService._assemble_indicators(df, series)

    @staticmethod
    def _compute_structure(ohlcv: list[list[Any]], swing_lookback: int = 5) -> dict[str, Any]:
        """Detect swing highs/lows, liquidity sweeps, and Market Structure Shifts (MSS).

        A swing high is a candle whose high is the highest within ``swing_lookback``
        candles on each side.  A swing low is the symmetric opposite.

        A **liquidity sweep** occurs when price wicks below a recent swing low (long
        sweep) or above a recent swing high (short sweep) and then closes back inside
        the range — indicating stop-loss hunting.

        A **Market Structure Shift (MSS)** is confirmed on the *next candle* after
        the sweep candle: the close must be back above the swept swing low (bullish
        MSS) or below the swept swing high (bearish MSS).

        Returns
        -------
        dict with:
          swing_highs   – list of {index, price, ts_ms} for recent pivot highs (newest last)
          swing_lows    – list of {index, price, ts_ms} for recent pivot lows (newest last)
          last_sweep    – {direction, level, candle_index, ts_ms} | None
          mss_confirmed – bool: True when the candle immediately after the sweep
                          closes on the "recovery" side of the swept level
          mss_direction – "bullish" | "bearish" | None
        """
        empty: dict[str, Any] = {
            "swing_highs": [],
            "swing_lows": [],
            "last_sweep": None,
            "mss_confirmed": False,
            "mss_direction": None,
        }
        if not ohlcv or len(ohlcv) < swing_lookback * 2 + 3:
            return empty

        normalized = [row[:6] for row in ohlcv if len(row) >= 6]
        if not normalized:
            return empty

        highs = [float(r[2]) for r in normalized]
        lows = [float(r[3]) for r in normalized]
        closes = [float(r[4]) for r in normalized]
        ts_list = [float(r[0]) for r in normalized]
        n = len(normalized)

        # ── Pivot detection ──────────────────────────────────────────────────
        swing_highs: list[dict[str, Any]] = []
        swing_lows: list[dict[str, Any]] = []
        lb = swing_lookback
        # Leave the last ``lb`` candles unpinned (not enough right-side context yet)
        for i in range(lb, n - lb):
            left_h = highs[i - lb : i]
            right_h = highs[i + 1 : i + lb + 1]
            if highs[i] > max(left_h) and highs[i] > max(right_h):
                swing_highs.append({"index": i, "price": highs[i], "ts_ms": ts_list[i]})
            left_l = lows[i - lb : i]
            right_l = lows[i + 1 : i + lb + 1]
            if lows[i] < min(left_l) and lows[i] < min(right_l):
                swing_lows.append({"index": i, "price": lows[i], "ts_ms": ts_list[i]})

        # ── Sweep + MSS detection ────────────────────────────────────────────
        # Scan from the most recent candle backward for the first sweep event.
        # We need at least 2 candles after a pivot for an MSS confirmation check.
        last_sweep: dict[str, Any] | None = None
        mss_confirmed = False
        mss_direction: str | None = None

        # Check sweep of swing lows (bullish scenario: wick below → close above)
        if swing_lows:
            # Use the most recent swing low as the reference liquidity level
            ref_low = swing_lows[-1]
            level = ref_low["price"]
            pivot_idx = ref_low["index"]
            # Look for a sweep candle after the pivot
            for i in range(pivot_idx + 1, n):
                if lows[i] < level:
                    # Wick swept below the swing low
                    last_sweep = {
                        "direction": "long",
                        "level": level,
                        "candle_index": i,
                        "ts_ms": ts_list[i],
                    }
                    # MSS: next candle (or same candle) closes back above the level
                    if closes[i] > level:
                        mss_confirmed = True
                        mss_direction = "bullish"
                    elif i + 1 < n and closes[i + 1] > level:
                        mss_confirmed = True
                        mss_direction = "bullish"
                    break  # use the earliest sweep after the pivot

        # Check sweep of swing highs (bearish scenario: wick above → close below)
        if swing_highs:
            ref_high = swing_highs[-1]
            level_h = ref_high["price"]
            pivot_idx_h = ref_high["index"]
            for i in range(pivot_idx_h + 1, n):
                if highs[i] > level_h:
                    sweep_candidate = {
                        "direction": "short",
                        "level": level_h,
                        "candle_index": i,
                        "ts_ms": ts_list[i],
                    }
                    # Prefer the more *recent* sweep event
                    if last_sweep is None or i > last_sweep["candle_index"]:
                        mss_candidate = False
                        mss_dir_candidate: str | None = None
                        if closes[i] < level_h:
                            mss_candidate = True
                            mss_dir_candidate = "bearish"
                        elif i + 1 < n and closes[i + 1] < level_h:
                            mss_candidate = True
                            mss_dir_candidate = "bearish"
                        last_sweep = sweep_candidate
                        mss_confirmed = mss_candidate
                        mss_direction = mss_dir_candidate
                    break

        return {
            "swing_highs": swing_highs[-10:],  # keep last 10 pivots
            "swing_lows": swing_lows[-10:],
            "last_sweep": last_sweep,
            "mss_confirmed": mss_confirmed,
            "mss_direction": mss_direction,
        }

    def _get_trade_buffer(self, symbol: str) -> Deque[dict[str, float]]:
        """Return (and lazily create) the rolling trade buffer for a symbol."""
        buffer = self._trade_buffers.get(symbol)
        if buffer is None:
            buffer = deque(maxlen=500)
            self._trade_buffers[symbol] = buffer
        return buffer

    def _get_footprint_buffer(self, symbol: str) -> Deque[dict[str, float]]:
        """Return (and lazily create) the footprint trade buffer for a symbol."""
        buf = self._footprint_buffers.get(symbol)
        if buf is None:
            # 20 000 entries holds several hours of liquid-pair traffic at burst rates.
            buf = deque(maxlen=20000)
            self._footprint_buffers[symbol] = buf
        return buf

    def _calculate_cvd(self, symbol: str) -> float:
        """Compute the cumulative volume delta for the instrument's buffered trades."""
        value = 0.0
        for trade in self._get_trade_buffer(symbol):
            volume = trade.get("volume", 0.0)
            direction = trade.get("side", 0.0)
            value += direction * volume
        return value

    def _build_cvd_series(self, symbol: str, limit: int = 200) -> list[float]:
        """Return the historical CVD series (bounded) for visualization/analytics."""
        values: list[float] = []
        running = 0.0
        for trade in self._get_trade_buffer(symbol):
            volume = trade.get("volume", 0.0)
            direction = trade.get("side", 0.0)
            running += direction * volume
            values.append(running)
        return values[-limit:]

    def _compute_footprint(self, symbol: str) -> dict[str, Any]:
        """Build a sliding-window footprint chart profile for the given symbol.

        Aggregates trades from ``_footprint_buffers`` over the last
        ``FOOTPRINT_WINDOW_SECONDS`` seconds into price buckets of width
        ``tick_size × FOOTPRINT_BUCKET_TICKS``.  For each bucket records the
        ask-side volume (buy aggressor) and bid-side volume (sell aggressor).

        Returns a compact dict suitable for inclusion in the LLM context:
          poc_price           – price bucket with highest total volume
          value_area_high/low – price range containing 70% of total volume
          net_delta           – total (ask_vol − bid_vol) across all buckets
          total_ask_vol       – total buy-aggressor volume in the window
          total_bid_vol       – total sell-aggressor volume in the window
          delta_imbalance_zones – top-5 buckets by |ask_vol − bid_vol|,
                                  tagged "buy_pressure" or "sell_pressure"
          window_seconds      – actual window used
          bucket_size         – price width of each bucket

        Returns ``{}`` when there is insufficient data to build a profile.
        """
        buf = self._footprint_buffers.get(symbol.upper()) or self._footprint_buffers.get(symbol)
        if not buf:
            return {}

        spec = self._instrument_specs.get(symbol.upper())
        tick_size = float((spec or {}).get("tick_size") or 0.0)

        # Determine bucket size: percentage-based (preferred) or tick-based fallback.
        _bucket_pct = float(self._footprint_config.get("bucket_pct") or 0.0)
        if _bucket_pct > 0.0:
            # Use the most recent trade price from the buffer as the reference price.
            _ref_px = buf[-1]["px"] if buf else 0.0
            bucket_size = _ref_px * (_bucket_pct / 100.0) if _ref_px > 0 else 0.0
        else:
            if tick_size <= 0:
                return {}
            bucket_size = tick_size * self.FOOTPRINT_BUCKET_TICKS

        if bucket_size <= 0:
            return {}

        cutoff = time.time() - self.FOOTPRINT_WINDOW_SECONDS

        # profile: bucket_index (int) -> {"ask": float, "bid": float}
        # Using integer keys avoids floating-point drift when keying a dict.
        profile: dict[int, dict[str, float]] = {}
        total_ask = 0.0
        total_bid = 0.0

        for t in buf:
            if t["ts"] < cutoff:
                continue
            idx = int(round(t["px"] / bucket_size))
            vol = t["vol"]
            entry = profile.get(idx)
            if entry is None:
                entry = {"ask": 0.0, "bid": 0.0}
                profile[idx] = entry
            if t["side"] > 0:  # buy aggressor hits the ask
                entry["ask"] += vol
                total_ask += vol
            else:              # sell aggressor hits the bid
                entry["bid"] += vol
                total_bid += vol

        if not profile:
            return {}

        total_vol = total_ask + total_bid

        # ── Point of Control ──────────────────────────────────────────────────
        poc_idx = max(profile, key=lambda i: profile[i]["ask"] + profile[i]["bid"])
        poc_price = round(poc_idx * bucket_size, 8)

        # ── Value Area (70% of total volume) expanding outward from POC ───────
        sorted_idxs = sorted(profile.keys())
        poc_pos = sorted_idxs.index(poc_idx)
        va_vol = profile[poc_idx]["ask"] + profile[poc_idx]["bid"]
        lo_pos = poc_pos
        hi_pos = poc_pos
        target = total_vol * 0.70

        while va_vol < target:
            can_expand_lo = lo_pos > 0
            can_expand_hi = hi_pos < len(sorted_idxs) - 1
            if not can_expand_lo and not can_expand_hi:
                break
            add_lo = (
                (profile[sorted_idxs[lo_pos - 1]]["ask"] + profile[sorted_idxs[lo_pos - 1]]["bid"])
                if can_expand_lo else 0.0
            )
            add_hi = (
                (profile[sorted_idxs[hi_pos + 1]]["ask"] + profile[sorted_idxs[hi_pos + 1]]["bid"])
                if can_expand_hi else 0.0
            )
            if add_hi >= add_lo and can_expand_hi:
                hi_pos += 1
                va_vol += add_hi
            elif can_expand_lo:
                lo_pos -= 1
                va_vol += add_lo
            else:
                hi_pos += 1
                va_vol += add_hi

        vah = round(sorted_idxs[hi_pos] * bucket_size, 8)
        val = round(sorted_idxs[lo_pos] * bucket_size, 8)

        # ── Delta imbalance zones (top 5 by |ask_vol − bid_vol|) ─────────────
        imbalances = []
        for idx, data in profile.items():
            delta = data["ask"] - data["bid"]
            if delta == 0.0:
                continue
            imbalances.append({
                "price": round(idx * bucket_size, 8),
                "ask_vol": round(data["ask"], 4),
                "bid_vol": round(data["bid"], 4),
                "delta": round(delta, 4),
                "type": "buy_pressure" if delta > 0 else "sell_pressure",
            })
        imbalances.sort(key=lambda z: -abs(z["delta"]))

        return {
            "window_seconds": self.FOOTPRINT_WINDOW_SECONDS,
            "bucket_size": bucket_size,
            "poc_price": poc_price,
            "value_area_high": vah,
            "value_area_low": val,
            "total_ask_vol": round(total_ask, 4),
            "total_bid_vol": round(total_bid, 4),
            "net_delta": round(total_ask - total_bid, 4),
            "delta_imbalance_zones": imbalances[:5],
        }

    async def _fetch_long_short_ratio(self, symbol: str) -> dict[str, Any]:
        """Fetch or return cached OKX long/short ratio telemetry for the symbol."""
        cache = self._latest_long_short_ratio.get(symbol, {})
        if not self._trading_api:
            return cache
        now = time.time()
        last_fetch = self._last_long_short_fetch.get(symbol, 0.0)
        if cache and now - last_fetch < 60:
            return cache
        if self._long_short_ratio_backoff_until.get(symbol, 0.0) > now:
            return cache
        base_ccy = (symbol or "").split("-")[0]
        if not base_ccy:
            return cache
        period = "5m"
        slot = await self._acquire_pool_slot(self._ls_ratio_pool)
        if slot is not None:
            ls_api, ls_sem = slot
            try:
                response = await asyncio.wait_for(
                    asyncio.to_thread(
                        ls_api.get_long_short_ratio,
                        base_ccy,
                        "",
                        "",
                        period,
                    ),
                    timeout=10.0,
                )
            except asyncio.TimeoutError:
                logger.debug("Long/short ratio fetch timed out for %s (10s)", symbol)
                self._long_short_ratio_backoff_until[symbol] = now + self.LONG_SHORT_RATIO_FAILURE_BACKOFF_SECONDS
                return cache
            except Exception as exc:  # pragma: no cover - network dependency
                logger.debug("Long/short ratio fetch failed for %s: %s", symbol, exc)
                self._long_short_ratio_backoff_until[symbol] = now + self.LONG_SHORT_RATIO_FAILURE_BACKOFF_SECONDS
                return cache
            finally:
                ls_sem.release()
        else:
            # Pool unavailable (python-okx missing) — fall back to the shared
            # client path, serialized by its per-client semaphore.
            if not self._trading_api:
                return cache
            try:
                response = await asyncio.wait_for(
                    self._guarded_to_thread(
                        self._trading_api_sem,
                        self._trading_api.get_long_short_ratio,
                        base_ccy,
                        "",
                        "",
                        period,
                    ),
                    timeout=10.0,
                )
            except asyncio.TimeoutError:
                logger.debug("Long/short ratio fetch timed out for %s (10s)", symbol)
                self._long_short_ratio_backoff_until[symbol] = now + self.LONG_SHORT_RATIO_FAILURE_BACKOFF_SECONDS
                return cache
            except Exception as exc:  # pragma: no cover - network dependency
                logger.debug("Long/short ratio fetch failed for %s: %s", symbol, exc)
                self._long_short_ratio_backoff_until[symbol] = now + self.LONG_SHORT_RATIO_FAILURE_BACKOFF_SECONDS
                return cache
        data = self._safe_data(response)
        if not data:
            self._long_short_ratio_backoff_until[symbol] = now + self.LONG_SHORT_RATIO_FAILURE_BACKOFF_SECONDS
            return cache
        trimmed = data[-200:]
        ratios: list[float] = []
        timestamps: list[int] = []
        for entry in trimmed:
            ratio_val = None
            ts_val: int | None = None
            if isinstance(entry, dict):
                ratio_val = self._extract_float(entry.get("ratio"))
                ts_raw = entry.get("ts")
                try:
                    ts_val = int(ts_raw)
                except (TypeError, ValueError):
                    ts_val = None
            elif isinstance(entry, (list, tuple)) and len(entry) >= 2:
                ratio_val = self._extract_float(entry[1])
                try:
                    ts_val = int(entry[0])
                except (TypeError, ValueError):
                    ts_val = None
            if ratio_val is None:
                continue
            ratios.append(ratio_val)
            timestamps.append(ts_val or 0)
        if not ratios:
            self._long_short_ratio_backoff_until[symbol] = now + self.LONG_SHORT_RATIO_FAILURE_BACKOFF_SECONDS
            return cache
        record = {
            "value": ratios[-1],
            "series": ratios,
            "timestamps": timestamps,
            "period": period,
        }
        self._latest_long_short_ratio[symbol] = record
        self._last_long_short_fetch[symbol] = now
        self._long_short_ratio_backoff_until.pop(symbol, None)
        return record

    def _derive_strategy_signal(
        self,
        indicators: dict[str, Any],
        custom_metrics: dict[str, Any],
        ticker: dict[str, Any],
    ) -> dict[str, Any]:
        """Blend indicator and custom metric inputs into a simplified BUY/SELL/HOLD signal."""
        rsi = indicators.get("rsi")
        macd_value = (indicators.get("macd") or {}).get("value")
        stoch = indicators.get("stoch_rsi") or {}
        stoch_k = stoch.get("k")
        stoch_d = stoch.get("d")
        ofi = custom_metrics.get("order_flow_imbalance")
        cvd = custom_metrics.get("cumulative_volume_delta")

        score = 0.0
        reasons: list[str] = []
        if rsi is not None:
            if rsi < 35:
                score += 1.0 + (35 - rsi) / 50
                reasons.append(f"RSI oversold ({rsi:.1f})")
            elif rsi > 65:
                score -= 1.0 + (rsi - 65) / 50
                reasons.append(f"RSI overbought ({rsi:.1f})")
        if macd_value is not None:
            if macd_value > 0:
                score += 0.6
                reasons.append("MACD bullish")
            elif macd_value < 0:
                score -= 0.6
                reasons.append("MACD bearish")
        if stoch_k is not None and stoch_d is not None:
            if stoch_k > stoch_d + 5:
                score += 0.4
                reasons.append("Stoch RSI crossing up")
            elif stoch_k + 5 < stoch_d:
                score -= 0.4
                reasons.append("Stoch RSI crossing down")
        if isinstance(ofi, dict):
            net_value = ofi.get("net")
        else:
            net_value = ofi
        if net_value is not None:
            if net_value > 0:
                score += 0.3
                reasons.append("Order flow favors buyers")
            elif net_value < 0:
                score -= 0.3
                reasons.append("Order flow favors sellers")
        if cvd is not None:
            if cvd > 0:
                score += 0.2
                reasons.append("CVD accumulation")
            elif cvd < 0:
                score -= 0.2
                reasons.append("CVD distribution")

        if score > 0.2:
            action = "BUY"
        elif score < -0.2:
            action = "SELL"
        else:
            action = "HOLD"
        confidence = max(0.2, min(1.0, abs(score) / 2.0 + 0.2)) if action != "HOLD" else min(0.4, abs(score) / 2.0 + 0.2)
        last_price = self._extract_float((ticker or {}).get("last"))
        summary_reason = " & ".join(reasons[:3]) if reasons else "Awaiting clear signal"
        return {
            "action": action,
            "confidence": round(confidence, 3),
            "score": round(score, 3),
            "reason": summary_reason,
            "last_price": last_price,
        }

    def _derive_risk_metrics(self, indicators: dict[str, Any], ticker: dict[str, Any]) -> dict[str, Any]:
        """Summarize ATR-based risk metrics that power downstream risk guidance."""
        atr = indicators.get("atr")
        atr_pct = indicators.get("atr_pct")
        last_price = self._extract_float((ticker or {}).get("last"))
        suggested_stop = atr * 1.5 if atr and last_price else None
        risk_perc = (suggested_stop / last_price * 100) if suggested_stop and last_price else None
        return {
            "atr": atr,
            "atr_pct": atr_pct,
            "suggested_stop": suggested_stop,
            "suggested_stop_pct": risk_perc,
        }

    def _calculate_ofi(self, symbol: str, order_book: dict[str, Any]) -> dict[str, Any]:
        """Calculate order-flow imbalance metrics from the latest order book snapshot."""
        bids = order_book.get("bids", [])
        asks = order_book.get("asks", [])
        bid_volume = sum(float(level[1]) for level in bids[:20])
        ask_volume = sum(float(level[1]) for level in asks[:20])
        depth_ratio = (bid_volume / ask_volume) if ask_volume else None
        weighted_bids = sum(float(level[0]) * float(level[1]) for level in bids[:20])
        weighted_asks = sum(float(level[0]) * float(level[1]) for level in asks[:20])
        price_imbalance = weighted_bids - weighted_asks
        ratio_series = self._latest_depth_metrics.setdefault(symbol, [])
        if depth_ratio is not None:
            ratio_series.append(depth_ratio)
        if len(ratio_series) > 500:
            del ratio_series[:-500]
        return {
            "net": bid_volume - ask_volume,
            "ratio": depth_ratio,
            "weighted": price_imbalance,
        }

    @staticmethod
    def _calculate_account_equity(rows: list[dict[str, Any]]) -> float:
        """Aggregate equity values from OKX account payload rows (recursing into details)."""
        total = 0.0
        for row in rows:
            if not isinstance(row, dict):
                continue
            nested = row.get("details")
            if isinstance(nested, list) and nested:
                for detail in nested:
                    if not isinstance(detail, dict):
                        continue
                    value = MarketService._extract_equity_value(detail)
                    if value is not None:
                        total += value
                continue
            value = MarketService._extract_equity_value(row)
            if value is not None:
                total += value
        return total

    @staticmethod
    def _normalize_account_balances(entries: list[Any]) -> dict[str, Any]:
        """Normalize OKX balance payloads into a flattened structure the service expects."""
        details: list[dict[str, Any]] = []
        total_equity = 0.0
        total_account_value = 0.0
        total_eq_usd = 0.0
        balances: dict[str, dict[str, float]] = {}
        available_equity_total: float | None = None
        available_eq_usd_total: float | None = None
        def track_balance(record: dict[str, Any]) -> None:
            nonlocal available_equity_total, available_eq_usd_total
            if not isinstance(record, dict):
                return
            currency_raw = record.get("ccy") or record.get("currency")
            currency = str(currency_raw).upper() if currency_raw else None
            if not currency:
                return
            bucket = balances.setdefault(
                currency,
                {
                    "currency": currency,
                    "equity": 0.0,
                    "equity_usd": 0.0,
                    "available": 0.0,
                    "available_usd": 0.0,
                    "cash": 0.0,
                },
            )
            eq_value = MarketService._extract_float(record.get("eq"))
            eq_usd_value = MarketService._extract_float(record.get("eqUsd"))
            avail_eq_value = MarketService._extract_float(record.get("availEq"))
            avail_bal_value = MarketService._extract_float(record.get("availBal"))
            avail_usd_value = MarketService._extract_float(
                record.get("availEqUsd") or record.get("availUsd")
            )
            if eq_usd_value is None and eq_value is not None and currency in STABLE_CURRENCIES:
                eq_usd_value = eq_value
            if avail_usd_value is None and avail_eq_value is not None:
                px = None
                if eq_value and eq_value > 0 and eq_usd_value:
                    px = eq_usd_value / eq_value if eq_value else None
                if px:
                    avail_usd_value = avail_eq_value * px
                elif currency in STABLE_CURRENCIES:
                    avail_usd_value = avail_eq_value
            if eq_value is not None:
                bucket["equity"] += eq_value
            if eq_usd_value is not None:
                bucket["equity_usd"] += eq_usd_value
            if avail_eq_value is not None:
                bucket["available"] += avail_eq_value
                available_equity_total = (
                    avail_eq_value
                    if available_equity_total is None
                    else available_equity_total + avail_eq_value
                )
            if avail_usd_value is not None:
                bucket["available_usd"] += avail_usd_value
                available_eq_usd_total = (
                    avail_usd_value
                    if available_eq_usd_total is None
                    else available_eq_usd_total + avail_usd_value
                )
            if avail_bal_value is not None:
                bucket["cash"] += avail_bal_value

        for entry in entries:
            if not isinstance(entry, dict):
                continue
            entry_total = 0.0
            entry_value = MarketService._extract_float(entry.get("totalAccountValue"))
            if entry_value is not None:
                total_account_value += entry_value
            eq_usd_value = MarketService._extract_float(entry.get("totalEq"))
            if eq_usd_value is not None:
                total_eq_usd += eq_usd_value
            nested = entry.get("details")
            if isinstance(nested, list) and nested:
                for detail in nested:
                    if not isinstance(detail, dict):
                        continue
                    details.append(detail)
                    track_balance(detail)
                    value = MarketService._extract_equity_value(detail)
                    if value is not None:
                        entry_total += value
            else:
                details.append(entry)
                track_balance(entry)
                value = MarketService._extract_equity_value(entry)
                if value is not None:
                    entry_total += value

            if entry_total == 0.0:
                fallback = entry.get("totalEq")
                if fallback is not None:
                    try:
                        entry_total = float(fallback)
                    except (TypeError, ValueError):
                        entry_total = 0.0

            total_equity += entry_total

        cleaned_balances: dict[str, dict[str, float]] = {}
        for currency, stats in balances.items():
            cleaned_balances[currency] = {
                "currency": currency,
                "equity": stats.get("equity", 0.0),
                "equity_usd": stats.get("equity_usd", 0.0),
                "available": stats.get("available", 0.0),
                "available_usd": stats.get("available_usd", 0.0),
                "cash": stats.get("cash", 0.0),
            }

        return {
            "details": details,
            "total_equity": total_equity,
            "total_account_value": total_account_value or total_equity,
            "total_eq_usd": total_eq_usd or total_equity,
            "available_equity": available_equity_total,
            "available_eq_usd": available_eq_usd_total,
            "available_balances": cleaned_balances,
        }

    @staticmethod
    def _extract_equity_value(record: dict[str, Any]) -> float | None:
        """Extract the most relevant numeric equity figure from a balance record."""
        for key in ("eq", "eqUsd", "cashBal", "availEq", "availBal"):
            value = record.get(key)
            if value is None:
                continue
            try:
                return float(value)
            except (TypeError, ValueError):
                continue
        return None

    @staticmethod
    def _extract_float(value: Any) -> float | None:
        """Safely coerce arbitrary types to float, returning None on failure."""
        if value is None:
            return None
        try:
            return float(value)
        except (TypeError, ValueError):
            return None

    @contextlib.contextmanager
    def capture_debug(self) -> Iterator[list[str]]:
        """Collect the ``_emit_debug`` messages emitted inside the block.

        The wick_rejection trigger wraps the synchronous
        ``build_launcher_decisions`` call with it to report why each symbol
        gave no signal; no other coroutine runs inside such a call, so the
        list holds that symbol's messages only.
        """
        buf: list[str] = []
        self._debug_captures.append(buf)
        try:
            yield buf
        finally:
            self._debug_captures.remove(buf)

    def _emit_debug(self, message: str, *, mirror_logger: bool = True) -> None:
        """Send human-friendly diagnostics to the injected sink and optionally the logger."""
        text = str(message)
        for buf in getattr(self, "_debug_captures", ()):
            buf.append(text)
        try:
            self._log_sink(text)
        except Exception:  # pragma: no cover - defensive
            logger.debug("Debug sink failed", exc_info=True)
        if mirror_logger:
            logger.debug(text)

    def _record_execution_limits(
        self,
        symbol: str,
        *,
        available_margin_usd: float | None,
        account_equity_usd: float | None,
        quote_currency: str | None,
        quote_available_usd: float | None,
        quote_cash_usd: float | None,
        max_leverage: float | None,
        max_notional_usd: float | None,
        source: str = "execution",
        tier_max_notional_usd: float | None = None,
        tier_initial_margin_ratio: float | None = None,
        tier_source: str | None = None,
    ) -> None:
        """Persist computed execution caps (margin, leverage, quote liquidity) per symbol."""
        normalized = self._normalize_symbol_key(symbol)
        if not normalized:
            return
        existing = self._latest_execution_limits.get(normalized)
        quote_symbol = self._normalize_symbol_key(quote_currency)
        if quote_symbol is None and isinstance(existing, dict):
            quote_symbol = existing.get("quote_currency")

        payload: dict[str, Any] = {
            "available_margin_usd": available_margin_usd,
            "account_equity_usd": account_equity_usd,
            "quote_currency": quote_symbol,
            "quote_available_usd": quote_available_usd,
            "quote_cash_usd": quote_cash_usd,
            "max_leverage": max_leverage,
            "max_notional_usd": max_notional_usd,
            "source": source,
            "updated_at": datetime.now(timezone.utc).isoformat(),
        }
        if tier_max_notional_usd is not None:
            payload["tier_max_notional_usd"] = tier_max_notional_usd
        if tier_initial_margin_ratio is not None:
            payload["tier_initial_margin_ratio"] = tier_initial_margin_ratio
        if tier_source:
            payload["tier_source"] = tier_source
        if isinstance(existing, dict):
            for key in (
                "max_leverage",
                "max_notional_usd",
                "tier_max_notional_usd",
                "tier_initial_margin_ratio",
                "tier_source",
                "quote_currency",
                "quote_available_usd",
                "quote_cash_usd",
                "available_margin_usd",
                "account_equity_usd",
            ):
                if payload.get(key) is None and existing.get(key) is not None:
                    payload[key] = existing.get(key)
            if not source and existing.get("source"):
                payload["source"] = existing.get("source")
        self._latest_execution_limits[normalized] = payload

    def _record_execution_feedback(
        self,
        symbol: str,
        message: str,
        *,
        level: str = "info",
        meta: dict[str, Any] | None = None,
        recommendation: dict[str, Any] | None = None,
    ) -> None:
        """Append a feedback entry and echo warnings/errors through the debug sink."""
        entry = {
            "symbol": symbol,
            "message": message,
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "level": level,
        }
        if meta:
            entry["meta"] = meta
        if recommendation:
            entry["recommendation"] = recommendation
        self._execution_feedback.append(entry)
        if level in {"warning", "error"}:
            meta_suffix = ""
            if meta:
                try:
                    meta_suffix = f" meta={json.dumps(meta, default=str)}"
                except Exception:
                    meta_suffix = f" meta={meta}"
            _log_msg = f"Execution feedback ({level}) {symbol}: {message}{meta_suffix}"
            # Use the appropriate Python log level so this always appears in the
            # log file even when debug output is suppressed (e.g. --log-level warning).
            if level == "error":
                logger.error(_log_msg)
            else:
                logger.warning(_log_msg)
            # Also echo to the debug sink (backend_events / Debug page).
            try:
                self._log_sink(_log_msg)
            except Exception:  # pragma: no cover - defensive
                pass

    def record_execution_feedback(
        self,
        symbol: str,
        message: str,
        *,
        level: str = "info",
        meta: dict[str, Any] | None = None,
        recommendation: dict[str, Any] | None = None,
    ) -> None:
        """Public wrapper so other services (scheduler/UI) can emit execution alerts."""
        self._record_execution_feedback(
            symbol,
            message,
            level=level,
            meta=meta,
            recommendation=recommendation,
        )

    def _set_margin_guidance(self, symbol: str, payload: dict[str, Any] | None) -> None:
        """Cache or clear the latest isolated-margin guidance for a symbol."""
        key = self._normalize_symbol_key(symbol)
        if not key:
            return
        if payload:
            self._last_margin_guidance[key] = payload
        else:
            self._last_margin_guidance.pop(key, None)

    def _get_margin_guidance(self, symbol: str) -> dict[str, Any] | None:
        """Return any cached margin guidance metadata for the instrument."""
        key = self._normalize_symbol_key(symbol)
        if not key:
            return None
        return self._last_margin_guidance.get(key)

    def _merge_margin_guidance(self, symbol: str, updates: dict[str, Any] | None) -> None:
        """Merge partial guidance telemetry into the cache without discarding previous fields."""
        if not updates:
            return
        key = self._normalize_symbol_key(symbol)
        if not key:
            return
        existing = self._last_margin_guidance.get(key)
        if not isinstance(existing, dict):
            existing = {}
        else:
            existing = dict(existing)
        mutated = False
        for field, value in updates.items():
            if value is None:
                continue
            if existing.get(field) == value:
                continue
            existing[field] = value
            mutated = True
        if mutated:
            self._last_margin_guidance[key] = existing

    def _build_margin_meta_snapshot(self, symbol: str) -> dict[str, Any] | None:
        """Return a trimmed, telemetry-friendly view of the latest margin guidance."""
        context = self._get_margin_guidance(symbol)
        if not isinstance(context, dict):
            return None
        keys_of_interest = {
            "quote_currency",
            "required_gap",
            "seed_limit",
            "auto_seed_attempted",
            "auto_seed_success",
            "auto_seed_configured",
            "blocked_reason",
            "funding_available",
            "updated_at",
            "requested_size",
            "requested_notional",
            "initial_requested_size",
            "initial_requested_notional",
            "auto_downsize_previous_size",
            "auto_downsize_target_size",
            "auto_downsize_previous_notional",
            "auto_downsize_target_notional",
            "auto_downsize_notional_delta",
            "auto_downsize_required_gap",
            "auto_downsize_scale",
            "auto_downsize_price",
            "account_equity",
            "open_position_notional",
            "equity_available_for_trade",
            "max_tradeable_notional_usd",
            "margin_available_usd",
            "equity_clip_active",
            "equity_clip_reason",
            "equity_clip_requested_size",
            "equity_clip_target_size",
            "equity_clip_requested_notional",
            "equity_clip_target_notional",
            "equity_clip_notional_delta",
        }
        snapshot: dict[str, Any] = {}
        for key in keys_of_interest:
            if key in context:
                snapshot[key] = context.get(key)
        return snapshot or None

    def _log_margin_guidance_snapshot(self, symbol: str, *, context: str) -> None:
        """Emit the currently stored margin guidance for observability troubleshooting."""
        guidance = self._get_margin_guidance(symbol)
        if guidance:
            try:
                payload = json.dumps(guidance, default=str, sort_keys=True)
            except Exception:
                payload = str(guidance)
            self._emit_debug(f"Margin guidance snapshot ({context}) {symbol}: {payload}")
        else:
            self._emit_debug(f"Margin guidance snapshot ({context}) {symbol}: <empty>")

    def _should_attach_margin_recommendation(
        self,
        error_meta: dict[str, Any] | None,
        error_message: str | None,
    ) -> bool:
        """Detect whether an order failure corresponds to insufficient margin scenarios."""
        codes: set[str] = set()
        if error_meta:
            for key in ("sCode", "code"):
                value = error_meta.get(key)
                if value in (None, ""):
                    continue
                codes.add(str(value))
        for code in codes:
            if code in ORDER_INSUFFICIENT_MARGIN_CODES:
                return True
        text_blocks = []
        if error_message:
            text_blocks.append(str(error_message))
        if error_meta:
            text_blocks.append(json.dumps(error_meta, default=str))
        combined = " ".join(text_blocks).lower()
        if "insufficient" in combined and "margin" in combined:
            return True
        return False

    def _build_margin_recommendation(self, symbol: str) -> dict[str, Any] | None:
        """Craft a human-readable remediation note leveraging cached guidance context."""
        context = self._get_margin_guidance(symbol)
        if not context:
            return None
        needed = self._extract_float(context.get("required_gap"))
        if not needed or needed <= 0:
            return None
        quote_currency = str(context.get("quote_currency") or "USDT").upper()
        limit = self._extract_float(context.get("seed_limit"))
        funding_available = self._extract_float(context.get("funding_available"))
        attempted = bool(context.get("auto_seed_attempted"))
        success = bool(context.get("auto_seed_success"))
        blocked_reason = context.get("blocked_reason")
        configured = bool(context.get("auto_seed_configured")) or bool(limit and limit > 0)
        message: str
        if not attempted:
            if not configured:
                message = (
                    f"Configure isolated-margin auto-seed for {symbol} to cover ~{needed:.2f} {quote_currency} by "
                    "setting 'isolated_margin_seed_usd' or a symbol override."
                )
            else:
                cap_text = f"{limit:.2f} {quote_currency}" if limit else "the current limit"
                message = (
                    f"Auto-seed cap {cap_text} was not triggered; raise the limit or reduce request so at least {needed:.2f} {quote_currency} can move into isolated margin."
                )
        elif not success:
            if blocked_reason == "limit_exceeded":
                if limit and limit > 0:
                    message = (
                        f"Increase isolated seed cap for {symbol} above {needed:.2f} {quote_currency} "
                        f"(current cap {limit:.2f})."
                    )
                else:
                    message = (
                        f"Increase isolated seed cap to at least {needed:.2f} {quote_currency}."
                    )
            elif blocked_reason == "funding_insufficient":
                available = funding_available if funding_available is not None else 0.0
                message = (
                    f"Funding wallet only has {available:.2f} {quote_currency}; deposit or transfer ≥{needed:.2f} to enable auto-seed."
                )
            elif blocked_reason == "transfer_error":
                message = (
                    "Funding transfer failed; verify Funding API permissions and account status."
                )
            elif blocked_reason == "funding_api_unavailable":
                message = (
                    "Enable Funding API credentials so the engine can transfer collateral automatically."
                )
            elif blocked_reason == "transfer_rejected":
                message = (
                    "OKX rejected the funding transfer; confirm sub-account permissions and daily transfer caps."
                )
            elif blocked_reason == "no_limit_configured":
                message = (
                    f"Set 'isolated_margin_seed_usd' or add a {symbol} override so the engine can move {needed:.2f} {quote_currency}."
                )
            else:
                message = (
                    f"Auto-seed blocked ({blocked_reason or 'unknown reason'}); ensure guardrail limits cover {needed:.2f} {quote_currency}."
                )
        else:
            message = (
                f"OKX still reported insufficient margin after transferring {needed:.2f} {quote_currency}. Increase guardrail limits or reduce position size."
            )
        recommendation = dict(context)
        recommendation.update(
            {
                "message": message,
                "needed": needed,
                "quote_currency": quote_currency,
                "seed_limit": limit,
                "funding_available": funding_available,
            }
        )
        return recommendation

    def _fallback_margin_recommendation(self, symbol: str) -> dict[str, Any]:
        """Produce a generic margin recommendation when detailed guidance is unavailable."""
        quote_currency = self._quote_currency_from_symbol(symbol) or "USDT"
        guidance = self._get_margin_guidance(symbol)
        payload: dict[str, Any] = {}
        if isinstance(guidance, dict):
            payload.update(guidance)
        payload.update(
            {
                "message": (
                    f"Transfer additional {quote_currency} collateral into the trading account "
                    f"or raise the isolated margin seed guardrail for {symbol}."
                ),
                "quote_currency": quote_currency,
            }
        )
        if "needed" not in payload:
            required_gap = self._extract_float(payload.get("required_gap"))
            if required_gap is not None:
                payload["needed"] = required_gap
        if "seed_limit" not in payload and guidance:
            seed_limit = self._extract_float(guidance.get("seed_limit"))
            if seed_limit is not None:
                payload["seed_limit"] = seed_limit
        if "funding_available" not in payload and guidance:
            funding_available = self._extract_float(guidance.get("funding_available"))
            if funding_available is not None:
                payload["funding_available"] = funding_available
        return payload

    def _summarize_margin_recommendation(self, recommendation: dict[str, Any] | None) -> str | None:
        """Condense a recommendation dict into a compact semicolon-delimited summary."""
        if not isinstance(recommendation, dict):
            return None
        bits: list[str] = []
        currency = str(recommendation.get("quote_currency") or "").upper()

        def _fmt_amount(value: Any) -> str | None:
            numeric = self._extract_float(value)
            if numeric is None:
                return None
            label = f"{numeric:,.2f}"
            if currency:
                label = f"{label} {currency}"
            return label

        need_label = _fmt_amount(recommendation.get("needed"))
        if need_label:
            bits.append(f"need≈{need_label}")
        cap_label = _fmt_amount(recommendation.get("seed_limit"))
        if cap_label:
            bits.append(f"cap={cap_label}")
        funding_label = _fmt_amount(recommendation.get("funding_available"))
        if funding_label:
            bits.append(f"funding={funding_label}")

        target_size = self._extract_float(
            recommendation.get("auto_downsize_target_size")
            or recommendation.get("auto_downsize_previous_size")
        )
        if target_size is not None:
            bits.append(f"target_size={target_size:,.4f}")
        scale = self._extract_float(recommendation.get("auto_downsize_scale"))
        if scale is not None and scale > 0:
            bits.append(f"scale={scale:.3f}")

        if recommendation.get("auto_seed_attempted"):
            success_text = "ok" if recommendation.get("auto_seed_success") else "failed"
            bits.append(f"auto-seed={success_text}")

        blocked_reason = recommendation.get("blocked_reason")
        if blocked_reason:
            bits.append(f"blocked={blocked_reason}")

        if not bits:
            return None
        return "; ".join(bits)

    def clear_execution_feedback(self, symbol: str | None = None) -> int:
        """Remove stored execution feedback (optionally scoped to a symbol)."""
        if not self._execution_feedback:
            return 0
        normalized = self._normalize_symbol_key(symbol) if symbol else None
        if not normalized:
            removed = len(self._execution_feedback)
            self._execution_feedback.clear()
            return removed
        kept: list[dict[str, Any]] = []
        for entry in self._execution_feedback:
            entry_symbol = self._normalize_symbol_key(entry.get("symbol")) if isinstance(entry, dict) else None
            if entry_symbol == normalized:
                continue
            kept.append(entry)
        removed = len(self._execution_feedback) - len(kept)
        self._execution_feedback.clear()
        self._execution_feedback.extend(kept)
        return removed

    @staticmethod
    def _response_success(response: Any) -> bool:
        """Return True if the OKX response and all nested entries report success codes."""
        def _entry_ok(entry: dict[str, Any]) -> bool:
            code = str(entry.get("sCode") or entry.get("code") or "").strip()
            return (not code) or code == "0"

        if isinstance(response, dict):
            if not _entry_ok(response):
                return False
            data = response.get("data")
            if isinstance(data, list):
                return all(
                    _entry_ok(item)
                    for item in data
                    if isinstance(item, dict)
                )
        return True

    @staticmethod
    def _extract_response_codes(response: Any) -> tuple[str | None, str | None, str | None]:
        """Extract (code, subcode, message) triad from OKX API responses."""
        code: str | None = None
        sub_code: str | None = None
        message: str | None = None
        if isinstance(response, dict):
            raw_code = response.get("code")
            code = str(raw_code).strip() if raw_code not in (None, "") else None
            message = response.get("msg")
            data_block = response.get("data")
            if isinstance(data_block, list) and data_block:
                first = data_block[0]
                if isinstance(first, dict):
                    raw_sub_code = first.get("sCode") or first.get("code")
                    sub_code = (
                        str(raw_sub_code).strip()
                        if raw_sub_code not in (None, "")
                        else None
                    )
                    message = first.get("sMsg") or first.get("msg") or message
        return code, sub_code, message

    def _response_indicates_insufficient_margin(self, response: Any) -> bool:
        """Check if an OKX response points to insufficient margin error codes."""
        code, sub_code, _ = self._extract_response_codes(response)
        for candidate in (code, sub_code):
            if candidate and (
                candidate in INSUFFICIENT_MARGIN_CODES
                or candidate in ORDER_INSUFFICIENT_MARGIN_CODES
            ):
                return True
        return False

    def _estimate_isolated_margin_requirement(
        self,
        *,
        size: float | None,
        price: float | None,
        min_leverage: float | None,
        account_equity: float | None,
        max_position_pct: float | None,
        symbol_cap_pct: float | None,
        max_notional_usd: float | None,
        tier_initial_margin_ratio: float | None = None,
        tier_max_notional: float | None = None,
    ) -> float | None:
        """Estimate how much isolated margin the requested notional would consume."""
        size_value = self._extract_float(size)
        price_value = self._extract_float(price)
        if not size_value or size_value <= 0 or not price_value or price_value <= 0:
            return None
        leverage_floor = self._extract_float(min_leverage)
        if not leverage_floor or leverage_floor < 1.0:
            leverage_floor = 1.0
        requested_notional = size_value * price_value

        notional_caps: list[float] = []
        equity_value = self._extract_float(account_equity)
        if equity_value and equity_value > 0:
            for pct in (max_position_pct, symbol_cap_pct):
                pct_value = self._extract_float(pct)
                if pct_value and pct_value > 0:
                    notional_caps.append(equity_value * pct_value)
        if max_notional_usd:
            cap_value = self._extract_float(max_notional_usd)
            if cap_value:
                notional_caps.append(cap_value)
        tier_cap_value = self._extract_float(tier_max_notional)
        if tier_cap_value:
            notional_caps.append(tier_cap_value)
        if notional_caps:
            requested_notional = min(requested_notional, max(notional_caps))
        tier_imr = self._extract_float(tier_initial_margin_ratio)
        if tier_imr and tier_imr > 0:
            margin = requested_notional * tier_imr
        else:
            margin = requested_notional / leverage_floor
        buffer = max(price_value * 0.01, margin * 0.05, 10.0)
        return margin + buffer

    def _resolve_isolated_seed_limit(
        self,
        guardrails: dict[str, Any] | None,
        symbol: str,
        *,
        account_equity: float | None = None,
    ) -> float | None:
        """Resolve guardrail-configured isolated margin transfer caps for a symbol."""
        if not isinstance(guardrails, dict):
            return None
        symbol_key = self._normalize_symbol_key(symbol) or symbol
        overrides = guardrails.get("isolated_margin_symbol_seeds_usd")
        limit = None
        if isinstance(overrides, dict) and symbol_key:
            for candidate_key in {symbol_key, symbol}:
                if not candidate_key:
                    continue
                value = overrides.get(candidate_key)
                parsed = self._extract_float(value)
                if parsed and parsed > 0:
                    limit = parsed
                    break
        if limit is None:
            limit = self._extract_float(guardrails.get("isolated_margin_seed_usd"))
        global_cap = self._extract_float(guardrails.get("isolated_margin_max_transfer_usd"))
        if limit is None:
            limit = global_cap
        elif global_cap and global_cap > 0:
            limit = min(limit, global_cap)
        pct_limit: float | None = None
        pct_overrides = guardrails.get("isolated_margin_symbol_seed_pct")
        pct_value = None
        if isinstance(pct_overrides, dict) and symbol_key:
            for candidate_key in {symbol_key, symbol}:
                if not candidate_key:
                    continue
                pct_candidate = self._extract_float(pct_overrides.get(candidate_key))
                if pct_candidate and pct_candidate > 0:
                    pct_value = pct_candidate
                    break
        if pct_value is None:
            pct_value = self._extract_float(guardrails.get("isolated_margin_seed_pct"))
        if (
            pct_value
            and pct_value > 0
            and account_equity is not None
            and account_equity > 0
        ):
            pct_limit = account_equity * pct_value
        if pct_limit is not None:
            if limit is None:
                limit = pct_limit
            else:
                limit = min(limit, pct_limit)
        if limit is None or limit <= 0:
            return None
        return limit

    async def _fetch_funding_balance(self, currency: str) -> float | None:
        """Return the available balance for a currency in the funding wallet."""
        if not self._funding_api:
            return None
        try:
            response = await self._guarded_to_thread(
                self._funding_api_sem,
                self._funding_api.get_balances,
                currency,
            )
        except Exception as exc:  # pragma: no cover - network dependency
            self._emit_debug(f"Funding balance fetch failed for {currency}: {exc}")
            return None
        entries = self._safe_data(response)
        if not entries:
            return None
        target = (currency or "").upper()
        for entry in entries:
            if not isinstance(entry, dict):
                continue
            entry_currency = str(entry.get("ccy") or "").upper()
            if entry_currency != target:
                continue
            for key in ("availBal", "availEq", "cashBal", "bal", "available"):
                value = self._extract_float(entry.get(key))
                if value is not None:
                    return value
        return None

    async def _seed_isolated_margin_from_funding(
        self,
        *,
        symbol: str,
        quote_currency: str | None,
        required_gap: float,
        guardrails: dict[str, Any] | None,
        seed_limit: float | None = None,
        account_equity: float | None = None,
    ) -> dict[str, Any]:
        """Attempt to transfer collateral from funding to trading to fill isolated margin gaps."""
        seed_result = {
            "success": False,
            "needed": required_gap,
            "limit": seed_limit,
            "funding_available": None,
            "blocked_reason": None,
            "currency": (quote_currency or "").upper() if quote_currency else None,
        }
        if not self._funding_api:
            seed_result["blocked_reason"] = "funding_api_unavailable"
            return seed_result
        if not quote_currency or required_gap <= 0:
            seed_result["blocked_reason"] = "no_gap"
            return seed_result
        limit = seed_limit
        if limit is None:
            limit = self._resolve_isolated_seed_limit(
                guardrails,
                symbol,
                account_equity=account_equity,
            )
        seed_result["limit"] = limit
        if limit is None or limit <= 0:
            seed_result["blocked_reason"] = "no_limit_configured"
            return seed_result
        if required_gap - limit > 1e-6:
            seed_result["blocked_reason"] = "limit_exceeded"
            self._record_execution_feedback(
                symbol,
                "Auto-seed skipped: required transfer exceeds configured limit",
                level="warning",
                meta={
                    "needed_usd": required_gap,
                    "limit_usd": limit,
                },
            )
            self._emit_debug(
                f"Isolated auto-seed blocked for {symbol}: needed {required_gap:.4f} exceeds limit {limit:.4f}"
            )
            return seed_result
        currency = quote_currency.upper()
        funding_available = await self._fetch_funding_balance(currency)
        seed_result["funding_available"] = funding_available
        if funding_available is not None and funding_available + 1e-6 < required_gap:
            seed_result["blocked_reason"] = "funding_insufficient"
            self._record_execution_feedback(
                symbol,
                "Auto-seed skipped: funding balance insufficient",
                level="warning",
                meta={
                    "needed_usd": required_gap,
                    "available_funding": funding_available,
                },
            )
            self._emit_debug(
                f"Funding balance insufficient for {symbol}: need {required_gap:.4f} {currency}, have {funding_available:.4f}"
            )
            return seed_result
        formatted_amount = self._format_price(required_gap)
        sub_account = self._sub_account if self._sub_account_use_master else None
        try:
            response = await self._guarded_to_thread(
                self._funding_api_sem,
                self._funding_api.funds_transfer,
                ccy=currency,
                amt=formatted_amount,
                from_=FUNDING_ACCOUNT_TYPE,
                to=TRADING_ACCOUNT_TYPE,
                type="0",
                subAcct=sub_account or "",
            )
        except Exception as exc:  # pragma: no cover - network dependency
            seed_result["blocked_reason"] = "transfer_error"
            self._emit_debug(f"Funding transfer failed for {symbol}: {exc}")
            self._record_execution_feedback(
                symbol,
                "Auto-seed transfer failed",
                level="error",
                meta={"error": str(exc)},
            )
            return seed_result
        if not self._response_success(response):
            seed_result["blocked_reason"] = "transfer_rejected"
            code, sub_code, message = self._extract_response_codes(response)
            self._record_execution_feedback(
                symbol,
                "Auto-seed transfer rejected",
                level="error",
                meta={
                    "code": code,
                    "sCode": sub_code,
                    "message": message,
                },
            )
            self._emit_debug(
                f"Auto-seed transfer rejected for {symbol}: code={code} sCode={sub_code} detail={message or response}"
            )
            return seed_result
        self._emit_debug(
            f"Auto-seeded {formatted_amount} {currency} from funding to trading for {symbol}"
        )
        self._record_execution_feedback(
            symbol,
            f"Auto-seeded {formatted_amount} {currency} to restore isolated margin",
            level="info",
            meta={"currency": currency, "amount": formatted_amount},
        )
        seed_result["success"] = True
        return seed_result

    async def _ensure_isolated_margin_buffer(
        self,
        *,
        symbol: str,
        action: str,
        dual_side_mode: bool,
        trade_mode: str,
        pos_side: str | None = None,
        existing_side_size: float | None = None,
        min_leverage: float | None,
        size: float | None,
        last_price: float | None,
        quote_currency: str | None,
        available_margin_usd: float | None,
        account_equity: float | None,
        max_position_pct: float | None,
        symbol_cap_pct: float | None,
        max_notional_usd: float | None,
        guardrails: dict[str, Any] | None = None,
        min_size: float | None = None,
        tier_entries: list[dict[str, Any]] | None = None,
    ) -> tuple[dict[str, Any] | None, float | None]:
        """Top up isolated margin (auto-downsizing or seeding if needed) before placing an order."""
        if not self._account_api:
            return None, None

        quote_currency = str(
            quote_currency
            or self._quote_currency_from_symbol(symbol)
            or "USDT"
        ).upper()
        price_value = self._extract_float(last_price)

        def _compute_notional(quantity: float | None) -> float | None:
            if quantity is None or price_value is None:
                return None
            return quantity * price_value

        initial_size = self._extract_float(size)
        initial_notional = _compute_notional(initial_size)
        existing_side_value = self._extract_float(existing_side_size) or 0.0
        normalized_trade_mode = (trade_mode or "isolated").lower()
        tier_dataset: list[dict[str, Any]] = tier_entries or []
        if (
            not tier_dataset
            and price_value
            and price_value > 0
            and normalized_trade_mode == "isolated"
        ):
            tier_dataset = await self._get_position_tiers(symbol, trade_mode)

        adjusted_size: float | None = None
        current_size = initial_size
        current_margin = self._extract_float(available_margin_usd) or 0.0
        iteration = 0
        final_required_gap: float | None = None
        final_seed_limit: float | None = None
        final_guidance: dict[str, Any] | None = None

        while True:
            iteration += 1
            tier_metadata: dict[str, Any] | None = None
            tier_imr: float | None = None
            tier_max_leverage: float | None = None
            tier_max_notional: float | None = None
            if tier_dataset:
                # tiers + existing position in contracts, current_size in base tokens
                resulting_size = max(0.0, existing_side_value) + max(0.0, current_size or 0.0) / self._contract_value(symbol)
                tier_metadata = self._select_position_tier(tier_dataset, resulting_size)
                if tier_metadata:
                    tier_imr = self._extract_float(tier_metadata.get("imr"))
                    tier_max_leverage = self._extract_float(tier_metadata.get("maxLever"))
                    if (
                        (tier_imr is None or tier_imr <= 0)
                        and tier_max_leverage
                        and tier_max_leverage > 0
                    ):
                        tier_imr = 1.0 / tier_max_leverage
                    tier_max_size = self._extract_float(tier_metadata.get("maxSz"))
                    if (
                        tier_max_size
                        and tier_max_size > 0
                        and price_value
                        and price_value > 0
                    ):
                        tier_max_notional = tier_max_size * self._contract_value(symbol) * price_value
            amount = self._estimate_isolated_margin_requirement(
                size=current_size,
                price=last_price,
                min_leverage=min_leverage,
                account_equity=account_equity,
                max_position_pct=max_position_pct,
                symbol_cap_pct=symbol_cap_pct,
                max_notional_usd=max_notional_usd,
                tier_initial_margin_ratio=tier_imr,
                tier_max_notional=tier_max_notional,
            )
            if not amount or amount <= 0:
                return None, adjusted_size
            required_gap = amount - current_margin
            if required_gap <= 0:
                return None, adjusted_size
            seed_limit = (
                self._resolve_isolated_seed_limit(
                    guardrails,
                    symbol,
                    account_equity=account_equity,
                )
                if guardrails
                else None
            )
            margin_guidance_payload = {
                "quote_currency": quote_currency,
                "required_gap": required_gap,
                "seed_limit": seed_limit,
                "auto_seed_attempted": False,
                "auto_seed_configured": bool(seed_limit and seed_limit > 0),
                "price_reference": price_value,
                "requested_size": current_size,
                "requested_notional": _compute_notional(current_size),
                "initial_requested_size": initial_size,
                "initial_requested_notional": initial_notional,
                "current_margin": current_margin,
            }
            if tier_imr:
                margin_guidance_payload["tier_initial_margin_ratio"] = tier_imr
            if tier_max_leverage:
                margin_guidance_payload["tier_max_leverage"] = tier_max_leverage
            if tier_max_notional:
                margin_guidance_payload["tier_max_notional_usd"] = tier_max_notional
            self._set_margin_guidance(symbol, margin_guidance_payload)

            if (
                seed_limit is not None
                and seed_limit > 0
                and required_gap - seed_limit > 1e-6
            ):
                if not current_size or current_size <= 0:
                    self._record_execution_feedback(
                        symbol,
                        "Auto-seed skipped: required transfer exceeds configured limit",
                        level="warning",
                        meta={
                            "needed_usd": required_gap,
                            "limit_usd": seed_limit,
                        },
                    )
                    self._emit_debug(
                        f"Isolated auto-seed blocked for {symbol}: needed {required_gap:.4f} exceeds limit {seed_limit:.4f}"
                    )
                    return None, adjusted_size
                scale = max(min(seed_limit / required_gap, 1.0), 0.0)
                clipped_size = current_size * scale
                quantized = self._quantize_order_size(symbol, clipped_size) if clipped_size > 0 else None
                if quantized is None or quantized <= 0:
                    margin_guidance_payload.update({"blocked_reason": "limit_exceeded"})
                    self._set_margin_guidance(symbol, margin_guidance_payload)
                    self._record_execution_feedback(
                        symbol,
                        "Auto-seed skipped: required transfer exceeds configured limit",
                        level="warning",
                        meta={
                            "needed_usd": required_gap,
                            "limit_usd": seed_limit,
                            "auto_downsize_failed": True,
                        },
                    )
                    self._emit_debug(
                        f"Isolated auto-seed blocked for {symbol}: unable to downsize below lot size"
                    )
                    return None, adjusted_size
                if min_size and quantized < min_size:
                    margin_guidance_payload.update(
                        {
                            "blocked_reason": "limit_exceeded",
                            "auto_downsize_blocked": "min_size",
                        }
                    )
                    self._set_margin_guidance(symbol, margin_guidance_payload)
                    self._record_execution_feedback(
                        symbol,
                        "Auto-downsize blocked by instrument minimum size",
                        level="warning",
                        meta={
                            "min_size": min_size,
                            "target_size": quantized,
                            "limit_usd": seed_limit,
                        },
                    )
                    return None, adjusted_size
                if current_size and abs(quantized - current_size) <= max(1e-9, current_size * 1e-6):
                    self._emit_debug(
                        f"Auto-downsize for {symbol} stalled; quantized target ({quantized:.6f}) matches current size"
                    )
                    margin_guidance_payload.update({"blocked_reason": "limit_exceeded"})
                    self._set_margin_guidance(symbol, margin_guidance_payload)
                    return None, adjusted_size

                adjusted_size = quantized
                previous_notional = _compute_notional(current_size)
                target_notional = _compute_notional(quantized)
                notional_delta = (
                    previous_notional - target_notional
                    if previous_notional is not None and target_notional is not None
                    else None
                )
                downsized_payload = dict(margin_guidance_payload)
                downsized_payload.update(
                    {
                        "auto_downsize_active": True,
                        "auto_downsize_scale": scale,
                        "auto_downsize_previous_size": current_size,
                        "auto_downsize_target_size": quantized,
                        "auto_downsize_previous_notional": previous_notional,
                        "auto_downsize_target_notional": target_notional,
                        "auto_downsize_notional_delta": notional_delta,
                        "auto_downsize_required_gap": required_gap,
                        "auto_downsize_price": price_value,
                    }
                )
                self._set_margin_guidance(symbol, downsized_payload)
                self._record_execution_feedback(
                    symbol,
                    "Size clipped to fit isolated margin seed limit",
                    level="warning",
                    meta={
                        "previous_size": current_size,
                        "target_size": quantized,
                        "previous_notional": previous_notional,
                        "target_notional": target_notional,
                        "notional_delta": notional_delta,
                        "required_gap": required_gap,
                        "seed_limit": seed_limit,
                        "quote_currency": quote_currency,
                    },
                )
                current_size = quantized
                continue

            final_required_gap = required_gap
            final_seed_limit = seed_limit
            final_guidance = margin_guidance_payload
            break

        if final_required_gap is None:
            return None, adjusted_size

        required_gap = final_required_gap
        seed_limit = final_seed_limit
        margin_guidance_payload = final_guidance or {}

        pos_side_value = pos_side or ("long" if action == "BUY" else "short")
        if not dual_side_mode:
            pos_side_value = "net"
        formatted_amount = self._format_price(required_gap)
        sub_account = self._sub_account if self._sub_account_use_master else None

        async def _call_adjustment() -> Any | None:
            try:
                return await self._guarded_to_thread(
                    self._account_api_sem,
                    self._account_api.adjust_isolated_margin,
                    symbol,
                    pos_side_value,
                    formatted_amount,
                    type="add",
                    subAcct=sub_account,
                )
            except Exception as exc:  # pragma: no cover - network dependency
                self._emit_debug(f"Isolated margin top-up failed for {symbol}: {exc}")
                self._record_execution_feedback(
                    symbol,
                    "Failed to add isolated margin",
                    level="error",
                    meta={"error": str(exc)},
                )
                return None

        response = await _call_adjustment()
        if response is None:
            return None, adjusted_size
        if not self._response_success(response):
            if guardrails and self._response_indicates_insufficient_margin(response):
                seed_result = await self._seed_isolated_margin_from_funding(
                    symbol=symbol,
                    quote_currency=quote_currency,
                    required_gap=required_gap,
                    guardrails=guardrails,
                    seed_limit=seed_limit,
                    account_equity=account_equity,
                )
                updated_guidance = dict(margin_guidance_payload)
                updated_guidance.update(
                    {
                        "auto_seed_attempted": True,
                        "auto_seed_success": bool(seed_result.get("success")),
                        "funding_available": seed_result.get("funding_available"),
                        "blocked_reason": seed_result.get("blocked_reason"),
                        "seed_limit": seed_result.get("limit", seed_limit),
                    }
                )
                self._set_margin_guidance(symbol, updated_guidance)
                if seed_result.get("success"):
                    response = await _call_adjustment()
                    if response is None:
                        return None, adjusted_size
                    if not self._response_success(response):
                        self._emit_debug(
                            f"Isolated margin retry rejected for {symbol} after auto-seed: {response}"
                        )
                        self._record_execution_feedback(
                            symbol,
                            "Isolated margin top-up rejected",
                            level="error",
                            meta={"response": response},
                        )
                        return None, adjusted_size
                else:
                    self._emit_debug(
                        f"Isolated margin top-up rejected for {symbol}: {response}"
                    )
                    self._record_execution_feedback(
                        symbol,
                        "Isolated margin top-up rejected",
                        level="error",
                        meta={"response": response},
                    )
                    return None, adjusted_size
            else:
                self._emit_debug(f"Isolated margin top-up rejected for {symbol}: {response}")
                self._record_execution_feedback(
                    symbol,
                    "Isolated margin top-up rejected",
                    level="error",
                    meta={"response": response},
                )
                return None, adjusted_size
        label = quote_currency or "margin"
        self._record_execution_feedback(
            symbol,
            f"Allocated {formatted_amount} {label} to isolated wallet",
            level="info",
            meta={"amount": formatted_amount, "pos_side": pos_side},
        )
        refreshed = await self._fetch_account_balance()
        if refreshed:
            self._refresh_execution_limits_from_account(refreshed)
        return refreshed, adjusted_size

    def _refresh_execution_limits_from_account(self, account_payload: dict[str, Any] | None) -> None:
        """Update per-symbol execution caps based on the latest account snapshot."""
        if not isinstance(account_payload, dict):
            return
        available_margin_usd = self._extract_float(account_payload.get("available_eq_usd"))
        account_equity_usd = self._extract_float(
            account_payload.get("total_eq_usd")
            or account_payload.get("total_equity")
            or account_payload.get("total_account_value")
        )
        balances = account_payload.get("available_balances")
        if not isinstance(balances, dict):
            balances = {}
        if (
            available_margin_usd is None
            and account_equity_usd is None
            and not balances
        ):
            return

        for symbol in self.symbols:
            quote_currency = self._quote_currency_from_symbol(symbol)
            quote_available_usd = None
            quote_cash_usd = None
            if quote_currency and balances:
                quote_meta = balances.get(quote_currency)
                if isinstance(quote_meta, dict):
                    quote_available_usd = self._extract_float(
                        quote_meta.get("available_usd")
                        or quote_meta.get("equity_usd")
                    )
                    if quote_available_usd is None and quote_currency in STABLE_CURRENCIES:
                        quote_available_usd = self._extract_float(quote_meta.get("available"))
                    quote_cash = self._extract_float(quote_meta.get("cash"))
                    if quote_cash is not None:
                        if quote_currency in STABLE_CURRENCIES:
                            quote_cash_usd = quote_cash
                        else:
                            last_px = self._extract_float(
                                (self._latest_ticker.get(symbol) or {}).get("last")
                            )
                            if last_px:
                                quote_cash_usd = quote_cash * last_px

            effective_margin = available_margin_usd
            for candidate in (quote_cash_usd, quote_available_usd):
                if candidate is None:
                    continue
                if effective_margin is None or candidate > effective_margin:
                    effective_margin = candidate

            if (
                effective_margin is None
                and account_equity_usd is None
                and quote_available_usd is None
                and quote_cash_usd is None
            ):
                continue

            self._record_execution_limits(
                symbol,
                available_margin_usd=effective_margin,
                account_equity_usd=account_equity_usd,
                quote_currency=quote_currency,
                quote_available_usd=quote_available_usd,
                quote_cash_usd=quote_cash_usd,
                max_leverage=None,
                max_notional_usd=None,
                source="balance-snapshot",
            )

    @staticmethod
    def _prune_trade_history(history: Deque[float], now: float, window: int) -> None:
        """Drop stale trade timestamps so guardrail windows stay bounded."""
        cutoff = max(60, window or 3600)
        while history and now - history[0] > cutoff:
            history.popleft()

    def _detect_position_side(self, positions: list[dict[str, Any]], symbol: str) -> str:
        """Return LONG/SHORT/FLAT by inspecting current OKX positions for the symbol."""
        if not positions:
            return "FLAT"
        target = symbol.upper()
        for pos in positions:
            if not isinstance(pos, dict):
                continue
            pos_symbol = str(pos.get("instId") or pos.get("symbol") or "").upper()
            if pos_symbol != target:
                continue
            size = self._extract_float(
                pos.get("size") or pos.get("pos") or pos.get("posQty") or pos.get("position")
            )
            if not size:
                continue
            raw_side = pos.get("posSide") or pos.get("side")
            if isinstance(raw_side, str):
                side = raw_side.upper()
            else:
                side = "LONG" if size > 0 else "SHORT"
            if side not in {"LONG", "SHORT"}:
                side = "LONG" if size > 0 else "SHORT"
            return side
        return "FLAT"

    @staticmethod
    def _transition_allowed(current_side: str, action: str) -> bool:
        """Enforce basic position transition rules for alignment guardrails."""
        if action == "HOLD":
            return True
        if current_side == "FLAT":
            return True
        if current_side == "LONG":
            return action == "SELL"
        if current_side == "SHORT":
            return action == "BUY"
        return True

    @staticmethod
    def _normalize_confidence(value: Any) -> float:
        """Clamp arbitrary confidence inputs into the [0,1] range with sane defaults."""
        try:
            confidence = float(value)
        except (TypeError, ValueError):
            return 0.5
        if math.isnan(confidence):
            return 0.5
        if confidence < 0:
            return 0.0
        if confidence > 1:
            return 1.0
        return confidence

    @staticmethod
    def _compute_leverage_adjusted_size(
        *,
        size_hint: float | None,
        account_equity: float | None,
        last_price: float | None,
        min_leverage: float,
        max_leverage: float,
        confidence: float,
        confidence_gate: float | None = None,
    ) -> float | None:
        """Scale desired size toward leverage bounds using confidence-driven interpolation."""
        size_hint_value = size_hint if size_hint and size_hint > 0 else None
        equity = account_equity if account_equity and account_equity > 0 else None
        price = last_price if last_price and last_price > 0 else None
        if equity is None or price is None:
            return size_hint_value
        min_lev = max(0.0, float(min_leverage))
        max_lev = max(min_lev, float(max_leverage) if max_leverage > 0 else (min_lev or 1.0))
        if max_lev <= 0:
            max_lev = 1.0
        if min_lev > max_lev:
            min_lev, max_lev = max_lev, min_lev
        try:
            normalized_conf = float(confidence)
        except (TypeError, ValueError):
            normalized_conf = 0.5
        if math.isnan(normalized_conf):
            normalized_conf = 0.5
        normalized_conf = min(max(normalized_conf, 0.0), 1.0)
        gate_value: float | None = None
        if confidence_gate is not None and not math.isnan(confidence_gate):
            gate_value = min(max(float(confidence_gate), 0.0), 1.0)
        if gate_value is not None:
            if gate_value >= 1.0:
                confidence_factor = 1.0 if normalized_conf >= 1.0 else 0.0
            elif normalized_conf <= gate_value:
                confidence_factor = 0.0
            else:
                confidence_factor = (normalized_conf - gate_value) / (1.0 - gate_value)
        else:
            confidence_factor = normalized_conf
        span = max_lev - min_lev
        if span <= 0:
            target_leverage = max_lev
        else:
            target_leverage = min_lev + span * confidence_factor
        target_leverage = max(min_lev, min(max_lev, target_leverage))
        if target_leverage <= 0:
            target_leverage = max(max_lev, 1.0)
        allow_upscale = (
            gate_value is None
            or normalized_conf >= gate_value
        )
        if size_hint_value:
            implied = (size_hint_value * price) / equity
            if implied > 0:
                adjusted = size_hint_value * (target_leverage / implied)
                if adjusted > size_hint_value and not allow_upscale:
                    return size_hint_value
                if adjusted > 0:
                    return adjusted
        notional = equity * target_leverage
        size_from_target = notional / price if price else None
        if size_from_target and size_from_target > 0:
            return size_from_target
        return size_hint_value

    async def handle_llm_decision(
        self,
        decision: dict[str, Any],
        context: dict[str, Any] | None = None,
    ) -> bool:
        """Apply guardrails, size calculations, and OKX submission for an LLM-issued action."""
        if not decision:
            return False
        context = context or {}
        action = (decision.get("action") or "HOLD").upper()
        if action not in {"BUY", "SELL", "HOLD"}:
            self._emit_debug(f"Ignoring unsupported action {action}")
            return False
        symbol = str(context.get("symbol") or decision.get("symbol") or self.symbol).upper()
        symbol_parts = symbol.split("-")
        quote_currency = symbol_parts[1].upper() if len(symbol_parts) >= 2 else None
        # OKX ctVal: how many base-token units constitute one *contract*.
        # raw_size throughout this function is kept in base-token units so that
        # `raw_size × last_price` always gives the correct USD notional.
        # The final conversion to OKX `sz` (contracts) happens just before _submit_order.
        ct_val = self._contract_value(symbol)
        guardrails = context.get("guardrails") or {}
        risk_locks_block = context.get("risk_locks") or {}
        daily_loss_state = risk_locks_block.get("daily_loss") if isinstance(risk_locks_block, dict) else None
        if isinstance(daily_loss_state, dict) and daily_loss_state.get("active"):
            drop_pct = daily_loss_state.get("change_pct")
            threshold_pct = daily_loss_state.get("threshold_pct")
            drop_label = f"{drop_pct * 100:.2f}%" if isinstance(drop_pct, (int, float)) else "configured"
            limit_label = f"{threshold_pct * 100:.2f}%" if isinstance(threshold_pct, (int, float)) else "limit"
            self._emit_debug(
                f"Daily loss guard active; skipping {action} for {symbol} (drop {drop_label} vs {limit_label})"
            )
            self._record_execution_feedback(
                symbol,
                "Daily loss limit active; execution blocked",
                level="warning",
                meta={
                    "change_pct": drop_pct,
                    "threshold_pct": threshold_pct,
                    "window_hours": daily_loss_state.get("window_hours"),
                },
            )
            return False
        # Conviction floor — hard-block BUY/SELL if LLM confidence is below threshold.
        # Repurposes min_leverage_confidence_gate as a door-closing guardrail on ALL
        # execution paths (not just the legacy leverage-scaling path).
        conviction_floor = min(
            max(self._extract_float(guardrails.get("min_leverage_confidence_gate")) or 0.5, 0.0),
            1.0,
        )
        _early_confidence = self._normalize_confidence(decision.get("confidence"))
        if action in {"BUY", "SELL"} and _early_confidence < conviction_floor:
            self._emit_debug(
                f"{symbol} conviction {_early_confidence:.2f} below floor {conviction_floor:.2f}; blocking {action}"
            )
            self._record_execution_feedback(
                symbol,
                f"Conviction {_early_confidence:.2f} below floor {conviction_floor:.2f}; trade blocked",
                level="warning",
                meta={"confidence": _early_confidence, "conviction_floor": conviction_floor},
            )
            return False
        cooldown_seconds = int(
            self._extract_float(
                guardrails.get("min_hold_seconds") or guardrails.get("cooldown_seconds")
            )
            or self._poll_interval
        )
        trade_limit = int(self._extract_float(guardrails.get("max_trades_per_hour")) or 0)
        trade_window = int(self._extract_float(guardrails.get("trade_window_seconds")) or 3600)
        require_alignment = bool(guardrails.get("require_position_alignment", True))
        wait_for_tp_sl = guardrails.get("wait_for_tp_sl")
        require_protection = bool(guardrails.get("require_protection", False))
        if wait_for_tp_sl is None:
            wait_for_tp_sl = self._wait_for_tp_sl
        else:
            wait_for_tp_sl = bool(wait_for_tp_sl)
        flip_llm_decision = guardrails.get("flip_llm_decision")
        if flip_llm_decision is None:
            flip_llm_decision = self._flip_llm_decision
        else:
            flip_llm_decision = bool(flip_llm_decision)
        cooldown_seconds = max(0, cooldown_seconds)
        trade_limit = max(0, trade_limit)
        trade_window = max(60, trade_window)

        snapshot_positions: list[dict[str, Any]] = []
        if self.state_service:
            try:
                latest_snapshot = await self.state_service.get_market_snapshot()
            except Exception as exc:  # pragma: no cover - redis dependency
                logger.debug("Guardrail snapshot fetch failed: %s", exc)
                latest_snapshot = None
            if latest_snapshot:
                snapshot_positions = latest_snapshot.get("positions") or []

        # Prefer the live Redis snapshot positions over the (potentially stale)
        # context positions.  With slow models (e.g. Gemma 4 31B taking ~10 min),
        # the context was assembled before the LLM call and a position can be
        # closed in the interim.  Using stale context positions would cause
        # current_side to show an already-closed side, resulting in reduce_only=True
        # being set and OKX rejecting the order with 51169.
        positions = snapshot_positions or context.get("positions") or []
        if not positions:
            try:
                positions = await self._fetch_positions()
            except Exception as exc:  # pragma: no cover - network fallback
                self._emit_debug(f"Position fetch failed for {symbol}: {exc}")
                positions = []
        market_block = context.get("market") or {}
        last_price = self._extract_float(
            market_block.get("last_price")
            or market_block.get("last")
            or market_block.get("price")
        )
        if last_price is None:
            last_price = self._extract_float(decision.get("last_price"))
        if last_price is None:
            last_price = self._extract_float(
                (self._latest_ticker.get(symbol) or {}).get("last")
            )
        # Never flip Launcher-originated decisions: the Launcher already chose
        # the direction based on its own signal; flipping it would contradict that.
        _is_launcher_decision = str(decision.get("_decision_origin") or "").lower() == "launcher"
        if flip_llm_decision and not _is_launcher_decision and action in {"BUY", "SELL"}:
            action = "SELL" if action == "BUY" else "BUY"
            decision = dict(decision)
            orig_tp = self._extract_float(decision.get("take_profit"))
            orig_sl = self._extract_float(decision.get("stop_loss"))
            if last_price and last_price > 0 and (orig_tp or orig_sl):
                # Mirror each level through the current price so that
                # the absolute distance — and therefore R:R — is preserved.
                # new_level = 2 * price - original_level
                decision["take_profit"] = (
                    round(2 * last_price - orig_tp, 10) if orig_tp else None
                )
                decision["stop_loss"] = (
                    round(2 * last_price - orig_sl, 10) if orig_sl else None
                )
                self._emit_debug(
                    f"Flip-LLM-decision applied: flipped to {action}; "
                    f"TP {orig_tp} -> {decision['take_profit']}, "
                    f"SL {orig_sl} -> {decision['stop_loss']} "
                    f"(mirrored around {last_price})"
                )
            else:
                # No price available – fall back to raw swap and warn.
                decision["take_profit"], decision["stop_loss"] = orig_sl, orig_tp
                self._emit_debug(
                    f"Flip-LLM-decision applied: flipped to {action}; "
                    f"TP/SL raw-swapped (no reference price available)"
                )
        price_hints: dict[str, float] = {}
        if last_price and last_price > 0:
            price_hints[symbol] = last_price
        account_block = context.get("account")
        if not isinstance(account_block, dict):
            account_block = {}
        account_equity = self._extract_float(
            account_block.get("account_equity")
            or account_block.get("total_eq_usd")
            or account_block.get("total_equity")
            or account_block.get("total_account_value")
        )
        current_side = self._detect_position_side(positions, symbol)
        # Detect hedge/dual-side mode from ANY position in the account, not
        # just the target symbol.  When opening a brand-new position (bootstrap)
        # there are no existing entries for this symbol, so a symbol-specific
        # check always returns False — even on hedge-mode accounts.
        dual_side_mode = False
        for pos in positions:
            if not isinstance(pos, dict):
                continue
            if pos.get("posSide") in {"long", "short"}:
                dual_side_mode = True
                break
        side_sizes = self._position_side_sizes(positions, symbol)
        desired_pos_side = "long" if action == "BUY" else "short"
        if not dual_side_mode:
            desired_pos_side = "net"
        open_position_notional = self._compute_open_position_notional(positions, price_hints=price_hints)
        available_equity_for_trade = None
        if (
            account_equity is not None
            and account_equity > 0
            and open_position_notional is not None
        ):
            available_equity_for_trade = max(account_equity - open_position_notional, 0.0)
        self._merge_margin_guidance(
            symbol,
            {
                "account_equity": account_equity,
                "open_position_notional": open_position_notional,
                "equity_available_for_trade": available_equity_for_trade,
            },
        )
        now = time.time()
        _origin_label = "Launcher" if str(decision.get("_decision_origin") or "").lower() == "launcher" else "LLM"
        summary = (
            f"{_origin_label} decision {action} "
            f"notional_usd={decision.get('notional_usd', decision.get('position_size', '--'))} "
            f"conf={decision.get('confidence', '--')} symbol={symbol}"
        )

        if action == "HOLD":
            self._decision_state[symbol] = {"action": action, "timestamp": now}
            self._emit_debug(summary)
            return False

        # Launcher same-symbol guard (execution-time re-check).  A launcher
        # decision is always an entry; if the symbol already has a position or
        # another launcher strategy holds it, the order below would become a
        # reduce_only close of that position.  Block instead.
        if _is_launcher_decision and action in {"BUY", "SELL"}:
            _conflict = self._launcher_symbol_conflict(
                symbol, decision.get("_strategy_name"), positions
            )
            if _conflict:
                self._emit_debug(
                    f"Launcher entry blocked for {symbol} "
                    f"[{decision.get('_strategy_name')}] {action}: {_conflict}"
                )
                self._record_execution_feedback(
                    symbol,
                    f"Blocked: launcher entry {action} — {_conflict}",
                    level="warning",
                    meta={
                        "guardrail": "launcher_symbol_conflict",
                        "strategy": decision.get("_strategy_name"),
                        "current_side": current_side,
                        "action": action,
                    },
                )
                return False

        # ── Launcher LLM filter (llm_with_filter mode) ───────────────────────
        _gov = self._launcher_config
        if str(_gov.get("mode") or "disabled").lower() == "llm_with_filter":
            _all_signals = self._launcher_evaluate_signals(symbol)
            llm_direction = "buy" if action == "BUY" else "sell"
            # Check if any strategy agrees with the LLM direction
            _agreeing = [s for s in _all_signals if s.direction == llm_direction]
            if not _agreeing:
                # Distinguish: no data vs neutral vs conflicting.
                _snap = self._last_full_snapshot
                _sym_indicators = (
                    ((_snap.get("market_data") or {}).get(symbol) or {}).get("indicators") or {}
                    if _snap else {}
                )
                _rsi = self._extract_float(_sym_indicators.get("rsi"))
                if _snap is None or _rsi is None:
                    veto_detail = "no indicator data available"
                elif not _all_signals:
                    veto_detail = f"indicators neutral (RSI={_rsi:.1f}), no directional alignment"
                else:
                    _dirs = [s.direction for s in _all_signals]
                    veto_detail = f"conflicting strategy signals={_dirs!r}"
                veto_reason = (
                    f"Launcher vetoed LLM {action} for {symbol}: {veto_detail}"
                )
                self._emit_debug(veto_reason)
                self._record_execution_feedback(
                    symbol,
                    veto_reason,
                    level="warning",
                    meta={"action": action, "launcher_signals": [s.direction for s in _all_signals]},
                )
                return False
            # Launcher agrees — amend trade with the first agreeing strategy's TP/SL.
            _agreeing_signal = _agreeing[0]
            _strat_cfg = (_gov.get("strategies") or {}).get(_agreeing_signal.strategy_name) or {}
            gov_tp_pct = _agreeing_signal.tp_pct if _agreeing_signal.tp_pct is not None else self._extract_float(_strat_cfg.get("tp_pct", _gov.get("tp_pct")))
            gov_sl_pct = _agreeing_signal.sl_pct if _agreeing_signal.sl_pct is not None else self._extract_float(_strat_cfg.get("sl_pct", _gov.get("sl_pct")))
            gov_notional = self._extract_float(_gov.get("notional_usd"))
            _amended: list[str] = []
            if gov_notional and gov_notional > 0:
                decision = dict(decision)
                decision["notional_usd"] = gov_notional
                _amended.append(f"notional_usd={gov_notional}")
            if last_price and last_price > 0 and (gov_tp_pct or gov_sl_pct):
                decision = dict(decision)
                if gov_tp_pct and gov_tp_pct > 0:
                    tp_val = last_price * (1 + gov_tp_pct / 100.0) if action == "BUY" else last_price * (1 - gov_tp_pct / 100.0)
                    decision["take_profit"] = tp_val
                    _amended.append(f"take_profit={tp_val:.4f}")
                if gov_sl_pct and gov_sl_pct > 0:
                    sl_val = last_price * (1 - gov_sl_pct / 100.0) if action == "BUY" else last_price * (1 + gov_sl_pct / 100.0)
                    decision["stop_loss"] = sl_val
                    _amended.append(f"stop_loss={sl_val:.4f}")
            if _amended:
                self._emit_debug(
                    f"Launcher approved LLM {action} for {symbol}; amended: {', '.join(_amended)}"
                )
            else:
                self._emit_debug(f"Launcher approved LLM {action} for {symbol} (no amendments)")

        # ── CVD / Order-Flow Guard ────────────────────────────────────────────
        # Implements spec section 3: Order Flow & Heatmap Integration.
        # Validates that CVD momentum (slope of the recent cvd_series) agrees
        # with the LLM's intended direction.  Neutral CVD is never a blocker;
        # only a clear conflict (bearish CVD + BUY, or bullish CVD + SELL) vetoes.
        _cvd_cfg = guardrails.get("cvd_guard") or {}
        if _cvd_cfg.get("enabled") and action in ("BUY", "SELL"):
            _cvd_lookback = max(2, int(self._extract_float(_cvd_cfg.get("lookback")) or 10))
            _cvd_min_slope = self._extract_float(_cvd_cfg.get("min_slope_pct")) or 0.0
            _snap_cvd = self._last_full_snapshot
            _cvd_series = (
                ((_snap_cvd.get("market_data") or {}).get(symbol) or {})
                .get("custom_metrics", {})
                .get("cvd_series")
                if _snap_cvd
                else None
            )
            if isinstance(_cvd_series, list) and len(_cvd_series) >= 2:
                _window = _cvd_series[-_cvd_lookback:]
                _cvd_first, _cvd_last = _window[0], _window[-1]
                _denom = max(abs(_cvd_first), 1.0)
                _slope_pct = (_cvd_last - _cvd_first) / _denom * 100.0
                if _slope_pct > _cvd_min_slope:
                    _cvd_trend = "bullish"
                elif _slope_pct < -_cvd_min_slope:
                    _cvd_trend = "bearish"
                else:
                    _cvd_trend = "neutral"
                _cvd_conflict = (
                    (action == "BUY" and _cvd_trend == "bearish")
                    or (action == "SELL" and _cvd_trend == "bullish")
                )
                if _cvd_conflict:
                    _cvd_reason = (
                        f"CVD guard vetoed {action} for {symbol}: "
                        f"cvd_trend={_cvd_trend} (slope={_slope_pct:+.1f}% over "
                        f"{len(_window)} bars) conflicts with LLM direction"
                    )
                    self._emit_debug(_cvd_reason)
                    self._record_execution_feedback(
                        symbol,
                        _cvd_reason,
                        level="warning",
                        meta={
                            "action": action,
                            "cvd_trend": _cvd_trend,
                            "cvd_slope_pct": round(_slope_pct, 2),
                        },
                    )
                    return False
                else:
                    self._emit_debug(
                        f"{symbol} CVD guard: trend={_cvd_trend} slope={_slope_pct:+.1f}% "
                        f"— aligned with {action}; proceeding"
                    )
            else:
                self._emit_debug(
                    f"{symbol} CVD guard: insufficient CVD data "
                    f"(series len={len(_cvd_series) if isinstance(_cvd_series, list) else 'none'}); skipping"
                )

        # ── Order-Book Wall Guard ─────────────────────────────────────────────
        # Implements spec section 3 (Heatmap / limit-order wall detection).
        # Scans the L2 order book for abnormally large resting orders on the
        # *opposing* side within a configurable % of the current price.
        # A dominant wall nearby = price barrier the trade must punch through;
        # vetoes until the wall is consumed or price moves away from it.
        _ob_cfg = guardrails.get("ob_wall_guard") or {}
        if _ob_cfg.get("enabled") and action in ("BUY", "SELL") and last_price and last_price > 0:
            _ob_proximity_pct = self._extract_float(_ob_cfg.get("proximity_pct")) or 1.0
            _ob_wall_ratio    = self._extract_float(_ob_cfg.get("wall_ratio"))    or 3.0
            _snap_ob = self._last_full_snapshot
            _ob_book = (
                ((_snap_ob.get("market_data") or {}).get(symbol) or {})
                .get("order_book", {})
                if _snap_ob
                else {}
            )
            # For BUY we check the ask side (sell walls above price).
            # For SELL we check the bid side (buy walls below price).
            if action == "BUY":
                _ob_levels = _ob_book.get("asks") or []  # [[price, size], ...]
                _ob_nearby = [
                    s for p, s in _ob_levels
                    if last_price <= p <= last_price * (1 + _ob_proximity_pct / 100.0)
                ]
            else:
                _ob_levels = _ob_book.get("bids") or []  # [[price, size], ...]
                _ob_nearby = [
                    s for p, s in _ob_levels
                    if last_price * (1 - _ob_proximity_pct / 100.0) <= p <= last_price
                ]
            if _ob_levels and _ob_nearby:
                _ob_avg_size = sum(s for _, s in _ob_levels) / len(_ob_levels)
                _ob_wall_size = max(_ob_nearby)
                if _ob_avg_size > 0 and _ob_wall_size >= _ob_wall_ratio * _ob_avg_size:
                    _ob_reason = (
                        f"OB wall guard vetoed {action} for {symbol}: "
                        f"opposing wall size={_ob_wall_size:.2f} "
                        f"({_ob_wall_size / _ob_avg_size:.1f}x avg={_ob_avg_size:.2f}) "
                        f"within {_ob_proximity_pct}% of price={last_price}"
                    )
                    self._emit_debug(_ob_reason)
                    self._record_execution_feedback(
                        symbol,
                        _ob_reason,
                        level="warning",
                        meta={
                            "action": action,
                            "wall_size": _ob_wall_size,
                            "avg_level_size": round(_ob_avg_size, 4),
                            "wall_ratio": round(_ob_wall_size / _ob_avg_size, 2),
                        },
                    )
                    return False
                else:
                    self._emit_debug(
                        f"{symbol} OB wall guard: no dominant wall within {_ob_proximity_pct}% "
                        f"(max_nearby={_ob_wall_size:.2f}, avg={_ob_avg_size:.2f}); proceeding"
                    )
            else:
                self._emit_debug(
                    f"{symbol} OB wall guard: no {('ask' if action == 'BUY' else 'bid')} levels "
                    f"within {_ob_proximity_pct}% of price; skipping"
                )

        if wait_for_tp_sl and current_side in {"LONG", "SHORT"}:
            closing_action = (
                (current_side == "LONG" and action == "SELL")
                or (current_side == "SHORT" and action == "BUY")
            )
            if closing_action:
                symbol_key = symbol.upper()
                protection_meta = self._position_protection.get(symbol_key)
                has_protection = False
                if protection_meta and protection_meta.get("synced"):
                    tp_value = self._extract_float(protection_meta.get("take_profit"))
                    sl_value = self._extract_float(protection_meta.get("stop_loss"))
                    has_protection = bool(
                        (tp_value is not None and tp_value > 0)
                        or (sl_value is not None and sl_value > 0)
                    )
                if has_protection:
                    self._emit_debug(
                        f"Wait-for-TP/SL guard blocked {action} for {symbol}: protection active"
                    )
                    self._record_execution_feedback(
                        symbol,
                        f"Blocked: wait-for-TP/SL guard active; existing protection prevents {action}",
                        level="warning",
                        meta={"current_side": current_side, "action": action},
                    )
                    return False

        if require_alignment and not self._transition_allowed(current_side, action):
            self._emit_debug(
                f"Guardrail blocked {action} for {symbol}: current side={current_side}"
            )
            self._decision_state[symbol] = {"action": current_side, "timestamp": now}
            self._record_execution_feedback(
                symbol,
                f"Blocked by position-alignment guardrail: {action} not allowed while {current_side}",
                level="warning",
                meta={"current_side": current_side, "action": action},
            )
            return False

        last_decision = self._decision_state.get(symbol)
        if cooldown_seconds > 0 and last_decision:
            last_ts = last_decision.get("timestamp")
            if isinstance(last_ts, (int, float)) and now - float(last_ts) < cooldown_seconds:
                remaining = cooldown_seconds - (now - float(last_ts))
                self._emit_debug(
                    f"Guardrail cooldown active for {symbol}; skipping {action} ({remaining:.0f}s left)"
                )
                self._record_execution_feedback(
                    symbol,
                    f"Blocked by cooldown guardrail: {action} requires {cooldown_seconds}s between trades ({remaining:.0f}s remaining)",
                    level="warning",
                    meta={"cooldown_seconds": cooldown_seconds, "remaining_seconds": remaining, "action": action},
                )
                return False

        history = self._recent_trades.setdefault(symbol, deque())
        self._prune_trade_history(history, now, trade_window)
        if trade_limit > 0 and len(history) >= trade_limit:
            self._emit_debug(
                f"Guardrail trade limit hit for {symbol}; skipping {action}"
            )
            self._record_execution_feedback(
                symbol,
                f"Blocked by trade-rate guardrail: {action} exceeds {trade_limit} trades per {trade_window}s window",
                level="warning",
                meta={"trade_limit": trade_limit, "trade_window_seconds": trade_window, "action": action},
            )
            return False

        history.append(now)
        self._decision_state[symbol] = {"action": action, "timestamp": now}
        self._emit_debug(summary)

        execution_cfg = context.get("execution") or {}
        execution_enabled = bool(execution_cfg.get("enabled"))
        if not execution_enabled:
            self._emit_debug(f"Execution disabled for {symbol}; skipping OKX order")
            self._record_execution_feedback(
                symbol,
                f"Execution is disabled — {action} decision recorded but no order placed (enable execution in CFG)",
                level="warning",
                meta={"action": action},
            )
            return False
        if not self._trade_api:
            self._emit_debug("Trade API unavailable; cannot execute decision")
            self._record_execution_feedback(
                symbol,
                "Trade API unavailable; cannot place order (check OKX API credentials)",
                level="error",
                meta={"action": action},
            )
            return False
        instrument_spec = self._instrument_specs.get((symbol or "").upper()) or {}
        execution_trade_mode = execution_cfg.get("trade_mode") or "isolated"
        trade_mode = str(execution_trade_mode).lower()
        if trade_mode not in {"isolated", "cross"}:
            self._emit_debug(
                f"Invalid trade_mode '{execution_trade_mode}' provided; forcing isolated"
            )
            trade_mode = "isolated"
        isolated_mode = trade_mode == "isolated"
        order_type = str(execution_cfg.get("order_type") or "market").lower()
        min_size = self._extract_float(execution_cfg.get("min_size"))
        if min_size is None:
            min_size = self._extract_float(
                instrument_spec.get("min_size")
                or instrument_spec.get("lot_size")
            )
        if min_size is None:
            min_size = 0.0
        base_max_pct = self._extract_float(guardrails.get("max_position_pct"))
        symbol_caps = guardrails.get("symbol_position_caps")
        if not isinstance(symbol_caps, dict):
            symbol_caps = {}
        symbol_cap_pct: float | None = None
        if isinstance(symbol_caps, dict):
            symbol_cap_pct = self._extract_float(
                symbol_caps.get(symbol)
                or symbol_caps.get(symbol.upper())
            )
        effective_max_pct = None
        for candidate in (base_max_pct, symbol_cap_pct):
            if candidate and candidate > 0:
                effective_max_pct = candidate if effective_max_pct is None else min(effective_max_pct, candidate)
        if effective_max_pct is None:
            effective_max_pct = base_max_pct
        guardrail_notional_cap = None
        leverage_override_reason: str | None = None
        min_leverage = self._extract_float(guardrails.get("min_leverage"))
        max_leverage = self._extract_float(guardrails.get("max_leverage"))
        if min_leverage is None:
            min_leverage = 0.0
        if max_leverage is None or max_leverage <= 0:
            max_leverage = max(min_leverage or 0.0, 1.0)
        if max_leverage < min_leverage:
            min_leverage, max_leverage = max_leverage, min_leverage
        # Per-strategy leverage + margin sizing (wick_rejection plan §3.4).
        # Resolved (and clamped) in launcher_tp_sl; re-clamped here in case
        # the guardrails changed between build and execution.  Sizing becomes
        # margin × leverage, independent of llm_notional_mode.
        _strategy_leverage: float | None = None
        _strategy_margin: float | None = None
        if _is_launcher_decision:
            _lev_req = self._extract_float(decision.get("_leverage_override"))
            _margin_req = self._extract_float(decision.get("_margin_usd"))
            if _lev_req and _lev_req > 0 and _margin_req and _margin_req > 0:
                _strategy_leverage = max(min(_lev_req, max_leverage), min_leverage, 1.0)
                if abs(_strategy_leverage - _lev_req) > 1e-9:
                    self._emit_debug(
                        f"{symbol} strategy leverage {_lev_req:g}x clamped to "
                        f"{_strategy_leverage:g}x by guardrails (margin kept)"
                    )
                _strategy_margin = _margin_req
                leverage_override_reason = f"strategy leverage {_strategy_leverage:g}x"
        confidence_gate = self._extract_float(guardrails.get("min_leverage_confidence_gate"))
        if confidence_gate is None:
            confidence_gate = 0.5
        confidence_gate = min(max(confidence_gate, 0.0), 1.0)
        available_balances_block = account_block.get("available_balances")
        available_margin_usd = self._extract_float(account_block.get("available_eq_usd"))

        live_account_balances: dict[str, Any] | None = None
        if self._account_api:
            try:
                live_account_balances = await self._fetch_account_balance()
            except Exception as exc:  # pragma: no cover - network variance
                self._emit_debug(f"Live balance refresh failed: {exc}")

        if live_account_balances:
            live_equity = self._extract_float(
                live_account_balances.get("total_eq_usd")
                or live_account_balances.get("total_equity")
                or live_account_balances.get("total_account_value")
            )
            if live_equity is not None and live_equity > 0:
                account_equity = live_equity
            live_available_margin = self._extract_float(live_account_balances.get("available_eq_usd"))
            if live_available_margin is not None:
                available_margin_usd = live_available_margin
            live_balances_block = live_account_balances.get("available_balances")
            if isinstance(live_balances_block, dict) and live_balances_block:
                available_balances_block = live_balances_block
            self._refresh_execution_limits_from_account(live_account_balances)

        # For isolated contracts (e.g. RESOLV-USDT-SWAP), OKX only accepts the
        # actual quote currency (USDT) as margin — it cannot borrow from or
        # convert other assets.  available_eq_usd is the USD-equivalent of ALL
        # holdings (RESOLV tokens, BTC, etc.) and will overstate tradeable
        # capacity, producing a notional that triggers code-51008.
        # Cap account_equity and available_margin_usd to the real quote-currency
        # balance so that every downstream sizing step stays within what OKX
        # will actually accept.

        # --- diagnostic dump so we can see exactly what OKX returned ---
        try:
            _diag = {
                "isolated_mode": isolated_mode,
                "quote_currency": quote_currency,
                "account_equity_before_cap": account_equity,
                "available_margin_usd_before_cap": available_margin_usd,
                "available_balances_keys": (
                    list(available_balances_block.keys())
                    if isinstance(available_balances_block, dict)
                    else None
                ),
                "usdt_balance_entry": (
                    available_balances_block.get(quote_currency)
                    if isinstance(available_balances_block, dict) and quote_currency
                    else None
                ),
            }
            self._emit_debug(
                f"[51008-diag] {symbol} pre-cap balance state: {json.dumps(_diag, default=str)}"
            )
        except Exception:
            pass
        # -----------------------------------------------------------------

        if isolated_mode and quote_currency and isinstance(available_balances_block, dict):
            _iso_quote_meta = available_balances_block.get(quote_currency)
            if isinstance(_iso_quote_meta, dict):
                _iso_avail = self._extract_float(
                    _iso_quote_meta.get("available_usd")
                    or _iso_quote_meta.get("equity_usd")
                )
                if _iso_avail is None and quote_currency in STABLE_CURRENCIES:
                    _iso_avail = self._extract_float(_iso_quote_meta.get("available"))
                _iso_cash = self._extract_float(_iso_quote_meta.get("cash"))
                if _iso_cash is not None and quote_currency in STABLE_CURRENCIES:
                    _iso_avail = (
                        max(_iso_avail, _iso_cash) if _iso_avail is not None else _iso_cash
                    )
                if _iso_avail is not None and _iso_avail > 0:
                    if account_equity is None or _iso_avail < account_equity:
                        self._emit_debug(
                            f"{symbol} account_equity capped {account_equity:.4f} → "
                            f"{_iso_avail:.4f} (actual {quote_currency} balance; "
                            "prevents over-sizing against non-USDT assets)"
                        )
                        account_equity = _iso_avail
                    if available_margin_usd is None or _iso_avail < available_margin_usd:
                        available_margin_usd = _iso_avail
                elif quote_currency in STABLE_CURRENCIES:
                    # Quote currency key exists but balance is 0 (or negative).
                    # Force available_margin_usd to 0 so the downstream
                    # "insufficient available margin" guard blocks this trade
                    # cleanly instead of reaching OKX and getting a 51008.
                    self._emit_debug(
                        f"{symbol} {quote_currency} balance is zero or absent; "
                        "forcing available_margin_usd=0 to block trade"
                    )
                    available_margin_usd = 0.0
            else:
                # No quote-currency entry at all in the balances block.
                if quote_currency in STABLE_CURRENCIES:
                    self._emit_debug(
                        f"{symbol} no {quote_currency} entry in available_balances; "
                        "forcing available_margin_usd=0 to block trade"
                    )
                    available_margin_usd = 0.0

        # Reduce effective budget by notionals already reserved for other symbols
        # that are concurrently in-flight.  This prevents two simultaneous orders
        # from each sizing to 50 % of the same USDT pool and together consuming
        # 100 % of available balance (which OKX rejects with code 51008).
        _other_pending = sum(
            v for k, v in self._pending_notional.items() if k != symbol
        )
        if _other_pending > 0:
            _prev_equity = account_equity
            _prev_margin = available_margin_usd
            if account_equity is not None:
                account_equity = max(0.0, account_equity - _other_pending)
            if available_margin_usd is not None:
                available_margin_usd = max(0.0, available_margin_usd - _other_pending)
            self._emit_debug(
                f"{symbol} budget reduced by {_other_pending:.2f} USDT "
                f"(other in-flight orders): equity {_prev_equity:.2f} "
                f"→ {account_equity:.2f}, margin {_prev_margin:.2f} "
                f"→ {available_margin_usd:.2f}"
            )

        equity_based_cap = None
        if (
            account_equity is not None
            and account_equity > 0
            and effective_max_pct
        ):
            equity_based_cap = max(0.0, account_equity * effective_max_pct)
            if _strategy_leverage is not None:
                # A strategy that sets its own leverage (wick_rejection) is
                # capped on margin: max_position_pct of equity as margin,
                # i.e. that × leverage in notional.  Matches the backtest's
                # compute_order_size(leverage=).
                equity_based_cap *= _strategy_leverage
            guardrail_notional_cap = equity_based_cap

        # ── ATR risk-per-trade cap ──────────────────────────────────────────
        # Implements the 1% risk model from master_technical.md:
        #   max_notional = (equity × risk_pct%) / (ATR_stop / entry_price)
        # This caps the position notional so that a full stop-out never costs
        # more than risk_pct% of equity, regardless of what the LLM requested.
        # Only fires when guardrails.atr_risk_per_trade_pct is configured (>0).
        _atr_risk_pct_cfg = self._extract_float(guardrails.get("atr_risk_per_trade_pct"))
        if (
            _atr_risk_pct_cfg
            and _atr_risk_pct_cfg > 0
            and account_equity is not None
            and account_equity > 0
            and last_price
            and last_price > 0
        ):
            # Prefer the ACTUAL stop-loss price carried on this decision so the
            # risk cap stays calibrated to whichever strategy sized the exit
            # (each strategy has its own ATR SL multiplier).  Falls back to the
            # generic suggested_stop (ATR × 1.5) only when the decision has no
            # explicit stop (e.g. a bare LLM decision without a computed SL).
            _decision_sl = self._extract_float(decision.get("stop_loss"))
            _stop_fraction: float | None = None
            _stop_source = "decision SL"
            if _decision_sl and _decision_sl > 0:
                if action == "SELL":
                    _stop_fraction = (_decision_sl - last_price) / last_price
                else:
                    _stop_fraction = (last_price - _decision_sl) / last_price
                if _stop_fraction <= 0:
                    # SL on the wrong side of entry (guarded later as invalid
                    # protection) — do not divide by a non-positive distance.
                    _stop_fraction = None
            if _stop_fraction is None:
                _snap_rm = self._last_full_snapshot
                _risk_metrics = (
                    ((_snap_rm.get("market_data") or {}).get(symbol) or {}).get("risk_metrics") or {}
                    if _snap_rm
                    else {}
                )
                _suggested_stop = self._extract_float(_risk_metrics.get("suggested_stop"))
                if _suggested_stop and _suggested_stop > 0:
                    _stop_fraction = _suggested_stop / last_price
                    _stop_source = "suggested_stop (ATR×1.5)"
            if _stop_fraction and _stop_fraction > 0:
                _atr_max_notional = round(
                    (account_equity * _atr_risk_pct_cfg / 100.0) / _stop_fraction, 2
                )
                _prev_cap = guardrail_notional_cap
                if guardrail_notional_cap is None or _atr_max_notional < guardrail_notional_cap:
                    guardrail_notional_cap = _atr_max_notional
                    self._emit_debug(
                        f"{symbol} ATR risk cap [{_stop_source}]: equity={account_equity:.2f} "
                        f"× risk={_atr_risk_pct_cfg}% / stop_dist={_stop_fraction:.4f} "
                        f"= {_atr_max_notional:.2f}"
                        + (
                            f" (tighter than equity cap {_prev_cap:.2f})"
                            if _prev_cap and _atr_max_notional < _prev_cap
                            else ""
                        )
                    )
                else:
                    self._emit_debug(
                        f"{symbol} ATR risk cap {_atr_max_notional:.2f} "
                        f"is looser than equity cap {_prev_cap:.2f}; equity cap kept"
                    )
            else:
                self._emit_debug(
                    f"{symbol} ATR risk cap: no stop distance available "
                    f"(no decision SL and no suggested_stop); skipping"
                )

        confidence_value = self._normalize_confidence(decision.get("confidence"))
        equity_pct = self._extract_float(decision.get("equity_pct"))
        llm_notional_usd = self._extract_float(decision.get("notional_usd"))
        # Legacy field: position_size was historically in base-token units.
        # Kept for backward compatibility; new LLM output prefers notional_usd.
        explicit_size_hint = self._extract_float(decision.get("position_size"))
        raw_size: float = 0.0

        # -----------------------------------------------------------------------
        # Execution-layer sizing formula.
        # Computes notional deterministically from confidence and risk_score
        # rather than trusting the LLM to perform the arithmetic:
        #   notional = max_safe × confidence × (1 − risk_score)
        # where max_safe = available_margin × max_leverage, capped by any
        # active guardrail_notional_cap.
        #
        # Only fires when the decision contains NO legacy sizing fields
        # (position_size, equity_pct).  Decisions that include those fields
        # continue to use the legacy _compute_leverage_adjusted_size path so
        # that backward compatibility is fully preserved.
        # -----------------------------------------------------------------------
        risk_score_value = max(
            0.0, min(1.0, self._extract_float(decision.get("risk_score")) or 0.0)
        )
        llm_notional_mode = (
            (guardrails.get("llm_notional_mode") or "post_leverage").lower()
            if isinstance(guardrails, dict)
            else "post_leverage"
        )
        if (
            explicit_size_hint is None
            and (equity_pct is None or equity_pct <= 0)
            and confidence_value > 0
            and available_margin_usd is not None
            and available_margin_usd > 0
            and max_leverage > 0
            and llm_notional_mode != "pre_leverage"  # pre-leverage semantics differ
            and _strategy_margin is None  # strategy sizing is explicit
        ):
            _max_safe = available_margin_usd * max_leverage
            if guardrail_notional_cap and guardrail_notional_cap > 0:
                _max_safe = min(_max_safe, guardrail_notional_cap)
            _computed = round(_max_safe * confidence_value * (1.0 - risk_score_value), 2)
            # Apply min_leverage floor: when confidence is at/above the gate the
            # position must be sized to at least available_margin × min_leverage.
            if min_leverage > 0 and confidence_value >= confidence_gate:
                _min_notional = available_margin_usd * min_leverage
                if guardrail_notional_cap and guardrail_notional_cap > 0:
                    _min_notional = min(_min_notional, guardrail_notional_cap)
                if _min_notional > 0 and _computed < _min_notional:
                    self._emit_debug(
                        f"{symbol} notional floored by min_leverage={min_leverage:.2f}: "
                        f"{_computed:.2f} → {round(_min_notional, 2):.2f}"
                    )
                    _computed = round(_min_notional, 2)
            if _computed > 0:
                self._emit_debug(
                    f"{symbol} notional (exec_layer): "
                    f"max_safe={_max_safe:.2f} × conf={confidence_value:.2f} "
                    f"× (1−risk={risk_score_value:.2f}) = {_computed:.2f}"
                )
                llm_notional_usd = _computed
        if _strategy_margin is not None and _strategy_leverage and last_price and last_price > 0:
            llm_notional_usd = _strategy_margin * _strategy_leverage
        if llm_notional_usd and llm_notional_usd > 0 and last_price and last_price > 0:
            # LLM expressed position size as a dollar amount — convert directly to
            # base-token units and skip the leverage-scaling path entirely.  All
            # downstream guardrail caps still apply via raw_size × last_price.
            #
            # llm_notional_mode controls the semantic of that dollar amount:
            #   post_leverage (default) — notional_usd IS the position notional
            #     raw_size = notional_usd / price
            #   pre_leverage — notional_usd is the MARGIN to commit;
            #     the bot multiplies by max_leverage to get position notional
            #     raw_size = notional_usd × max_leverage / price
            if _strategy_margin is not None:
                raw_size = llm_notional_usd / last_price
                self._emit_debug(
                    f"{symbol} sizing from strategy margin={_strategy_margin:.2f} "
                    f"× {_strategy_leverage:g}x = notional {llm_notional_usd:.2f} "
                    f"→ raw_size={raw_size:.6f} base-tokens"
                )
            elif llm_notional_mode == "pre_leverage":
                effective_leverage = max(max_leverage, 1.0) if max_leverage and max_leverage > 0 else 1.0
                raw_size = (llm_notional_usd * effective_leverage) / last_price
                self._emit_debug(
                    f"{symbol} sizing from LLM margin notional_usd={llm_notional_usd:.2f} "
                    f"(pre-leverage ×{effective_leverage:.1f}) "
                    f"→ raw_size={raw_size:.6f} base-tokens"
                )
            else:
                raw_size = llm_notional_usd / last_price
                self._emit_debug(
                    f"{symbol} sizing from LLM notional_usd={llm_notional_usd:.2f} "
                    f"→ raw_size={raw_size:.6f} base-tokens"
                )
        else:
            size_hint = explicit_size_hint
            equity_pct_size_hint = None
            if (
                equity_pct is not None
                and equity_pct > 0
                and equity_pct <= 1
                and account_equity is not None
                and account_equity > 0
                and last_price
                and last_price > 0
            ):
                target_notional = account_equity * equity_pct
                equity_pct_size_hint = target_notional / last_price if last_price else None
            if (
                explicit_size_hint
                and explicit_size_hint > 0
                and equity_pct_size_hint
                and equity_pct_size_hint > 0
            ):
                larger = max(explicit_size_hint, equity_pct_size_hint)
                smaller = min(explicit_size_hint, equity_pct_size_hint)
                if smaller > 0:
                    ratio = larger / smaller
                    if ratio >= 2.0:
                        self._record_execution_feedback(
                            symbol,
                            "LLM equity_pct disagrees with position_size",
                            level="warning",
                            meta={
                                "position_size": explicit_size_hint,
                                "equity_pct_size": equity_pct_size_hint,
                                "equity_pct": equity_pct,
                                "account_equity": account_equity,
                                "last_price": last_price,
                                "ratio": ratio,
                            },
                        )
            if (size_hint is None or size_hint <= 0) and equity_pct_size_hint and equity_pct_size_hint > 0:
                size_hint = equity_pct_size_hint
            raw_size = self._compute_leverage_adjusted_size(
                size_hint=size_hint,
                account_equity=account_equity,
                last_price=last_price,
                min_leverage=min_leverage,
                max_leverage=max_leverage,
                confidence=confidence_value,
                confidence_gate=confidence_gate,
            ) or 0.0
        if raw_size <= 0:
            self._emit_debug(
                f"Execution skipped for {symbol}: unable to derive valid position size"
            )
            self._record_execution_feedback(
                symbol,
                "Blocked: could not compute a valid position size (check notional_usd, equity, and leverage config)",
                level="warning",
                meta={"action": action, "last_price": last_price, "account_equity": account_equity},
            )
            return False
        target_leverage: float | None = None

        def _extract_quote_balances(
            balances: dict[str, Any] | None,
        ) -> tuple[float | None, float | None]:
            if not isinstance(balances, dict) or not quote_currency:
                return None, None
            quote_meta = balances.get(quote_currency)
            if not isinstance(quote_meta, dict):
                return None, None
            available_usd = self._extract_float(
                quote_meta.get("available_usd")
                or quote_meta.get("equity_usd")
            )
            if available_usd is None and quote_currency in STABLE_CURRENCIES:
                available_usd = self._extract_float(quote_meta.get("available"))
            quote_cash = self._extract_float(quote_meta.get("cash"))
            cash_usd = None
            if quote_cash is not None:
                if quote_currency in STABLE_CURRENCIES:
                    cash_usd = quote_cash
                elif last_price:
                    cash_usd = quote_cash * last_price
            return available_usd, cash_usd

        async def _refresh_margin_snapshot() -> dict[str, Any] | None:
            if not self._account_api:
                return None
            try:
                refreshed_snapshot = await self._fetch_account_balance()
            except Exception as exc:  # pragma: no cover - network variance
                self._emit_debug(f"Margin availability refresh failed: {exc}")
                return None
            self._refresh_execution_limits_from_account(refreshed_snapshot)
            if refreshed_snapshot:
                self._record_execution_feedback(
                    symbol,
                    "Account balances refreshed",
                    level="info",
                    meta={"source": "okx"},
                )
            return refreshed_snapshot

        quote_available_usd, quote_cash_usd = _extract_quote_balances(available_balances_block)
        quote_margin_candidates = [
            value
            for value in (quote_cash_usd, quote_available_usd)
            if value is not None and value > 0
        ]
        isolated_margin_available: float | None = None
        isolated_margin_entry: dict[str, Any] | None = None
        has_isolated_wallet: bool = False
        _bootstrap_min_notional: float | None = None  # set in bootstrap path, threaded to _submit_order
        _bootstrap_order_chunks: int = 1  # >1 when per-order cap requires multiple orders to seed isolated wallet
        if isolated_mode:
            wallet_side_key = desired_pos_side if dual_side_mode else None
            if wallet_side_key == "net":
                wallet_side_key = None
            margin_value, isolated_margin_entry = self._isolated_position_margin(
                positions,
                symbol,
                wallet_side_key,
            )
            has_isolated_wallet = isolated_margin_entry is not None
            if has_isolated_wallet:
                tier_entries: list[dict[str, Any]] | None = None
                tier_imr_for_check: float | None = None
                tier_max_notional_for_check: float | None = None
                if margin_value is not None:
                    isolated_margin_available = max(margin_value, 0.0)
                else:
                    isolated_margin_available = 0.0
                if last_price and last_price > 0:
                    tier_entries = await self._get_position_tiers(symbol, trade_mode)
                    tier_pool = tier_entries or []
                    if tier_pool:
                        # tiers + side_sizes in contracts, raw_size in base tokens
                        resulting_size = max(0.0, side_sizes.get(desired_pos_side, 0.0)) + max(0.0, raw_size) / self._contract_value(symbol)
                        tier_meta = self._select_position_tier(tier_pool, resulting_size)
                        if tier_meta:
                            tier_imr_for_check = self._extract_float(tier_meta.get("imr"))
                            tier_max_leverage = self._extract_float(tier_meta.get("maxLever"))
                            if (
                                (tier_imr_for_check is None or tier_imr_for_check <= 0)
                                and tier_max_leverage
                                and tier_max_leverage > 0
                            ):
                                tier_imr_for_check = 1.0 / tier_max_leverage
                            tier_max_size = self._extract_float(tier_meta.get("maxSz"))
                            if tier_max_size and tier_max_size > 0:
                                tier_max_notional_for_check = tier_max_size * self._contract_value(symbol) * last_price
                required_isolated_margin = self._estimate_isolated_margin_requirement(
                    size=raw_size,
                    price=last_price,
                    min_leverage=min_leverage,
                    account_equity=account_equity,
                    max_position_pct=base_max_pct,
                    symbol_cap_pct=symbol_cap_pct,
                    max_notional_usd=guardrail_notional_cap,
                    tier_initial_margin_ratio=tier_imr_for_check,
                    tier_max_notional=tier_max_notional_for_check,
                )
                if required_isolated_margin and (
                    isolated_margin_available is None
                    or isolated_margin_available < required_isolated_margin
                ):
                    refreshed_balances, downsized_size = await self._ensure_isolated_margin_buffer(
                        symbol=symbol,
                        action=action,
                        dual_side_mode=dual_side_mode,
                        trade_mode=trade_mode,
                        pos_side=desired_pos_side,
                        existing_side_size=side_sizes.get(desired_pos_side, 0.0),
                        min_leverage=min_leverage,
                        size=raw_size,
                        last_price=last_price,
                        quote_currency=quote_currency,
                        available_margin_usd=isolated_margin_available,
                        account_equity=account_equity,
                        max_position_pct=base_max_pct,
                        symbol_cap_pct=symbol_cap_pct,
                        max_notional_usd=guardrail_notional_cap,
                        guardrails=guardrails,
                        min_size=min_size,
                        tier_entries=tier_entries,
                    )
                    if downsized_size is not None and downsized_size > 0:
                        raw_size = downsized_size
                    if refreshed_balances:
                        balances_block = refreshed_balances.get("available_balances")
                        if isinstance(balances_block, dict):
                            available_balances_block = balances_block
                        quote_available_usd, quote_cash_usd = _extract_quote_balances(available_balances_block)
                        quote_margin_candidates = [
                            value
                            for value in (quote_cash_usd, quote_available_usd)
                            if value is not None and value > 0
                        ]
                        refreshed_available = self._extract_float(refreshed_balances.get("available_eq_usd"))
                        if refreshed_available is not None:
                            available_margin_usd = refreshed_available
                        refreshed_equity = self._extract_float(
                            refreshed_balances.get("total_eq_usd")
                            or refreshed_balances.get("total_equity")
                            or refreshed_balances.get("total_account_value")
                        )
                        if refreshed_equity is not None and refreshed_equity > 0:
                            account_equity = refreshed_equity
                        try:
                            positions = await self._fetch_positions()
                        except Exception as exc:  # pragma: no cover - network fallback
                            self._emit_debug(f"Position refresh failed for {symbol}: {exc}")
                        else:
                            margin_value, isolated_margin_entry = self._isolated_position_margin(
                                positions,
                                symbol,
                                wallet_side_key,
                            )
                            if margin_value is not None:
                                isolated_margin_available = max(margin_value, 0.0)
                            else:
                                isolated_margin_available = 0.0
                        if (
                            (isolated_margin_available is None or isolated_margin_available <= 0)
                            and required_isolated_margin
                        ):
                            isolated_margin_available = max(required_isolated_margin, 0.0)
                self._merge_margin_guidance(
                    symbol,
                    {
                        "isolated_margin_balance": isolated_margin_available,
                        "isolated_pos_side": wallet_side_key,
                    },
                )
                if isolated_margin_available is not None and isolated_margin_available > 0:
                    available_margin_usd = isolated_margin_available
                else:
                    label = f"{quote_currency} margin" if quote_currency else "quote margin"
                    self._emit_debug(
                        f"Execution skipped for {symbol}: isolated mode requires {label} but none is available"
                    )
                    self._record_execution_feedback(
                        symbol,
                        "Isolated margin unavailable",
                        level="warning",
                        meta={
                            "trade_mode": trade_mode,
                            "quote_currency": quote_currency,
                        },
                    )
                    return False
            else:
                self._merge_margin_guidance(
                    symbol,
                    {
                        "isolated_margin_balance": None,
                        "isolated_pos_side": wallet_side_key,
                        "isolated_wallet_status": "missing",
                    },
                )
                if symbol not in self._missing_isolated_wallet_symbols:
                    self._missing_isolated_wallet_symbols.add(symbol)
                    self._record_execution_feedback(
                        symbol,
                        "Isolated wallet missing; falling back to quote margin",
                        level="info",
                        meta={
                            "trade_mode": trade_mode,
                            "quote_currency": quote_currency,
                        },
                    )
                    self._emit_debug(
                        f"No isolated wallet entry for {symbol}; using quote margin fallback until first trade"
                    )
                fallback_margin = None
                if quote_margin_candidates:
                    fallback_margin = max(quote_margin_candidates)
                if fallback_margin is None:
                    fallback_margin = available_margin_usd or account_equity

                # --- bootstrap diagnostic ---
                try:
                    self._emit_debug(
                        f"[51008-diag] {symbol} bootstrap path: "
                        f"quote_margin_candidates={quote_margin_candidates} "
                        f"fallback_margin={fallback_margin} "
                        f"account_equity={account_equity} "
                        f"available_margin_usd={available_margin_usd} "
                        f"quote_currency={quote_currency}"
                    )
                except Exception:
                    pass

                # If we're in isolated mode with a USDT-margined contract but have
                # NO usable quote-currency balance at all, block the trade immediately
                # rather than letting OKX return 51008.
                if not quote_margin_candidates and quote_currency:
                    self._emit_debug(
                        f"Execution skipped for {symbol}: no free {quote_currency} balance "
                        "available to fund isolated margin (account equity is non-USDT assets)"
                    )
                    self._record_execution_feedback(
                        symbol,
                        f"No free {quote_currency} balance; cannot fund isolated margin",
                        level="warning",
                        meta={
                            "trade_mode": trade_mode,
                            "quote_currency": quote_currency,
                            "account_equity": account_equity,
                            "available_margin_usd": available_margin_usd,
                        },
                    )
                    return False

                wallet_cap = self._resolve_isolated_seed_limit(
                    guardrails,
                    symbol,
                    account_equity=account_equity,
                )
                bootstrap_pct = None
                if isinstance(guardrails, dict):
                    bootstrap_pct = self._extract_float(guardrails.get("isolated_wallet_bootstrap_pct"))
                if bootstrap_pct is None or bootstrap_pct <= 0:
                    bootstrap_pct = self.ISOLATED_WALLET_BOOTSTRAP_PCT
                bootstrap_pct = min(max(bootstrap_pct, 0.0), 1.0)
                # Balance-based limits below are margin budgets.  OKX isolated
                # margin is notional ÷ leverage, so for strategy-sized entries
                # (explicit margin × leverage) convert them to notional with
                # the strategy leverage.  Other entries keep the historical
                # notional semantics (factor 1).
                _budget_to_notional = (
                    _strategy_leverage
                    if _strategy_margin is not None and _strategy_leverage
                    else 1.0
                )
                if (wallet_cap is None or wallet_cap <= 0) and bootstrap_pct > 0:
                    baseline = fallback_margin or account_equity
                    if baseline and baseline > 0:
                        wallet_cap = baseline * bootstrap_pct * _budget_to_notional
                # Cap wallet_cap by the actual available quote-currency balance
                # (e.g., real USDT, not just USD-equivalent of all assets).
                # Without this, the system sizes the order against the configured
                # seed limit while OKX has less of the specific margin currency
                # available, causing code-51008 "insufficient USDT balance".
                if wallet_cap and wallet_cap > 0 and quote_margin_candidates:
                    actual_quote_balance = max(quote_margin_candidates) * _budget_to_notional
                    if actual_quote_balance > 0 and actual_quote_balance < wallet_cap:
                        self._emit_debug(
                            f"{symbol} isolated seed cap reduced from {wallet_cap:.4f} to "
                            f"{actual_quote_balance:.4f} by actual {quote_currency or 'quote'} balance"
                        )
                        self._record_execution_feedback(
                            symbol,
                            "Seed cap reduced to available quote balance",
                            level="info",
                            meta={
                                "configured_wallet_cap": wallet_cap,
                                "actual_quote_balance": actual_quote_balance,
                                "quote_currency": quote_currency,
                            },
                        )
                        wallet_cap = actual_quote_balance
                # Apply bootstrap_pct as a hard upper bound on wallet_cap even when
                # a larger isolated_margin_seed_usd / isolated_margin_seed_pct is
                # configured.  OKX market orders for new isolated positions require
                # the full initial margin at WORST-CASE fill price, which for illiquid
                # small-cap pairs can be substantially above the mark price.  Sizing
                # to 50 % of equity consistently triggers 51008 in practice; keeping
                # bootstrap orders at ≤ bootstrap_pct of the free quote balance gives
                # OKX the headroom it needs for fees, slippage, and its internal
                # margin calculations.  Users who want larger bootstraps should raise
                # isolated_wallet_bootstrap_pct in the guardrails config.
                if bootstrap_pct > 0 and quote_margin_candidates:
                    actual_quote_balance = max(quote_margin_candidates)
                    if actual_quote_balance > 0:
                        bootstrap_budget = actual_quote_balance * bootstrap_pct * _budget_to_notional
                        if bootstrap_budget > 0 and (wallet_cap is None or wallet_cap > bootstrap_budget):
                            _prev_cap_str = f"{wallet_cap:.4f}" if wallet_cap is not None else "None"
                            _lev_note = (
                                f" × strategy leverage {_budget_to_notional:g}x"
                                if _budget_to_notional != 1.0
                                else ""
                            )
                            self._emit_debug(
                                f"{symbol} bootstrap notional cap: "
                                f"{_prev_cap_str} → {bootstrap_budget:.4f} "
                                f"(bootstrap_pct={bootstrap_pct:.2f} × "
                                f"quote_balance={actual_quote_balance:.4f}{_lev_note})"
                            )
                            self._record_execution_feedback(
                                symbol,
                                "Bootstrap notional capped by bootstrap_pct guardrail",
                                level="info",
                                meta={
                                    "previous_wallet_cap": wallet_cap,
                                    "bootstrap_budget": bootstrap_budget,
                                    "bootstrap_pct": bootstrap_pct,
                                    "actual_quote_balance": actual_quote_balance,
                                },
                            )
                            wallet_cap = bootstrap_budget
                if wallet_cap and wallet_cap > 0:
                    guardrail_notional_cap = wallet_cap if guardrail_notional_cap is None else min(guardrail_notional_cap, wallet_cap)
                    # Bootstrap mode inherently limits notional to a fraction of equity
                    # (bootstrap_pct × quote_balance), making it structurally impossible
                    # to reach the min_leverage threshold.  Set the override here so the
                    # leverage guardrail proceeds rather than blocking the first seed order.
                    if not leverage_override_reason:
                        leverage_override_reason = "isolated-wallet-bootstrap"
                    # Do NOT cap available_margin_usd by wallet_cap / leverage here.
                    # That produces a nonsense budget (e.g. 29.50 / 10 = 2.95) which
                    # does not reflect the real usable USDT balance and confuses
                    # the pre-submit margin guidance snapshot without preventing 51008.
                    # The notional cap (guardrail_notional_cap = wallet_cap) is the
                    # correct place to limit the trade size in the bootstrap path.
                    if last_price and last_price > 0:
                        fallback_contract_cap = wallet_cap / last_price
                        if fallback_contract_cap > 0 and raw_size > fallback_contract_cap:
                            previous_size = raw_size
                            raw_size = fallback_contract_cap
                            clip_meta = {
                                "previous_size": previous_size,
                                "target_size": fallback_contract_cap,
                                "price_reference": last_price,
                                "fallback_cap_usd": wallet_cap,
                            }
                            self._record_execution_feedback(
                                symbol,
                                "Size clipped while isolated wallet missing",
                                level="info",
                                meta=clip_meta,
                            )
                            self._emit_debug(
                                f"{symbol} size clipped to {fallback_contract_cap:.4f} while waiting for isolated wallet"
                            )
                            leverage_override_reason = "isolated-wallet-bootstrap"
                # Guard: OKX requires a minimum notional to seed a brand-new
                # isolated sub-account.  We compute this floor dynamically from
                # the position-tiers API (tier-1 IMR × min contracts × price) so
                # illiquid instruments with high margin requirements are handled
                # correctly.  The static OKX_ISOLATED_BOOT_MIN_NOTIONAL_USD is
                # used only as a safety fallback when tier data is unavailable.
                if last_price and last_price > 0:
                    # --- dynamic minimum-seed calculation from position tiers ---
                    _dyn_min_notional: float | None = None
                    _dyn_min_contracts: float | None = None
                    try:
                        _seed_tiers = await self._get_position_tiers(symbol, trade_mode)
                        if _seed_tiers:
                            _t1 = _seed_tiers[0]  # tier-1 = smallest position bracket
                            _t1_imr = self._extract_float(_t1.get("imr"))
                            _t1_max_lever = self._extract_float(_t1.get("maxLever"))
                            _t1_min_sz = self._extract_float(_t1.get("minSz"))
                            # Derive IMR from maxLever if not directly available
                            if (_t1_imr is None or _t1_imr <= 0) and _t1_max_lever and _t1_max_lever > 0:
                                _t1_imr = 1.0 / _t1_max_lever
                            # min_seed_notional = contracts × price such that the
                            # margin required (notional × IMR) ≥ 1 USDT minimum.
                            # Equivalently: min_contracts = ceil(1 / (price × IMR))
                            # but at least minSz from the tier definition.
                            if _t1_imr and _t1_imr > 0 and _t1_min_sz and _t1_min_sz > 0:
                                # The seed order must provide enough margin for tier-1:
                                # required_margin = notional × imr  ≥  1 USDT
                                # ⟹  min_notional = 1 / imr
                                # But at a minimum we also need minSz contracts to be
                                # a valid order, so take the larger of the two floors.
                                _floor_from_imr = 1.0 / _t1_imr
                                # _t1_min_sz is in CONTRACTS; multiply by ct_val to get
                                # base-token units and then by price for USD notional.
                                _floor_from_min_sz = _t1_min_sz * ct_val * last_price
                                _dyn_min_notional = max(_floor_from_imr, _floor_from_min_sz)
                                # Add 10 % buffer for fees, slippage, OKX internal checks
                                _dyn_min_notional *= 1.10
                                _dyn_min_contracts = _t1_min_sz
                                self._emit_debug(
                                    f"[bootstrap] {symbol} OKX dynamic minimum seed: "
                                    f"tier-1 imr={_t1_imr:.4f} maxLever={_t1_max_lever} "
                                    f"minSz={_t1_min_sz} → min_notional={_dyn_min_notional:.4f} USDT"
                                )
                    except Exception as _tier_exc:
                        self._emit_debug(f"[bootstrap] tier fetch for min-seed failed: {_tier_exc}")

                    _effective_min_notional = _dyn_min_notional or self.OKX_ISOLATED_BOOT_MIN_NOTIONAL_USD
                    _bootstrap_min_notional = _effective_min_notional

                    # If our wallet_cap is already below the minimum seed
                    # notional, we cannot bootstrap at all — block cleanly.
                    if wallet_cap and wallet_cap > 0 and wallet_cap < _effective_min_notional:
                        self._emit_debug(
                            f"Execution skipped for {symbol}: wallet_cap {wallet_cap:.4f} USDT "
                            f"is below OKX minimum seed notional {_effective_min_notional:.4f} USDT; "
                            "adding to bootstrap blocklist"
                        )
                        self._bootstrap_blocked[symbol] = time.time()
                        self._record_execution_feedback(
                            symbol,
                            f"Cannot seed isolated position: available USDT "
                            f"({wallet_cap:.2f}) is below OKX minimum "
                            f"({_effective_min_notional:.2f} USDT). "
                            "Add USDT to the account or raise isolated_wallet_bootstrap_pct. "
                            f"Bot will retry in {self.BOOTSTRAP_BLOCK_SECONDS // 60} minutes.",
                            level="warning",
                            meta={
                                "wallet_cap": wallet_cap,
                                "min_seed_notional_usd": _effective_min_notional,
                                "source": "position-tiers" if _dyn_min_notional else "static-fallback",
                                "isolated_wallet_status": "missing",
                            },
                        )
                        return False

                    # Ensure raw_size (in base tokens) is at least the minimum
                    # contracts required by the tier.  _dyn_min_contracts is in
                    # OKX contract units so multiply by ct_val to convert to
                    # base-token units for comparison with raw_size.
                    if _dyn_min_contracts and _dyn_min_contracts > 0:
                        if raw_size is not None and raw_size < _dyn_min_contracts * ct_val:
                            self._emit_debug(
                                f"{symbol} bootstrap: raw_size {raw_size:.4f} base-tokens "
                                f"< tier minSz {_dyn_min_contracts:.4f} contracts "
                                f"(≡ {_dyn_min_contracts * ct_val:.4f} base-tokens); "
                                f"raising to meet minimum"
                            )
                            raw_size = _dyn_min_contracts * ct_val

                    _bootstrap_notional = raw_size * last_price
                    if _bootstrap_notional < _effective_min_notional:
                        self._emit_debug(
                            f"Execution skipped for {symbol}: notional "
                            f"{_bootstrap_notional:.4f} USDT is below OKX isolated "
                            f"minimum {_effective_min_notional:.2f} USDT (no existing wallet)"
                        )
                        self._bootstrap_blocked[symbol] = time.time()
                        self._record_execution_feedback(
                            symbol,
                            f"Trade notional {_bootstrap_notional:.2f} USDT is too small "
                            f"to seed a new isolated position "
                            f"(OKX minimum \u2248 {_effective_min_notional:.2f} USDT). "
                            f"Bot will retry in {self.BOOTSTRAP_BLOCK_SECONDS // 60} minutes.",
                            level="warning",
                            meta={
                                "bootstrap_notional": _bootstrap_notional,
                                "min_notional_usd": _effective_min_notional,
                                "source": "position-tiers" if _dyn_min_notional else "static-fallback",
                                "raw_size": raw_size,
                                "last_price": last_price,
                                "isolated_wallet_status": "missing",
                            },
                        )
                        return False
        else:
            for candidate in quote_margin_candidates:
                if available_margin_usd is None or candidate > available_margin_usd:
                    available_margin_usd = candidate
        if available_margin_usd is None:
            refreshed_margin_snapshot = await _refresh_margin_snapshot()
            if refreshed_margin_snapshot:
                refreshed_balances = refreshed_margin_snapshot.get("available_balances")
                if isinstance(refreshed_balances, dict) and refreshed_balances:
                    available_balances_block = refreshed_balances
                    quote_available_usd, quote_cash_usd = _extract_quote_balances(available_balances_block)
                    quote_margin_candidates = [
                        value
                        for value in (quote_cash_usd, quote_available_usd)
                        if value is not None and value > 0
                    ]
                    if not isolated_mode and quote_margin_candidates:
                        refreshed_candidate = max(quote_margin_candidates)
                        if refreshed_candidate is not None and (
                            available_margin_usd is None or refreshed_candidate > available_margin_usd
                        ):
                            available_margin_usd = refreshed_candidate
                refreshed_available = self._extract_float(refreshed_margin_snapshot.get("available_eq_usd"))
                if refreshed_available is not None and (
                    available_margin_usd is None or refreshed_available > available_margin_usd
                ):
                    available_margin_usd = refreshed_available
                refreshed_equity = self._extract_float(
                    refreshed_margin_snapshot.get("total_eq_usd")
                    or refreshed_margin_snapshot.get("total_equity")
                    or refreshed_margin_snapshot.get("total_account_value")
                )
                if refreshed_equity is not None and refreshed_equity > 0:
                    account_equity = refreshed_equity
        if available_margin_usd is None:
            self._emit_debug(
                f"Execution skipped for {symbol}: unable to determine available margin"
            )
            self._record_execution_feedback(
                symbol,
                "Available margin unknown; execution paused",
                level="warning",
                meta={
                    "trade_mode": trade_mode,
                    "quote_currency": quote_currency,
                },
            )
            return False
        if available_margin_usd <= 0:
            margin_text = f"{(available_margin_usd or 0.0):.4f}"
            self._emit_debug(
                f"Execution skipped for {symbol}: insufficient available margin ({margin_text} USD)"
            )
            self._record_execution_feedback(
                symbol,
                f"Insufficient available margin ({margin_text} USD)",
                level="warning",
                meta={"available_margin_usd": available_margin_usd},
            )
            return False

        if max_leverage and max_leverage > 0 and available_margin_usd is not None:
            margin_driven_cap = available_margin_usd * (_strategy_leverage or max_leverage)
            pct_multiplier = effective_max_pct if effective_max_pct and effective_max_pct > 0 else None
            if pct_multiplier:
                margin_driven_cap *= pct_multiplier
            if margin_driven_cap and margin_driven_cap > 0:
                if guardrail_notional_cap is None or margin_driven_cap < guardrail_notional_cap:
                    guardrail_notional_cap = margin_driven_cap
        take_profit_price = self._normalize_take_profit(
            action,
            self._extract_float(decision.get("take_profit")),
            last_price,
            symbol=symbol,
        )
        # Preserve the raw LLM value (may have been a wrong-direction TP that
        # normalization dropped).  Used later to snap at require_protection.
        _llm_raw_take_profit = self._extract_float(decision.get("take_profit"))
        stop_loss_price = self._normalize_stop_loss(
            action,
            self._extract_float(decision.get("stop_loss")),
            last_price,
        )
        if take_profit_price:
            prefer_up = action == "BUY"
            take_profit_price = self._quantize_price(
                symbol,
                take_profit_price,
                prefer_up=prefer_up,
            )
        if stop_loss_price:
            prefer_up = action == "SELL"
            stop_loss_price = self._quantize_price(
                symbol,
                stop_loss_price,
                prefer_up=prefer_up,
            )

        requested_take_profit = take_profit_price
        requested_stop_loss = stop_loss_price
        take_profit_ratio = self._calculate_target_ratio(
            action,
            last_price,
            take_profit_price,
            "take-profit",
        )
        stop_loss_ratio = self._calculate_target_ratio(
            action,
            last_price,
            stop_loss_price,
            "stop-loss",
        )

        side = "buy" if action == "BUY" else "sell"
        pos_side = "long" if action == "BUY" else "short"
        reduce_only = False
        if action == "SELL" and current_side == "LONG":
            pos_side = "long"
            reduce_only = True
        elif action == "BUY" and current_side == "SHORT":
            pos_side = "short"
            reduce_only = True

        # When the Alternator strategy is active, exits are managed by reversals.
        # Strip TP/SL from the initial entry so the order goes through cleanly
        # and the guardrails below (stop_loss_required, require_protection) don't
        # block a perfectly valid Alternator entry that has no protective levels.
        _alternator_entry = not reduce_only and bool(
            (self._strategy_config.get("alternator") or {}).get("enabled")
        )
        _launcher_no_protection_entry = (
            not reduce_only
            and str(decision.get("_decision_origin") or "").lower() == "launcher"
            and bool(decision.get("_disable_protection"))
        )
        # TP-only launcher entry (wick_rejection software/off emergency stop):
        # place the TP algo, no SL order, and don't require one.
        _launcher_tp_only_entry = (
            not reduce_only
            and not _launcher_no_protection_entry
            and str(decision.get("_decision_origin") or "").lower() == "launcher"
            and str(decision.get("_protection") or "").lower() == "tp_only"
        )
        if _alternator_entry:
            if take_profit_price or stop_loss_price:
                self._emit_debug(
                    f"{symbol} Alternator enabled: stripping TP ({take_profit_price}) "
                    f"and SL ({stop_loss_price}) from initial entry order"
                )
            take_profit_price = None
            stop_loss_price = None
            requested_take_profit = None
            requested_stop_loss = None
            take_profit_ratio = None
            stop_loss_ratio = None

        if _launcher_no_protection_entry:
            if take_profit_price is not None or stop_loss_price is not None:
                self._emit_debug(
                    f"{symbol} launcher no-protection entry: stripping TP ({take_profit_price}) "
                    f"and SL ({stop_loss_price}) from entry order"
                )
            take_profit_price = None
            stop_loss_price = None
            requested_take_profit = None
            requested_stop_loss = None
            take_profit_ratio = None
            stop_loss_ratio = None
            require_protection = False

        if _launcher_tp_only_entry:
            if stop_loss_price is not None:
                self._emit_debug(
                    f"{symbol} launcher TP-only entry: no SL order (stop {stop_loss_price} "
                    f"handled in software or off)"
                )
            stop_loss_price = None
            requested_stop_loss = None
            stop_loss_ratio = None
        # Whether an SL order is required (TP-only entries need only the TP).
        require_stop = require_protection and not _launcher_tp_only_entry

        if require_stop and not reduce_only and not _alternator_entry and not _launcher_no_protection_entry and (stop_loss_price is None or not isinstance(stop_loss_price, (int, float)) or stop_loss_price <= 0):
            self._record_execution_feedback(
                symbol,
                "Blocked: stop-loss required",
                level="warning",
                meta={
                    "guardrail": "stop_loss_required",
                    "action": action,
                    "requested_stop_loss": stop_loss_price,
                },
            )
            self._emit_debug(f"Execution skipped for {symbol}: stop-loss required for entries")
            return False

        if require_protection and not reduce_only and not _alternator_entry and not _launcher_no_protection_entry and (
            take_profit_price is None
            or not isinstance(take_profit_price, (int, float))
            or take_profit_price <= 0
        ):
            self._record_execution_feedback(
                symbol,
                "Blocked: take-profit required",
                level="warning",
                meta={
                    "guardrail": "require_protection",
                    "action": action,
                    "requested_take_profit": take_profit_price,
                },
            )
            self._emit_debug(f"Execution skipped for {symbol}: take-profit required for entries")
            return False

        # Reward-to-risk guard: take-profit distance must be >= min_reward_risk_ratio * stop-loss distance.
        # This prevents trades where the potential loss greatly outweighs the potential gain.
        #
        # Launcher decisions are ALWAYS subject to the R:R guardrail, even if
        # the persisted guardrails config has require_reward_risk_ratio=False.
        # The launcher strategies are rule-based and can emit inverted-R:R
        # geometry (e.g. vwap_reversion static 2%/3% → R:R 0.67) that the
        # config default would otherwise let through.  Forcing the guardrail
        # on for launcher-originated decisions is a hard safety invariant:
        # a trade whose potential loss exceeds its potential gain must never
        # reach the exchange, regardless of how the user configured the
        # (LLM-facing) guardrail toggle.
        _require_rr = bool(guardrails.get("require_reward_risk_ratio", True))
        if _is_launcher_decision:
            _require_rr = True
        # A launcher trade flagged with _skip_rr_guard (flip_tp_sl swap active)
        # is deliberately inverted-R:R: the user is taking the small profit where
        # it would normally stop out.  Bypass the R:R guardrail for it and it only.
        _skip_rr = bool(decision.get("_skip_rr_guard"))
        if _skip_rr:
            self._emit_debug(
                f"{symbol}: _skip_rr_guard set (flip_tp_sl or strategy skip_rr_guard) "
                f"— bypassing R:R guardrail for this trade"
            )
        if (
            _require_rr
            and not _skip_rr
            and not reduce_only
            and take_profit_price
            and isinstance(take_profit_price, (int, float))
            and take_profit_price > 0
            and last_price
            and last_price > 0
            and stop_loss_price
            and isinstance(stop_loss_price, (int, float))
            and stop_loss_price > 0
        ):
            # Per-strategy override: launcher strategies may set their own
            # min_reward_risk_ratio (e.g. config["launcher"]["strategies"]
            # ["mean_reversion"]["min_reward_risk_ratio"]). Blank/None inherits
            # the global guardrail value.
            min_rr = self._extract_float(guardrails.get("min_reward_risk_ratio")) or 1.0
            _strat_name = str(decision.get("_strategy_name") or "").strip().lower()
            if _strat_name:
                _strat_cfg = (
                    (self._launcher_config.get("strategies") or {}).get(_strat_name) or {}
                )
                _strat_rr = self._extract_float(_strat_cfg.get("min_reward_risk_ratio"))
                if _strat_rr is not None:
                    min_rr = _strat_rr
            if action == "BUY":
                tp_dist = take_profit_price - last_price
                sl_dist = last_price - stop_loss_price
            else:  # SELL
                tp_dist = last_price - take_profit_price
                sl_dist = stop_loss_price - last_price
            if sl_dist > 0 and tp_dist <= 0:
                # TP is on the wrong side of entry — emit a directional message
                # rather than a confusing "R:R below minimum" one.
                self._record_execution_feedback(
                    symbol,
                    f"Blocked: take-profit {take_profit_price:.6f} is on the wrong side of entry {last_price:.6f} for {action}",
                    level="warning",
                    meta={
                        "guardrail": "min_reward_risk_ratio",
                        "action": action,
                        "last_price": last_price,
                        "take_profit_price": take_profit_price,
                        "stop_loss_price": stop_loss_price,
                    },
                )
                self._emit_debug(
                    f"Execution skipped for {symbol}: TP {take_profit_price} wrong side of entry {last_price} for {action}"
                )
                return False
            # Compare with a small relative epsilon so a ratio that lands at the
            # exact floor (e.g. TP:SL multipliers 1.5/1.0 → 1.5 vs min_rr 1.5) is
            # NOT rejected by floating-point round-off.  Without this, `1.5` is
            # computed as `1.4999999...`, which is `< 1.5`, and near-perfect
            # entries are blocked through no real R:R shortfall.
            _rr_epsilon = 1e-6
            rr_actual = tp_dist / sl_dist if sl_dist > 0 else 0.0
            if sl_dist > 0 and rr_actual < min_rr - _rr_epsilon:
                self._record_execution_feedback(
                    symbol,
                    f"Blocked: reward-to-risk ratio {rr_actual:.2f} below minimum {min_rr:.2f}",
                    level="warning",
                    meta={
                        "guardrail": "min_reward_risk_ratio",
                        "action": action,
                        "last_price": last_price,
                        "take_profit_price": take_profit_price,
                        "stop_loss_price": stop_loss_price,
                        "tp_dist": tp_dist,
                        "sl_dist": sl_dist,
                        "rr_ratio": rr_actual,
                        "min_reward_risk_ratio": min_rr,
                    },
                )
                self._emit_debug(
                    f"Execution skipped for {symbol}: reward-to-risk {rr_actual:.2f} < {min_rr:.2f} "
                    f"(TP {take_profit_price}, SL {stop_loss_price}, entry ~{last_price})"
                )
                return False

        clipped_by_cap = False
        cap_reason: str | None = None
        if guardrail_notional_cap and guardrail_notional_cap > 0 and last_price:
            contract_cap = guardrail_notional_cap / last_price
            if contract_cap and contract_cap > 0 and raw_size > contract_cap:
                if _strategy_margin is not None:
                    self._emit_debug(
                        f"{symbol} strategy notional {raw_size * last_price:.2f} capped to "
                        f"{guardrail_notional_cap:.2f} by max_position_pct / margin limits "
                        f"(margin {_strategy_margin:.2f} × {_strategy_leverage:g}x not reached)"
                    )
                raw_size = contract_cap
                clipped_by_cap = True
                symbol_limit_active = (
                    symbol_cap_pct is not None
                    and effective_max_pct is not None
                    and abs(effective_max_pct - symbol_cap_pct) < 1e-9
                    and (base_max_pct is None or symbol_cap_pct <= base_max_pct)
                )
                cap_reason = "symbol cap" if symbol_limit_active else "max position % limit"

        if (
            clipped_by_cap
            and account_equity
            and last_price
            and min_leverage
            and min_leverage > 0
        ):
            achieved_leverage = (raw_size * last_price) / account_equity
            if achieved_leverage < min_leverage:
                label = cap_reason or "max position % limit"
                self._emit_debug(
                    f"{symbol} leverage clipped to {achieved_leverage:.2f}x by {label}"
                )
                leverage_override_reason = cap_reason or label

        max_notional_from_margin = None
        if (
            available_margin_usd is not None
            and available_margin_usd > 0
            and last_price
            and max_leverage
            and max_leverage > 0
        ):
            max_notional_from_margin = available_margin_usd * max_leverage
            current_notional = raw_size * last_price
            if current_notional > max_notional_from_margin:
                raw_size = max_notional_from_margin / last_price
                self._emit_debug(
                    f"{symbol} size clipped by available margin ({available_margin_usd:,.4f} USD)"
                )
                self._record_execution_feedback(
                    symbol,
                    "Size clipped by available margin",
                    level="info",
                    meta={
                        "available_margin_usd": available_margin_usd,
                        "requested_notional": current_notional,
                        "max_notional": max_notional_from_margin,
                        "equity_pct": equity_pct,
                    },
                )

        if (
            not reduce_only
            and account_equity is not None
            and account_equity > 0
            and last_price
            and last_price > 0
        ):
            margin_headroom = None
            if available_margin_usd is not None:
                margin_headroom = max(available_margin_usd, 0.0)
            free_equity = available_equity_for_trade
            if free_equity is None:
                free_equity = max(account_equity - (open_position_notional or 0.0), 0.0)
            # Keep the real (un-leveraged) equity for display / feedback so the guidance
            # snapshot never shows a value larger than account_equity.
            real_free_equity = free_equity
            if (
                margin_headroom is not None
                and margin_headroom > 0
                and max_leverage
                and max_leverage > 0
            ):
                margin_based_notional = margin_headroom * max_leverage
                if margin_based_notional > (free_equity or 0.0):
                    # Override free_equity with the leveraged notional so size-clipping
                    # below allows trades that require leverage beyond raw equity.
                    free_equity = margin_based_notional
            equity_updates = {
                "account_equity": account_equity,
                "open_position_notional": open_position_notional,
                # Store real equity so the guidance display is never inflated to
                # a leveraged notional (which would be > account_equity).
                "equity_available_for_trade": real_free_equity,
                # Store the leveraged capacity under a separate, clearly-named key.
                "max_tradeable_notional_usd": free_equity,
            }
            if margin_headroom is not None:
                equity_updates["margin_available_usd"] = margin_headroom
            if quote_currency:
                equity_updates.setdefault("quote_currency", str(quote_currency).upper())
            self._merge_margin_guidance(symbol, equity_updates)
            margin_exhausted = margin_headroom is None or margin_headroom <= 0
            notional_exhausted = free_equity is None or free_equity <= 0
            if margin_exhausted and notional_exhausted:
                self._emit_debug(
                    f"Execution skipped for {symbol}: no free equity after accounting for open positions"
                )
                self._record_execution_feedback(
                    symbol,
                    "Blocked: all account equity deployed",
                    level="warning",
                    meta={
                        "account_equity": account_equity,
                        "open_position_notional": open_position_notional,
                        "equity_available_for_trade": free_equity,
                        "margin_available_usd": margin_headroom,
                    },
                )
                block_payload = dict(equity_updates)
                block_payload["blocked_reason"] = "free_equity_exhausted"
                self._merge_margin_guidance(symbol, block_payload)
                return False
            current_notional = raw_size * last_price
            if free_equity is not None and current_notional > free_equity + 1e-9:
                previous_size = raw_size
                max_size_from_equity = free_equity / last_price if last_price else 0.0
                if max_size_from_equity <= 0:
                    self._emit_debug(
                        f"Execution skipped for {symbol}: requested notional {current_notional:.4f} exceeds free equity {free_equity:.4f}"
                    )
                    self._record_execution_feedback(
                        symbol,
                        "Blocked: insufficient free equity",
                        level="warning",
                        meta={
                            "account_equity": account_equity,
                            "open_position_notional": open_position_notional,
                            "equity_available_for_trade": free_equity,
                            "requested_notional": current_notional,
                            "margin_available_usd": margin_headroom,
                        },
                    )
                    failure_payload = dict(equity_updates)
                    failure_payload.update(
                        {
                            "blocked_reason": "free_equity_limit",
                            "equity_clip_active": False,
                            "equity_clip_requested_size": previous_size,
                            "equity_clip_requested_notional": current_notional,
                        }
                    )
                    self._merge_margin_guidance(symbol, failure_payload)
                    return False
                clipped_notional = max_size_from_equity * last_price
                clip_delta = current_notional - clipped_notional
                self._emit_debug(
                    f"{symbol} size clipped by available equity (free {free_equity:.4f} USD, requested {current_notional:.4f} USD)"
                )
                self._record_execution_feedback(
                    symbol,
                    "Size clipped by available equity",
                    level="info",
                    meta={
                        "account_equity": account_equity,
                        "open_position_notional": open_position_notional,
                        "equity_available_for_trade": free_equity,
                        "margin_available_usd": margin_headroom,
                        "requested_notional": current_notional,
                        "clipped_notional": clipped_notional,
                    },
                )
                clip_payload = dict(equity_updates)
                clip_payload.update(
                    {
                        "equity_clip_active": True,
                        "equity_clip_reason": "free_equity_limit",
                        "equity_clip_requested_size": previous_size,
                        "equity_clip_target_size": max_size_from_equity,
                        "equity_clip_requested_notional": current_notional,
                        "equity_clip_target_notional": clipped_notional,
                        "equity_clip_notional_delta": clip_delta,
                    }
                )
                self._merge_margin_guidance(symbol, clip_payload)
                raw_size = max_size_from_equity

        tier_cap_limit = None
        tier_max_leverage_used = None
        tier_initial_margin_ratio = None
        if (
            not reduce_only
            and last_price
            and last_price > 0
            and raw_size > 0
        ):
            existing_side_size = side_sizes.get(pos_side, 0.0)
            tier_result = await self._apply_tier_margin_guard(
                symbol=symbol,
                trade_mode=trade_mode,
                pos_side=pos_side,
                existing_side_size=existing_side_size,
                additional_size=raw_size,
                last_price=last_price,
            )
            tier_cap_limit = tier_result.get("tier_max_notional_usd")
            tier_max_leverage_used = tier_result.get("tier_max_leverage")
            tier_initial_margin_ratio = tier_result.get("tier_imr")
            if tier_result.get("blocked"):
                self._emit_debug(
                    f"Execution skipped for {symbol}: insufficient margin at OKX tier requirements"
                )
                self._record_execution_feedback(
                    symbol,
                    "Insufficient margin at OKX tier",
                    level="warning",
                    meta={
                        "tier_imr": tier_initial_margin_ratio,
                        "tier_leverage": tier_max_leverage_used,
                    },
                )
                return False
            adjusted_size = self._extract_float(tier_result.get("size"))
            if adjusted_size is not None and adjusted_size >= 0:
                if tier_result.get("clipped") and adjusted_size < raw_size:
                    self._emit_debug(
                        f"{symbol} size clipped by OKX tier margin limit"
                    )
                    self._record_execution_feedback(
                        symbol,
                        "Size clipped by OKX tier margin",
                        level="info",
                        meta={
                            "tier_imr": tier_initial_margin_ratio,
                            "previous_size": raw_size,
                            "adjusted_size": adjusted_size,
                        },
                    )
                    # If the clipped size would fall below the min_leverage
                    # threshold, proceed anyway — the tier limit is an OKX
                    # constraint, not a dust-trade signal.  Matches the
                    # existing override for position-cap clipping.
                    if (
                        account_equity
                        and account_equity > 0
                        and last_price
                        and last_price > 0
                        and min_leverage
                        and min_leverage > 0
                    ):
                        clipped_leverage = (adjusted_size * last_price) / account_equity
                        if clipped_leverage < min_leverage:
                            leverage_override_reason = "OKX tier margin limit"
                raw_size = adjusted_size
        if tier_cap_limit is not None:
            if max_notional_from_margin is None or tier_cap_limit < max_notional_from_margin:
                max_notional_from_margin = tier_cap_limit

        self._record_execution_limits(
            symbol,
            available_margin_usd=available_margin_usd,
            account_equity_usd=account_equity,
            quote_currency=quote_currency,
            quote_available_usd=quote_available_usd,
            quote_cash_usd=quote_cash_usd,
            max_leverage=tier_max_leverage_used or max_leverage,
            max_notional_usd=max_notional_from_margin,
            tier_max_notional_usd=tier_cap_limit,
            tier_initial_margin_ratio=tier_initial_margin_ratio,
            tier_source="position-tiers" if tier_cap_limit is not None else None,
        )

        spec = self._instrument_specs.get((symbol or "").upper()) or {}
        per_order_limit = None
        if order_type == "market":
            per_order_limit = spec.get("max_market_size") or spec.get("max_limit_size")
        else:
            per_order_limit = spec.get("max_limit_size") or spec.get("max_market_size")
        if per_order_limit and per_order_limit > 0 and (raw_size / ct_val) > per_order_limit:
            previous_size = raw_size
            # per_order_limit is in OKX contracts; convert back to base-token units
            # so raw_size stays in base-token units throughout this function.
            raw_size = per_order_limit * ct_val
            self._emit_debug(
                f"{symbol} size clipped to {per_order_limit:.6f} contracts "
                f"({raw_size:.4f} base-tokens) by OKX per-order limit"
            )
            self._record_execution_feedback(
                symbol,
                "Size clipped by OKX per-order limit",
                level="info",
                meta={
                    "order_type": order_type,
                    "previous_size": previous_size,
                    "per_order_limit": per_order_limit,
                },
            )
            # Re-check bootstrap minimum after per-order clip: for micro-priced
            # tokens (e.g. BONK at 6.8e-6 USDT), OKX's max order size may cap
            # the notional of a single order well below the isolated-wallet seed
            # floor.  Instead of blocking, we split the bootstrap into multiple
            # sequential max-size orders until the cumulative notional reaches
            # the floor — after the first order succeeds the wallet exists, so
            # subsequent orders are regular top-ups.
            if (
                isolated_mode
                and not has_isolated_wallet
                and last_price
                and last_price > 0
            ):
                _post_clip_notional = raw_size * last_price
                _boot_floor = _bootstrap_min_notional or self.OKX_ISOLATED_BOOT_MIN_NOTIONAL_USD
                if _post_clip_notional > 0 and _post_clip_notional < _boot_floor:
                    _bootstrap_order_chunks = min(10, math.ceil(_boot_floor / _post_clip_notional))
                    self._emit_debug(
                        f"{symbol} bootstrap: single order notional {_post_clip_notional:.4f} USDT "
                        f"< floor {_boot_floor:.2f} USDT; "
                        f"will submit {_bootstrap_order_chunks} × {per_order_limit:.0f}-contract "
                        f"orders to seed isolated wallet"
                    )
                    self._record_execution_feedback(
                        symbol,
                        f"Bootstrap multi-chunk: submitting {_bootstrap_order_chunks} sequential "
                        f"{per_order_limit:.0f}-contract orders "
                        f"({_post_clip_notional:.4f} USDT each) to reach seed floor "
                        f"({_boot_floor:.2f} USDT)",
                        level="info",
                        meta={
                            "chunk_notional": _post_clip_notional,
                            "chunks": _bootstrap_order_chunks,
                            "bootstrap_floor_usd": _boot_floor,
                            "per_order_limit_contracts": per_order_limit,
                        },
                    )

        if (
            _strategy_margin is not None
            and _strategy_leverage
            and tier_max_leverage_used
            and 0 < tier_max_leverage_used < _strategy_leverage
            and last_price
            and last_price > 0
        ):
            # The OKX tier caps leverage below the strategy's: keep the margin
            # at risk as configured by shrinking the notional.
            _tier_size = _strategy_margin * tier_max_leverage_used / last_price
            if raw_size > _tier_size:
                self._emit_debug(
                    f"{symbol} OKX tier caps leverage at {tier_max_leverage_used:g}x "
                    f"(< strategy {_strategy_leverage:g}x): notional "
                    f"{raw_size * last_price:.2f} → {_tier_size * last_price:.2f} (margin kept)"
                )
                raw_size = _tier_size

        # min_size and the lot size are OKX *contract* units, while raw_size is
        # in base tokens: compare and quantize in contracts (raw_size / ct_val).
        raw_contracts = raw_size / ct_val
        if raw_contracts < min_size:
            self._emit_debug(
                f"Execution skipped for {symbol}: computed size {raw_contracts:.6f} contracts below minimum {min_size}"
            )
            self._record_execution_feedback(
                symbol,
                f"Blocked: computed size {raw_contracts:.6f} contracts is below instrument minimum {min_size} (too little capital or notional too small)",
                level="warning",
                meta={"raw_size": raw_size, "contracts": raw_contracts, "min_size": min_size, "action": action},
            )
            return False

        quantized_size = self._quantize_order_size(symbol, raw_contracts)
        if quantized_size is None or quantized_size <= 0:
            self._emit_debug(f"Execution skipped for {symbol}: size {raw_contracts:.6f} contracts below lot size")
            self._record_execution_feedback(
                symbol,
                f"Blocked: size {raw_contracts:.6f} contracts rounds to zero after lot-size quantization (too small to place)",
                level="warning",
                meta={"raw_size": raw_size, "contracts": raw_contracts, "action": action},
            )
            return False
        if quantized_size < min_size:
            self._emit_debug(
                f"Execution skipped for {symbol}: quantized size {quantized_size:.6f} contracts below minimum {min_size}"
            )
            self._record_execution_feedback(
                symbol,
                f"Blocked: quantized size {quantized_size:.6f} contracts is below instrument minimum {min_size}",
                level="warning",
                meta={"quantized_size": quantized_size, "min_size": min_size, "action": action},
            )
            return False
        raw_size = quantized_size * ct_val

        if (
            not reduce_only
            and min_leverage
            and min_leverage > 0
            and account_equity
            and account_equity > 0
            and last_price
            and last_price > 0
        ):
            achieved_leverage = (raw_size * last_price) / account_equity
            target_leverage = achieved_leverage
            if achieved_leverage < min_leverage:
                if leverage_override_reason:
                    # Proceed despite low achieved leverage, but still request
                    # min_leverage on OKX so the instrument is correctly configured
                    # (e.g., bootstrap trades must pre-set the leverage even if the
                    # seed notional is smaller than min_leverage × equity).
                    target_leverage = min_leverage
                    self._emit_debug(
                        f"{symbol} leverage {achieved_leverage:.2f}x below minimum {min_leverage:.2f}x but proceeding due to {leverage_override_reason}; setting OKX leverage to {min_leverage:.2f}x"
                    )
                else:
                    self._emit_debug(
                        f"Execution skipped for {symbol}: leverage {achieved_leverage:.2f}x below minimum {min_leverage:.2f}x"
                    )
                    self._record_execution_feedback(
                        symbol,
                        "Blocked by minimum leverage guardrail",
                        level="warning",
                        meta={
                            "min_leverage": min_leverage,
                            "achieved_leverage": achieved_leverage,
                            "account_equity": account_equity,
                            "price": last_price,
                            "leverage_override_reason": leverage_override_reason,
                        },
                    )
                    return False
        if not reduce_only and (target_leverage is None or target_leverage <= 0) and account_equity and account_equity > 0 and last_price and last_price > 0:
            target_leverage = (raw_size * last_price) / account_equity
        if not reduce_only and target_leverage is not None:
            if tier_max_leverage_used and tier_max_leverage_used > 0:
                target_leverage = min(target_leverage, tier_max_leverage_used)
            if max_leverage and max_leverage > 0:
                target_leverage = min(target_leverage, max_leverage)
            if min_leverage and min_leverage > 0:
                target_leverage = max(target_leverage, min_leverage)
        if not reduce_only and (target_leverage is None or target_leverage <= 0):
            fallback = None
            if max_leverage and max_leverage > 0:
                fallback = max_leverage
            elif min_leverage and min_leverage > 0:
                fallback = min_leverage
            if fallback:
                target_leverage = max(fallback, 1.0)
        if not reduce_only and _strategy_leverage is not None:
            target_leverage = _strategy_leverage
            if tier_max_leverage_used and tier_max_leverage_used > 0:
                target_leverage = min(target_leverage, tier_max_leverage_used)

        attach_algo_orders: list[dict[str, Any]] | None = None
        attachments_take_profit = None
        attachments_stop_loss = None
        # wick_rejection ``tp_order_mode = "limit"``: only the stop is attached
        # (or placed as an algo); the take profit goes in as a resting
        # reduce-only limit order once the position is open.
        _owned_exit = StrategyExitParams.from_dict(decision.get("_strategy_exit"))
        tp_as_limit = bool(
            not reduce_only and _owned_exit is not None and _owned_exit.tp_order_mode == "limit"
        )
        if reduce_only:
            await self._cancel_position_protection(symbol)
            take_profit_price = None
            stop_loss_price = None
            requested_take_profit = None
            requested_stop_loss = None
        else:
            attachments_take_profit = requested_take_profit
            attachments_stop_loss = requested_stop_loss
            if require_stop and attachments_stop_loss is None:
                self._record_execution_feedback(
                    symbol,
                    "Blocked: stop-loss required by guardrail",
                    level="warning",
                    meta={
                        "guardrail": "require_protection",
                        "take_profit_supplied": attachments_take_profit is not None,
                        "stop_loss_supplied": attachments_stop_loss is not None,
                    },
                )
                self._emit_debug(
                    f"Execution skipped for {symbol}: stop-loss required by guardrail"
                )
                return False
            if require_protection and attachments_take_profit is None:
                # If the LLM supplied a TP but got the direction wrong, snap it
                # to the nearest valid value rather than blocking the trade.
                # Only snap when LLM provided something; no TP at all → block.
                if _llm_raw_take_profit and _llm_raw_take_profit > 0 and last_price and last_price > 0:
                    _snapped_tp = self._snap_take_profit_to_valid(action, last_price, symbol)
                    if _snapped_tp:
                        attachments_take_profit = _snapped_tp
                        self._emit_debug(
                            f"{symbol} require_protection: snapped wrong-direction TP "
                            f"{_llm_raw_take_profit:.6f} → {_snapped_tp:.6f}"
                        )
                if attachments_take_profit is None:
                    self._record_execution_feedback(
                        symbol,
                        "Blocked: take-profit required by guardrail",
                        level="warning",
                        meta={
                            "guardrail": "require_protection",
                            "take_profit_supplied": False,
                            "stop_loss_supplied": attachments_stop_loss is not None,
                        },
                    )
                    self._emit_debug(
                        f"Execution skipped for {symbol}: take-profit required by guardrail"
                    )
                    return False
            if attachments_take_profit or attachments_stop_loss:
                await self._cancel_position_protection(symbol)
                if last_price and last_price > 0:
                    _adjust_tp_enabled = bool(guardrails.get("adjust_invalid_tp", False))
                    _adjust_tp_pct_okx = self._extract_float(guardrails.get("adjust_invalid_tp_pct")) or 0.10
                    _adjust_tp_lev = max(target_leverage or 1.0, 1.0)
                    _adjust_tp_pct = _adjust_tp_pct_okx / _adjust_tp_lev
                    attachments_take_profit = self._drop_conflicting_target(
                        symbol=symbol,
                        action=action,
                        target=attachments_take_profit,
                        reference_price=last_price,
                        kind="take-profit",
                        stage="pre-order attachment",
                        adjust_pct=_adjust_tp_pct if _adjust_tp_enabled else None,
                    )
                    attachments_stop_loss = self._drop_conflicting_target(
                        symbol=symbol,
                        action=action,
                        target=attachments_stop_loss,
                        reference_price=last_price,
                        kind="stop-loss",
                        stage="pre-order attachment",
                    )
                    if require_stop and attachments_stop_loss is None:
                        self._record_execution_feedback(
                            symbol,
                            "Blocked: stop-loss rejected by guardrail",
                            level="warning",
                            meta={
                                "guardrail": "require_protection",
                                "take_profit_supplied": attachments_take_profit is not None,
                                "stop_loss_supplied": False,
                                "reason": "dropped during validation",
                            },
                        )
                        self._emit_debug(
                            f"Execution skipped for {symbol}: stop-loss dropped during validation"
                        )
                        return False
                    if require_protection and attachments_take_profit is None:
                        self._record_execution_feedback(
                            symbol,
                            "Blocked: take-profit dropped by guardrail",
                            level="warning",
                            meta={
                                "guardrail": "require_protection",
                                "take_profit_supplied": False,
                                "stop_loss_supplied": attachments_stop_loss is not None,
                                "reason": "dropped during validation",
                            },
                        )
                        self._emit_debug(
                            f"Execution skipped for {symbol}: take-profit dropped during validation"
                        )
                        return False
                    if attachments_take_profit or attachments_stop_loss:
                        attach_algo_orders = self._build_attach_algo_orders(
                            take_profit_price=None if tp_as_limit else attachments_take_profit,
                            stop_loss_price=attachments_stop_loss,
                            symbol=symbol,
                            action=action,
                        )
                else:
                    if require_protection:
                        self._record_execution_feedback(
                            symbol,
                            "Blocked: cannot validate TP/SL without current price (require_protection enabled)",
                            level="warning",
                            meta={
                                "guardrail": "require_protection",
                                "action": action,
                                "reason": "last price unavailable for direction validation",
                            },
                        )
                        self._emit_debug(
                            f"Execution skipped for {symbol}: require_protection=True but last price is unavailable"
                        )
                        return False
                    self._emit_debug(
                        f"Skipping attached TP/SL for {symbol}: missing last price for validation"
                    )

        client_order_id = self._generate_client_order_id()
        try:
            _pre_order_diag = {
                "symbol": symbol,
                "side": side,
                "raw_size": raw_size,
                "last_price": last_price,
                "notional": round(raw_size * last_price, 4) if last_price else None,
                "trade_mode": trade_mode,
                "isolated_mode": isolated_mode,
                "available_margin_usd": available_margin_usd,
                "account_equity": account_equity,
                "min_leverage": min_leverage,
                "max_leverage": max_leverage,
                "target_leverage": target_leverage,
                "guardrail_notional_cap": guardrail_notional_cap,
                "quote_currency": quote_currency,
            }
            self._emit_debug(
                f"[51008-diag] {symbol} pre-submit state: {json.dumps(_pre_order_diag, default=str)}"
            )
        except Exception:
            pass
        # Reserve this order's notional so any concurrent symbol handler that
        # hasn't yet computed its equity cap will see the commitment and reduce
        # its own budget accordingly (avoids double-spending the USDT pool).
        # Convert raw_size (base-token units) to OKX contract units for submission.
        # raw_size = notional / last_price (base tokens); OKX sz = raw_size / ct_val (contracts).
        # Re-quantize at contract granularity so the sz field is a valid lot multiple.
        # Every ctVal other than 1 needs the division, including ctVal < 1
        # (BTC 0.01, RIVER/VANA 0.1).  It used to run only for ctVal > 1, so
        # live 2026-11-30 VANA and 2026-12-01 RIVER (ctVal 0.1) sent the
        # base-token count as the contract count: 206 RIVER went out as sz=206
        # = 20.6 RIVER, a tenth of the 50 USDT margin.
        if abs(ct_val - 1.0) > 1e-12:
            _okx_sz = raw_size / ct_val
            _okx_sz_quantized = self._quantize_order_size(symbol, _okx_sz)
            if _okx_sz_quantized is not None and _okx_sz_quantized > 0:
                okx_sz: float = _okx_sz_quantized
            else:
                okx_sz = math.floor(_okx_sz) if _okx_sz >= 1 else _okx_sz
            if okx_sz <= 0:
                self._emit_debug(
                    f"Execution skipped for {symbol}: contract count {_okx_sz:.4f} rounded "
                    f"to zero after ctVal={ct_val} division (raw_size={raw_size:.4f})"
                )
                return False
            self._emit_debug(
                f"{symbol} ctVal={ct_val}: raw_size {raw_size:.4f} base-tokens "
                f"→ {okx_sz:.4f} OKX contracts "
                f"(notional ≈ {okx_sz * ct_val * last_price:.4f} USDT)"
            )
        else:
            # ct_val == 1.0: base tokens and contracts are the same unit.
            # Re-quantize defensively to guard against any floating-point drift
            # introduced by chunking, equity-clip, or downsize logic above.
            _okx_sz_quantized = self._quantize_order_size(symbol, raw_size)
            okx_sz = _okx_sz_quantized if (_okx_sz_quantized is not None and _okx_sz_quantized > 0) else raw_size
        # Scale up entry orders whose final notional is below the configured minimum.
        if not reduce_only and last_price and last_price > 0:
            _min_trade_notional = self._extract_float(guardrails.get("min_trade_notional_usd"))
            if _min_trade_notional and _min_trade_notional > 0:
                _final_notional = okx_sz * ct_val * last_price
                if _final_notional < _min_trade_notional:
                    # Target: smallest lot-aligned size whose notional >= minimum.
                    _target_raw_sz = _min_trade_notional / (ct_val * last_price)
                    spec = self._instrument_specs.get((symbol or "").upper()) or {}
                    _lot = spec.get("lot_size") or 0.0
                    if _lot > 0:
                        _scaled_okx_sz = math.ceil((_target_raw_sz - 1e-9) / _lot) * _lot
                    else:
                        _scaled_okx_sz = _target_raw_sz
                    _scaled_notional = _scaled_okx_sz * ct_val * last_price
                    self._emit_debug(
                        f"{symbol} notional {_final_notional:.2f} USDT below "
                        f"min_trade_notional_usd={_min_trade_notional:.2f}; "
                        f"scaling up: okx_sz {okx_sz:.4f} → {_scaled_okx_sz:.4f} "
                        f"(notional ≈ {_scaled_notional:.2f} USDT)"
                    )
                    self._record_execution_feedback(
                        symbol,
                        f"Trade notional scaled up from {_final_notional:.2f} to {_scaled_notional:.2f} USDT to meet minimum",
                        level="info",
                        meta={
                            "original_notional_usd": _final_notional,
                            "scaled_notional_usd": _scaled_notional,
                            "min_trade_notional_usd": _min_trade_notional,
                            "original_okx_sz": okx_sz,
                            "scaled_okx_sz": _scaled_okx_sz,
                        },
                    )
                    okx_sz = _scaled_okx_sz
                    raw_size = okx_sz * ct_val
        if not reduce_only and raw_size and last_price and last_price > 0:
            self._pending_notional[symbol] = raw_size * last_price * _bootstrap_order_chunks
        try:
            order: dict[str, Any] | None = None
            attachments_used: bool = False
            for _chunk_idx in range(_bootstrap_order_chunks):
                _chunk_order_id = (
                    client_order_id
                    if _chunk_idx == 0
                    else self._generate_client_order_id()
                )
                # Only the first chunk is a true bootstrap (no wallet yet);
                # subsequent chunks go in as normal isolated orders.
                _is_bootstrap_chunk = (isolated_mode and not has_isolated_wallet and _chunk_idx == 0)
                _chunk_order, _chunk_attachments = await self._submit_order(
                    symbol=symbol,
                    side=side,
                    pos_side=pos_side,
                    size=okx_sz,
                    trade_mode=trade_mode,
                    order_type=order_type,
                    reduce_only=reduce_only,
                    client_order_id=_chunk_order_id,
                    attach_algo_orders=attach_algo_orders if _chunk_idx == 0 else None,
                    margin_currency=quote_currency,
                    leverage=target_leverage,
                    dual_side_mode=dual_side_mode,
                    reference_price=ct_val * last_price,
                    isolated_bootstrap=_is_bootstrap_chunk,
                    bootstrap_min_notional=_bootstrap_min_notional,
                )
                if not _chunk_order:
                    if _chunk_idx == 0:
                        # First chunk failed — nothing opened, treat as full failure
                        order = None
                    else:
                        # Partial success: wallet seeded, but extra top-up chunk failed.
                        # Use the last successful order as the result.
                        self._emit_debug(
                            f"{symbol} bootstrap chunk {_chunk_idx + 1}/{_bootstrap_order_chunks} "
                            f"failed; using partial seed from {_chunk_idx} chunk(s)"
                        )
                    break
                order = _chunk_order
                attachments_used = _chunk_attachments
                if _bootstrap_order_chunks > 1:
                    _cid = _chunk_order.get("ordId") or _chunk_order_id
                    self._emit_debug(
                        f"{symbol} bootstrap chunk {_chunk_idx + 1}/{_bootstrap_order_chunks} "
                        f"placed ({_cid})"
                    )
        finally:
            self._pending_notional.pop(symbol, None)
        if not order:
            self._emit_debug(f"Order placement failed for {symbol}")
            return False

        order_id = order.get("ordId") or order.get("orderId") or client_order_id
        self._emit_debug(
            f"OKX order submitted {side.upper()} {raw_size:.4f} {symbol} ({order_id})"
        )
        self._record_execution_feedback(
            symbol,
            "Order submitted",
            level="info",
            meta={
                "order_id": order_id,
                "side": side.upper(),
                "size": round(raw_size, 6),
                "trade_mode": trade_mode,
                "bootstrap_chunks": _bootstrap_order_chunks if _bootstrap_order_chunks > 1 else None,
            },
        )

        executed_size = self._extract_float(order.get("fillSz") or order.get("sz")) or raw_size
        executed_price = (
            self._extract_float(order.get("fillPx") or order.get("avgPx"))
            or last_price
        )
        fee_value = self._extract_float(order.get("fee") or order.get("fillFee"))
        if fee_value is not None:
            fee_value = abs(fee_value)

        take_profit_price = requested_take_profit
        stop_loss_price = requested_stop_loss
        reference_for_protection = executed_price or last_price
        reprice_reference = reference_for_protection or last_price
        if not reduce_only and reprice_reference and reprice_reference > 0:
            take_profit_price = self._reprice_target_from_ratio(
                symbol=symbol,
                action=action,
                kind="take-profit",
                reference_price=reprice_reference,
                existing_target=take_profit_price,
                ratio_hint=take_profit_ratio,
            )
            stop_loss_price = self._reprice_target_from_ratio(
                symbol=symbol,
                action=action,
                kind="stop-loss",
                reference_price=reprice_reference,
                existing_target=stop_loss_price,
                ratio_hint=stop_loss_ratio,
            )
        _adjust_tp_enabled = bool(guardrails.get("adjust_invalid_tp", False))
        _adjust_tp_pct_okx = self._extract_float(guardrails.get("adjust_invalid_tp_pct")) or 0.10
        _adjust_tp_lev = max(target_leverage or 1.0, 1.0)
        _adjust_tp_pct = _adjust_tp_pct_okx / _adjust_tp_lev
        take_profit_price = self._drop_conflicting_target(
            symbol=symbol,
            action=action,
            target=take_profit_price,
            reference_price=reference_for_protection,
            kind="take-profit",
            stage="post-fill",
            adjust_pct=_adjust_tp_pct if _adjust_tp_enabled else None,
        )
        stop_loss_price = self._drop_conflicting_target(
            symbol=symbol,
            action=action,
            target=stop_loss_price,
            reference_price=reference_for_protection,
            kind="stop-loss",
            stage="post-fill",
        )
        final_targets_present = bool(take_profit_price or stop_loss_price)

        if not reduce_only and final_targets_present:
            protection_ready = False
            if attachments_used and (attachments_take_profit or attachments_stop_loss):
                protection_ready = await self._confirm_attached_protection(
                    symbol=symbol,
                    order_id=str(order_id),
                    take_profit_price=None if tp_as_limit else attachments_take_profit,
                    stop_loss_price=attachments_stop_loss,
                    attach_client_id=next(
                        (
                            a.get("attachAlgoClOrdId")
                            for a in (attach_algo_orders or [])
                            if isinstance(a, dict) and a.get("attachAlgoClOrdId")
                        ),
                        None,
                    ),
                )
                if not protection_ready:
                    self._emit_debug(
                        f"Attached TP/SL for {symbol} not confirmed; falling back to standalone algo"
                    )
            if not protection_ready:
                protection_placed = await self._refresh_position_protection(
                    symbol=symbol,
                    trade_mode=trade_mode,
                    action=action,
                    take_profit_price=None if tp_as_limit else take_profit_price,
                    stop_loss_price=stop_loss_price,
                    dual_side_mode=dual_side_mode,
                    pos_side=pos_side,
                )
                if not protection_placed and require_protection:
                    self._record_execution_feedback(
                        symbol,
                        "WARNING: trade executed but TP/SL protection could not be placed on OKX",
                        level="warning",
                        meta={
                            "guardrail": "require_protection",
                            "action": action,
                            "take_profit": take_profit_price,
                            "stop_loss": stop_loss_price,
                        },
                    )

        if tp_as_limit and take_profit_price:
            self._schedule_limit_take_profit(
                symbol=symbol,
                trade_mode=trade_mode,
                action=action,
                take_profit_price=take_profit_price,
                dual_side_mode=dual_side_mode,
                pos_side=pos_side,
            )

        _is_launcher_decision = str(decision.get("_decision_origin") or "").lower() == "launcher"
        if not reduce_only and _is_launcher_decision:
            entry_side = "long" if side == "buy" else "short"
            strat_key = (
                f"{decision.get('_strategy_name')}:{symbol.upper()}"
                if decision.get("_strategy_name")
                else symbol.upper()
            )
            self._launcher_in_position[strat_key] = {
                "side": entry_side,
                "pos_side": pos_side,
                "strategy": decision.get("_strategy_name"),
                # Strategy-sized entries (wick_rejection): the trigger sums
                # this for max_total_margin_pct.
                "margin_usd": self._extract_float(decision.get("_margin_usd")),
                "opened_at": time.time(),
            }
            self._seed_trade_mgmt_state(
                symbol=symbol,
                side=entry_side,
                strategy_name=decision.get("_strategy_name"),
                attach_algo_orders=attach_algo_orders,
                entry_price=executed_price or last_price,
                tp_price=take_profit_price,
                sl_price=stop_loss_price,
                strategy_exit=decision.get("_strategy_exit"),
            )
            if decision.get("_strategy_name") == "wick_rejection":
                try:
                    self._note_wr_addon_entry(
                        symbol=symbol,
                        side=entry_side,
                        signal_price=self._extract_float(decision.get("_signal_price")) or last_price,
                        entry_price=executed_price or last_price,
                        tp_price=take_profit_price,
                        sl_price=stop_loss_price,
                        order_id=order_id,
                    )
                except Exception as exc:  # research hook must never block an entry
                    self._emit_debug(f"WR add-on shadow: {symbol} entry note failed: {exc}")

        await self._record_trade_execution(
            symbol=symbol,
            side=side,
            price=executed_price,
            amount=executed_size,
            rationale=decision.get("rationale"),
            fee=fee_value,
            is_close=reduce_only,
            strategy_name=decision.get("_strategy_name"),
            okx_order_id=str(order_id) if not reduce_only else None,
        )
        return True

    async def _persist_equity(self, snapshot: dict[str, Any]) -> None:
        """Best-effort persistence of equity metrics so historical curves can be plotted."""
        if not self.settings.database_url:
            return
        try:
            await insert_equity_point(
                account_equity=snapshot.get("account_equity"),
                total_account_value=snapshot.get("total_account_value"),
                total_eq_usd=snapshot.get("total_eq_usd"),
            )
        except Exception as exc:  # pragma: no cover - persistence best-effort
            logger.debug("Failed to persist equity point: %s", exc)

    @staticmethod
    def _last_value(frame: pd.DataFrame | None, column: str) -> float | None:
        """Return the most recent numeric value from a pandas DataFrame column."""
        if frame is None or column not in frame or frame.empty:
            return None
        series = frame[column]
        return float(series.iloc[-1]) if not series.empty else None

    @staticmethod
    def _column_value(frame: pd.DataFrame | None, candidates: list[str]) -> float | None:
        """Return the first available column value from a list of candidate names."""
        for name in candidates:
            value = MarketService._last_value(frame, name)
            if value is not None:
                return value
        return None

    @staticmethod
    def _series_to_list(series: pd.Series | None, limit: int = 200) -> list[float]:
        """Convert a pandas Series into a bounded list of floats, dropping NaNs."""
        if series is None:
            return []
        return [float(val) for val in series.dropna().tolist()[-limit:]]

    @staticmethod
    def _frame_column_to_list(frame: pd.DataFrame | None, column: str, limit: int = 200) -> list[float]:
        """Convert a DataFrame column into a bounded list of floats."""
        if frame is None or column not in frame:
            return []
        return [float(val) for val in frame[column].dropna().tolist()[-limit:]]

    def _normalize_bar(self, value: str | None) -> str:
        """Map user-provided timeframe strings to OKX-compatible bar identifiers."""
        if not value:
            return self.DEFAULT_TIMEFRAME
        candidate = value.strip()
        return self._TIMEFRAME_CHOICES.get(candidate.lower(), self.DEFAULT_TIMEFRAME)

    async def set_ohlc_bar(self, value: str) -> None:
        """Update the OHLC timeframe used for indicator calculations and republish snapshot."""
        bar = self._normalize_bar(value)
        if bar == self._ohlc_bar:
            return
        self._ohlc_bar = bar
        self._emit_debug(f"OHLC timeframe set to {bar}")
        await self._publish_snapshot()

    @staticmethod
    def _safe_data(response: Any) -> list[Any]:
        """Normalize OKX responses into list form, regardless of nested structure."""
        if isinstance(response, dict):
            data = response.get("data")
            if isinstance(data, list):
                return data
        if isinstance(response, list):
            return response
        return []

    async def _guarded_to_thread(
        self,
        sem: asyncio.Semaphore,
        fn: Callable[..., Any],
        /,
        *args: Any,
        **kwargs: Any,
    ) -> Any:
        """Run ``fn`` in a worker thread while holding ``sem``.

        Serializes access to a shared, non-thread-safe OKX ``httpx.Client``
        instance (see the semaphore block in ``__init__``). The semaphore is
        released even if ``fn`` raises, so a failing call never deadlocks
        subsequent callers.
        """
        async with sem:
            return await asyncio.to_thread(fn, *args, **kwargs)

    @staticmethod
    def _price_from_ticker(ticker: dict[str, Any] | None) -> float | None:
        """Extract a usable price field from heterogeneous OKX ticker payloads."""
        if not ticker:
            return None
        for key in ("last", "lastPx", "px", "close", "askPx", "bidPx"):
            value = ticker.get(key)
            if value in (None, ""):
                continue
            try:
                price = float(value)
            except (TypeError, ValueError):
                continue
            if price > 0:
                return price
        return None

    @staticmethod
    def _normalize_order_book(data: dict[str, Any]) -> dict[str, Any]:
        """Truncate and coerce order book arrays into floats for downstream math."""
        bids = [[float(price), float(size)] for price, size, *_ in data.get("bids", [])][:20]
        asks = [[float(price), float(size)] for price, size, *_ in data.get("asks", [])][:20]
        return {"bids": bids, "asks": asks, "ts": data.get("ts")}

    def _build_account_api(self) -> Any | None:
        """Instantiate the OKX AccountAPI adapter when credentials and SDK are available."""
        if OkxAccount is None:
            logger.warning("okx SDK not installed; AccountAPI unavailable")
            return None
        if not (self.settings.okx_api_key and self.settings.okx_secret_key and self.settings.okx_passphrase):
            logger.warning("OKX credentials missing; AccountAPI disabled")
            return None
        raw_api = OkxAccount.AccountAPI(
            api_key=self.settings.okx_api_key,
            api_secret_key=self.settings.okx_secret_key,
            passphrase=self.settings.okx_passphrase,
            flag=self._okx_flag,
        )
        self._apply_client_timeout(raw_api)
        return OkxAccountAdapter(raw_api)

    def _build_market_api(self) -> Any | None:
        """Create the MarketAPI client used for ticker/order-book retrievals."""
        if OkxMarket is None:
            logger.warning("python-okx not installed; MarketAPI unavailable")
            return None
        client = OkxMarket.MarketAPI(flag=self._okx_flag)
        self._apply_client_timeout(client)
        return client

    @classmethod
    def _apply_client_timeout(cls, client: Any) -> None:
        """Set a generous read timeout on an OKX ``httpx.Client`` instance.

        ``OkxClient.__init__`` does not accept a ``timeout`` kwarg and does
        not forward one to ``httpx.Client``, so the default 5s read timeout
        applies. That is too short for some OKX endpoints (candles for
        obscure symbols, fills-history, long/short ratio), which then raise
        ``httpx.ReadTimeout`` ("The read operation timed out") before our
        outer ``asyncio.wait_for`` ceiling ever fires. Setting the writable
        ``timeout`` attribute after construction fixes this without patching
        vendored code. No-op for non-httpx clients (e.g. test stubs).
        """
        try:
            client.timeout = cls.OKX_CLIENT_TIMEOUT
        except Exception:  # pragma: no cover - test stubs / non-httpx clients
            pass

    def _build_candle_pool(self, size: int | None = None) -> list[tuple[Any, asyncio.Semaphore]]:
        """Build the pool of independent MarketAPI clients used for candle fetches.

        Each pool member is a fresh ``OkxMarket.MarketAPI`` instance (so its
        underlying ``httpx.Client`` is never shared across threads) paired
        with its own ``asyncio.Semaphore(1)``. Candle fetches acquire a free
        slot, drive that one client from a single worker thread, and release
        the slot on completion — giving up to ``CANDLE_CLIENT_POOL_SIZE``
        concurrent candle calls without any thread-safety violations.

        Candle data is public, so the pool always uses the production-flag
        endpoint (``flag="0"``) regardless of trading mode; this matches the
        pre-existing ``_market_api_prod`` behavior for paper-trading sessions.
        """
        if OkxMarket is None:
            return []
        size = max(1, int(size if size is not None else self.CANDLE_CLIENT_POOL_SIZE))
        flag = "0" if self._okx_flag != "0" else self._okx_flag
        pool: list[tuple[Any, asyncio.Semaphore]] = []
        for _ in range(size):
            client = OkxMarket.MarketAPI(flag=flag)
            self._apply_client_timeout(client)
            pool.append((client, asyncio.Semaphore(1)))
        return pool

    def _build_ls_ratio_pool(self) -> list[tuple[Any, asyncio.Semaphore]]:
        """Build the pool of independent TradingDataAPI clients for L/S ratio fetches.

        Mirrors ``_build_candle_pool``: each member is a fresh
        ``OkxTrading.TradingDataAPI`` instance (so its ``httpx.Client`` is
        never shared across threads) paired with its own ``Semaphore(1)``.
        The long/short-ratio endpoint is fetched concurrently for every
        symbol each refresh, so without a pool the single shared
        ``_trading_api`` client (guarded by ``_trading_api_sem``) serializes
        all those calls and later symbols time out at the 10s ``wait_for``
        ceiling while queued behind the semaphore.
        """
        if OkxTrading is None:
            return []
        size = max(1, self.LS_RATIO_CLIENT_POOL_SIZE)
        pool: list[tuple[Any, asyncio.Semaphore]] = []
        for _ in range(size):
            client = OkxTrading.TradingDataAPI(flag=self._okx_flag)
            self._apply_client_timeout(client)
            pool.append((client, asyncio.Semaphore(1)))
        return pool

    async def _acquire_pool_slot(
        self,
        pool: list[tuple[Any, asyncio.Semaphore]],
    ) -> tuple[Any, asyncio.Semaphore] | None:
        """Return a free slot from ``pool``, waiting for one if all are busy.

        Iterates the pool and awaits the first available semaphore. Because
        each semaphore is ``Semaphore(1)``, at most one coroutine holds a
        given slot at a time. Returns ``None`` only when the pool is empty
        (python-okx not installed); callers fall back to the shared-client
        path in that case.
        """
        # Fast path: grab the first currently-free slot without awaiting.
        # asyncio.Semaphore exposes locked() but no non-blocking acquire, so
        # we use the internal value to detect a free slot and then await
        # acquire() which returns immediately when the slot is free.
        for client, sem in pool:
            if not sem.locked():
                await sem.acquire()
                return client, sem
        # All slots busy: wait for whichever slot frees first.  (Waiting on
        # the first slot only serialised every queued call onto one client:
        # a burst of N calls ran 8 in parallel, then the rest one at a time.)
        while pool:
            waiters = [asyncio.ensure_future(sem.acquire()) for _client, sem in pool]
            try:
                await asyncio.wait(waiters, return_when=asyncio.FIRST_COMPLETED)
            finally:
                for w in waiters:
                    if not w.done():
                        w.cancel()
                await asyncio.gather(*waiters, return_exceptions=True)
            won = [
                i for i, w in enumerate(waiters)
                if not w.cancelled() and w.exception() is None
            ]
            if won:
                # Several may have been granted together: keep one, hand the
                # others straight back.
                for i in won[1:]:
                    pool[i][1].release()
                return pool[won[0]]
        return None

    async def _acquire_candle_slot(self) -> tuple[Any, asyncio.Semaphore] | None:
        """Return a free candle-pool slot (thin wrapper over _acquire_pool_slot).

        Inside ``_wr_candle_priority`` the wick_rejection trigger's own pool
        serves the call.
        """
        if _WR_CANDLE_PRIORITY.get():
            wr_pool = getattr(self, "_wr_candle_pool", None)
            if wr_pool:
                return await self._acquire_pool_slot(wr_pool)
        return await self._acquire_pool_slot(self._candle_pool)

    def _build_public_api(self) -> Any | None:
        """Create the PublicAPI client for instruments, funding, and open-interest info."""
        if OkxPublic is None:
            logger.warning("python-okx not installed; PublicAPI unavailable")
            return None
        client = OkxPublic.PublicAPI(flag=self._okx_flag)
        self._apply_client_timeout(client)
        return client

    def _build_trading_api(self) -> Any | None:
        """Instantiate the TradingDataAPI client for long/short ratios and analytics."""
        if OkxTrading is None:
            logger.warning("python-okx not installed; TradingDataAPI unavailable")
            return None
        client = OkxTrading.TradingDataAPI(flag=self._okx_flag)
        self._apply_client_timeout(client)
        return client

    def _build_trade_api(self) -> Any | None:
        """Build the TradeAPI adapter that routes order placement through okx-sdk."""
        if OkxTrade is None:
            logger.warning("okx SDK not installed; TradeAPI unavailable")
            return None
        if not (self.settings.okx_api_key and self.settings.okx_secret_key and self.settings.okx_passphrase):
            logger.warning("OKX credentials missing; TradeAPI disabled")
            return None
        raw_api = OkxTrade.TradeAPI(
            api_key=self.settings.okx_api_key,
            api_secret_key=self.settings.okx_secret_key,
            passphrase=self.settings.okx_passphrase,
            flag=self._okx_flag,
        )
        self._apply_client_timeout(raw_api)
        return OkxTradeAdapter(raw_api)

    def _build_funding_api(self) -> Any | None:
        """Instantiate the FundingAPI client for wallet transfers and balance queries."""
        if OkxFunding is None:
            logger.warning("python-okx not installed; FundingAPI unavailable")
            return None
        if not (self.settings.okx_api_key and self.settings.okx_secret_key and self.settings.okx_passphrase):
            logger.warning("OKX credentials missing; FundingAPI disabled")
            return None
        client = OkxFunding.FundingAPI(
            api_key=self.settings.okx_api_key,
            api_secret_key=self.settings.okx_secret_key,
            passphrase=self.settings.okx_passphrase,
            flag=self._okx_flag,
        )
        self._apply_client_timeout(client)
        return client

    def _rebuild_okx_clients(self) -> None:
        """Recreate all OKX REST clients, typically after flipping env flags or credentials."""
        self._account_api = self._build_account_api()
        self._market_api = self._build_market_api()
        # Production-flag MarketAPI used as candle fallback when demo flag returns no data.
        # Candle data is public; production candles are accurate for paper-trading analysis.
        self._market_api_prod: Any | None = (
            OkxMarket.MarketAPI(flag="0") if OkxMarket and self._okx_flag != "0" else None
        )
        if self._market_api_prod is not None:
            self._apply_client_timeout(self._market_api_prod)
        self._public_api = self._build_public_api()
        self._trading_api = self._build_trading_api()
        self._trade_api = self._build_trade_api()
        self._funding_api = self._build_funding_api()
        # Reset the per-client serializing semaphores so an in-flight task can't
        # hold a stale semaphore across a client swap (semaphores are cheap to
        # recreate; the old ones are simply garbage-collected once released).
        self._account_api_sem = asyncio.Semaphore(1)
        self._market_api_sem = asyncio.Semaphore(1)
        self._market_api_prod_sem = asyncio.Semaphore(1)
        self._public_api_sem = asyncio.Semaphore(1)
        self._trading_api_sem = asyncio.Semaphore(1)
        self._trade_api_sem = asyncio.Semaphore(1)
        self._funding_api_sem = asyncio.Semaphore(1)
        # Rebuild the candle client pool so the new flag/credentials take
        # effect and stale pool members aren't driven after a client swap.
        self._candle_pool = self._build_candle_pool()
        self._wr_candle_pool = self._build_candle_pool(self.WR_CANDLE_CLIENT_POOL_SIZE)
        # Rebuild the long/short-ratio pool for the same reason.
        self._ls_ratio_pool = self._build_ls_ratio_pool()

    @staticmethod
    def _format_size(value: float) -> str:
        """Format contract sizes with trimmed trailing zeros for OKX payloads."""
        return (f"{value:.6f}".rstrip("0").rstrip(".") or "0") if value is not None else "0"

    def _format_price(self, value: float, symbol: str | None = None) -> str:
        """Format a price for OKX payloads, rounded to the instrument's tick size.

        For most instruments the legacy 8-decimal format is sufficient, but for
        micro-priced tokens (e.g. SATS-USDT-SWAP at ~1e-8) 8 decimals truncates
        the TP/SL to the same value as the entry price, which OKX rejects with
        ``51050`` ("TP price should be higher than the primary order price").
        Rounding to the instrument's ``tickSz`` and then formatting with enough
        significant digits preserves the real price level for those instruments.
        """
        if value is None:
            return "0"
        tick_size = 0.0
        if symbol:
            spec = self._instrument_specs.get((symbol or "").upper())
            if spec:
                tick_size = self._extract_float(spec.get("tick_size")) or 0.0
        if tick_size and tick_size > 0:
            rounded = round(value / tick_size) * tick_size
            # Choose a decimal count that comfortably represents the tick size
            # (e.g. tick 1e-10 needs ~10 decimals).  Cap at 18 to avoid float noise.
            decimals = max(8, int(math.ceil(-math.log10(tick_size))))
            decimals = min(decimals, 18)
            return (f"{rounded:.{decimals}f}".rstrip("0").rstrip(".") or "0")
        return (f"{value:.8f}".rstrip("0").rstrip(".") or "0")

    @staticmethod
    def _format_leverage(value: float) -> str:
        """Format leverage inputs while preventing non-positive values."""
        if value is None or value <= 0:
            return "1"
        return (f"{value:.4f}".rstrip("0").rstrip(".") or "1")

    @staticmethod
    def _leverage_cache_key(symbol: str, pos_side: str) -> str:
        """Return the dictionary key used to memoize last-set leverage per symbol/side."""
        safe_symbol = (symbol or "").upper()
        safe_side = (pos_side or "net").lower()
        return f"{safe_symbol}::{safe_side}"

    @staticmethod
    def _generate_client_order_id(prefix: str = "tai2") -> str:
        """Generate a short, unique client order ID compatible with OKX limits."""
        safe_prefix = _sanitize_client_order_prefix(prefix) or "tai2"
        timestamp = str(int(time.time() * 1000))
        random_suffix = secrets.token_hex(3)
        value = f"{safe_prefix}{timestamp}{random_suffix}"
        return value[:32]

    @staticmethod
    def _is_bot_client_order_id(cl_order_id: str) -> bool:
        """Return True if *cl_order_id* matches a known bot-generated prefix.

        Used by the fill reconciler to distinguish bot-owned fills (all of which
        carry a `_generate_client_order_id` prefix) from manually-placed orders
        (which do not).  A manual close fill must never be attributed to a bot
        entry, or the bot's realised PnL gets polluted / orphaned.

        Prefixes mirror the *sanitized* `prefix=` arguments passed to
        `_generate_client_order_id` across the close/entry helpers (see
        ``BOT_CLIENT_ORDER_PREFIXES``).  Matching the sanitized forms is
        essential: the generator strips non-alphanumerics, so a hyphenated
        prefix like ``tm-p`` is emitted as ``tmp`` and would otherwise be
        misclassified as a manual fill.
        """
        if not cl_order_id:
            return False
        return cl_order_id.lower().startswith(BOT_CLIENT_ORDER_PREFIXES)

    @classmethod
    def _is_manual_close_client_order_id(cls, cl_order_id: str) -> bool:
        """True only for a closing fill that surely came from a manual order.

        Empty ids and OKX's ``O<digits>`` ids (orders triggered by a TP/SL
        algo, which is how the bot's attached TP/SL closes) are ambiguous and
        left to the symbol+side+time match.
        """
        cid = (cl_order_id or "").strip()
        if not cid or cls._is_bot_client_order_id(cid):
            return False
        return not _ALGO_TRIGGERED_CLORDID_RE.fullmatch(cid)

    def _normalize_order_response(self, response: Any) -> dict[str, Any] | None:
        """Return the first OKX data entry if the envelope and sub-codes signal success."""
        if not isinstance(response, dict):
            return None
        top_code = str(response.get("code", ""))
        if top_code not in {"0", "200", ""}:
            detail = response.get("msg") or response
            self._emit_debug(f"OKX order rejected: code={top_code} detail={detail}")
            return None
        data = response.get("data")
        if isinstance(data, list) and data:
            entry = data[0]
            sub_code = str(entry.get("sCode", top_code))
            if sub_code not in {"0", "200", ""}:
                self._emit_debug(
                    f"OKX order failed: sCode={sub_code} sMsg={entry.get('sMsg')}"
                )
                self._emit_debug(f"OKX order failure payload: {entry}")
                return None
            return entry
        return response

    def _extract_order_error(self, response: Any) -> tuple[str, dict[str, Any]]:
        """Extract a human-readable error string plus metadata from an OKX response."""
        if not isinstance(response, dict):
            return ("OKX rejected the order", {})
        code = response.get("code")
        msg = response.get("msg")
        data = response.get("data")
        s_code = None
        s_msg = None
        if isinstance(data, list) and data:
            first = data[0]
            if isinstance(first, dict):
                s_code = first.get("sCode")
                s_msg = first.get("sMsg") or first.get("msg")
        detail = s_msg or msg or "OKX rejected the order"
        suffix = f" (code={s_code or code})" if (s_code or code) else ""
        meta = {
            key: value
            for key, value in {
                "code": code,
                "message": msg,
                "sCode": s_code,
                "sMsg": s_msg,
            }.items()
            if value
        }
        return (f"{detail}{suffix}", meta)

    @staticmethod
    def _response_indicates_pos_side_error(response: Any) -> bool:
        """Detect whether an error payload suggests posSide mismatches for net accounts."""
        def _entry_has_issue(entry: Any) -> bool:
            if entry is None:
                return False
            if isinstance(entry, dict):
                msg = str(entry.get("sMsg") or entry.get("msg") or "").lower()
                code = str(entry.get("sCode") or entry.get("code") or "")
                if "posside" in msg:
                    return True
                if code == "51000" and ("pos" in msg or not msg):
                    return True
                flattened = json.dumps(entry, default=str).lower()
                return "posside" in flattened
            if isinstance(entry, (list, tuple, set)):
                return any(_entry_has_issue(item) for item in entry)
            try:
                text = str(entry).lower()
            except Exception:
                return False
            return "posside" in text

        if isinstance(response, dict):
            if _entry_has_issue(response.get("data")):
                return True
            if _entry_has_issue(response.get("msg") or response.get("sMsg")):
                return True
            return _entry_has_issue(response)
        return _entry_has_issue(response)

    def _contract_value(self, symbol: str) -> float:
        """Return OKX ctVal for a symbol: how many base-token units make one contract.

        For BTC-USDT-SWAP this is 0.01 (100 contracts = 1 BTC).  For micro-priced meme
        tokens it can be in the hundreds or thousands.  Returns 1.0 as a safe default when
        the spec has not been fetched yet (e.g. in tests or config-only mode).

        CRITICAL: OKX's ``sz`` order field is in *contracts*.  Correct conversion::

            sz_contracts  = notional_usd / (ct_val × last_price)
            notional_usd  = sz_contracts × ct_val × last_price
        """
        spec = self._instrument_specs.get((symbol or "").upper()) or {}
        ct_val = spec.get("ct_val")
        return float(ct_val) if ct_val and ct_val > 0 else 1.0

    def _quantize_order_size(self, symbol: str, size: float) -> float | None:
        """Snap requested size to the instrument's lot size and enforce min order size."""
        if size is None or size <= 0:
            return None
        spec = self._instrument_specs.get((symbol or "").upper())
        if not spec:
            self._emit_debug(
                f"_quantize_order_size: no instrument spec for {symbol!r}; "
                f"returning size unquantized — this may cause 51121 if lot_size != 1"
            )
            return size
        lot = spec.get("lot_size") or 0.0
        min_size = spec.get("min_size") or 0.0
        quantized = quantize_contracts(size, lot)
        if quantized < min_size and min_size > 0:
            return None
        return quantized if quantized > 0 else None

    def _quantize_price(self, symbol: str, price: float | None, *, prefer_up: bool) -> float | None:
        """Align a target price to the instrument's tick size, nudging up or down as requested."""
        if price is None or price <= 0:
            return None
        spec = self._instrument_specs.get((symbol or "").upper())
        tick = (spec or {}).get("tick_size") or 0.0
        if tick > 0:
            scaled = price / tick
            if prefer_up:
                quantized = math.ceil(scaled - 1e-9) * tick
            else:
                quantized = math.floor(scaled + 1e-9) * tick
            if quantized <= 0:
                quantized = tick
            return quantized
        return price

    def _normalize_take_profit(
        self,
        action: str,
        take_profit: float | None,
        reference_price: float | None,
        *,
        symbol: str | None = None,
    ) -> float | None:
        """Ensure the TP is on the profitable side of entry; return None if wrong direction.

        A None return does NOT block the trade by itself — that only happens
        when ``require_protection`` is True.  When the LLM supplies a TP but
        gets the direction slightly wrong, callers that enforce
        ``require_protection`` should snap to the nearest valid value rather
        than discarding it.
        """
        if take_profit is None or take_profit <= 0:
            return None

        if reference_price and reference_price > 0:
            if action == "BUY" and take_profit <= reference_price:
                if symbol:
                    self._record_execution_feedback(
                        symbol,
                        f"TP {take_profit:.6f} dropped (BUY requires TP above entry {reference_price:.6f}); trade will proceed without TP",
                        level="info",
                        meta={
                            "action": action,
                            "take_profit": take_profit,
                            "reference_price": reference_price,
                        },
                    )
                self._emit_debug(
                    f"Rejected take profit {take_profit:.6f}: BUY action requires TP above entry {reference_price:.6f}"
                )
                return None
            if action == "SELL" and take_profit >= reference_price:
                if symbol:
                    self._record_execution_feedback(
                        symbol,
                        f"TP {take_profit:.6f} dropped (SELL requires TP below entry {reference_price:.6f}); trade will proceed without TP",
                        level="info",
                        meta={
                            "action": action,
                            "take_profit": take_profit,
                            "reference_price": reference_price,
                        },
                    )
                self._emit_debug(
                    f"Rejected take profit {take_profit:.6f}: SELL action requires TP below entry {reference_price:.6f}"
                )
                return None
        return take_profit

    def _snap_take_profit_to_valid(
        self,
        action: str,
        reference_price: float,
        symbol: str,
    ) -> float | None:
        """Return the minimum valid TP just beyond entry for use as a last-resort fallback.

        Called only when ``require_protection`` is True and the LLM supplied a
        TP that was wrong-direction (so normalization dropped it).  Snapping
        is preferable to blocking the trade entirely.
        """
        tick = (self._instrument_specs.get(symbol) or {}).get("tick_size") or 0.0
        min_offset = max(tick, reference_price * self.PROTECTION_MIN_OFFSET_RATIO)
        if action == "BUY":
            snapped = reference_price + min_offset
            final = self._quantize_price(symbol, snapped, prefer_up=True) or snapped
        else:
            snapped = reference_price - min_offset
            if snapped <= 0:
                return None
            final = self._quantize_price(symbol, snapped, prefer_up=False) or snapped
        self._record_execution_feedback(
            symbol,
            "LLM take-profit adjusted to honor trade direction",
            level="warning",
            meta={
                "action": action,
                "adjusted_take_profit": final,
                "reference_price": reference_price,
                "reason": "require_protection: snapped wrong-direction TP to nearest valid value",
            },
        )
        self._emit_debug(
            f"{symbol} take-profit snapped to {final:.6f} (require_protection last-resort)"
        )
        return final

    def _normalize_stop_loss(
        self,
        action: str,
        stop_loss: float | None,
        reference_price: float | None,
    ) -> float | None:
        """Ensure stop-loss inputs are on the protective side of the entry price."""
        if stop_loss is None or stop_loss <= 0:
            return None
        if reference_price and reference_price > 0:
            if action == "BUY" and stop_loss >= reference_price:
                self._emit_debug(
                    f"Ignoring stop loss {stop_loss:.6f}: BUY action expects protection below {reference_price:.6f}"
                )
                return None
            if action == "SELL" and stop_loss <= reference_price:
                self._emit_debug(
                    f"Ignoring stop loss {stop_loss:.6f}: SELL action expects protection above {reference_price:.6f}"
                )
                return None
        return stop_loss

    def _response_indicates_protection_error(self, response: Any) -> bool:
        """Check whether an order response indicates TP/SL validation failures."""
        def _match_entry(entry: dict[str, Any]) -> bool:
            code = str(entry.get("sCode") or entry.get("code") or "").strip()
            if code and code in self.PROTECTION_ERROR_CODES:
                return True
            message = str(entry.get("sMsg") or entry.get("msg") or "").lower()
            if not message:
                return False
            keywords = (
                "tp price",
                "stop price",
                "trigger price",
                "take profit",
                "stop loss",
            )
            return any(keyword in message for keyword in keywords)

        if isinstance(response, dict):
            if _match_entry(response):
                return True
            data = response.get("data")
            if isinstance(data, list):
                return any(_match_entry(entry) for entry in data if isinstance(entry, dict))
        return False

    @staticmethod
    def _target_conflicts_with_price(
        action: str,
        *,
        target: float | None,
        reference_price: float | None,
        kind: str,
    ) -> bool:
        """Return True when a TP/SL target sits on the wrong side of the entry price."""
        if target is None or reference_price is None or reference_price <= 0:
            return False
        if kind == "take-profit":
            if action == "BUY":
                return target <= reference_price
            return target >= reference_price
        if kind == "stop-loss":
            if action == "BUY":
                return target >= reference_price
            return target <= reference_price
        return False

    def _compute_min_protection_offset(
        self,
        symbol: str,
        reference_price: float | None,
    ) -> float:
        """Compute the minimum tick/ratio offset required when nudging invalid TP/SL levels."""
        if reference_price is None or reference_price <= 0:
            return 0.0
        spec = self._instrument_specs.get((symbol or "").upper()) or {}
        tick = spec.get("tick_size") or 0.0
        reference_component = reference_price * self.PROTECTION_MIN_OFFSET_RATIO
        offsets = [value for value in (tick, reference_component) if value and value > 0]
        return max(offsets) if offsets else 0.0

    def _drop_conflicting_target(
        self,
        *,
        symbol: str,
        action: str,
        target: float | None,
        reference_price: float | None,
        kind: str,
        stage: str,
        adjust_pct: float | None = None,
    ) -> float | None:
        """Drop or adjust TP/SL targets that violate OKX constraints relative to entry price.

        When *adjust_pct* is provided (a positive fraction, e.g. 0.015 = 1.5 %) and the
        target cannot be nudged by a minimum tick offset, a meaningful fallback take-profit
        is computed at ``reference_price * (1 ± adjust_pct)`` rather than returning None.
        The adjustment only applies to take-profit targets; stop-loss is never auto-adjusted.
        """
        if not self._target_conflicts_with_price(
            action,
            target=target,
            reference_price=reference_price,
            kind=kind,
        ):
            return target
        if target is None or reference_price is None:
            return None
        prefer_up = (kind == "take-profit" and action == "BUY") or (
            kind == "stop-loss" and action == "SELL"
        )
        adjusted_target = None
        offset = self._compute_min_protection_offset(symbol, reference_price)
        if offset > 0:
            candidate = reference_price + offset if prefer_up else reference_price - offset
            if candidate and candidate > 0:
                adjusted_target = self._quantize_price(
                    symbol,
                    candidate,
                    prefer_up=prefer_up,
                )
        if adjusted_target and not self._target_conflicts_with_price(
            action,
            target=adjusted_target,
            reference_price=reference_price,
            kind=kind,
        ):
            direction = "above" if prefer_up else "below"
            message = (
                f"{symbol} {kind} adjusted from {target:.6f} to {adjusted_target:.6f} {stage}: nudged {direction} entry price {reference_price:.6f}"
            )
            self._emit_debug(message)
            self._record_execution_feedback(
                symbol,
                message,
                level="info",
                meta={
                    "stage": stage,
                    "kind": kind,
                    "target": target,
                    "adjusted_target": adjusted_target,
                    "reference_price": reference_price,
                    "action": action,
                },
            )
            return adjusted_target
        # ── Pct-based fallback for invalid take-profit ────────────────────────
        if kind == "take-profit" and adjust_pct and adjust_pct > 0:
            pct_candidate = reference_price * (1.0 + adjust_pct) if prefer_up else reference_price * (1.0 - adjust_pct)
            if pct_candidate and pct_candidate > 0:
                pct_adjusted = self._quantize_price(symbol, pct_candidate, prefer_up=prefer_up)
                if pct_adjusted and not self._target_conflicts_with_price(
                    action,
                    target=pct_adjusted,
                    reference_price=reference_price,
                    kind=kind,
                ):
                    direction = "above" if prefer_up else "below"
                    message = (
                        f"{symbol} {kind} replaced from invalid {target:.6f} to {pct_adjusted:.6f} {stage}: "
                        f"computed {adjust_pct * 100:.2f}% {direction} entry price {reference_price:.6f}"
                    )
                    self._emit_debug(message)
                    self._record_execution_feedback(
                        symbol,
                        message,
                        level="info",
                        meta={
                            "stage": stage,
                            "kind": kind,
                            "original_target": target,
                            "adjusted_target": pct_adjusted,
                            "reference_price": reference_price,
                            "action": action,
                            "adjust_pct": adjust_pct,
                        },
                    )
                    return pct_adjusted
        direction = "above" if prefer_up else "below"
        message = (
            f"{symbol} {kind} {target:.6f} invalid {stage}: must be {direction} entry price {reference_price:.6f}"
        )
        self._emit_debug(message)
        self._record_execution_feedback(
            symbol,
            message,
            level="warning",
            meta={
                "stage": stage,
                "kind": kind,
                "target": target,
                "reference_price": reference_price,
                "action": action,
            },
        )
        return None

    @staticmethod
    def _calculate_target_ratio(
        action: str,
        reference_price: float | None,
        target_price: float | None,
        kind: str,
    ) -> float | None:
        """Return the absolute percentage gap between target and reference for repricing."""
        ref_value = MarketService._extract_float(reference_price)
        target_value = MarketService._extract_float(target_price)
        if ref_value is None or ref_value <= 0 or target_value is None or target_value <= 0:
            return None
        if kind == "take-profit":
            delta = target_value - ref_value
            if action == "BUY" and delta <= 0:
                return None
            if action == "SELL" and delta >= 0:
                return None
            return abs(delta) / ref_value
        if kind == "stop-loss":
            if action == "BUY":
                delta = ref_value - target_value
                if delta <= 0:
                    return None
                return delta / ref_value
            delta = target_value - ref_value
            if delta <= 0:
                return None
            return delta / ref_value
        return None

    @staticmethod
    def _target_from_ratio(
        action: str,
        reference_price: float | None,
        ratio: float | None,
        kind: str,
    ) -> float | None:
        """Reconstruct a TP/SL target by applying the stored ratio to a new reference price."""
        ref_value = MarketService._extract_float(reference_price)
        if ref_value is None or ref_value <= 0 or ratio is None or ratio <= 0:
            return None
        if kind == "take-profit":
            if action == "BUY":
                return ref_value * (1.0 + ratio)
            return ref_value * (1.0 - ratio)
        if kind == "stop-loss":
            if action == "BUY":
                return ref_value * (1.0 - ratio)
            return ref_value * (1.0 + ratio)
        return None

    def _reprice_target_from_ratio(
        self,
        *,
        symbol: str,
        action: str,
        kind: str,
        reference_price: float | None,
        existing_target: float | None,
        ratio_hint: float | None,
    ) -> float | None:
        """Apply stored percentage offsets to the latest reference price and quantize the result."""
        target_value = existing_target
        recalculated = self._target_from_ratio(action, reference_price, ratio_hint, kind)
        if recalculated is not None:
            target_value = recalculated
        if target_value is None:
            return None
        prefer_up = (kind == "take-profit" and action == "BUY") or (
            kind == "stop-loss" and action == "SELL"
        )
        quantized = self._quantize_price(symbol, target_value, prefer_up=prefer_up)
        return quantized if quantized and quantized > 0 else None

    async def _ensure_isolated_leverage_setting(
        self,
        *,
        symbol: str,
        pos_side: str | None,
        dual_side_mode: bool,
        leverage: float | None,
    ) -> None:
        """Call the account API to set leverage prior to submitting isolated orders."""
        if not self._account_api:
            return
        setter = getattr(self._account_api, "set_leverage", None)
        if setter is None:
            return
        target_leverage = self._extract_float(leverage)
        if not target_leverage or target_leverage <= 0:
            return
        target_leverage = max(1.0, float(target_leverage))
        directional = bool(pos_side and pos_side.lower() in {"long", "short"})
        if dual_side_mode and directional:
            self._account_hedge_mode = True
        if directional and (dual_side_mode or self._account_hedge_mode):
            assert pos_side is not None
            pos_designator = pos_side.lower()
        else:
            pos_designator = "net"
        cache_key = self._leverage_cache_key(symbol, pos_designator)
        cached_value = self._isolated_leverage_cache.get(cache_key)
        if cached_value is not None and abs(cached_value - target_leverage) <= 1e-3:
            return
        payload = {
            "instId": symbol,
            "lever": self._format_leverage(target_leverage),
            "mgnMode": "isolated",
            "posSide": pos_designator,
        }
        if self._sub_account and self._sub_account_use_master:
            payload["subAcct"] = self._sub_account
        self._emit_debug(
            f"Setting isolated leverage for {symbol} ({pos_designator}) -> {target_leverage:.2f}x"
        )

        def _leverage_ok(resp: Any) -> bool:
            """Return True only when OKX confirms the leverage change succeeded."""
            if not isinstance(resp, dict):
                return False
            return str(resp.get("code", "1")) == "0"

        try:
            resp = await self._guarded_to_thread(self._trade_api_sem, setter, **payload)
        except Exception as exc:
            self._emit_debug(f"Failed to set leverage for {symbol}: {exc}")
            self._record_execution_feedback(
                symbol,
                "Failed to set isolated leverage",
                level="warning",
                meta={"requested_leverage": target_leverage, "pos_side": pos_designator},
            )
            return

        if not _leverage_ok(resp):
            # posSide="net" is rejected by OKX for hedge-mode accounts.  When
            # the order itself will use a directional posSide, retry with that
            # side so the leverage is correctly registered before the order fires.
            if pos_designator == "net" and pos_side and pos_side.lower() in {"long", "short"}:
                retry_designator = pos_side.lower()
                retry_payload = dict(payload)
                retry_payload["posSide"] = retry_designator
                retry_cache_key = self._leverage_cache_key(symbol, retry_designator)
                retry_cached = self._isolated_leverage_cache.get(retry_cache_key)
                if retry_cached is not None and abs(retry_cached - target_leverage) <= 1e-3:
                    # Already confirmed for this direction; treat as success.
                    return
                self._emit_debug(
                    f"Retrying set-leverage for {symbol} with posSide={retry_designator} "
                    f"(net was rejected — hedge-mode account)"
                )
                try:
                    retry_resp = await self._guarded_to_thread(self._trade_api_sem, setter, **retry_payload)
                except Exception as exc2:
                    self._emit_debug(f"Failed to set leverage for {symbol} ({retry_designator}): {exc2}")
                    self._record_execution_feedback(
                        symbol,
                        "Failed to set isolated leverage (hedge-mode retry)",
                        level="warning",
                        meta={"requested_leverage": target_leverage, "pos_side": retry_designator},
                    )
                    return
                if _leverage_ok(retry_resp):
                    self._account_hedge_mode = True
                    self._isolated_leverage_cache[retry_cache_key] = target_leverage
                    # Also record under the original cache key so subsequent calls
                    # with pos_designator="net" don't retry the rejected call.
                    self._isolated_leverage_cache[cache_key] = target_leverage
                    self._schedule_leverage_complement(symbol, retry_payload, target_leverage)
                else:
                    self._emit_debug(
                        f"set-leverage rejected for {symbol} ({retry_designator}): {retry_resp}"
                    )
                    self._record_execution_feedback(
                        symbol,
                        "Failed to set isolated leverage (both net and directional failed)",
                        level="warning",
                        meta={
                            "requested_leverage": target_leverage,
                            "net_response": resp,
                            "directional_response": retry_resp,
                        },
                    )
            else:
                if pos_designator != "net" and not dual_side_mode:
                    # Learned hedge mode no longer holds (account switched?):
                    # start over with "net" next time.
                    self._account_hedge_mode = None
                self._emit_debug(f"set-leverage rejected for {symbol} ({pos_designator}): {resp}")
                self._record_execution_feedback(
                    symbol,
                    "Failed to set isolated leverage",
                    level="warning",
                    meta={"requested_leverage": target_leverage, "pos_side": pos_designator, "response": resp},
                )
            return

        self._isolated_leverage_cache[cache_key] = target_leverage
        if pos_designator == "net":
            self._account_hedge_mode = False
        else:
            self._schedule_leverage_complement(symbol, payload, target_leverage)

    # Delay before the opposite-side leverage call, so the entry order (which
    # waits on the same trade-API semaphore) goes out first.
    LEVERAGE_COMPLEMENT_DELAY_SECONDS = 3.0

    def _schedule_leverage_complement(
        self, symbol: str, payload: dict[str, Any], target_leverage: float
    ) -> None:
        """Set the OPPOSITE hedge-mode side's leverage in the background.

        OKX tracks long/short leverage separately; configuring both keeps the
        symbol consistent for a later opposite-side entry.  It used to run
        before the entry order and cost ~1 s of entry latency (0G 2026-12-20:
        signal 0.07861, fill 0.07817 three seconds later), so it now runs a
        few seconds after, off the order path.  Best-effort.
        """
        side = str(payload.get("posSide") or "").lower()
        if side not in {"long", "short"}:
            return
        opposite = "short" if side == "long" else "long"
        opp_cache_key = self._leverage_cache_key(symbol, opposite)
        if self._isolated_leverage_cache.get(opp_cache_key) is not None:
            return
        setter = getattr(self._account_api, "set_leverage", None)
        if setter is None:
            return
        opp_payload = dict(payload)
        opp_payload["posSide"] = opposite

        async def _run() -> None:
            await asyncio.sleep(self.LEVERAGE_COMPLEMENT_DELAY_SECONDS)
            try:
                resp = await self._guarded_to_thread(self._trade_api_sem, setter, **opp_payload)
            except Exception:  # pragma: no cover - best-effort
                return
            if isinstance(resp, dict) and str(resp.get("code", "1")) == "0":
                self._isolated_leverage_cache[opp_cache_key] = target_leverage
                self._emit_debug(
                    f"Set leverage for {symbol} ({opposite}) -> {target_leverage:.2f}x "
                    f"(hedge-mode complement)"
                )

        try:
            task = asyncio.get_running_loop().create_task(_run())
        except RuntimeError:  # pragma: no cover - no loop (sync caller)
            return
        self._leverage_complement_tasks.add(task)
        task.add_done_callback(self._leverage_complement_tasks.discard)

    async def _ensure_cross_leverage_setting(
        self,
        *,
        symbol: str,
        leverage: float | None,
    ) -> None:
        """Call the account API to set leverage for cross-margin orders."""
        if not self._account_api:
            return
        setter = getattr(self._account_api, "set_leverage", None)
        if setter is None:
            return
        target_leverage = self._extract_float(leverage)
        if not target_leverage or target_leverage <= 0:
            return
        target_leverage = max(1.0, float(target_leverage))
        cache_key = self._leverage_cache_key(symbol, "cross")
        cached_value = self._isolated_leverage_cache.get(cache_key)
        if cached_value is not None and abs(cached_value - target_leverage) <= 1e-3:
            return
        payload: dict[str, Any] = {
            "instId": symbol,
            "lever": self._format_leverage(target_leverage),
            "mgnMode": "cross",
        }
        if self._sub_account and self._sub_account_use_master:
            payload["subAcct"] = self._sub_account
        self._emit_debug(
            f"Setting cross leverage for {symbol} -> {target_leverage:.2f}x"
        )
        try:
            resp = await self._guarded_to_thread(self._trade_api_sem, setter, **payload)
        except Exception as exc:
            self._emit_debug(f"Failed to set cross leverage for {symbol}: {exc}")
            return
        if isinstance(resp, dict) and str(resp.get("code", "1")) == "0":
            self._isolated_leverage_cache[cache_key] = target_leverage
        else:
            self._emit_debug(f"set-cross-leverage rejected for {symbol}: {resp}")
            self._record_execution_feedback(
                symbol,
                "Failed to set cross leverage",
                level="warning",
                meta={"requested_leverage": target_leverage, "response": resp},
            )

    async def _submit_order(
        self,
        *,
        symbol: str,
        side: str,
        pos_side: str | None,
        size: float,
        trade_mode: str,
        order_type: str,
        reduce_only: bool,
        client_order_id: str,
        attach_algo_orders: list[dict[str, Any]] | None,
        margin_currency: str | None = None,
        leverage: float | None = None,
        dual_side_mode: bool = False,
        reference_price: float | None = None,
        isolated_bootstrap: bool = False,
        bootstrap_min_notional: float | None = None,
    ) -> tuple[dict[str, Any] | None, bool]:
        """Place an order via the trade API, retrying without posSide if needed."""
        if not self._trade_api:
            self._emit_debug("Trade API unavailable; cannot place order")
            return None
        include_pos_side = pos_side
        attachments_to_use = attach_algo_orders
        attempt = 0
        _margin_retry_count = 0
        resolved_margin_currency = str(
            margin_currency or self._quote_currency_from_symbol(symbol) or ""
        ).upper()
        reference_price_value = self._extract_float(reference_price)
        requested_size_value = self._extract_float(size)
        requested_notional = (
            requested_size_value * reference_price_value
            if requested_size_value and reference_price_value
            else None
        )
        margin_snapshot = {
            "quote_currency": resolved_margin_currency or None,
            "price_reference": reference_price_value,
            "requested_size": requested_size_value,
            "requested_notional": requested_notional,
            "initial_requested_size": requested_size_value,
            "initial_requested_notional": requested_notional,
            "trade_mode": trade_mode,
            "order_type": order_type,
            "reduce_only": reduce_only,
        }
        self._merge_margin_guidance(symbol, margin_snapshot)
        if trade_mode == "isolated" and not reduce_only:
            await self._ensure_isolated_leverage_setting(
                symbol=symbol,
                pos_side=pos_side,
                dual_side_mode=dual_side_mode,
                leverage=leverage,
            )
        elif trade_mode == "cross" and not reduce_only:
            await self._ensure_cross_leverage_setting(
                symbol=symbol,
                leverage=leverage,
            )
        while True:
            payload = {
                "instId": symbol,
                "tdMode": trade_mode,
                "side": side,
                "ordType": order_type,
                "sz": self._format_size(size),
                "clOrdId": client_order_id,
            }
            if include_pos_side:
                payload["posSide"] = include_pos_side
            if reduce_only:
                payload["reduceOnly"] = "true"
            if attachments_to_use:
                payload["attachAlgoOrds"] = attachments_to_use
            if self._sub_account and self._sub_account_use_master:
                payload["subAcct"] = self._sub_account
            # Per OKX API docs, 'ccy' (margin currency) is only applicable to
            # cross MARGIN orders in single-currency margin mode.  Sending it
            # on isolated SWAP/FUTURES orders routes the request through a
            # borrow-path check that triggers sCode 51008 even when the
            # account holds sufficient quote-currency balance.
            # Rule: only attach ccy for cross-mode non-SWAP/FUTURES instruments.
            _is_perpetual = "-SWAP" in symbol
            _is_futures = not _is_perpetual and (
                len(symbol.split("-")) >= 3 and symbol.split("-")[-1].isdigit()
            )
            _is_spot_margin = not _is_perpetual and not _is_futures
            if trade_mode == "cross" and _is_spot_margin and resolved_margin_currency:
                payload["ccy"] = resolved_margin_currency

            trace_payload = {
                "instId": payload["instId"],
                "side": payload["side"],
                "tdMode": payload["tdMode"],
                "ordType": payload["ordType"],
                "sz": payload["sz"],
                "posSide": payload.get("posSide"),
                "reduceOnly": payload.get("reduceOnly"),
                "subAcct": bool(payload.get("subAcct")),
                "clientOrderId": payload.get("clOrdId"),
            }
            if "ccy" in payload:
                trace_payload["ccy"] = payload["ccy"]
            self._emit_debug(f"OKX order payload: {trace_payload}")

            def _place() -> Any:
                return self._trade_api.place_order(**payload)

            try:
                response = await self._guarded_to_thread(self._trade_api_sem, _place)
            except Exception as exc:  # pragma: no cover - network dependency
                self._emit_debug(f"OKX place_order exception: {exc}")
                return None, False
            self._emit_debug(f"OKX order response raw: {response}")
            normalized = self._normalize_order_response(response)
            if normalized:
                return normalized, bool(attachments_to_use)
            if include_pos_side and self._response_indicates_pos_side_error(response):
                self._emit_debug("Retrying OKX order without posSide for net-mode account")
                include_pos_side = None
                attempt += 1
                continue
            if attachments_to_use and self._response_indicates_protection_error(response):
                self._emit_debug(
                    f"OKX rejected TP/SL attachment for {symbol}; retrying order without protection"
                )
                self._record_execution_feedback(
                    symbol,
                    "OKX rejected TP/SL attachment; order retried without protection",
                    level="warning",
                )
                attachments_to_use = None
                continue
            if (
                not reduce_only
                # Bootstrap orders: allow only 1 downsize retry.  Creating a new
                # isolated wallet requires a minimum notional; a second halving
                # almost always undershoots that floor and just wastes API quota.
                and _margin_retry_count < (1 if isolated_bootstrap else 2)
                and self._response_indicates_insufficient_margin(response)
            ):
                _cur_size = self._extract_float(size)
                if _cur_size and _cur_size > 1:
                    _reduced_size = max(1.0, _cur_size * 0.5)
                    # Snap to lot size so OKX doesn't reject with 51121
                    # "Order quantity must be a multiple of the lot size".
                    _quantized_reduced = self._quantize_order_size(symbol, _reduced_size)
                    if _quantized_reduced and _quantized_reduced > 0:
                        _reduced_size = _quantized_reduced
                    else:
                        _reduced_size = math.floor(_reduced_size)
                    if _reduced_size <= 0:
                        _reduced_size = 1.0
                    # For bootstrap orders (no existing isolated wallet), check
                    # that the reduced notional would still clear the minimum
                    # seeding floor.  Retrying below the floor would just fail
                    # again with the same 51008 and produce a confusing card.
                    if isolated_bootstrap and reference_price_value and reference_price_value > 0:
                        _reduced_notional = _reduced_size * reference_price_value
                        _boot_floor = bootstrap_min_notional or self.OKX_ISOLATED_BOOT_MIN_NOTIONAL_USD
                        if _reduced_notional < _boot_floor:
                            self._emit_debug(
                                f"51008 bootstrap: reduced notional {_reduced_notional:.4f} "
                                f"would be below floor {_boot_floor:.2f}; "
                                f"skipping downsize retry"
                            )
                            # Fall through to the normal error-reporting path.
                        else:
                            _margin_retry_count += 1
                            self._emit_debug(
                                f"51008 margin error for {symbol} (bootstrap); auto-downsize "
                                f"{_cur_size:.0f} -> {_reduced_size:.0f} "
                                f"(margin retry {_margin_retry_count}/2)"
                            )
                            self._record_execution_feedback(
                                symbol,
                                f"Margin insufficient for size {_cur_size:.0f}; "
                                f"auto-downsized to {_reduced_size:.0f} and retrying",
                                level="warning",
                            )
                            size = _reduced_size
                            continue
                    else:
                        _margin_retry_count += 1
                        self._emit_debug(
                            f"51008 margin error for {symbol}; auto-downsize "
                            f"{_cur_size:.0f} -> {_reduced_size:.0f} "
                            f"(margin retry {_margin_retry_count}/2)"
                        )
                        self._record_execution_feedback(
                            symbol,
                            f"Margin insufficient for size {_cur_size:.0f}; "
                            f"auto-downsized to {_reduced_size:.0f} and retrying",
                            level="warning",
                        )
                        size = _reduced_size
                        continue
            error_message, error_meta = self._extract_order_error(response)
            recommendation: dict[str, Any] | None = None
            if self._should_attach_margin_recommendation(error_meta, error_message):
                recommendation = self._build_margin_recommendation(symbol)
                if recommendation is None:
                    recommendation = self._fallback_margin_recommendation(symbol)
            summary_note = self._summarize_margin_recommendation(recommendation)
            if summary_note:
                error_message = f"{error_message} [{summary_note}]"
            self._log_margin_guidance_snapshot(symbol, context="insufficient-margin")
            combined_meta: dict[str, Any] | None = None
            if error_meta:
                combined_meta = dict(error_meta)
            margin_meta = self._build_margin_meta_snapshot(symbol)
            if margin_meta:
                if combined_meta is None:
                    combined_meta = {}
                combined_meta["margin_details"] = margin_meta
            # If this was a bootstrap order, add to the blocklist regardless of
            # how many retries ran.  When the floor-check prevents the downsize
            # _margin_retry_count stays 0, but the symbol still can't be seeded
            # and would fail again every scheduler tick without a block.
            if isolated_bootstrap and self._response_indicates_insufficient_margin(response):
                self._bootstrap_blocked[symbol] = time.time()
                block_mins = self.BOOTSTRAP_BLOCK_SECONDS // 60
                if _margin_retry_count > 0:
                    self._emit_debug(
                        f"[bootstrap] {symbol} exhausted 51008 retries; "
                        f"adding to bootstrap blocklist for {block_mins} minutes"
                    )
                    error_message = (
                        f"{error_message} — all bootstrap retries exhausted. "
                        f"Bot will pause trying to seed {symbol} for {block_mins} minutes. "
                        "Add USDT to your account or reduce isolated_wallet_bootstrap_pct."
                    )
                else:
                    self._emit_debug(
                        f"[bootstrap] {symbol} initial 51008 not retryable; "
                        f"adding to bootstrap blocklist for {block_mins} minutes"
                    )
                    error_message = (
                        f"{error_message} — bootstrap order not retryable (notional below floor). "
                        f"Bot will pause trying to seed {symbol} for {block_mins} minutes. "
                        "Add USDT to your account or reduce isolated_wallet_bootstrap_pct."
                    )
            self._record_execution_feedback(
                symbol,
                error_message,
                level="error",
                meta=combined_meta,
                recommendation=recommendation,
            )
            return None, False

    async def _record_trade_execution(
        self,
        *,
        symbol: str,
        side: str,
        price: float,
        amount: float,
        rationale: str | None,
        fee: float | None,
        is_close: bool = False,
        pnl_usd: float | None = None,
        pnl_ratio: float | None = None,
        strategy_name: str | None = None,
        okx_order_id: str | None = None,
    ) -> None:
        """Persist successful fills so downstream analytics and the UI have context.

        ``okx_order_id`` is the exchange ``ordId`` of the BOT's OWN order that
        produced this entry.  It is stored on the row so the fill reconciler can
        link an entry fill back to the exact row (identity-aware), rather than
        guessing by symbol+side.  Close legs pass it as None.
        """
        if price is None or amount is None:
            return
        symbol_key = symbol.upper()
        self._position_activity[symbol_key] = time.time()
        if is_close:
            self._last_bot_close_recorded[symbol_key] = time.time()
        await self._maybe_send_trade_alert(
            symbol=symbol_key,
            side=side,
            price=price,
            amount=amount,
            is_close=is_close,
            pnl_usd=pnl_usd,
            pnl_ratio=pnl_ratio,
            strategy_name=strategy_name,
        )
        if not self.settings.database_url:
            return
        try:
            trade = ExecutedTrade(
                symbol=symbol,
                instrument=symbol,
                size=Decimal(str(amount)) if amount is not None else None,
                side=side,
                price=Decimal(str(price)),
                amount=Decimal(str(amount)),
                llm_reasoning=rationale,
                fee=Decimal(str(fee)) if fee is not None else None,
                strategy=strategy_name,
                okx_order_id=okx_order_id,
            )
            await insert_executed_trade(trade)
        except Exception as exc:  # pragma: no cover - persistence best-effort
            self._emit_debug(f"Failed to persist executed trade: {exc}")

    async def _notify_ws_position_closed(
        self,
        old_pos: dict[str, Any],
        update_entry: dict[str, Any],
    ) -> None:
        """Send a close notification when OKX WS reports pos=0 (e.g. TP/SL triggered).

        Called only when the position was NOT recently closed by the bot itself
        (dedup guard: _last_bot_close_recorded within 15 s).
        """
        inst_id = str(old_pos.get("instId", "")).upper()
        if not inst_id:
            return
        self._emit_debug(f"[alert] _notify_ws_position_closed fired for {inst_id}")
        # Determine close side from pos side: long closed by sell, short by buy.
        pos_side = str(old_pos.get("posSide", "")).lower()
        close_side = "sell" if pos_side == "long" else "buy"
        # Close price: prefer last/mark from the WS update, fall back to cached ticker.
        last_px = self._extract_float(
            update_entry.get("last") or update_entry.get("markPx")
            or old_pos.get("last") or old_pos.get("markPx")
        )
        if not last_px or last_px <= 0:
            _ticker = self._latest_ticker.get(inst_id) or {}
            last_px = self._price_from_ticker(_ticker) or 0.0
        # Position size is in contracts; convert to base-token units for notional.
        old_pos_contracts = abs(self._extract_float(old_pos.get("pos")) or 0.0)
        ct_val = self._contract_value(inst_id)
        amount = old_pos_contracts * ct_val
        # PnL from the update entry (realizedPnl / pnl fields).
        pnl_usd = self._extract_float(
            update_entry.get("realizedPnl") or update_entry.get("pnl")
        )
        pnl_ratio = self._extract_float(update_entry.get("pnlRatio"))
        await self._maybe_send_trade_alert(
            symbol=inst_id,
            side=close_side,
            price=last_px,
            amount=amount,
            is_close=True,
            pnl_usd=pnl_usd,
            pnl_ratio=pnl_ratio,
        )

    async def _maybe_send_trade_alert(
        self,
        *,
        symbol: str,
        side: str,
        price: float,
        amount: float,
        is_close: bool,
        pnl_usd: float | None = None,
        pnl_ratio: float | None = None,
        strategy_name: str | None = None,
    ) -> None:
        """Fire a Telegram alert if the relevant notification toggle is enabled."""
        from app.services.alert_service import send_alert  # local import avoids circular deps

        notif = self._notifications_config
        self._emit_debug(
            f"[alert] _maybe_send_trade_alert: symbol={symbol} is_close={is_close} "
            f"notif_config={notif} price={price} amount={amount}"
        )
        if is_close:
            if not notif.get("trade_close"):
                self._emit_debug("[alert] trade_close toggle is off — skipping close notification")
                return
            # If pnl not explicitly passed, try to read it from the last known position snapshot.
            if pnl_usd is None and self._last_full_snapshot:
                for pos in (self._last_full_snapshot.get("positions") or []):
                    if not isinstance(pos, dict):
                        continue
                    if str(pos.get("instId", "")).upper() != symbol:
                        continue
                    pnl_usd = self._extract_float(pos.get("upl"))
                    pnl_ratio = self._extract_float(pos.get("uplRatio"))
                    break
            notional = amount * price
            ts = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")
            pnl_line = ""
            if pnl_usd is not None:
                sign = "+" if pnl_usd >= 0 else ""
                pnl_line = f"\nPnL: {sign}{pnl_usd:.2f} USDT"
                if pnl_ratio is not None:
                    pnl_line += f" ({sign}{pnl_ratio * 100:.2f}%)"
            equity_line = ""
            if self._last_full_snapshot:
                _eq = self._extract_float(
                    self._last_full_snapshot.get("account_equity")
                    or self._last_full_snapshot.get("total_eq_usd")
                )
                if _eq is not None:
                    equity_line = f"\nAccount Equity: {_eq:.2f} USDT"
            text = (
                f"\U0001f534 <b>Trade Closed</b>\n"
                f"Symbol: <code>{symbol}</code>\n"
                f"Side: {side.upper()}\n"
                f"Price: {price:.6g} USDT\n"
                f"Notional: {notional:.2f} USDT"
                f"{pnl_line}"
                f"{equity_line}\n"
                f"Time: {ts}"
            )
        else:
            if not notif.get("trade_open"):
                return
            notional = amount * price
            ts = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")
            strategy_line = ""
            if strategy_name:
                strategy_line = f"\nStrategy: <code>{strategy_name}</code>"
            text = (
                f"\U0001f7e2 <b>Trade Opened</b>\n"
                f"Symbol: <code>{symbol}</code>\n"
                f"Side: {side.upper()}\n"
                f"Price: {price:.6g} USDT\n"
                f"Notional: {notional:.2f} USDT"
                f"{strategy_line}\n"
                f"Time: {ts}"
            )
        kind = "close" if is_close else "open"
        self._emit_debug(f"[alert] sending {kind} notification for {symbol}")

        async def _deliver() -> None:
            try:
                delivered = await send_alert(text)
            except Exception as exc:  # send_alert never raises; belt and braces
                delivered = False
                self._emit_debug(f"[alert] send_alert raised exception: {exc!r}")
            if delivered:
                self._emit_debug(f"[alert] {kind} notification sent OK for {symbol}")
            else:
                logger.warning("[alert] %s notification for %s was NOT delivered", kind, symbol)
                self._emit_debug(f"[alert] {kind} notification for {symbol} was NOT delivered")

        # Delivery (with retries) runs in the background: the caller is on the
        # order path, often under the trigger's execute_lock, and must not wait.
        tasks = getattr(self, "_alert_tasks", None)
        if tasks is None:
            tasks = self._alert_tasks = set()
        task = asyncio.create_task(_deliver(), name=f"trade-alert-{symbol}")
        tasks.add(task)
        task.add_done_callback(tasks.discard)

    async def _reconcile_position_open(self, symbol: str, pos_side: str) -> bool:
        """True when ``symbol`` still has a ``pos_side`` (or net) position.

        False when flat or when it cannot be told, so the reconciler falls back
        to settling with the closes it has.
        """
        try:
            records = await self._fetch_positions(symbol)
        except Exception:  # pragma: no cover - network variance
            return False
        for entry in records or []:
            if not isinstance(entry, dict):
                continue
            if str(entry.get("instId") or "").upper() != symbol.upper():
                continue
            side = str(entry.get("posSide") or "net").lower()
            if side not in (pos_side, "net"):
                continue
            if abs(self._extract_float(entry.get("pos")) or 0.0) > 0:
                return True
        return False

    async def _reconcile_fills(self) -> None:
        """Poll OKX fills-history and back-fill realized PnL on locally recorded entry trades.

        Flow
        ----
        1. Fetch the 100 most recent fills every call (no cursor — always fresh).
        2. Keep only fills where ``pnl != "0"`` — those are closing/reduce fills that carry
           actual realized profit/loss.
        3. For each such fill look up the most recent unreconciled ``executed_trades`` row for
           the same symbol whose side is the **opposite** of the fill side (the original open
           order) and update its ``pnl``, ``fee``, and ``okx_fill_id`` columns.

        Note: no cursor/pagination is used here.  OKX ``after`` moves *backwards* in time
        (returns fills older than the given ID), so tracking it caused the reconciler to
        drift into the past and miss new closing fills.  Instead we simply re-fetch the
        latest 100 fills every call; the ``okx_fill_id IS NULL`` guard in
        ``FETCH_UNRECONCILED_SQL`` ensures already-reconciled trades are never touched twice.
        """
        if not self._trade_api:
            return
        sub_acct = self._sub_account if self._sub_account_use_master else None

        # ── Fetch fills with bounded backward paging ──────────────────────
        # The default single fetch of 100 fills is too small: on an active
        # account more than 100 fills can land between reconcile runs, so a
        # closing fill older than the newest-100 would be permanently missed
        # (its realized PnL never recorded).  Walk backward through up to
        # MAX_PAGES pages *within this single call* — crucially we do NOT
        # persist the cursor across calls (a persisted ``after`` cursor is what
        # previously made the reconciler drift into the past and miss NEW
        # closing fills).  Idempotency is guaranteed by the ``okx_fill_id
        # IS NULL`` guard in the DB query, not by cursor bookkeeping.
        MAX_PAGES = 5
        fills: list[Any] = []
        cursor = ""
        for _page in range(MAX_PAGES):
            try:
                response = await self._guarded_to_thread(
                    self._trade_api_sem,
                    self._trade_api.get_fills_history,
                    inst_type="SWAP",
                    after=cursor,
                    limit=100,
                    sub_acct=sub_acct,
                )
            except Exception as exc:  # pragma: no cover - network variance
                logger.warning("fills-history fetch failed: %s", exc)
                break
            page = self._safe_data(response)
            if not page:
                break
            fills.extend(page)
            # Page backward using the oldest fill's billId (OKX fills-history
            # pagination key), falling back to fillId.  Stop if absent.
            oldest = page[-1] if isinstance(page[-1], dict) else {}
            next_cursor = str(
                oldest.get("billId") or oldest.get("fillId") or oldest.get("tradeId") or ""
            )
            if not next_cursor or len(page) < 100:
                break
            cursor = next_cursor

        if not fills:
            return

        reconciled = 0
        manual_skipped = 0
        # ── Group closing fills by order ─────────────────────────────────
        # One close order usually fills in several pieces (NBIS TP 2026-12-01:
        # five fills).  Each fill used to be matched on its own, so the entry
        # row got one piece's PnL and the rest were left over — and a leftover
        # (or an already-used close) then settled the NEXT entry of that
        # symbol, even one opened hours after the close (NBIS 2026-12-01 got
        # the previous day's −1.02).  Now a close order is matched as a whole,
        # only to an entry opened before it, and never twice.
        groups: dict[str, dict[str, Any]] = {}
        # Contracts filled per entry order (pnl=0 fills), so a close larger
        # than the bot's own entry can be cut down to the bot's share below.
        entry_contracts: dict[str, float] = {}
        for fill in fills:
            raw_pnl = fill.get("pnl") or fill.get("fillPnl") or "0"
            try:
                pnl_value = float(raw_pnl)
            except (TypeError, ValueError):
                continue
            if pnl_value == 0.0:
                # Entry fills always have pnl=0; nothing to record yet.
                entry_ord = str(fill.get("ordId") or "").strip()
                entry_sz = self._extract_float(fill.get("fillSz"))
                if entry_ord and entry_sz:
                    entry_contracts[entry_ord] = entry_contracts.get(entry_ord, 0.0) + entry_sz
                continue

            inst_id = str(fill.get("instId") or "").upper()
            fill_side = str(fill.get("side") or "").lower()  # "buy" or "sell"
            fill_id = str(fill.get("fillId") or fill.get("tradeId") or "")
            if not inst_id or not fill_side:
                continue

            # ── Bot-fill identity guard ──────────────────────────────────
            # The closing fill carries the client order id of the order that
            # caused it.  Every bot order uses a known prefix (see
            # `_generate_client_order_id` / ``BOT_CLIENT_ORDER_PREFIXES``).  A
            # close triggered by a TP/SL algo carries OKX's own id instead
            # (``O<digits>``) — that is how the bot's attached TP/SL closes, so
            # it is ambiguous, not manual, like an empty clOrdId: both fall
            # through to the symbol+side+time match.  Only a present, unknown,
            # non-algo clOrdId is surely manual and must NOT be attributed to a
            # bot entry.
            fill_clordid = str(fill.get("clOrdId") or "").strip()
            if self._is_manual_close_client_order_id(fill_clordid):
                manual_skipped += 1
                # Log each distinct manual fill only once.  The reconciler
                # re-fetches the same trailing window every run, so without
                # this dedup the identical fills would be re-logged on every
                # tick and flood the log.
                if fill_id and fill_id not in self._reconciled_manual_fill_id_set:
                    self._reconciled_manual_fill_id_set.add(fill_id)
                    self._reconciled_manual_fill_ids.append(fill_id)
                    while (
                        len(self._reconciled_manual_fill_ids)
                        > self._reconciled_manual_fill_id_limit
                    ):
                        evicted = self._reconciled_manual_fill_ids.popleft()
                        self._reconciled_manual_fill_id_set.discard(evicted)
                    self._emit_debug(
                        f"Fill reconciliation: skipping manual fill for {inst_id} "
                        f"(clOrdId={fill_clordid}, fill {fill_id})"
                    )
                continue

            raw_fee = fill.get("fee") or fill.get("fillFee") or None
            try:
                # OKX fees are negative (cost); store as positive absolute value.
                fee_value: float | None = abs(float(raw_fee)) if raw_fee is not None else None
            except (TypeError, ValueError):
                fee_value = None
            fill_ts = self._extract_float(fill.get("ts") or fill.get("fillTime"))
            ord_id = str(fill.get("ordId") or "").strip()
            key = f"{inst_id}|{ord_id}" if ord_id else f"{inst_id}|fill:{fill_id}"
            group = groups.setdefault(
                key,
                {"inst_id": inst_id, "side": fill_side, "pnl": 0.0, "fee": None,
                 "fill_ids": [], "ts": None, "sz": 0.0},
            )
            group["pnl"] += pnl_value
            group["sz"] += self._extract_float(fill.get("fillSz")) or 0.0
            if fee_value is not None:
                group["fee"] = (group["fee"] or 0.0) + fee_value
            if fill_id:
                group["fill_ids"].append(fill_id)
            if fill_ts:
                ts_s = fill_ts / 1000.0
                group["ts"] = ts_s if group["ts"] is None else min(group["ts"], ts_s)

        try:
            used_fill_ids = await fetch_used_fill_ids(
                [fid for g in groups.values() for fid in g["fill_ids"]]
            )
        except Exception as exc:  # pragma: no cover - best-effort
            # Without this guard a close could settle a second entry; skip the
            # PnL pass this run rather than risk it.
            logger.debug("used fill-id lookup failed: %s", exc)
            groups = {}
            used_fill_ids = set()

        # Oldest close first, so FIFO pairs it with the oldest open entry.
        ordered = sorted(groups.values(), key=lambda g: g["ts"] or 0.0)
        # Close time of each close order that already settled an entry, per
        # symbol and side. A close can only settle an entry opened after the
        # previous settled close: the rest of a close that settled an entry
        # (a limit TP's later part, KAT 2026-12-21) must not settle an older row.
        settled_ts: dict[tuple[str, str], list[float]] = {}
        for g in ordered:
            if g["ts"] is not None and used_fill_ids.intersection(g["fill_ids"]):
                settled_ts.setdefault((g["inst_id"], g["side"]), []).append(g["ts"])
        for group in ordered:
            inst_id = group["inst_id"]
            if used_fill_ids.intersection(group["fill_ids"]):
                # This close already settled an entry.
                continue
            try:
                candidates = await fetch_unreconciled_trades(
                    symbol=inst_id,
                    side=group["side"],  # helper queries the *opposite* side (open direction)
                    lookback_hours=48.0,
                )
            except Exception as exc:  # pragma: no cover - best-effort
                logger.debug("unreconciled trade lookup failed for %s: %s", inst_id, exc)
                continue

            # A close can only settle an entry opened before it.  The entry row
            # is written a moment after its order fills, hence the tolerance.
            close_ts = group["ts"]
            if close_ts is not None:
                candidates = [
                    c for c in candidates
                    if (self._row_epoch(c.get("timestamp")) or 0.0)
                    <= close_ts + self.RECONCILE_ENTRY_TS_TOLERANCE_SECONDS
                ]
                prev_settled = [
                    t for t in settled_ts.get((inst_id, group["side"]), []) if t < close_ts
                ]
                if prev_settled:
                    last_settled = max(prev_settled)
                    candidates = [
                        c for c in candidates
                        if (self._row_epoch(c.get("timestamp")) or 0.0) > last_settled
                    ]
            if not candidates:
                continue

            # FIFO liquidation matching: OKX closes the OLDEST open position
            # first, so the earliest unreconciled entry is the correct pairing
            # (the SQL orders by timestamp ASC).
            target = candidates[0]
            # Lowest fill id of the (first) close order marks the row as reconciled.
            marker = min(group["fill_ids"], key=lambda f: (len(f), f)) if group["fill_ids"] else None
            bot_ct = entry_contracts.get(str(target.get("okx_order_id") or "").strip())
            # ── A close in several orders or parts ──────────────────────
            # A resting limit TP can fill in parts minutes apart (KAT
            # 2026-12-21: 483 contracts at 18:37:03, 981 at 18:38:21), and a
            # TP part can be followed by the stop. Settle the entry only once
            # its closes cover the bot's contracts, summing every close order
            # since the entry, or once the position is gone.
            combined = [group]
            if bot_ct and group["sz"] < bot_ct * (1.0 - 1e-9):
                covered = group["sz"]
                for other in ordered:
                    if covered >= bot_ct * (1.0 - 1e-9):
                        break
                    if (
                        other is group
                        or other["inst_id"] != inst_id
                        or other["side"] != group["side"]
                        or (other["ts"] or 0.0) < (group["ts"] or 0.0)
                        or used_fill_ids.intersection(other["fill_ids"])
                    ):
                        continue
                    combined.append(other)
                    covered += other["sz"]
                if covered < bot_ct * (1.0 - 1e-9):
                    entry_side = str(target.get("side") or "").lower()
                    pos_side = "short" if entry_side == "sell" else "long"
                    if await self._reconcile_position_open(inst_id, pos_side):
                        # Rest of the position still open: wait for its close.
                        continue
            if len(combined) > 1:
                group = {
                    "inst_id": inst_id,
                    "side": group["side"],
                    "pnl": sum(g["pnl"] for g in combined),
                    "fee": (
                        sum(g["fee"] for g in combined if g["fee"] is not None)
                        if any(g["fee"] is not None for g in combined) else None
                    ),
                    "fill_ids": [f for g in combined for f in g["fill_ids"]],
                    "ts": group["ts"],
                    "sz": sum(g["sz"] for g in combined),
                }
            # ── Bot share of a shared position ───────────────────────────
            # A manual order on the same symbol and side joins the bot's OKX
            # position, and one close (often an algo TP, whose O<digits> id
            # cannot be told apart) then settles all of it.  OPN 2026-12-11:
            # bot entry 36 contracts, manual add 6016, one TP closed 6052 and
            # the bot row got the whole +20.10.  Keep only the bot's share,
            # pro rata by contracts (entry from the row's own order fills).
            row_pnl = group["pnl"]
            row_fee = group["fee"]
            close_ct = group["sz"]
            share_note = ""
            if bot_ct and close_ct > bot_ct * (1.0 + 1e-9):
                share = bot_ct / close_ct
                row_pnl = group["pnl"] * share
                if row_fee is not None:
                    row_fee = row_fee * share
                share_note = (
                    f", bot share {bot_ct:g}/{close_ct:g} contracts of "
                    f"{group['pnl']:+.4f} USDT"
                )
            try:
                await update_trade_pnl(
                    trade_id=target["id"],
                    pnl=row_pnl,
                    fee=row_fee,
                    okx_fill_id=marker,
                )
                reconciled += 1
                used_fill_ids.update(group["fill_ids"])
                if group["ts"] is not None:
                    settled_ts.setdefault((inst_id, group["side"]), []).append(group["ts"])
                self._emit_debug(
                    f"Reconciled PnL for {inst_id}: {row_pnl:+.4f} USDT "
                    f"({len(group['fill_ids'])} fill(s), first {marker}, trade {target['id']}"
                    f"{share_note})"
                )
            except Exception as exc:  # pragma: no cover - best-effort
                logger.warning("Failed to update trade PnL for %s: %s", inst_id, exc)

        if reconciled:
            logger.info("Fill reconciliation: updated PnL for %d trade(s)", reconciled)
        if manual_skipped:
            # One summary line per run instead of one line per fill (the
            # per-fill detail is emitted once, above, on first sighting).
            logger.info(
                "Fill reconciliation: skipped %d manual fill(s)", manual_skipped
            )

        # Second pass: capture entry-leg taker fees (pnl == 0 fills).
        # The entry row was inserted with fee=NULL; once the exchange reports the fill
        # we can store the fee so the fee-card window query counts it promptly.
        entry_fees_stored = 0
        # One entry order usually fills in several pieces (HUMA 2026-12-21:
        # five fills, 0.19 USDT in fees). The row stops being a candidate once
        # a fee is stored, so storing per fill kept only the first piece's fee
        # (0.01). Sum the fees of each entry order first and store them once.
        entry_orders: dict[str, dict[str, Any]] = {}
        single_fills: list[dict[str, Any]] = []
        for fill in fills:
            raw_pnl = fill.get("pnl") or fill.get("fillPnl") or "0"
            try:
                if float(raw_pnl) != 0.0:
                    continue
            except (TypeError, ValueError):
                continue
            ord_key = str(fill.get("ordId") or "").strip()
            if not ord_key:
                single_fills.append(fill)
                continue
            merged = entry_orders.get(ord_key)
            if merged is None:
                entry_orders[ord_key] = dict(fill)
                continue
            try:
                merged["fee"] = str(float(merged.get("fee") or merged.get("fillFee") or 0.0)
                                    + float(fill.get("fee") or fill.get("fillFee") or 0.0))
                merged.pop("fillFee", None)
            except (TypeError, ValueError):
                continue
            ids = [i for i in (merged.get("fillId"), fill.get("fillId")) if i]
            if ids:
                merged["fillId"] = min(ids, key=lambda f: (len(str(f)), str(f)))
        for fill in [*entry_orders.values(), *single_fills]:
            raw_pnl = fill.get("pnl") or fill.get("fillPnl") or "0"
            try:
                pnl_value = float(raw_pnl)
            except (TypeError, ValueError):
                continue
            if pnl_value != 0.0:
                # Closing fills already handled in the loop above.
                continue

            raw_fee = fill.get("fee") or fill.get("fillFee") or None
            if raw_fee is None:
                continue
            try:
                fee_value = abs(float(raw_fee))
            except (TypeError, ValueError):
                continue
            if fee_value == 0.0:
                continue

            inst_id = str(fill.get("instId") or "").upper()
            fill_side = str(fill.get("side") or "").lower()
            fill_id = str(fill.get("fillId") or fill.get("tradeId") or "")
            if not inst_id or not fill_side:
                continue

            # ── Bot-fill identity guard ──────────────────────────────────
            # Mirror the PnL pass: a manual entry fill (unknown clOrdId prefix)
            # must never have its fee attributed to a bot entry row.  Without
            # this guard a manual fill could match a bot row by symbol+side and
            # stamp a foreign fee onto it.
            fill_clordid = str(fill.get("clOrdId") or "").strip()
            if fill_clordid and not self._is_bot_client_order_id(fill_clordid):
                continue

            try:
                # For entry fills the row side matches the fill side (same direction).
                # Identity-aware: prefer matching by the fill's own ordId (the bot's
                # order id stored at entry time) so the fee lands on the exact row.
                # ``fee_unset_only=True`` makes the pass idempotent: once the fee is
                # stored the row is no longer a candidate, so the same entry fill is
                # not re-stored on every reconcile run.
                fill_ordid = str(fill.get("ordId") or "").strip()
                candidates: list[dict[str, Any]] = []
                if fill_ordid:
                    candidates = await fetch_unreconciled_by_order_id(
                        fill_ordid, fee_unset_only=True
                    )
                if not candidates:
                    # Fall back to symbol+side matching when the fill lacks an ordId
                    # (or the row predates the identity column).
                    candidates = await fetch_unreconciled_trades(
                        symbol=inst_id,
                        side=fill_side,
                        lookback_hours=48.0,
                        same_side=True,
                        fee_unset_only=True,
                    )
            except TypeError:
                # fetch_unreconciled_trades may not support same_side yet; skip gracefully.
                continue
            except Exception as exc:  # pragma: no cover - best-effort
                logger.debug("entry fee lookup failed for %s: %s", inst_id, exc)
                continue

            if not candidates:
                continue

            target = candidates[0]
            try:
                # Do NOT pass okx_fill_id here: it is reserved as the PnL
                # reconciler's "already reconciled" marker. Stamping it during
                # the entry-fee pass would hide the entry row from PnL
                # reconciliation once the position closes.
                await update_entry_fee(
                    trade_id=target["id"],
                    fee=fee_value,
                )
                entry_fees_stored += 1
                self._emit_debug(
                    f"Stored entry fee for {inst_id}: {fee_value:.4f} USDT "
                    f"(fill {fill_id}, trade {target['id']})"
                )
            except Exception as exc:  # pragma: no cover - best-effort
                logger.warning("Failed to update entry fee for %s: %s", inst_id, exc)

        if entry_fees_stored:
            logger.info("Fill reconciliation: stored entry fees for %d trade(s)", entry_fees_stored)

    @staticmethod
    def _build_tpsl_client_id(symbol: str) -> str:
        """Create a stable OKX client ID for TP/SL algos, respecting the 32 char limit."""
        sanitized = "".join(ch for ch in str(symbol) if ch.isalnum()).lower() or "symbol"
        value = f"tai2{sanitized}tpsl"
        return value[:32]

    # Reasons passed to ``_clear_trade_mgmt_state`` once the position is gone
    # (or a full market close was accepted).
    _POSITION_GONE_REASONS = frozenset(
        {"flat", "position_closed", "time_stop", "emergency_stop", "fallback_stop"}
    )

    def _track_tp_limit_task(self, coro: Any, name: str) -> asyncio.Task[Any] | None:
        try:
            task = asyncio.get_running_loop().create_task(coro, name=name)
        except RuntimeError:  # no running loop (sync caller in tests)
            coro.close()
            return None
        self._tp_limit_tasks.add(task)
        task.add_done_callback(self._tp_limit_tasks.discard)
        return task

    def _schedule_limit_take_profit(
        self,
        *,
        symbol: str,
        trade_mode: str,
        action: str,
        take_profit_price: float,
        dual_side_mode: bool,
        pos_side: str | None,
    ) -> asyncio.Task[Any] | None:
        """Place the resting limit TP in the background.

        Runs after the entry so the next entry of the same trigger (they
        execute one after another) does not wait for these calls.
        """
        return self._track_tp_limit_task(
            self._place_limit_take_profit(
                symbol=symbol,
                trade_mode=trade_mode,
                action=action,
                take_profit_price=take_profit_price,
                dual_side_mode=dual_side_mode,
                pos_side=pos_side,
            ),
            name=f"tp-limit-{symbol}",
        )

    async def _place_limit_take_profit(
        self,
        *,
        symbol: str,
        trade_mode: str,
        action: str,
        take_profit_price: float,
        dual_side_mode: bool,
        pos_side: str | None,
    ) -> bool:
        """Rest a reduce-only limit order at the TP price for the open position.

        On any failure the TP falls back to a standalone trigger algo (market
        order on trigger), so the position never stays without a take profit.
        Returns True when the limit order was accepted.
        """
        if not self._trade_api:
            return False
        symbol_key = symbol.upper()
        close_side = "buy" if (action or "").upper() == "SELL" else "sell"
        reason = ""
        try:
            # A TP order left over from an earlier position on this symbol
            # (e.g. it closed while the app was down) would close this one.
            await self._cancel_bot_reduce_only_orders(symbol)
            detected = await self._wait_for_position(
                symbol, pos_side=pos_side if dual_side_mode else None
            )
            if detected is None:
                reason = "position not detected"
            else:
                size = abs(detected)
                size = self._quantize_order_size(symbol, size) or size
                cl_ord_id = self._generate_client_order_id("tai2tp")
                payload: dict[str, Any] = {
                    "instId": symbol,
                    "tdMode": trade_mode or "isolated",
                    "side": close_side,
                    "ordType": "limit",
                    "px": self._format_price(take_profit_price, symbol),
                    "sz": self._format_size(size),
                    "clOrdId": cl_ord_id,
                }
                if self._sub_account and self._sub_account_use_master:
                    payload["subAcct"] = self._sub_account
                include_pos_side = pos_side
                for _attempt in range(2):
                    submission = dict(payload)
                    if include_pos_side:
                        # Hedge mode: posSide + the opposite side closes; OKX
                        # documents reduceOnly for net mode only.
                        submission["posSide"] = include_pos_side
                    else:
                        submission["reduceOnly"] = "true"
                    response = await self._guarded_to_thread(
                        self._trade_api_sem, lambda: self._trade_api.place_order(**submission)
                    )
                    normalized = self._normalize_order_response(response)
                    if normalized:
                        self._tp_limit_orders[symbol_key] = {
                            "ord_id": normalized.get("ordId"),
                            "cl_ord_id": cl_ord_id,
                            "px": take_profit_price,
                        }
                        meta = self._position_protection.get(symbol_key)
                        if isinstance(meta, dict):
                            meta["take_profit"] = take_profit_price
                        self._emit_debug(
                            f"Limit TP placed for {symbol}: {close_side} {payload['sz']} @ "
                            f"{payload['px']} (ordId={normalized.get('ordId')})"
                        )
                        return True
                    if include_pos_side and self._response_indicates_pos_side_error(response):
                        include_pos_side = None
                        continue
                    reason = f"rejected: {response}"
                    break
        except Exception as exc:  # pragma: no cover - network dependency
            reason = f"error: {exc}"
        self._record_execution_feedback(
            symbol,
            "Limit TP not placed; falling back to a trigger TP algo",
            level="warning",
            meta={"take_profit": take_profit_price, "reason": reason[:300]},
        )
        self._emit_debug(f"Limit TP for {symbol} not placed ({reason[:200]}); placing trigger TP algo")
        try:
            await self._place_position_protection(
                symbol=symbol,
                trade_mode=trade_mode,
                action=action,
                take_profit_price=take_profit_price,
                stop_loss_price=None,
                dual_side_mode=dual_side_mode,
                pos_side=pos_side,
            )
        except Exception as exc:  # pragma: no cover - network dependency
            self._emit_debug(f"Fallback TP algo for {symbol} failed: {exc}")
        return False

    def _schedule_tp_limit_cleanup(self, symbol: str) -> asyncio.Task[Any] | None:
        """After a limit-TP position closes: cancel its leftover orders."""
        return self._track_tp_limit_task(
            self._cleanup_tp_limit_position(symbol), name=f"tp-limit-cleanup-{symbol}"
        )

    async def _cleanup_tp_limit_position(self, symbol: str) -> None:
        """Cancel what a closed limit-TP position leaves behind.

        The resting TP order (stop or fallback closed the position), the stop
        algo (the TP filled; nothing else cancels it) and the stop's own limit
        order if a squeeze jumped past it.  Only bot-tagged orders are touched.
        """
        # The close signal can come from a stale positions snapshot (one taken
        # just before the entry filled); cancelling then would leave a live
        # position without its TP and stop. Confirm with OKX first.
        try:
            still_open = await self._position_open_on_exchange(symbol)
        except Exception as exc:  # pragma: no cover - network dependency
            self._emit_debug(f"Limit TP cleanup for {symbol}: position check failed: {exc}")
            still_open = None
        if still_open is not False:
            what = "still open on OKX" if still_open else "could not be confirmed closed"
            self._emit_debug(
                f"Limit TP cleanup for {symbol} skipped: position {what}; TP and stop left in place"
            )
            if still_open:
                self._record_execution_feedback(
                    symbol,
                    "Limit TP cleanup skipped: the bot saw the position as closed but OKX "
                    "still shows it open. TP and stop left in place; the bot no longer tracks it.",
                    level="warning",
                )
            return
        self._tp_limit_orders.pop(symbol.upper(), None)
        try:
            await self._cancel_bot_reduce_only_orders(symbol)
        except Exception as exc:  # pragma: no cover - network dependency
            self._emit_debug(f"Limit TP cleanup for {symbol}: order cancel failed: {exc}")
        try:
            await self._cancel_position_protection(symbol)
        except Exception as exc:  # pragma: no cover - network dependency
            self._emit_debug(f"Limit TP cleanup for {symbol}: stop algo cancel failed: {exc}")

    async def _position_open_on_exchange(self, symbol: str) -> bool | None:
        """Ask OKX over REST (never the cached snapshot) whether ``symbol`` has a position.

        True / False, or None when it cannot be told (no account API or an error).
        """
        if not self._account_api:
            return None
        kwargs: dict[str, Any] = {"instType": "SWAP", "instId": symbol}
        if self._sub_account and self._sub_account_use_master:
            kwargs["subAcct"] = self._sub_account
        response = await self._guarded_to_thread(
            self._account_api_sem, self._account_api.get_positions, **kwargs
        )
        if not isinstance(response, dict) or str(response.get("code")) != "0":
            return None
        for entry in self._safe_data(response):
            if not isinstance(entry, dict):
                continue
            if str(entry.get("instId") or "").upper() != symbol.upper():
                continue
            if abs(self._extract_float(entry.get("pos")) or 0.0) > 0:
                return True
        return False

    async def _cancel_bot_reduce_only_orders(self, symbol: str) -> int:
        """Cancel the bot's open reduce-only orders on ``symbol``; returns the count.

        Bot orders carry a ``tai2``-style clOrdId; a stop algo's triggered
        limit order carries the algo's ``algoClOrdId`` instead.
        """
        if not self._trade_api or not hasattr(self._trade_api, "list_pending_orders"):
            return 0
        kwargs: dict[str, Any] = {"instType": "SWAP", "instId": symbol}
        if self._sub_account and self._sub_account_use_master:
            kwargs["subAcct"] = self._sub_account
        response = await self._guarded_to_thread(
            self._trade_api_sem, lambda: self._trade_api.list_pending_orders(**kwargs)
        )
        cancelled = 0
        for order in self._safe_data(response):
            if not isinstance(order, dict):
                continue
            if str(order.get("instId") or symbol).upper() != symbol.upper():
                continue
            cl_ord_id = str(order.get("clOrdId") or "")
            algo_cl_ord_id = str(order.get("algoClOrdId") or "")
            if not (
                self._is_bot_client_order_id(cl_ord_id)
                or self._is_bot_client_order_id(algo_cl_ord_id)
            ):
                continue
            if not self._is_closing_order(order):
                continue
            cancel_kwargs: dict[str, Any] = {"instId": symbol, "ordId": order.get("ordId")}
            if self._sub_account and self._sub_account_use_master:
                cancel_kwargs["subAcct"] = self._sub_account
            try:
                result = await self._guarded_to_thread(
                    self._trade_api_sem, lambda kw=cancel_kwargs: self._trade_api.cancel_order(**kw)
                )
                self._emit_debug(
                    f"Cancelled leftover order {order.get('ordId')} ({cl_ord_id or algo_cl_ord_id}) "
                    f"on {symbol}: {result}"
                )
                cancelled += 1
            except Exception as exc:  # pragma: no cover - network dependency
                self._emit_debug(f"Cancel of order {order.get('ordId')} on {symbol} failed: {exc}")
        return cancelled

    @staticmethod
    def _is_closing_order(order: dict[str, Any]) -> bool:
        """True for an order that can only reduce a position.

        Net mode: ``reduceOnly``.  Hedge mode: buy on the short side or sell on
        the long side.
        """
        if str(order.get("reduceOnly") or "").lower() == "true":
            return True
        pos_side = str(order.get("posSide") or "").lower()
        side = str(order.get("side") or "").lower()
        return (pos_side == "short" and side == "buy") or (pos_side == "long" and side == "sell")

    async def _refresh_position_protection(
        self,
        *,
        symbol: str,
        trade_mode: str,
        action: str,
        take_profit_price: float | None,
        stop_loss_price: float | None,
        dual_side_mode: bool,
        pos_side: str | None,
    ) -> bool:
        """Rebuild TP/SL protection for a symbol, replacing any prior algo orders.

        Returns True when placement was accepted by OKX, False otherwise.
        """
        if not self._trade_api:
            return False
        symbol_key = symbol.upper()
        await self._cancel_position_protection(symbol)
        if not (take_profit_price or stop_loss_price):
            self._position_protection.pop(symbol_key, None)
            return False
        pending_meta = {
            "take_profit": take_profit_price,
            "stop_loss": stop_loss_price,
            "algo_id": None,
            "algo_cl_ord_id": self._build_tpsl_client_id(symbol),
            "updated_at": datetime.now(timezone.utc).isoformat(),
            "synced": False,
        }
        placement = await self._place_position_protection(
            symbol=symbol,
            trade_mode=trade_mode,
            action=action,
            take_profit_price=take_profit_price,
            stop_loss_price=stop_loss_price,
            dual_side_mode=dual_side_mode,
            pos_side=pos_side,
        )
        if not placement:
            self._record_execution_feedback(
                symbol,
                "Protection placement failed: OKX did not accept TP/SL algo",
                level="warning",
                meta={
                    "take_profit": take_profit_price,
                    "stop_loss": stop_loss_price,
                    "reason": "_place_position_protection returned None",
                },
            )
            self._position_protection[symbol_key] = pending_meta
            return False
        confirmed = bool(placement.get("confirmed"))
        pending_meta.update(
            {
                "algo_id": placement.get("algo_id"),
                "algo_cl_ord_id": placement.get("algo_cl_ord_id")
                or pending_meta.get("algo_cl_ord_id"),
                "updated_at": datetime.now(timezone.utc).isoformat(),
                "synced": confirmed,
            }
        )
        if not confirmed:
            self._emit_debug(
                f"OKX pending list does not show TP/SL algo for {symbol}; guard left unsynced"
            )
        self._position_protection[symbol_key] = pending_meta
        return True

    async def _cancel_position_protection(self, symbol: str) -> None:
        """Cancel the active TP/SL algo for `symbol` if one is known."""
        if not self._trade_api:
            return
        meta = self._position_protection.pop(symbol.upper(), None) or {}
        client_id = (meta.get("algo_cl_ord_id") or self._build_tpsl_client_id(symbol))
        payload_entry: dict[str, Any] = {"instId": symbol}
        if meta.get("algo_id"):
            payload_entry["algoId"] = meta["algo_id"]
        else:
            payload_entry["algoClOrdId"] = client_id
        payload = [payload_entry]
        if self._sub_account and self._sub_account_use_master:
            payload[0]["subAcct"] = self._sub_account
        try:
            await self._guarded_to_thread(self._trade_api_sem, self._trade_api.cancel_algo_order, payload)
        except Exception as exc:  # pragma: no cover - network dependency
            self._emit_debug(f"Failed to cancel TP/SL algo for {symbol}: {exc}")

    async def _fetch_latest_symbol_protection(self, symbol: str, *, pos_side: str | None = None) -> dict[str, Any] | None:
        """Return the newest reduce-only conditional algo for the requested symbol."""
        if not self._trade_api:
            return None
        symbol_key = symbol.upper()

        def _call(state: str) -> Any:
            kwargs: dict[str, Any] = {
                "state": state,
                "instId": symbol,
                "ordType": "conditional",
            }
            if self._sub_account and self._sub_account_use_master:
                kwargs["subAcct"] = self._sub_account
            return self._trade_api.list_algo_orders(**kwargs)

        candidates: list[dict[str, Any]] = []
        for state in ("live",):
            try:
                response = await self._guarded_to_thread(self._trade_api_sem, _call, state)
            except Exception as exc:  # pragma: no cover - network dependency
                self._emit_debug(f"Failed to query {state} protection for {symbol}: {exc}")
                continue
            entries = self._safe_data(response)
            for entry in entries:
                if not isinstance(entry, dict):
                    continue
                entry_symbol = str(entry.get("instId") or "").upper()
                if entry_symbol != symbol_key:
                    continue
                ord_type = str(entry.get("ordType") or "").lower()
                if ord_type not in {"conditional", "oco"}:
                    continue
                reduce_only = str(entry.get("reduceOnly") or "").strip().lower()
                if reduce_only not in {"true", "1", "yes"}:
                    continue
                if pos_side:
                    remote_side = str(entry.get("posSide") or "").upper()
                    if remote_side and remote_side != pos_side:
                        continue
                candidates.append(entry)
        if not candidates:
            return None

        def _updated(entry: dict[str, Any]) -> float:
            timestamp = self._extract_float(
                entry.get("updateTime") or entry.get("uTime") or entry.get("cTime")
            )
            return timestamp or 0.0

        candidates.sort(key=_updated, reverse=True)
        return candidates[0]

    async def _probe_exchange_protection(self, symbol: str) -> bool:
        """Return True if the exchange shows a live reduce-only TP/SL algo for *symbol*.

        Used as the last-resort re-seed signal in ``_check_trade_management`` so a
        still-open, still-protected position whose in-memory state was wiped (e.g.
        by a transient empty-snapshot bug) is not mistaken for a manual position
        and left unmanaged.  Throttled so a genuinely manual position (no algo)
        is not re-queried on every poll.
        """
        symbol_key = symbol.upper()
        now = time.time()
        last = self._trade_mgmt_exchange_probe_at.get(symbol_key, 0.0)
        # Throttle: probe at most once per 60s per symbol.
        if now - last < 60.0:
            return False
        self._trade_mgmt_exchange_probe_at[symbol_key] = now
        if not self._trade_api:
            return False
        try:
            entry = await self._fetch_latest_symbol_protection(symbol)
        except Exception as exc:  # pragma: no cover - network safety
            logger.warning("Exchange protection probe failed for %s: %s", symbol_key, exc)
            return False
        if entry is None:
            return False
        # A live reduce-only conditional/oco algo is definitive evidence the bot
        # opened the position.  Hydrate the in-memory protection cache so later
        # SL moves / partial closes have the correct TP/SL to preserve.
        tp = self._extract_float(entry.get("tpTriggerPx"))
        sl = self._extract_float(entry.get("slTriggerPx"))
        if tp or sl:
            self._position_protection[symbol_key] = {
                "take_profit": tp,
                "stop_loss": sl,
                "algo_id": entry.get("algoId"),
                "algo_cl_ord_id": entry.get("algoClOrdId"),
                "synced": True,
            }
            self._emit_debug(
                f"TradeMgmt: {symbol_key} re-seeded from exchange protection "
                f"(tp={tp} sl={sl})"
            )
            return True
        return False

    async def _fetch_algo_order(
        self,
        *,
        symbol: str,
        algo_client_id: str | None = None,
        order_id: str | None = None,
    ) -> dict[str, Any] | None:
        """Lookup a TP/SL algo either by client ID or OKX order ID across live/history."""
        if not self._trade_api:
            return None
        if not (algo_client_id or order_id):
            return None

        def _call(state: str, ord_type: str) -> Any:
            sub_account = self._sub_account if self._sub_account_use_master else None
            return self._trade_api.list_algo_orders(
                state=state,
                instId=symbol,
                ordType=ord_type,
                algoClOrdId=algo_client_id,
                ordId=order_id,
                subAcct=sub_account,
                history_state="triggered" if state != "live" else None,
            )

        def _select_entry(response: Any) -> dict[str, Any] | None:
            entries = self._safe_data(response)
            for entry in entries:
                if not isinstance(entry, dict):
                    continue
                client_match = False
                if algo_client_id:
                    algo_keys = [
                        str(entry.get("algoClOrdId") or ""),
                        str(entry.get("algoId") or ""),
                    ]
                    client_match = algo_client_id in algo_keys
                order_match = False
                if order_id:
                    order_match = str(entry.get("ordId") or entry.get("orderId") or "") == order_id
                if client_match or order_match:
                    return entry
            # No fallback to another entry: the symbol's list can hold an
            # earlier trade's algo (live 2026-12-01 NBIS "confirmed" the
            # previous day's TP/SL), which would pass an unprotected position
            # as protected.
            return None

        # A TP and SL attached together become an "oco" algo; a TP-only or
        # SL-only one (and the standalone fallback) is "conditional".  Only
        # "conditional" used to be searched, so attached TP+SL was never
        # found and the standalone fallback was placed on top of it.
        for state in ("live", "history"):
            for ord_type in ("conditional", "oco"):
                try:
                    response = await self._guarded_to_thread(
                        self._trade_api_sem, _call, state, ord_type
                    )
                except Exception as exc:  # pragma: no cover - network dependency
                    self._emit_debug(
                        f"Failed to query {state} {ord_type} TP/SL algos for {symbol}: {exc}"
                    )
                    continue
                match = _select_entry(response)
                if match:
                    match["_source_state"] = state
                    return match
        return None

    def _build_attach_algo_orders(
        self,
        *,
        take_profit_price: float | None,
        stop_loss_price: float | None,
        symbol: str | None = None,
        action: str | None = None,
    ) -> list[dict[str, Any]] | None:
        """Construct the attach list for `place_order` when TP and/or SL prices exist.

        The stop-loss order price (``slOrdPx``) is placed as a LIMIT offset past
        the trigger (rather than a market order, ``"-1"``) to bound slippage on
        thin alt-coin books.  A market stop-loss routinely fills 2-5x past the
        trigger; a limit at ``slTriggerPx ∓ sl_limit_offset_ratio`` caps the
        realised loss at a known worst case.  The offset is small enough that the
        limit remains marketable through the stop-run while still bounding the gap.
        """
        if not (take_profit_price or stop_loss_price):
            return None
        attach_payload: dict[str, Any] = {}
        if take_profit_price:
            attach_payload.update(
                {
                    "tpTriggerPx": self._format_price(take_profit_price, symbol),
                    "tpOrdPx": "-1",
                    "tpTriggerPxType": "last",
                }
            )
        if stop_loss_price:
            # Limit the SL fill to a small offset beyond the trigger.  For a long
            # (BUY) the SL closes by selling, so the worst acceptable fill is a
            # bit *below* the trigger (a larger adverse move); for a short (SELL)
            # the close is a buy, so the worst acceptable fill is a bit *above*.
            sl_limit_offset_ratio = float(
                self._guardrails_config.get("sl_limit_offset_ratio", 0.001)
            )
            if (action or "").upper() == "SELL":
                sl_order_price = stop_loss_price * (1.0 + sl_limit_offset_ratio)
            else:
                sl_order_price = stop_loss_price * (1.0 - sl_limit_offset_ratio)
            attach_payload.update(
                {
                    "slTriggerPx": self._format_price(stop_loss_price, symbol),
                    "slOrdPx": self._format_price(sl_order_price, symbol),
                    "slTriggerPxType": "last",
                }
            )
        if not attach_payload:
            return None
        # OKX copies attachAlgoClOrdId to the resulting algo order's
        # algoClOrdId: the only field that ties an attached TP/SL to this
        # entry (the algo list shows no parent ordId and ignores an ordId
        # filter), so _confirm_attached_protection matches on it.
        attach_payload["attachAlgoClOrdId"] = self._generate_client_order_id("tai2at")
        return [attach_payload]

    async def _place_position_protection(
        self,
        *,
        symbol: str,
        trade_mode: str,
        action: str,
        take_profit_price: float | None,
        stop_loss_price: float | None,
        dual_side_mode: bool,
        pos_side: str | None,
    ) -> dict[str, str] | None:
        """Submit a standalone TP/SL algo sized to the detected open position."""
        if not (take_profit_price or stop_loss_price):
            return None
        if not self._trade_api:
            return None
        detected_size = await self._wait_for_position(
            symbol,
            pos_side=pos_side if dual_side_mode else None,
        )
        if detected_size is None:
            self._record_execution_feedback(
                symbol,
                "TP/SL algo skipped: position not detected after wait (protection not placed)",
                level="warning",
                meta={"symbol": symbol, "pos_side": pos_side},
            )
            self._emit_debug(
                f"Skipping TP/SL algo for {symbol}: position not confirmed after wait"
            )
            return None
        close_size = abs(detected_size)
        quantized_close_size = self._quantize_order_size(symbol, close_size) or close_size
        payload: dict[str, Any] = {
            "instId": symbol,
            "tdMode": trade_mode,
            "side": "sell" if action == "BUY" else "buy",
            "ordType": "conditional",
            "reduceOnly": "true",
            "algoClOrdId": self._build_tpsl_client_id(symbol),
            "cxlOnClosePos": "true",
        }
        if quantized_close_size > 0:
            payload["sz"] = self._format_size(quantized_close_size)
        if take_profit_price:
            payload["tpTriggerPx"] = self._format_price(take_profit_price, symbol)
            payload["tpOrdPx"] = "-1"
            payload["tpTriggerPxType"] = "last"
        if stop_loss_price:
            payload["slTriggerPx"] = self._format_price(stop_loss_price, symbol)
            # Limit the SL fill to a small offset beyond the trigger to bound
            # market-order slippage on thin books (see `_build_attach_algo_orders`).
            # Long (BUY entry) closes by selling → limit *below* the trigger;
            # short (SELL entry) closes by buying → limit *above* the trigger.
            sl_limit_offset_ratio = float(
                self._guardrails_config.get("sl_limit_offset_ratio", 0.001)
            )
            if (action or "").upper() == "SELL":
                sl_order_price = stop_loss_price * (1.0 + sl_limit_offset_ratio)
            else:
                sl_order_price = stop_loss_price * (1.0 - sl_limit_offset_ratio)
            payload["slOrdPx"] = self._format_price(sl_order_price, symbol)
            payload["slTriggerPxType"] = "last"
        self._emit_debug(
            f"Submitting TP/SL algo for {symbol} | sz={payload.get('sz')} tp={payload.get('tpTriggerPx')} sl={payload.get('slTriggerPx')} posSide={pos_side or 'unset'}"
        )
        include_pos_side = pos_side if pos_side else None
        tried_with_pos_side = False
        tried_without_pos_side = False
        while True:
            submission = dict(payload)
            if include_pos_side:
                submission["posSide"] = include_pos_side
                tried_with_pos_side = True
            else:
                tried_without_pos_side = True
            if self._sub_account and self._sub_account_use_master:
                submission["subAcct"] = self._sub_account
            try:
                response = await self._guarded_to_thread(self._trade_api_sem, self._trade_api.place_algo_order, **submission)
            except Exception as exc:  # pragma: no cover - network dependency
                self._emit_debug(f"Failed to place TP/SL algo for {symbol}: {exc}")
                return None
            normalized = self._normalize_order_response(response)
            if normalized:
                algo_id = normalized.get("algoId") or normalized.get("algoClOrdId")
                self._emit_debug(
                    f"Registered TP/SL algo {algo_id or payload['algoClOrdId']} for {symbol}"
                )
                remote_entry = await self._fetch_algo_order(
                    symbol=symbol,
                    algo_client_id=payload["algoClOrdId"],
                )
                if remote_entry:
                    source_state = remote_entry.get("_source_state", "live")
                    tp_px = remote_entry.get("tpTriggerPx") or payload.get("tpTriggerPx")
                    sl_px = remote_entry.get("slTriggerPx") or payload.get("slTriggerPx")
                    self._emit_debug(
                        f"OKX reports TP/SL algo {algo_id or payload['algoClOrdId']} for {symbol}: "
                        f"state={source_state} tp={tp_px} sl={sl_px}"
                    )
                else:
                    self._emit_debug(
                        f"Unable to find TP/SL algo {payload['algoClOrdId']} for {symbol} via OKX pending/history APIs"
                    )
                return {
                    "algo_id": algo_id,
                    "algo_cl_ord_id": payload["algoClOrdId"],
                    "confirmed": bool(remote_entry),
                }
            if include_pos_side and not tried_without_pos_side:
                self._emit_debug(
                    f"Retrying TP/SL algo for {symbol} without posSide after OKX rejection"
                )
                include_pos_side = None
                continue
            if pos_side and not tried_with_pos_side:
                self._emit_debug(
                    f"Retrying TP/SL algo for {symbol} with posSide after OKX rejection"
                )
                include_pos_side = pos_side
                continue
            self._emit_debug(f"OKX rejected TP/SL algo for {symbol}: {response}")
            return None

    async def _confirm_attached_protection(
        self,
        *,
        symbol: str,
        order_id: str,
        take_profit_price: float | None,
        stop_loss_price: float | None,
        attach_client_id: str | None = None,
    ) -> bool:
        """Confirm that OKX accepted the TP/SL attachment and cache its metadata.

        Matches the algo by ``attach_client_id`` (the ``attachAlgoClOrdId``
        sent with the order); without it the attachment cannot be identified
        and the caller falls back to a standalone algo.
        """
        if not attach_client_id:
            self._emit_debug(
                f"Attached TP/SL for {symbol} has no attachAlgoClOrdId; cannot confirm"
            )
            return False
        attempts = 3
        remote_entry: dict[str, Any] | None = None
        for attempt in range(attempts):
            remote_entry = await self._fetch_algo_order(
                symbol=symbol, algo_client_id=attach_client_id
            )
            if remote_entry:
                break
            await asyncio.sleep(0.35)
        if not remote_entry:
            self._emit_debug(
                f"Attached TP/SL for {symbol} not visible on OKX after {attempts} checks"
            )
            return False
        tp_value = self._extract_float(remote_entry.get("tpTriggerPx")) or take_profit_price
        sl_value = self._extract_float(remote_entry.get("slTriggerPx")) or stop_loss_price
        symbol_key = symbol.upper()
        meta = {
            "take_profit": tp_value,
            "stop_loss": sl_value,
            "algo_id": remote_entry.get("algoId"),
            "algo_cl_ord_id": remote_entry.get("algoClOrdId"),
            "attached_ord_id": str(order_id),
            "updated_at": datetime.now(timezone.utc).isoformat(),
            "synced": True,
            "method": "attach",
        }
        self._position_protection[symbol_key] = meta
        self._emit_debug(
            f"Attached TP/SL confirmed for {symbol}: algo={meta.get('algo_id') or meta.get('algo_cl_ord_id')}"
        )
        return True


__all__ = ["MarketService"]
