from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any

try:  # pragma: no cover - optional dependency wiring
    import okx.Account as OkxAccount
    import okx.Trade as OkxTrade
    import okx.utils as OkxUtils
    from okx.consts import (
        ACCOUNT_INFO,
        ADJUSTMENT_MARGIN,
        GET,
        PLACR_ORDER,
        POSITION_INFO,
        PLACE_ALGO_ORDER,
        CANCEL_ALGOS,
        POST,
    )
except ImportError:  # pragma: no cover - runtime fallback
    OkxAccount = None
    OkxTrade = None
    OkxUtils = None
    ACCOUNT_INFO = None
    POSITION_INFO = None
    PLACR_ORDER = None
    GET = None
    POST = None


ORDERS_ALGO_PENDING_PATH = "/api/v5/trade/orders-algo-pending"
ORDERS_ALGO_HISTORY_PATH = "/api/v5/trade/orders-algo-history"
SET_LEVERAGE_PATH = "/api/v5/account/set-leverage"
ORDERS_PENDING_PATH = "/api/v5/trade/orders-pending"
CANCEL_ORDER_PATH = "/api/v5/trade/cancel-order"

def _ensure_okx_utils() -> None:
    if not OkxUtils:
        return
    if not hasattr(OkxUtils, "get_timestamp"):
        def _default_timestamp() -> str:
            now = datetime.now(timezone.utc)
            return now.isoformat(timespec="milliseconds").replace("+00:00", "Z")

        OkxUtils.get_timestamp = _default_timestamp  # type: ignore[attr-defined]

    if getattr(OkxUtils, "_tai2_header_patch_applied", False):
        return

    original_get_header = getattr(OkxUtils, "get_header", None)
    original_get_header_no_sign = getattr(OkxUtils, "get_header_no_sign", None)

    def _normalize_sim_flag(flag: Any) -> str:
        # okx-sdk forwards this value directly into HTTP headers, so it must be a string.
        if isinstance(flag, str):
            cleaned = flag.strip()
            if cleaned in {"0", "1"}:
                return cleaned
            return "1" if cleaned.lower() in {"true", "yes", "on"} else "0"
        if isinstance(flag, bool):
            return "1" if flag else "0"
        if isinstance(flag, (int, float)):
            return "1" if int(flag) == 1 else "0"
        return "1" if bool(flag) else "0"

    if original_get_header:
        def _patched_get_header(api_key, signature, timestamp, pass_phrase, simulation, debug):
            # get_header assigns flag directly to the HTTP header dict, so it must be a string.
            return original_get_header(
                api_key,
                signature,
                timestamp,
                pass_phrase,
                _normalize_sim_flag(simulation),
                debug,
            )

        OkxUtils.get_header = _patched_get_header  # type: ignore[attr-defined]

    if original_get_header_no_sign:
        def _patched_get_header_no_sign(simulation, debug):
            return original_get_header_no_sign(_normalize_sim_flag(simulation), debug)

        OkxUtils.get_header_no_sign = _patched_get_header_no_sign  # type: ignore[attr-defined]

    OkxUtils._tai2_header_patch_applied = True  # type: ignore[attr-defined]
    # Removed reassignment of GET and POST here


_ensure_okx_utils()


@dataclass(slots=True)
class OkxSdkClients:
    """Container for hydrated okx-sdk REST clients."""

    account: Any | None
    trade: Any | None


class OkxAccountAdapter:
    """Adds sub-account awareness to the okx-sdk AccountAPI."""

    def __init__(self, account_api: Any | None) -> None:
        self._api = account_api

    def get_positions(
        self,
        instType: str = "",
        instId: str = "",
        posId: str = "",
        subAcct: str | None = None,
    ) -> Any:
        if not self._api:
            return []
        if subAcct and hasattr(self._api, "_request_with_params") and POSITION_INFO and GET:
            params = {
                "instType": instType,
                "instId": instId,
                "posId": posId,
                "subAcct": subAcct,
            }
            return self._api._request_with_params(GET, POSITION_INFO, params)
        return self._api.get_positions(instType=instType, instId=instId, posId=posId)

    def get_account_balance(self, ccy: str = "", subAcct: str | None = None) -> Any:
        if not self._api:
            return {}
        if subAcct and hasattr(self._api, "_request_with_params") and ACCOUNT_INFO and GET:
            params = {"ccy": ccy, "subAcct": subAcct}
            return self._api._request_with_params(GET, ACCOUNT_INFO, params)
        return self._api.get_account_balance(ccy=ccy)

    def adjust_isolated_margin(
        self,
        instId: str,
        posSide: str,
        amt: str | float,
        *,
        type: str = "add",
        loanTrans: str = "",
        subAcct: str | None = None,
    ) -> Any:
        if not self._api:
            raise RuntimeError("Account API unavailable")
        params = {
            "instId": instId,
            "posSide": posSide,
            "type": type,
            "amt": amt,
            "loanTrans": loanTrans,
        }
        if subAcct:
            params["subAcct"] = subAcct
        if subAcct and hasattr(self._api, "_request_with_params") and ADJUSTMENT_MARGIN and POST:
            return self._api._request_with_params(POST, ADJUSTMENT_MARGIN, params)
        return self._api.adjustment_margin(instId, posSide, type, amt, loanTrans=loanTrans)

    def set_leverage(
        self,
        *,
        instId: str,
        lever: str | float,
        mgnMode: str,
        posSide: str = "",
        subAcct: str | None = None,
    ) -> Any:
        if not self._api:
            raise RuntimeError("Account API unavailable")
        params = {
            "instId": instId,
            "lever": str(lever),
            "mgnMode": mgnMode,
            "posSide": posSide,
        }
        if subAcct:
            params["subAcct"] = subAcct
        if hasattr(self._api, "_request_with_params") and SET_LEVERAGE_PATH and POST:
            return self._api._request_with_params(POST, SET_LEVERAGE_PATH, params)
        setter = getattr(self._api, "set_leverage", None)
        if setter:
            return setter(instId=instId, lever=str(lever), mgnMode=mgnMode, posSide=posSide)
        raise RuntimeError("Account API cannot set leverage")


class OkxTradeAdapter:
    """Injects sub-account routing into okx-sdk TradeAPI order placement."""

    def __init__(self, trade_api: Any | None) -> None:
        self._api = trade_api

    def place_order(
        self,
        instId,
        tdMode,
        side,
        ordType,
        sz,
        ccy="",
        clOrdId="",
        tag="",
        posSide="",
        px="",
        reduceOnly="",
        tgtCcy="",
        stpMode="",
        attachAlgoOrds=None,
        pxUsd="",
        pxVol="",
        banAmend="",
        subAcct: str | None = None,
        **extra_fields,
    ) -> Any:
        if not self._api:
            raise RuntimeError("Trade API unavailable")
        params = {
            "instId": instId,
            "tdMode": tdMode,
            "side": side,
            "ordType": ordType,
            "sz": sz,
            "ccy": ccy,
            "clOrdId": clOrdId,
            "tag": tag,
            "posSide": posSide,
            "px": px,
            "reduceOnly": reduceOnly,
            "tgtCcy": tgtCcy,
            "stpMode": stpMode,
            "attachAlgoOrds": attachAlgoOrds,
            "pxUsd": pxUsd,
            "pxVol": pxVol,
            "banAmend": banAmend,
        }
        if subAcct:
            params["subAcct"] = subAcct
        for key, value in extra_fields.items():
            if value in (None, ""):
                continue
            params[key] = value

        should_use_raw_request = bool(subAcct or extra_fields)
        if should_use_raw_request and hasattr(self._api, "_request_with_params") and PLACR_ORDER and POST:
            return self._api._request_with_params(POST, PLACR_ORDER, params)

        # fall back to SDK method when no non-standard fields or sub-account routing required
        return self._api.place_order(
            instId=instId,
            tdMode=tdMode,
            side=side,
            ordType=ordType,
            sz=sz,
            ccy=ccy,
            clOrdId=clOrdId,
            tag=tag,
            posSide=posSide,
            px=px,
            reduceOnly=reduceOnly,
            tgtCcy=tgtCcy,
            stpMode=stpMode,
            attachAlgoOrds=attachAlgoOrds,
            pxUsd=pxUsd,
            pxVol=pxVol,
            banAmend=banAmend,
        )

    def place_algo_order(self, **kwargs: Any) -> Any:
        if not self._api:
            raise RuntimeError("Trade API unavailable")
        params = {
            key: value
            for key, value in kwargs.items()
            if value not in (None, "", [])
        }
        sub_account = params.pop("subAcct", None)
        if sub_account:
            params["subAcct"] = sub_account
        use_raw = bool(sub_account)
        if use_raw and hasattr(self._api, "_request_with_params") and PLACE_ALGO_ORDER and POST:
            return self._api._request_with_params(POST, PLACE_ALGO_ORDER, params)
        return self._api.place_algo_order(**params)

    def get_fills_history(
        self,
        inst_type: str = "SWAP",
        inst_id: str = "",
        after: str = "",
        before: str = "",
        limit: int = 100,
        sub_acct: str | None = None,
    ) -> Any:
        """Retrieve fill (trade) history including realized PnL for each fill.

        Uses ``/api/v5/trade/fills-history`` (max 90-day lookback).
        ``after``  – returns fills with billId **less than** (older than) the given value.
        ``before`` – returns fills with billId **greater than** (newer than) the given value.
        Omit both to fetch the most recent fills.
        """
        if not self._api:
            return []
        params: dict[str, Any] = {"instType": inst_type, "limit": str(limit)}
        if inst_id:
            params["instId"] = inst_id
        if after:
            params["after"] = after
        if before:
            params["before"] = before
        if sub_acct:
            params["subAcct"] = sub_acct
        if hasattr(self._api, "_request_with_params") and GET:
            return self._api._request_with_params(GET, "/api/v5/trade/fills-history", params)
        getter = getattr(self._api, "get_fills_history", None)
        if getter:
            return getter(**params)
        return []

    def cancel_algo_order(self, params: list[dict[str, Any]] | tuple[dict[str, Any], ...]) -> Any:
        if not self._api:
            raise RuntimeError("Trade API unavailable")
        normalized: list[dict[str, Any]] = []
        use_raw = False
        for entry in params:
            cleaned = {
                key: value
                for key, value in entry.items()
                if value not in (None, "", [])
            }
            if not cleaned:
                continue
            if "subAcct" in cleaned:
                use_raw = True
            normalized.append(cleaned)
        if not normalized:
            return {}
        if use_raw and hasattr(self._api, "_request_with_params") and CANCEL_ALGOS and POST:
            return self._api._request_with_params(POST, CANCEL_ALGOS, normalized)
        return self._api.cancel_algo_order(normalized)

    def list_algo_orders(
        self,
        *,
        state: str = "live",
        ordType: str | None = None,
        instId: str | None = None,
        algoClOrdId: str | None = None,
        algoId: str | None = None,
        ordId: str | None = None,
        after: str | None = None,
        before: str | None = None,
        limit: int | None = None,
        subAcct: str | None = None,
        history_state: str | None = None,
    ) -> Any:
        if not self._api:
            raise RuntimeError("Trade API unavailable")
        params = {
            key: value
            for key, value in {
                "ordType": ordType,
                "instId": instId,
                "algoClOrdId": algoClOrdId,
                "algoId": algoId,
                "ordId": ordId,
                "after": after,
                "before": before,
                "limit": limit,
                "subAcct": subAcct,
            }.items()
            if value not in (None, "")
        }
        endpoint = ORDERS_ALGO_PENDING_PATH
        method_name = "order_algo_pending"
        if state != "live":
            endpoint = ORDERS_ALGO_HISTORY_PATH
            method_name = "order_algo_history"
            params["state"] = history_state or "triggered"
        if subAcct and hasattr(self._api, "_request_with_params") and GET:
            return self._api._request_with_params(GET, endpoint, params)
        getter = getattr(self._api, method_name, None)
        if getter:
            return getter(**params)
        if hasattr(self._api, "_request_with_params") and GET:
            return self._api._request_with_params(GET, endpoint, params)
        raise RuntimeError("OKX trade client cannot list algo orders")

    def list_pending_orders(
        self,
        *,
        instType: str | None = "SWAP",
        instId: str | None = None,
        subAcct: str | None = None,
    ) -> Any:
        """Open (live / partially filled) regular orders: ``/trade/orders-pending``."""
        if not self._api:
            raise RuntimeError("Trade API unavailable")
        params = {
            key: value
            for key, value in {"instType": instType, "instId": instId, "subAcct": subAcct}.items()
            if value not in (None, "")
        }
        if hasattr(self._api, "_request_with_params") and GET:
            return self._api._request_with_params(GET, ORDERS_PENDING_PATH, params)
        getter = getattr(self._api, "get_order_list", None)
        if getter:
            return getter(**{k: v for k, v in params.items() if k != "subAcct"})
        raise RuntimeError("OKX trade client cannot list pending orders")

    def cancel_order(
        self,
        *,
        instId: str,
        ordId: str | None = None,
        clOrdId: str | None = None,
        subAcct: str | None = None,
    ) -> Any:
        """Cancel one regular order: ``/trade/cancel-order``."""
        if not self._api:
            raise RuntimeError("Trade API unavailable")
        params = {
            key: value
            for key, value in {"instId": instId, "ordId": ordId, "clOrdId": clOrdId, "subAcct": subAcct}.items()
            if value not in (None, "")
        }
        if hasattr(self._api, "_request_with_params") and POST:
            return self._api._request_with_params(POST, CANCEL_ORDER_PATH, params)
        canceller = getattr(self._api, "cancel_order", None)
        if canceller:
            return canceller(**{k: v for k, v in params.items() if k != "subAcct"})
        raise RuntimeError("OKX trade client cannot cancel orders")


def build_okx_sdk_clients(
    *,
    api_key: str | None,
    api_secret: str | None,
    passphrase: str | None,
    flag: str = "0",
) -> OkxSdkClients:
    has_credentials = bool(api_key and api_secret and passphrase)
    account = None
    trade = None
    if OkxAccount is not None and has_credentials:
        account = OkxAccount.AccountAPI(
            api_key=api_key,
            api_secret_key=api_secret,
            passphrase=passphrase,
            flag=flag,
        )
    if OkxTrade is not None and has_credentials:
        trade = OkxTrade.TradeAPI(
            api_key=api_key,
            api_secret_key=api_secret,
            passphrase=passphrase,
            flag=flag,
        )
    return OkxSdkClients(account=account, trade=trade)
