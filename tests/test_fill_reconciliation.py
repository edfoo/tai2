"""Regression tests for fill reconciliation (``MarketService._reconcile_fills``).

Covers three fixes:

1. Bot client-order-id prefix matching must recognise the *sanitized* prefixes
   emitted by ``_generate_client_order_id`` (``tm-p`` -> ``tmp`` etc.), otherwise
   bot trade-management/commit/alternator closing fills are misclassified as
   manual and their realised PnL is never reconciled.
2. The manual-fill skip path must log each distinct fill only once (plus a
   per-run summary) instead of re-logging the same fills on every poll.
3. The entry-fee back-fill pass must skip manual fills and be idempotent (a row
   whose fee is already stored is no longer a candidate).
4. (2026-12-01) A close order is matched as a whole (all its fills), only to an
   entry opened before it, never twice; TP/SL-triggered closes (OKX ``O<digits>``
   client id) are reconciled instead of skipped as manual.

Every DB helper is stubbed (``_no_real_db``): without that these tests query and
write the live Postgres configured in ``.env``.
"""

from __future__ import annotations

import asyncio
from typing import Any

import pytest

import app.services.market_service as market_service_module
from app.services.market_service import (
    BOT_CLIENT_ORDER_PREFIXES,
    MarketService,
    _sanitize_client_order_prefix,
)


class DummyStateService:
    async def set_market_snapshot(self, snapshot: dict[str, Any]) -> None:  # pragma: no cover
        return None


class FakeTradeApi:
    """Minimal OKX trade adapter returning a canned fills-history page."""

    def __init__(self, fills: list[dict[str, Any]]) -> None:
        self._fills = fills
        self.calls: list[dict[str, Any]] = []

    def get_fills_history(self, **kwargs: Any) -> dict[str, Any]:
        self.calls.append(kwargs)
        # Single page: fewer than 100 rows stops the backward paging loop.
        return {"code": "0", "data": list(self._fills)}


@pytest.fixture(autouse=True)
def _no_real_db(monkeypatch: pytest.MonkeyPatch) -> None:
    """Default stubs for every DB helper the reconciler calls; tests override."""

    async def _none(*args: Any, **kwargs: Any) -> list[dict[str, Any]]:
        return []

    async def _no_used(fill_ids: list[str]) -> set[str]:
        return set()

    async def _refuse(*args: Any, **kwargs: Any) -> None:
        raise AssertionError("unexpected DB write")

    monkeypatch.setattr(market_service_module, "fetch_unreconciled_trades", _none)
    monkeypatch.setattr(market_service_module, "fetch_unreconciled_by_order_id", _none)
    monkeypatch.setattr(market_service_module, "fetch_used_fill_ids", _no_used)
    monkeypatch.setattr(market_service_module, "update_trade_pnl", _refuse)
    monkeypatch.setattr(market_service_module, "update_entry_fee", _refuse)


def _make_service(fills: list[dict[str, Any]]) -> tuple[MarketService, list[str]]:
    logs: list[str] = []
    service = MarketService(
        state_service=DummyStateService(),
        enable_websocket=False,
        account_api=object(),
        market_api=object(),
        public_api=object(),
        trade_api=FakeTradeApi(fills),
        log_sink=logs.append,
    )
    return service, logs


# ── 1. Prefix matching ────────────────────────────────────────────────────────


def test_sanitize_client_order_prefix_strips_non_alphanumerics() -> None:
    assert _sanitize_client_order_prefix("tm-p") == "tmp"
    assert _sanitize_client_order_prefix("cmtr-c") == "cmtrc"
    assert _sanitize_client_order_prefix("altr-e") == "altre"
    assert _sanitize_client_order_prefix("tai2") == "tai2"


@pytest.mark.parametrize(
    "prefix",
    ["tai2", "gov", "gov-c", "shot", "skim", "tm-p", "tm-t", "tm-r", "tm-m",
     "cmtr-c", "cmtr-e", "altr-c", "altr-e"],
)
def test_generated_bot_ids_are_recognised(prefix: str) -> None:
    """Every prefix the bot actually emits must pass the identity guard."""
    generated = MarketService._generate_client_order_id(prefix)
    assert MarketService._is_bot_client_order_id(generated), (
        f"bot-generated id {generated!r} (prefix {prefix!r}) was misclassified as manual"
    )


def test_manual_ids_are_not_recognised() -> None:
    # OKX-generated order ids and arbitrary manual ids must not match.
    assert not MarketService._is_bot_client_order_id("O4046302221330348032")
    assert not MarketService._is_bot_client_order_id("")
    assert not MarketService._is_bot_client_order_id("my-manual-order")


def test_prefix_list_matches_sanitized_forms() -> None:
    for prefix in BOT_CLIENT_ORDER_PREFIXES:
        assert prefix == _sanitize_client_order_prefix(prefix)


# ── 2. Skip-path dedup + summary ──────────────────────────────────────────────


def _manual_fill(fill_id: str, clordid: str = "my-manual-order") -> dict[str, Any]:
    return {
        "instId": "HUMA-USDT-SWAP",
        "side": "sell",
        "fillId": fill_id,
        "clOrdId": clordid,
        "pnl": "1.23",
        "fee": "-0.01",
    }


def test_manual_fill_skip_is_deduplicated_across_runs() -> None:
    fills = [_manual_fill("53252611"), _manual_fill("53252612")]
    service, logs = _make_service(fills)

    async def scenario() -> None:
        await service._reconcile_fills()
        first_run = [line for line in logs if "skipping manual fill" in line]
        assert len(first_run) == 2, "each distinct manual fill should log once"

        # Second run re-fetches the same fills — no new per-fill lines.
        await service._reconcile_fills()
        all_skips = [line for line in logs if "skipping manual fill" in line]
        assert len(all_skips) == 2, "repeat runs must not re-log the same fills"

    asyncio.run(scenario())


def test_manual_fill_dedup_set_is_bounded() -> None:
    fills = [_manual_fill(str(i)) for i in range(5)]
    service, _ = _make_service(fills)
    service._reconciled_manual_fill_id_limit = 3

    async def scenario() -> None:
        await service._reconcile_fills()

    asyncio.run(scenario())
    assert len(service._reconciled_manual_fill_ids) == 3
    assert len(service._reconciled_manual_fill_id_set) == 3


def test_bot_fill_is_not_skipped(monkeypatch: pytest.MonkeyPatch) -> None:
    """A bot-owned closing fill must reach the PnL reconciliation path."""
    reconciled: list[dict[str, Any]] = []

    async def fake_fetch_unreconciled_trades(**kwargs: Any) -> list[dict[str, Any]]:
        return [{"id": "trade-1"}]

    async def fake_update_trade_pnl(**kwargs: Any) -> None:
        reconciled.append(kwargs)

    monkeypatch.setattr(
        market_service_module, "fetch_unreconciled_trades", fake_fetch_unreconciled_trades
    )
    monkeypatch.setattr(market_service_module, "update_trade_pnl", fake_update_trade_pnl)

    # tm-t prefix -> sanitized "tmt" (the exact case that used to be misclassified).
    bot_fill = {
        "instId": "BEAT-USDT-SWAP",
        "side": "sell",
        "fillId": "418040598",
        "clOrdId": "tmt1793111554934cbf13f",
        "pnl": "2.50",
        "fee": "-0.02",
    }
    service, logs = _make_service([bot_fill])

    async def scenario() -> None:
        await service._reconcile_fills()

    asyncio.run(scenario())
    assert reconciled, "bot fill should have been reconciled, not skipped"
    assert not any("skipping manual fill" in line for line in logs)


# ── 3. Entry-fee pass: manual guard + idempotency ─────────────────────────────


def _entry_fill(fill_id: str, clordid: str, ordid: str = "4052015393023496192") -> dict[str, Any]:
    return {
        "instId": "PEPE-USDT-SWAP",
        "side": "buy",
        "fillId": fill_id,
        "clOrdId": clordid,
        "ordId": ordid,
        "pnl": "0",
        "fee": "-0.0074",
    }


def test_entry_fee_pass_skips_manual_fills(monkeypatch: pytest.MonkeyPatch) -> None:
    """A manual entry fill must never have its fee attributed to a bot row."""
    calls: list[dict[str, Any]] = []

    async def fake_by_order_id(order_id: str, fee_unset_only: bool = False) -> list[dict[str, Any]]:
        calls.append({"order_id": order_id, "fee_unset_only": fee_unset_only})
        return [{"id": "trade-1"}]

    async def fake_by_symbol(**kwargs: Any) -> list[dict[str, Any]]:
        calls.append(kwargs)
        return [{"id": "trade-1"}]

    async def fake_update_entry_fee(trade_id: Any, fee: float | None) -> None:
        calls.append({"updated": trade_id, "fee": fee})

    monkeypatch.setattr(
        market_service_module, "fetch_unreconciled_by_order_id", fake_by_order_id
    )
    monkeypatch.setattr(market_service_module, "fetch_unreconciled_trades", fake_by_symbol)
    monkeypatch.setattr(market_service_module, "update_entry_fee", fake_update_entry_fee)

    fills = [_entry_fill("835718249", clordid="O4046302221330348032")]
    service, _ = _make_service(fills)

    async def scenario() -> None:
        await service._reconcile_fills()

    asyncio.run(scenario())
    assert not any("updated" in c for c in calls), "manual entry fill must not store a fee"


def test_entry_fee_pass_is_idempotent(monkeypatch: pytest.MonkeyPatch) -> None:
    """The entry-fee lookup must request fee-unset rows so it is idempotent."""
    seen: list[dict[str, Any]] = []

    async def fake_by_order_id(order_id: str, fee_unset_only: bool = False) -> list[dict[str, Any]]:
        seen.append({"order_id": order_id, "fee_unset_only": fee_unset_only})
        return [{"id": "trade-1"}]

    async def fake_update_entry_fee(trade_id: Any, fee: float | None) -> None:
        seen.append({"updated": trade_id, "fee": fee})

    monkeypatch.setattr(
        market_service_module, "fetch_unreconciled_by_order_id", fake_by_order_id
    )
    monkeypatch.setattr(market_service_module, "update_entry_fee", fake_update_entry_fee)

    # Bot-owned entry fill (tai2 prefix) so the manual guard lets it through.
    fills = [_entry_fill("835718249", clordid="tai21793111554934cbf13f")]
    service, _ = _make_service(fills)

    async def scenario() -> None:
        await service._reconcile_fills()

    asyncio.run(scenario())
    lookups = [c for c in seen if "order_id" in c]
    assert lookups, "entry-fee pass should look up the row"
    assert all(c["fee_unset_only"] for c in lookups), (
        "entry-fee lookups must require fee IS NULL for idempotency"
    )


def test_entry_fee_sums_all_fills_of_the_order(monkeypatch: pytest.MonkeyPatch) -> None:
    """HUMA 2026-12-21: five entry fills; only the first fee (0.0112 of 0.187) was kept."""
    stored: list[dict[str, Any]] = []
    rows_with_fee: set[str] = set()

    async def fake_by_order_id(order_id: str, fee_unset_only: bool = False) -> list[dict[str, Any]]:
        return [] if "huma" in rows_with_fee else [{"id": "huma"}]

    async def fake_update_entry_fee(trade_id: Any, fee: float | None) -> None:
        stored.append({"trade_id": trade_id, "fee": fee})
        rows_with_fee.add(trade_id)

    monkeypatch.setattr(market_service_module, "fetch_unreconciled_by_order_id", fake_by_order_id)
    monkeypatch.setattr(market_service_module, "update_entry_fee", fake_update_entry_fee)
    fees = ["-0.0112119", "-0.10010625", "-0.016554", "-0.01682415", "-0.0421939"]
    fills = [
        {"instId": "HUMA-USDT-SWAP", "side": "sell", "fillId": str(60713052 + i),
         "clOrdId": "tai21797865168948851bf9", "ordId": "4206476548503810049",
         "pnl": "0", "fee": fee}
        for i, fee in enumerate(fees)
    ]
    service, _ = _make_service(fills)
    asyncio.run(service._reconcile_fills())
    assert len(stored) == 1
    assert stored[0]["fee"] == pytest.approx(0.18689025)


def test_entry_fees_of_different_orders_stay_apart(monkeypatch: pytest.MonkeyPatch) -> None:
    stored: list[tuple[str, float]] = []

    async def fake_by_order_id(order_id: str, fee_unset_only: bool = False) -> list[dict[str, Any]]:
        return [{"id": f"row-{order_id}"}]

    async def fake_update_entry_fee(trade_id: Any, fee: float | None) -> None:
        stored.append((trade_id, fee))

    monkeypatch.setattr(market_service_module, "fetch_unreconciled_by_order_id", fake_by_order_id)
    monkeypatch.setattr(market_service_module, "update_entry_fee", fake_update_entry_fee)
    fills = [_entry_fill("1", "tai2a", ordid="A"), _entry_fill("2", "tai2a", ordid="A"),
             _entry_fill("3", "tai2b", ordid="B")]
    service, _ = _make_service(fills)
    asyncio.run(service._reconcile_fills())
    assert sorted(stored) == [("row-A", pytest.approx(0.0148)), ("row-B", pytest.approx(0.0074))]


# ── 4. Close orders as a whole, once, after their entry ───────────────────────

from datetime import datetime, timezone  # noqa: E402

ENTRY_TS = datetime(2026, 12, 1, 15, 59, 31, tzinfo=timezone.utc)
ENTRY_MS = int(ENTRY_TS.timestamp() * 1000)


def _close_fill(fill_id: str, pnl: str, fee: str, *, ord_id: str = "4149201086685949953",
                clordid: str = "O4149201086596839424", ts_ms: int = ENTRY_MS + 3 * 3600_000,
                inst: str = "NBIS-USDT-SWAP") -> dict[str, Any]:
    return {"instId": inst, "side": "buy", "fillId": fill_id, "tradeId": fill_id,
            "ordId": ord_id, "clOrdId": clordid, "pnl": pnl, "fee": fee, "ts": str(ts_ms)}


def _reconcile(monkeypatch: pytest.MonkeyPatch, fills: list[dict[str, Any]],
               rows: list[dict[str, Any]], used: set[str] = frozenset()) -> list[dict[str, Any]]:
    """Run one reconcile pass against in-memory rows; returns the PnL updates."""
    updates: list[dict[str, Any]] = []

    async def fake_unreconciled(**kwargs: Any) -> list[dict[str, Any]]:
        if kwargs.get("same_side"):
            return []
        done = {u["trade_id"] for u in updates}
        return [r for r in rows if r["symbol"] == kwargs["symbol"] and r["id"] not in done]

    async def fake_used(fill_ids: list[str]) -> set[str]:
        return set(used) & set(fill_ids)

    async def fake_update(**kwargs: Any) -> None:
        updates.append(kwargs)

    monkeypatch.setattr(market_service_module, "fetch_unreconciled_trades", fake_unreconciled)
    monkeypatch.setattr(market_service_module, "fetch_used_fill_ids", fake_used)
    monkeypatch.setattr(market_service_module, "update_trade_pnl", fake_update)
    service, _ = _make_service(fills)
    asyncio.run(service._reconcile_fills())
    return updates


NBIS_ROW = {"id": "nbis-today", "symbol": "NBIS-USDT-SWAP", "timestamp": ENTRY_TS}
NBIS_TP = [  # the live 2026-12-01 TP close: one algo-triggered order, five fills
    _close_fill("14027269", "0.0840991452991453", "-0.0020872"),
    _close_fill("14027268", "0.0210247863247863", "-0.0005218"),
    _close_fill("14027267", "2.6491230769230772", "-0.0657468"),
    _close_fill("14027266", "0.2312726495726496", "-0.0057398"),
    _close_fill("14027265", "1.9342803418803421", "-0.0480056"),
]


def test_algo_triggered_close_id_is_not_manual() -> None:
    assert not MarketService._is_manual_close_client_order_id("O4149201086596839424")
    assert not MarketService._is_manual_close_client_order_id("")
    assert not MarketService._is_manual_close_client_order_id("tmt1796146826991c6da20")
    assert MarketService._is_manual_close_client_order_id("my-manual-order")
    assert MarketService._is_manual_close_client_order_id("O41x")


def test_close_order_settles_its_entry_with_all_fills(monkeypatch: pytest.MonkeyPatch) -> None:
    updates = _reconcile(monkeypatch, NBIS_TP, [NBIS_ROW])
    assert len(updates) == 1
    u = updates[0]
    assert u["trade_id"] == "nbis-today"
    assert u["pnl"] == pytest.approx(4.9198)
    assert u["fee"] == pytest.approx(0.1221012)
    assert u["okx_fill_id"] == "14027265"


def test_used_close_never_settles_a_second_entry(monkeypatch: pytest.MonkeyPatch) -> None:
    """Live 2026-12-01: yesterday's NBIS close (already on yesterday's row) was
    put on today's NBIS entry."""
    old_close = _close_fill("13895825", "-1.0208", "-0.0858264", ord_id="4145816710874968065",
                            clordid="tmt1796057365860150f45", ts_ms=ENTRY_MS - 21 * 3600_000)
    assert _reconcile(monkeypatch, [old_close], [NBIS_ROW], used={"13895825"}) == []


def test_close_before_the_entry_does_not_settle_it(monkeypatch: pytest.MonkeyPatch) -> None:
    """Leftover fills of an earlier close must not settle a later entry."""
    old_close = _close_fill("13895826", "-0.5", "-0.01", ord_id="4145816710874968065",
                            clordid="tmt1796057365860150f45", ts_ms=ENTRY_MS - 21 * 3600_000)
    assert _reconcile(monkeypatch, [old_close], [NBIS_ROW]) == []


def test_partly_used_close_order_is_skipped(monkeypatch: pytest.MonkeyPatch) -> None:
    """Rows reconciled before grouping hold one fill id of a multi-fill close
    (CRWV 2026-12-01); the rest of that order must not settle another entry."""
    assert _reconcile(monkeypatch, NBIS_TP, [NBIS_ROW], used={"14027267"}) == []


def test_closes_pair_with_entries_oldest_first(monkeypatch: pytest.MonkeyPatch) -> None:
    first = {"id": "first", "symbol": "NBIS-USDT-SWAP", "timestamp": ENTRY_TS}
    second = {"id": "second", "symbol": "NBIS-USDT-SWAP",
              "timestamp": datetime(2026, 12, 1, 19, 59, 31, tzinfo=timezone.utc)}
    early = _close_fill("1", "1.0", "-0.01", ord_id="A", ts_ms=ENTRY_MS + 3600_000)
    late = _close_fill("2", "2.0", "-0.01", ord_id="B", ts_ms=ENTRY_MS + 5 * 3600_000)
    # fills-history lists newest first
    updates = _reconcile(monkeypatch, [late, early], [first, second])
    assert [(u["trade_id"], u["pnl"]) for u in updates] == [("first", 1.0), ("second", 2.0)]


def test_manual_close_is_still_skipped(monkeypatch: pytest.MonkeyPatch) -> None:
    manual = _close_fill("9", "1.0", "-0.01", clordid="my-manual-order")
    assert _reconcile(monkeypatch, [manual], [NBIS_ROW]) == []


# ── 5. Bot share of a position joined by a manual order ───────────────────────

OPN_ENTRY_TS = datetime(2026, 12, 11, 9, 59, 29, tzinfo=timezone.utc)
OPN_ENTRY_MS = int(OPN_ENTRY_TS.timestamp() * 1000)
OPN_ROW = {"id": "opn", "symbol": "OPN-USDT-SWAP", "timestamp": OPN_ENTRY_TS,
           "okx_order_id": "4176881487067787265"}


def _opn_fill(fill_id: str, side: str, sz: str, pnl: str, fee: str, *, ord_id: str,
              clordid: str, ts_ms: int) -> dict[str, Any]:
    return {"instId": "OPN-USDT-SWAP", "side": side, "fillId": fill_id, "tradeId": fill_id,
            "ordId": ord_id, "clOrdId": clordid, "fillSz": sz, "pnl": pnl, "fee": fee,
            "ts": str(ts_ms)}


def _opn_fills(manual_sz: str = "6016", close_sz: tuple[str, str] = ("2246", "3806"),
               close_pnl: tuple[str, str] = ("7.5646", "12.54")) -> list[dict[str, Any]]:
    """Live 2026-12-11: bot entry 36 ct, manual add 6016 ct, manual TP closes 6052 ct."""
    close_ms = OPN_ENTRY_MS + 70 * 60_000
    return [
        _opn_fill("c2", "buy", close_sz[1], close_pnl[1], "-0.5276", ord_id="4177022318307225601",
                  clordid="O4177022318251669504", ts_ms=close_ms),
        _opn_fill("c1", "buy", close_sz[0], close_pnl[0], "-0.3115", ord_id="4177022318307225601",
                  clordid="O4177022318251669504", ts_ms=close_ms),
        _opn_fill("m1", "sell", manual_sz, "0", "-0.8446", ord_id="4176966579026964482",
                  clordid="", ts_ms=OPN_ENTRY_MS + 42 * 60_000),
        _opn_fill("e1", "sell", "36", "0", "-0.005067", ord_id="4176881487067787265",
                  clordid="tai217969831678711dd9b7", ts_ms=OPN_ENTRY_MS - 1000),
    ]


def test_close_of_shared_position_keeps_only_bot_share(monkeypatch: pytest.MonkeyPatch) -> None:
    updates = _reconcile(monkeypatch, _opn_fills(), [OPN_ROW])
    assert len(updates) == 1
    share = 36 / 6052
    assert updates[0]["trade_id"] == "opn"
    assert updates[0]["pnl"] == pytest.approx((7.5646 + 12.54) * share)
    assert updates[0]["fee"] == pytest.approx((0.3115 + 0.5276) * share)


def test_close_no_larger_than_entry_is_unchanged(monkeypatch: pytest.MonkeyPatch) -> None:
    """The bot's own full close (or a partial one) keeps OKX's PnL as is."""
    fills = [f for f in _opn_fills(close_sz=("20", "16"), close_pnl=("0.08", "0.06"))
             if f["fillId"] != "m1"]
    updates = _reconcile(monkeypatch, fills, [OPN_ROW])
    assert updates[0]["pnl"] == pytest.approx(0.14)
    assert updates[0]["fee"] == pytest.approx(0.3115 + 0.5276)


def test_unknown_entry_size_keeps_okx_pnl(monkeypatch: pytest.MonkeyPatch) -> None:
    """Entry fills outside the fetched window: no basis to split, keep the old behaviour."""
    fills = [f for f in _opn_fills() if f["fillId"] != "e1"]
    updates = _reconcile(monkeypatch, fills, [OPN_ROW])
    assert updates[0]["pnl"] == pytest.approx(7.5646 + 12.54)


# ── 6. A close in several orders or parts (limit TP) ──────────────────────────

KAT_ENTRY_TS = datetime(2026, 12, 21, 17, 59, 29, tzinfo=timezone.utc)
KAT_ENTRY_MS = int(KAT_ENTRY_TS.timestamp() * 1000)
KAT_ROW = {"id": "kat", "symbol": "KAT-USDT-SWAP", "side": "sell", "timestamp": KAT_ENTRY_TS,
           "okx_order_id": "4206838879595311105"}


def _kat_fill(fill_id: str, side: str, sz: str, pnl: str, fee: str, *, ord_id: str,
              clordid: str, ts_ms: int) -> dict[str, Any]:
    return {"instId": "KAT-USDT-SWAP", "side": side, "fillId": fill_id, "tradeId": fill_id,
            "ordId": ord_id, "clOrdId": clordid, "fillSz": sz, "pnl": pnl, "fee": fee,
            "ts": str(ts_ms), "posSide": "short"}


KAT_ENTRY = _kat_fill("e1", "sell", "1464", "0", "-0.19", ord_id="4206838879595311105",
                      clordid="tai2179787596776327a2ba", ts_ms=KAT_ENTRY_MS - 1000)
KAT_TP_1 = _kat_fill("t1", "buy", "483", "2.48230327870539", "-0.02421762",
                     ord_id="4206838970561376257", clordid="tai2tp179787597095526ca50",
                     ts_ms=KAT_ENTRY_MS + 37 * 60_000)
KAT_TP_2 = _kat_fill("t2", "buy", "981", "5.04169672134573", "-0.04918734",
                     ord_id="4206838970561376257", clordid="tai2tp179787597095526ca50",
                     ts_ms=KAT_ENTRY_MS + 39 * 60_000)


def _reconcile_kat(monkeypatch: pytest.MonkeyPatch, fills: list[dict[str, Any]],
                   rows: list[dict[str, Any]], *, open_ct: float = 0.0,
                   used: set[str] = frozenset()) -> list[dict[str, Any]]:
    updates: list[dict[str, Any]] = []

    async def fake_unreconciled(**kwargs: Any) -> list[dict[str, Any]]:
        if kwargs.get("same_side"):
            return []
        done = {u["trade_id"] for u in updates}
        return [r for r in rows if r["symbol"] == kwargs["symbol"] and r["id"] not in done]

    async def fake_used(fill_ids: list[str]) -> set[str]:
        return set(used) & set(fill_ids)

    async def fake_update(**kwargs: Any) -> None:
        updates.append(kwargs)

    monkeypatch.setattr(market_service_module, "fetch_unreconciled_trades", fake_unreconciled)
    monkeypatch.setattr(market_service_module, "fetch_used_fill_ids", fake_used)
    monkeypatch.setattr(market_service_module, "update_trade_pnl", fake_update)
    service, _ = _make_service(fills)

    async def positions(symbol: str | None = None) -> list[dict[str, Any]]:
        return [{"instId": "KAT-USDT-SWAP", "posSide": "short", "pos": str(open_ct)},
                {"instId": "KAT-USDT-SWAP", "posSide": "long", "pos": "0"}]

    service._fetch_positions = positions  # type: ignore[method-assign]
    asyncio.run(service._reconcile_fills())
    return updates


def test_partial_limit_tp_waits_while_position_open(monkeypatch: pytest.MonkeyPatch) -> None:
    """KAT 2026-12-21: the run between the two TP parts settled +2.48 of +7.52."""
    assert _reconcile_kat(monkeypatch, [KAT_TP_1, KAT_ENTRY], [KAT_ROW], open_ct=981) == []


def test_all_parts_settle_together(monkeypatch: pytest.MonkeyPatch) -> None:
    updates = _reconcile_kat(monkeypatch, [KAT_TP_2, KAT_TP_1, KAT_ENTRY], [KAT_ROW])
    assert len(updates) == 1
    assert updates[0]["pnl"] == pytest.approx(7.524)
    assert updates[0]["fee"] == pytest.approx(0.07340496)


def test_partial_close_settles_once_flat(monkeypatch: pytest.MonkeyPatch) -> None:
    """The rest closed by an order the bot cannot see (manual): settle what is there."""
    updates = _reconcile_kat(monkeypatch, [KAT_TP_1, KAT_ENTRY], [KAT_ROW], open_ct=0)
    assert [u["pnl"] for u in updates] == [pytest.approx(2.48230327870539)]


KAT_STOP = _kat_fill("s1", "buy", "981", "-12.9", "-0.12", ord_id="4206838999999999999",
                     clordid="O4206838999999990000", ts_ms=KAT_ENTRY_MS + 50 * 60_000)


def test_tp_part_and_stop_settle_together(monkeypatch: pytest.MonkeyPatch) -> None:
    updates = _reconcile_kat(monkeypatch, [KAT_STOP, KAT_TP_1, KAT_ENTRY], [KAT_ROW])
    assert len(updates) == 1
    assert updates[0]["pnl"] == pytest.approx(2.48230327870539 - 12.9)
    assert updates[0]["okx_fill_id"] == "t1"


def test_rest_of_a_settled_close_never_settles_an_older_row(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The TP part settled KAT (marker t1); the stop part must not settle an
    unreconciled row from before that close."""
    older = {"id": "older", "symbol": "KAT-USDT-SWAP", "side": "sell",
             "timestamp": datetime(2026, 12, 21, 11, 59, 29, tzinfo=timezone.utc),
             "okx_order_id": "elsewhere"}
    updates = _reconcile_kat(monkeypatch, [KAT_STOP, KAT_TP_1, KAT_ENTRY], [older],
                             used={"t1"})
    assert updates == []
