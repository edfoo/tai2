"""Backtest indicator blocks cover the live window (review-strategies, 2026-12-06).

Live computes every indicator block on the latest ``ohlcv_fetch_limit`` (200)
candles.  The backtest used every candle since its start, so the value area,
swing lists and series grew through the run (≈1,700 15m bars by day 16).
``BacktestConfig.indicator_window`` caps each block at the live window.
"""
from __future__ import annotations

import math

from app.services.backtest.indicator_cache import IndicatorCache
from app.services.backtest.models import BacktestConfig, Candle
from app.services.backtest.runner import build_backtest_config
from app.services.backtest.snapshot_builder import SnapshotBuilder
from app.services.market_service import MarketService

BAR = 900_000
W = 200


def _rows(n: int) -> list[list[float]]:
    # A drifting, oscillating series with varying volume: the value area of
    # the latest 200 candles differs from that of the whole history.
    out = []
    for i in range(n):
        c = 100.0 + i * 0.05 + 3.0 * math.sin(i / 7.0)
        out.append([i * BAR, c - 0.2, c + 0.6, c - 0.6, c, 10.0 + (i % 13)])
    return out


def test_window_block_matches_a_live_window_recompute() -> None:
    rows = _rows(900)
    end = 850
    block = IndicatorCache(rows, window=W).block_at(end)
    live = MarketService._compute_indicators(rows[end - W + 1: end + 1])
    assert len(block["ohlcv"]) == W
    assert block["ohlcv"][0]["ts"] == rows[end - W + 1][0]
    assert block["vpoc"] == live["vpoc"]
    assert block["value_area_high"] == live["value_area_high"]
    assert block["value_area_low"] == live["value_area_low"]
    full = IndicatorCache(rows).block_at(end)
    assert full["vpoc"] != block["vpoc"]  # the uncapped block covers 851 candles
    assert len(full["ohlcv"]) == end + 1


def test_rows_upto_is_windowed_for_structure() -> None:
    rows = _rows(500)
    cache = IndicatorCache(rows, window=W)
    assert cache.rows_upto(450) == rows[251:451]
    assert cache.rows_upto(50) == rows[:51]  # shorter than the window: all of it
    assert IndicatorCache(rows).rows_upto(450) == rows[:451]


def test_finer_ltf_base_block_keeps_window_candles() -> None:
    candles = [Candle(ts=int(r[0]), open=r[1], high=r[2], low=r[3], close=r[4], volume=r[5])
               for r in _rows(600)]
    builder = SnapshotBuilder("TEST-USDT-SWAP", candles, None, "15m",
                              eval_candles=[], eval_timeframe="1m", indicator_window=W)
    incomplete = Candle(ts=600 * BAR, open=130.0, high=130.5, low=129.5, close=130.2, volume=3.0)
    snap = builder.build_with_incomplete_ltf(candles, incomplete, current_ts=600 * BAR)
    ohlcv = snap["market_data"]["TEST-USDT-SWAP"]["indicators"]["ohlcv"]
    assert len(ohlcv) == W
    assert ohlcv[-1]["ts"] == 600 * BAR  # the incomplete candle is the last of the 200


def test_default_window_is_the_live_fetch_limit() -> None:
    assert BacktestConfig.__dataclass_fields__["indicator_window"].default == 200
    cfg = build_backtest_config(symbols=["X"], timeframe="15m", strategy_names=[],
                                start_ts=0, end_ts=1)
    assert cfg.indicator_window == 200
