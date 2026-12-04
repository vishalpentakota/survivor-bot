#!/usr/bin/env python3
"""Reproducible benchmark harness for Phase 2 (P1.1-P1.5) optimizations.

Run from repository root:
    python tools/bench_phase2.py
"""

from datetime import datetime, timezone
import json
from pathlib import Path
import platform
import statistics
import subprocess
import sys
import time
from unittest.mock import MagicMock, patch

REPO_ROOT = Path(__file__).resolve().parents[1]
APP_DIR = REPO_ROOT / "app"
TESTS_DIR = REPO_ROOT / "tests"
sys.path.insert(0, str(APP_DIR))
sys.path.insert(0, str(TESTS_DIR))

from eod_ownership import IST
import market_preflight
import survivor_engine as se


def bench_startup(runs: int = 5):
    lazy_times = []
    eager_times = []
    for _ in range(runs):
        t0 = time.perf_counter()
        subprocess.run(
            [sys.executable, "-c", f"import sys; sys.path.insert(0, {str(APP_DIR)!r}); import survivor_engine"],
            check=True, capture_output=True,
        )
        lazy_times.append((time.perf_counter() - t0) * 1000.0)

        t0 = time.perf_counter()
        subprocess.run(
            [sys.executable, "-c",
             f"import sys; sys.path.insert(0, {str(APP_DIR)!r}); import survivor_engine as se; _ = se.pd, se.np"],
            check=True, capture_output=True,
        )
        eager_times.append((time.perf_counter() - t0) * 1000.0)
    return statistics.median(eager_times), statistics.median(lazy_times)


def bench_exchange_calendar(calls: int = 25, rounds: int = 20):
    uncached = []
    cached = []
    for _ in range(rounds):
        t0 = time.perf_counter()
        for _ in range(calls):
            market_preflight.ExchangeCalendar(str(APP_DIR))
        uncached.append((time.perf_counter() - t0) * 1000.0)

        market_preflight._CALENDAR_CACHE.clear()
        t0 = time.perf_counter()
        for _ in range(calls):
            market_preflight.cached_exchange_calendar(str(APP_DIR))
        cached.append((time.perf_counter() - t0) * 1000.0)
    return statistics.median(uncached), statistics.median(cached)


def bench_instant_epoch(n: int = 34500, rounds: int = 5):
    epochs = [1795405500 + i * 60 for i in range(n)]
    old_times = []
    new_times = []
    for _ in range(rounds):
        t0 = time.perf_counter()
        for v in epochs:
            datetime.fromtimestamp(v, tz=timezone.utc).astimezone(IST)
        old_times.append((time.perf_counter() - t0) * 1000.0)

        t0 = time.perf_counter()
        for v in epochs:
            market_preflight.instant(v)
        new_times.append((time.perf_counter() - t0) * 1000.0)
    return statistics.median(old_times), statistics.median(new_times)


def bench_indicators(bars: int = 450, rounds: int = 25):
    import test_strategy_and_candles as tsc

    closes = [100.0 + (i % 40) * 0.4 - (i // 40) * 0.1 for i in range(bars)]
    df = tsc._make_ohlcv("2026-11-23T09:15:00+05:30", closes, spread=2.5)
    # Warm up pandas/numpy
    se.compute_indicators(df)
    se.compute_supertrend(df, period=10, multiplier=2.0)

    # Prior path computed True Range twice (once in compute_indicators, once inside compute_supertrend)
    old_times = []
    new_times = []
    for _ in range(rounds):
        t0 = time.perf_counter()
        se.compute_indicators(df)
        se.compute_supertrend(df, period=10, multiplier=2.0)
        old_times.append((time.perf_counter() - t0) * 1000.0)

        t0 = time.perf_counter()
        se.compute_indicators(df)
        new_times.append((time.perf_counter() - t0) * 1000.0)
    return statistics.median(old_times), statistics.median(new_times)


def bench_parallel_equity_scan(latency_s: float):
    n = len(se.LIQUID_EQUITY_UNIVERSE)

    def _slow_fetch(sec_id, **kwargs):
        time.sleep(latency_s)
        return se.pd.DataFrame()

    t0 = time.perf_counter()
    for sec_id in se.LIQUID_EQUITY_UNIVERSE.values():
        _slow_fetch(sec_id)
    serial_s = time.perf_counter() - t0

    client = MagicMock()
    client.fetch_candles.side_effect = _slow_fetch
    fresh_limiter = se._CandleRateLimiter(min_interval_s=se.CANDLE_FETCH_MIN_INTERVAL_S)
    with patch.object(se, "_PARALLEL_FETCH_LIMITER", fresh_limiter):
        t0 = time.perf_counter()
        se.scan_equity_candidates(client)
        parallel_s = time.perf_counter() - t0
    return n, serial_s, parallel_s


def bench_monitor_saves():
    now = datetime(2026, 11, 23, 10, 15, tzinfo=IST)

    class _FixedDateTime(datetime):
        @classmethod
        def now(cls, tz=None):
            return now if tz is not None else now.replace(tzinfo=None)

    active = {
        "symbol": "TRENT", "security_id": "1964", "exchange_segment": "NSE_EQ",
        "instrument_type": "EQUITY", "weapon": "EQUITY_5X", "direction": "LONG",
        "entry_side": "BUY", "quantity": 10, "entry_price": 3000.0,
        "stop_loss": 2955.0, "initial_stop_loss": 2955.0, "target_price": 3090.0,
        "sl_order_id": "sl-1", "tick_size": 0.05,
        "entry_time": datetime(2026, 11, 23, 10, 10, tzinfo=IST).isoformat(),
        "peak_pts_gain": 0.0,
    }
    state = {"status": "ALIVE", "active_trade": dict(active), "last_heartbeat": now.isoformat()}
    saves = 0
    ticks = iter([0.0] + [float(t) for t in range(0, 265, 5)])

    def _count_save(_state):
        nonlocal saves
        saves += 1

    with (patch.object(se, "_recovery_pending", return_value=False),
          patch.object(se, "_safe_get_positions", return_value=[{"securityId": "1964", "netQty": 10}]),
          patch.object(se, "_inspect_active_stop", return_value="RESTING"),
          patch.object(se, "_get_latest_tick_ltp", return_value=3000.0),
          patch.object(se, "save_state", side_effect=_count_save),
          patch.object(se, "datetime", _FixedDateTime),
          patch.object(se.time, "time", side_effect=lambda: next(ticks, 260.0)),
          patch.object(se.time, "sleep")):
        se.monitor_active_trade_loop(MagicMock(), state, max_seconds=260, quiet_scan=True)
    return 52, saves


def main():
    eager_ms, lazy_ms = bench_startup()
    cal_old, cal_new = bench_exchange_calendar()
    inst_old, inst_new = bench_instant_epoch()
    ind_old, ind_new = bench_indicators()
    n_eq, eq_ser_300, eq_par_300 = bench_parallel_equity_scan(0.30)
    _, eq_ser_500, eq_par_500 = bench_parallel_equity_scan(0.50)
    mon_old, mon_new = bench_monitor_saves()
    results = {
        "environment": {
            "python": platform.python_version(),
            "platform": platform.platform(),
            "candle_fetch_min_interval_s": se.CANDLE_FETCH_MIN_INTERVAL_S,
            "heartbeat_save_interval_s": se.HEARTBEAT_SAVE_INTERVAL_S,
        },
        "cli_import_ms": {"eager": round(eager_ms, 1), "lazy": round(lazy_ms, 1), "speedup": round(eager_ms / lazy_ms, 2)},
        "exchange_calendar_25_calls_ms": {"uncached": round(cal_old, 2), "cached": round(cal_new, 2), "speedup": round(cal_old / cal_new, 2)},
        "instant_epoch_34500_ms": {"utc_then_ist": round(inst_old, 2), "direct_ist": round(inst_new, 2), "speedup": round(inst_old / inst_new, 2)},
        "indicators_450_bars_ms": {"double_tr_baseline": round(ind_old, 2), "shared_tr": round(ind_new, 2), "speedup": round(ind_old / ind_new, 2)},
        "equity_scan_300ms_rtt_s": {
            "symbols": n_eq,
            "serial": round(eq_ser_300, 2),
            "parallel_4w_ratelimited": round(eq_par_300, 2),
            "speedup": round(eq_ser_300 / eq_par_300, 2),
        },
        "equity_scan_500ms_rtt_s": {
            "symbols": n_eq,
            "serial": round(eq_ser_500, 2),
            "parallel_4w_ratelimited": round(eq_par_500, 2),
            "speedup": round(eq_ser_500 / eq_par_500, 2),
        },
        "monitor_260s_flat_saves": {"before": mon_old, "after_60s_heartbeat": mon_new, "reduction_pct": round((1 - mon_new / mon_old) * 100.0, 1)},
    }
    print(json.dumps(results, indent=2))


if __name__ == "__main__":
    main()
