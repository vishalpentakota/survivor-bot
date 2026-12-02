"""Baseline unit tests for strategy indicators, signals, option momentum, tiers, and candle fetching."""

from datetime import datetime, timedelta
import json
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import MagicMock, patch

import numpy as np
import pandas as pd

APP_DIR = Path(__file__).resolve().parents[1] / "app"
if str(APP_DIR) not in sys.path:
    sys.path.insert(0, str(APP_DIR))

import survivor_engine as se
from eod_ownership import IST


def _make_ohlcv(start_ist: str, closes, *, freq_min: int = 3, spread: float = 4.0, volumes=None):
    """Build a clean IST-indexed OHLCV DataFrame from a list of close prices."""
    start = datetime.fromisoformat(start_ist)
    idx = pd.DatetimeIndex([start + timedelta(minutes=freq_min * i) for i in range(len(closes))], name="timestamp")
    rows = []
    for i, c in enumerate(closes):
        o = closes[i - 1] if i > 0 else c - 0.5
        hi = max(o, c) + spread * 0.5
        lo = min(o, c) - spread * 0.5
        vol = volumes[i] if volumes is not None else 1000.0 + (i % 5) * 100.0
        rows.append({"open": float(o), "high": float(hi), "low": float(lo), "close": float(c), "volume": float(vol)})
    return pd.DataFrame(rows, index=idx)


def _make_indicator_frame(n: int = 30, start_ist: str = "2026-11-23T09:15:00+05:30", overrides=None):
    """Build a pre-computed indicator DataFrame for deterministic evaluate_index_signal tests."""
    closes = [24000.0 + i * 2.0 for i in range(n)]
    df = _make_ohlcv(start_ist, closes, freq_min=3, spread=6.0)
    df["ema9"] = df["close"] - 5.0
    df["ema21"] = df["close"] - 15.0
    df["macd"] = 8.0
    df["macd_sig"] = 5.0
    df["macd_hist"] = 3.0
    df["vwap"] = df["close"] - 10.0
    df["rsi"] = 60.0
    df["atr"] = 20.0
    df["adx"] = 28.0
    df["regime"] = "TRENDING"
    df["supertrend"] = df["close"] - 25.0
    df["st_dir"] = 1
    df["rel_vol"] = 1.5
    if overrides:
        for row_idx, cols in overrides.items():
            for col, val in cols.items():
                df.iloc[row_idx, df.columns.get_loc(col)] = val
    return df


class IndicatorsAndSupertrendTests(unittest.TestCase):
    def test_compute_supertrend_tracks_uptrend_and_flips_on_breakdown(self):
        # 20 bars rising steadily, then 10 bars dropping sharply to force a bearish flip
        closes = [100.0 + i * 2.0 for i in range(20)] + [138.0 - i * 6.0 for i in range(1, 11)]
        df = _make_ohlcv("2026-11-23T09:15:00+05:30", closes, freq_min=3, spread=2.0)

        st_line, st_dir = se.compute_supertrend(df, period=10, multiplier=2.0)

        self.assertEqual(len(st_line), len(df))
        self.assertEqual(len(st_dir), len(df))
        self.assertTrue(st_line.index.equals(df.index))
        self.assertTrue(np.isfinite(st_line.values).all())
        self.assertTrue(set(st_dir.unique()).issubset({-1, 1}))
        # Bullish during steady uptrend, bearish after steep selloff
        self.assertEqual(int(st_dir.iloc[18]), 1)
        self.assertEqual(int(st_dir.iloc[-1]), -1)
        # Trailing stop line sits below close in uptrend and above close in downtrend
        self.assertLess(float(st_line.iloc[18]), float(df["close"].iloc[18]))
        self.assertGreater(float(st_line.iloc[-1]), float(df["close"].iloc[-1]))

    def test_compute_indicators_returns_input_when_under_25_bars(self):
        df = _make_ohlcv("2026-11-23T09:15:00+05:30", [100.0 + i for i in range(24)])
        out = se.compute_indicators(df)
        self.assertNotIn("ema9", out.columns)
        self.assertEqual(len(out), 24)

    def test_compute_indicators_columns_vwap_daily_reset_and_regime(self):
        day1 = _make_ohlcv("2026-11-22T14:00:00+05:30", [100.0 + i * 1.5 for i in range(15)], spread=2.0)
        day2 = _make_ohlcv("2026-11-23T09:15:00+05:30", [200.0 + i * 2.0 for i in range(20)], spread=2.0)
        df = pd.concat([day1, day2])

        out = se.compute_indicators(df)

        expected_cols = {
            "ema9", "ema21", "macd", "macd_sig", "macd_hist", "date",
            "vwap", "rsi", "atr", "adx", "regime", "supertrend", "st_dir", "rel_vol",
        }
        self.assertTrue(expected_cols.issubset(out.columns))
        for col in ("ema9", "ema21", "macd_hist", "vwap", "rsi", "atr", "adx", "supertrend", "rel_vol"):
            self.assertTrue(np.isfinite(out[col].values).all(), f"Non-finite values in {col}")

        # First bar of day2 resets VWAP to day2 bar0 typical price (not contaminated by day1 ~100 prices)
        day2_first = out.loc[day2.index[0]]
        expected_typ = (day2_first["high"] + day2_first["low"] + day2_first["close"]) / 3.0
        self.assertAlmostEqual(float(day2_first["vwap"]), float(expected_typ), places=4)
        # Strong persistent trend yields TRENDING regime
        self.assertEqual(str(out.iloc[-1]["regime"]), "TRENDING")
        self.assertGreaterEqual(float(out.iloc[-1]["adx"]), 20.0)


class EvaluateIndexSignalTests(unittest.TestCase):
    def test_insufficient_candles_returns_none(self):
        df = _make_ohlcv("2026-11-23T09:15:00+05:30", [24000.0] * 10)
        sig = se.evaluate_index_signal(df)
        self.assertEqual(sig["signal"], "NONE")
        self.assertIn("Insufficient", sig["reason"])

    def test_choppy_regime_blocks_entry(self):
        df = _make_indicator_frame(30, overrides={-1: {"adx": 14.2, "regime": "CHOPPY"}})
        with patch.object(se, "compute_indicators", return_value=df):
            sig = se.evaluate_index_signal(df)
        self.assertEqual(sig["signal"], "NONE")
        self.assertEqual(sig["regime"], "CHOPPY")
        self.assertIn("REGIME_FILTER", sig["reason"])

    def test_orb_ignite_long_and_gap_distortion_shield(self):
        # 20 bars prior day + 7 bars today (09:15..09:33 IST, inside ORB_WINDOW_START=09:30..10:35)
        prior = _make_indicator_frame(20, start_ist="2026-11-22T14:00:00+05:30")
        today = _make_indicator_frame(7, start_ist="2026-11-23T09:15:00+05:30")
        df = pd.concat([prior, today])
        # ORB slice is today.iloc[:2] (bars -7 and -6)
        orb_high = float(df.iloc[-7:-5]["high"].max())
        df.iloc[-2, df.columns.get_loc("close")] = orb_high - 1.0
        df.iloc[-1, df.columns.get_loc("close")] = orb_high + 10.0
        df.iloc[-1, df.columns.get_loc("ema9")] = orb_high + 2.0
        df.iloc[-1, df.columns.get_loc("rsi")] = 62.0
        df.iloc[-1, df.columns.get_loc("st_dir")] = 1

        with patch.object(se, "compute_indicators", return_value=df):
            sig = se.evaluate_index_signal(df)
        self.assertEqual(sig["signal"], "LONG")
        self.assertEqual(sig["setup"], "ORB_IGNITE")
        self.assertEqual(sig["confidence"], 88.0)

        # Gap-distortion shield: if close <= prev close in morning window, LONG is blocked
        df_blocked = df.copy()
        df_blocked.iloc[-2, df_blocked.columns.get_loc("close")] = orb_high + 12.0
        with patch.object(se, "compute_indicators", return_value=df_blocked):
            sig_blocked = se.evaluate_index_signal(df_blocked)
        self.assertEqual(sig_blocked["signal"], "NONE")

    def test_supertrend_flip_short(self):
        # Afternoon bars (after 10:30 so gap-distortion shield is off)
        df = _make_indicator_frame(30, start_ist="2026-11-23T10:00:00+05:30")
        df.iloc[-2, df.columns.get_loc("st_dir")] = 1
        df.iloc[-1, df.columns.get_loc("st_dir")] = -1
        df.iloc[-1, df.columns.get_loc("close")] = 23900.0
        df.iloc[-1, df.columns.get_loc("ema9")] = 23920.0
        df.iloc[-1, df.columns.get_loc("vwap")] = 23950.0
        df.iloc[-1, df.columns.get_loc("rsi")] = 42.0

        with patch.object(se, "compute_indicators", return_value=df):
            sig = se.evaluate_index_signal(df)
        self.assertEqual(sig["signal"], "SHORT")
        self.assertEqual(sig["setup"], "SUPERTREND_FLIP")
        self.assertEqual(sig["confidence"], 85.0)

    def test_fast_strike_trend_long_and_exhaustion_rejection(self):
        df = _make_indicator_frame(30, start_ist="2026-11-23T10:00:00+05:30")
        # Ensure strong EMA21 upward slope (ema21[-1] - ema21[-4] >= 0.08 * atr)
        df.iloc[-4, df.columns.get_loc("ema21")] = 24000.0
        df.iloc[-1, df.columns.get_loc("ema21")] = 24010.0
        df.iloc[-1, df.columns.get_loc("ema9")] = 24020.0
        df.iloc[-1, df.columns.get_loc("vwap")] = 24015.0
        df.iloc[-2, df.columns.get_loc("high")] = 24030.0
        df.iloc[-2, df.columns.get_loc("macd_hist")] = 2.0
        df.iloc[-1, df.columns.get_loc("close")] = 24040.0
        df.iloc[-1, df.columns.get_loc("macd_hist")] = 4.5
        df.iloc[-1, df.columns.get_loc("rsi")] = 63.0
        df.iloc[-2, df.columns.get_loc("st_dir")] = 1
        df.iloc[-1, df.columns.get_loc("st_dir")] = 1

        with patch.object(se, "compute_indicators", return_value=df):
            sig = se.evaluate_index_signal(df)
        self.assertEqual(sig["signal"], "LONG")
        self.assertEqual(sig["setup"], "FAST_STRIKE_TREND")
        self.assertGreaterEqual(sig["confidence"], 68.0)

        # Exhaustion cap: RSI > 72 (pre-P0.7 hardcoded literal; Phase 1 P0.7 aligns with ENTRY_RSI_CEILING_LONG)
        df_overbought = df.copy()
        df_overbought.iloc[-1, df_overbought.columns.get_loc("rsi")] = se.ENTRY_RSI_CEILING_LONG + 2.5
        with patch.object(se, "compute_indicators", return_value=df_overbought):
            sig_ob = se.evaluate_index_signal(df_overbought)
        self.assertEqual(sig_ob["signal"], "NONE")


class OptionMomentumAndTiersTests(unittest.TestCase):
    def test_option_session_frame_filters_prior_day_and_enforces_min_bars(self):
        prior = _make_ohlcv("2026-11-22T14:00:00+05:30", [100.0 + i for i in range(20)])
        today_short = _make_ohlcv("2026-11-23T09:15:00+05:30", [110.0 + i for i in range(se.MIN_OPT_SESSION_BARS - 1)])
        combined_short = pd.concat([prior, today_short])

        self.assertTrue(se.option_session_frame(combined_short).empty)

        today_ok = _make_ohlcv("2026-11-23T09:15:00+05:30", [110.0 + i for i in range(se.MIN_OPT_SESSION_BARS)])
        sess = se.option_session_frame(pd.concat([prior, today_ok]))
        self.assertEqual(len(sess), se.MIN_OPT_SESSION_BARS)
        self.assertEqual({d.date() for d in sess.index}, {datetime(2026, 11, 23).date()})
        for col in ("ema9", "vwap", "supertrend", "st_dir"):
            self.assertIn(col, sess.columns)

    def test_verify_option_chart_momentum_ok_overextended_weak_and_short(self):
        client = MagicMock()

        # Insufficient today bars
        client.fetch_candles.return_value = _make_ohlcv(
            "2026-11-23T09:15:00+05:30", [100.0] * (se.MIN_OPT_SESSION_BARS - 1)
        )
        ok, msg = se.verify_option_chart_momentum(client, "50001")
        self.assertFalse(ok)
        self.assertIn("Insufficient Session Bars", msg)

        # Healthy gradual uptrend -> OK
        closes_ok = [100.0 + i * 1.2 for i in range(18)]
        client.fetch_candles.return_value = _make_ohlcv("2026-11-23T09:15:00+05:30", closes_ok, spread=1.0)
        ok, msg = se.verify_option_chart_momentum(client, "50001")
        self.assertTrue(ok, msg)
        self.assertIn("OptChart OK", msg)

        # Extreme final spike (>15% above EMA9) -> rejected as Overextended
        closes_spike = [100.0] * 17 + [145.0]
        client.fetch_candles.return_value = _make_ohlcv("2026-11-23T09:15:00+05:30", closes_spike, spread=1.0)
        ok, msg = se.verify_option_chart_momentum(client, "50001")
        self.assertFalse(ok)
        self.assertIn("Overextended", msg)

        # Weak downtrend below EMA9 & VWAP -> rejected as Weak
        closes_weak = [150.0 - i * 2.0 for i in range(18)]
        client.fetch_candles.return_value = _make_ohlcv("2026-11-23T09:15:00+05:30", closes_weak, spread=1.0)
        ok, msg = se.verify_option_chart_momentum(client, "50001")
        self.assertFalse(ok)
        self.assertIn("OptChart Weak", msg)

    def test_get_survival_tier_boundaries(self):
        dead = se.get_survival_tier(se.DEATH_FLOOR)
        self.assertEqual(dead["tier"], "DEAD")
        self.assertEqual(dead["allowed_weapons"], [])

        crit = se.get_survival_tier(6000.0)
        self.assertIn("CRITICAL_SURVIVAL", crit["tier"])
        self.assertEqual(crit["allowed_weapons"], ["EQUITY_5X"])
        self.assertGreaterEqual(crit["risk_per_trade_inr"], 120.0)

        wounded = se.get_survival_tier(12000.0)
        self.assertIn("WOUNDED_PREDATOR", wounded["tier"])
        self.assertEqual(wounded["allowed_weapons"], ["OPTIONS", "EQUITY_5X"])

        apex = se.get_survival_tier(30000.0)
        self.assertIn("APEX_PREDATOR", apex["tier"])
        self.assertEqual(apex["allowed_weapons"], ["OPTIONS", "EQUITY_5X"])
        self.assertAlmostEqual(apex["risk_per_trade_inr"], 750.0)


class FetchCandlesTests(unittest.TestCase):
    def _minute_payload(self, start_ist: datetime, count: int):
        stamps, opens, highs, lows, closes, vols = [], [], [], [], [], []
        for i in range(count):
            ts = start_ist + timedelta(minutes=i)
            base = 100.0 + i
            stamps.append(int(ts.timestamp()))
            opens.append(base)
            highs.append(base + 2.0)
            lows.append(base - 1.0)
            closes.append(base + 1.0)
            vols.append(100 + i * 10)
        return {
            "status": "success",
            "data": {
                "timestamp": stamps,
                "open": opens,
                "high": highs,
                "low": lows,
                "close": closes,
                "volume": vols,
            },
        }

    def test_fetch_candles_resamples_3min_and_preserves_1min(self):
        start = datetime(2026, 11, 23, 9, 15, tzinfo=IST)
        now = datetime(2026, 11, 23, 9, 21, tzinfo=IST)
        client = object.__new__(se.SurvivorDhanClient)
        client._candle_response = MagicMock(return_value=self._minute_payload(start, 6))

        with tempfile.TemporaryDirectory() as tmp:
            Path(tmp, "exchange_calendar.json").write_text(json.dumps({
                "source": "Test NSE calendar",
                "sessions": {"2026-11-23": ["09:15", "15:30"]},
            }), encoding="utf-8")
            with (patch.object(se, "BASE_DIR", tmp),
                  patch.object(se, "datetime", MagicMock(now=MagicMock(return_value=now)))):
                df3 = client.fetch_candles("13", resample_tf="3min", require_current=True)
                df1 = client.fetch_candles("13", resample_tf="1min", require_current=True)

        self.assertEqual(len(df3), 2)
        self.assertEqual(len(df1), 6)
        # First 3-min bar aggregates minutes 0, 1, 2: open=100, high=104, low=99, close=103, vol=330
        first = df3.iloc[0]
        self.assertEqual(float(first["open"]), 100.0)
        self.assertEqual(float(first["high"]), 104.0)
        self.assertEqual(float(first["low"]), 99.0)
        self.assertEqual(float(first["close"]), 103.0)
        self.assertEqual(float(first["volume"]), 330.0)

    def test_fetch_candles_returns_empty_on_stale_or_failed_response(self):
        start = datetime(2026, 11, 23, 9, 15, tzinfo=IST)
        stale_now = datetime(2026, 11, 23, 10, 0, tzinfo=IST)  # 40+ mins after last bar
        client = object.__new__(se.SurvivorDhanClient)
        client._candle_response = MagicMock(return_value=self._minute_payload(start, 6))

        with tempfile.TemporaryDirectory() as tmp:
            Path(tmp, "exchange_calendar.json").write_text(json.dumps({
                "source": "Test NSE calendar",
                "sessions": {"2026-11-23": ["09:15", "15:30"]},
            }), encoding="utf-8")
            with (patch.object(se, "BASE_DIR", tmp),
                  patch.object(se, "datetime", MagicMock(now=MagicMock(return_value=stale_now)))):
                df = client.fetch_candles("13", resample_tf="3min", require_current=True)
        self.assertTrue(df.empty)

        client._candle_response = MagicMock(return_value={"status": "failure", "remarks": "timeout"})
        self.assertTrue(client.fetch_candles("13", resample_tf="3min", require_current=False).empty)


if __name__ == "__main__":
    unittest.main()
