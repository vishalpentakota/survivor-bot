"""Regression & verification tests for Phase 2 (P1.1-P1.5) performance optimizations."""

from datetime import datetime, timedelta
import ast
import importlib.util
import json
import logging
import logging.handlers
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import MagicMock, patch

REPO_ROOT = Path(__file__).resolve().parents[1]
APP_DIR = REPO_ROOT / "app"
if str(APP_DIR) not in sys.path:
    sys.path.insert(0, str(APP_DIR))

from cloud_guard import RolePolicy
from eod_ownership import EodStore, IST
import market_preflight
import survivor_engine as se
import verified_exit


class Phase2OptimizationTests(unittest.TestCase):
    def test_p1_4_lazy_import_skips_pandas_and_numpy_at_module_import(self):
        # 1. Static check: neither survivor_engine.py nor strategy_signals.py imports pandas/numpy at module scope
        for rel in ("survivor_engine.py", "strategy_signals.py"):
            tree = ast.parse((APP_DIR / rel).read_text(encoding="utf-8"))
            for node in tree.body:
                if isinstance(node, ast.Import):
                    names = {alias.name.split(".")[0] for alias in node.names}
                    self.assertTrue(names.isdisjoint({"pandas", "numpy"}), f"Eager import in {rel}: {names}")
                elif isinstance(node, ast.ImportFrom) and node.module:
                    self.assertNotIn(node.module.split(".")[0], {"pandas", "numpy"}, f"Eager from-import in {rel}")

        # 2. In-process isolated import (no subprocess — works under offline.py sandbox audit hook):
        #    forbid importing pandas/numpy during module execution, then verify lazy PEP 562 access loads pandas.
        class _BlockDataLibs:
            def find_spec(self, fullname, path, target=None):
                if fullname.split(".")[0] in {"pandas", "numpy"}:
                    raise ImportError(f"Blocked eager import of {fullname}")
                return None

        saved_mods = {k: sys.modules[k] for k in list(sys.modules) if k.split(".")[0] in {"pandas", "numpy"}}
        blocker = _BlockDataLibs()
        try:
            for k in saved_mods:
                sys.modules.pop(k, None)
            sys.meta_path.insert(0, blocker)
            spec = importlib.util.spec_from_file_location("_isolated_se_lazy", APP_DIR / "survivor_engine.py")
            mod = importlib.util.module_from_spec(spec)
            spec.loader.exec_module(mod)
            self.assertNotIn("pandas", sys.modules)
            self.assertNotIn("numpy", sys.modules)
            self.assertEqual(mod.DEATH_FLOOR, 3300.0)
        finally:
            if blocker in sys.meta_path:
                sys.meta_path.remove(blocker)
            sys.modules.update(saved_mods)

        pd_mod = mod.pd
        self.assertIs(pd_mod, sys.modules["pandas"])

    def test_p1_3_exchange_calendar_cache_reuses_and_invalidates_on_change(self):
        with tempfile.TemporaryDirectory() as tmp:
            cal_path = Path(tmp, "exchange_calendar.json")
            cal_path.write_text(json.dumps({
                "source": "NSE v1",
                "sessions": {"2026-11-23": ["09:15", "15:30"]},
            }), encoding="utf-8")

            with patch.object(market_preflight, "ExchangeCalendar", wraps=market_preflight.ExchangeCalendar) as spy:
                c1 = market_preflight.cached_exchange_calendar(tmp)
                c2 = market_preflight.cached_exchange_calendar(tmp)
                self.assertIs(c1, c2)
                self.assertEqual(spy.call_count, 1)

                # Updating file size/content invalidates cache immediately
                cal_path.write_text(json.dumps({
                    "source": "NSE v2 updated",
                    "sessions": {"2026-11-23": ["09:15", "15:30"], "2026-11-24": ["09:15", "15:30"]},
                }), encoding="utf-8")
                c3 = market_preflight.cached_exchange_calendar(tmp)
                self.assertIsNot(c3, c1)
                self.assertEqual(spy.call_count, 2)
                self.assertEqual(len(c3.sessions), 2)

    def test_p1_3_journal_and_tick_cache_return_isolated_copies_and_invalidate(self):
        with tempfile.TemporaryDirectory() as tmp:
            j_path = Path(tmp, "journal.json")
            j_path.write_text(json.dumps([{"order_id": "1", "symbol": "SBIN"}]), encoding="utf-8")
            with patch.object(se, "JOURNAL_FILE", str(j_path)):
                first = se._read_exit_journal()
                first[0]["symbol"] = "MUTATED"
                second = se._read_exit_journal()
                self.assertEqual(second[0]["symbol"], "SBIN")

                j_path.write_text(json.dumps([{"order_id": "1", "symbol": "TCS"}, {"order_id": "2", "symbol": "INFY"}]), encoding="utf-8")
                third = se._read_exit_journal()
                self.assertEqual(len(third), 2)
                self.assertEqual(third[0]["symbol"], "TCS")

    def test_p1_3_save_state_owned_skips_pre_and_post_disk_reads(self):
        with tempfile.TemporaryDirectory() as tmp:
            state_path = Path(tmp, "state.json")
            lock_path = Path(tmp, "state.flock")
            with (patch.object(se, "BASE_DIR", tmp),
                  patch.object(se, "STATE_FILE", str(state_path)),
                  patch.object(se, "_STATE_LOCK_FILE", str(lock_path))):
                snap = se.load_state()
                snap["available_cash"] = 12345.0
                with se._state_transaction():
                    with (patch.object(se, "_read_state_storage", side_effect=AssertionError("unexpected pre-read")),
                          patch.object(Path, "read_bytes", side_effect=AssertionError("unexpected post-read"))):
                        se.save_state(snap)
                self.assertIsInstance(snap.raw, bytes)
                self.assertEqual(json.loads(snap.raw.decode("utf-8"))["available_cash"], 12345.0)

    def test_p1_3_monitor_skips_save_state_on_unchanged_iterations(self):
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
        state = {"status": "ALIVE", "active_trade": active}
        # 3 ticks with unchanged LTP == entry_price (no state mutation)
        ticks = iter([0.0, 0.1, 0.2, 0.3, 10.0, 10.0])
        with (patch.object(se, "_recovery_pending", return_value=False),
              patch.object(se, "_safe_get_positions", return_value=[{"securityId": "1964", "netQty": 10}]),
              patch.object(se, "_inspect_active_stop", return_value="RESTING"),
              patch.object(se, "_get_latest_tick_ltp", return_value=3000.0),
              patch.object(se, "save_state") as save_mock,
              patch.object(se, "datetime", _FixedDateTime),
              patch.object(se.time, "time", side_effect=lambda: next(ticks, 10.0)),
              patch.object(se.time, "sleep")):
            se.monitor_active_trade_loop(MagicMock(), state, max_seconds=1, quiet_scan=True)
        save_mock.assert_not_called()

        # Tick with higher LTP updates peak_pts_gain -> save_state IS called once
        ticks2 = iter([0.0, 0.1, 10.0, 10.0])
        with (patch.object(se, "_recovery_pending", return_value=False),
              patch.object(se, "_safe_get_positions", return_value=[{"securityId": "1964", "netQty": 10}]),
              patch.object(se, "_inspect_active_stop", return_value="RESTING"),
              patch.object(se, "_get_latest_tick_ltp", return_value=3010.0),
              patch.object(se, "save_state") as save_mock2,
              patch.object(se, "datetime", _FixedDateTime),
              patch.object(se.time, "time", side_effect=lambda: next(ticks2, 10.0)),
              patch.object(se.time, "sleep")):
            se.monitor_active_trade_loop(MagicMock(), state, max_seconds=1, quiet_scan=True)
        save_mock2.assert_called_once()

    def test_p1_3_eod_store_drain_empty_is_readonly(self):
        with tempfile.TemporaryDirectory() as tmp:
            store = EodStore(Path(tmp) / "eod.sqlite3")
            # Missing DB returns immediately without creating DB or opening transaction
            with patch.object(store, "transaction", side_effect=AssertionError("should not write")):
                store.drain(lambda msg: True)
            self.assertFalse(store.path.exists())

            # Create DB with acknowledged incident, then verify drain skips write transaction
            store.record("2026-11-23", "unknown", "test")
            store.drain(lambda msg: True)
            with patch.object(store, "transaction", side_effect=AssertionError("empty outbox should be read-only")):
                store.drain(lambda msg: True)

    def test_p1_1_detail_cache_deduplicates_within_snapshot_and_clears_on_next_snapshot(self):
        with tempfile.TemporaryDirectory() as tmp:
            broker = MagicMock()
            row = {
                "orderId": "o1", "orderStatus": "TRADED", "securityId": "99",
                "exchangeSegment": "NSE_EQ", "productType": "INTRADAY",
                "transactionType": "BUY", "quantity": 5, "filledQty": 5,
                "averageTradedPrice": 100.0,
            }
            broker.get_order_list.return_value = {"status": "success", "data": [row]}
            broker.get_positions.return_value = {"status": "success", "data": []}
            broker.get_order_by_id.return_value = {"status": "success", "data": row}
            coord = verified_exit.ExitCoordinator(broker, Path(tmp) / "exits.json", lambda m: True,
                                                  polls=2, interval=0, deadline=30)
            coord.snapshot()
            coord.detail("o1")
            coord.detail("o1")
            self.assertEqual(broker.get_order_by_id.call_count, 1)

            # Next snapshot clears the cache so broker contradictions are freshly detected
            coord.snapshot()
            coord.detail("o1")
            self.assertEqual(broker.get_order_by_id.call_count, 2)

    def test_p1_2_option_chart_uses_days_back_1_and_live_disables_fallback_and_budget_gates_equity_scan(self):
        # 1. verify_option_chart_momentum requests 1-day lookback (days_back=1)
        client = MagicMock()
        client.fetch_candles.return_value = se.pd.DataFrame()
        se.verify_option_chart_momentum(client, "50001")
        self.assertEqual(client.fetch_candles.call_args.kwargs["days_back"], 1)

        # 2. get_nearest_nifty_option(..., allow_fallback=False) skips security master CSV fallback
        c2 = object.__new__(se.SurvivorDhanClient)
        c2.dhan = MagicMock()
        c2.dhan.option_chain.return_value = {"status": "failure", "remarks": "502"}
        c2._fallback_option_from_security_master = MagicMock(side_effect=AssertionError("fallback must not run"))
        with (patch.object(se, "broker_expiry", return_value="2026-11-26"),
              patch.object(se, "_exchange_calendar")):
            self.assertIsNone(c2.get_nearest_nifty_option("LONG", 10000.0, allow_fallback=False))
        c2._fallback_option_from_security_master.assert_not_called()

        # 3. _tick_with_state skips scan_equity_candidates when P8 remaining daily risk budget is exhausted
        now = datetime(2026, 11, 23, 10, 15, tzinfo=IST)

        class _FixedDateTime(datetime):
            @classmethod
            def now(cls, tz=None):
                return now if tz is not None else now.replace(tzinfo=None)

        state = {
            "status": "ALIVE", "mortality_armed": True, "active_trade": None,
            "daily_date": "2026-11-23", "daily_start_equity": 25000.0,
            "daily_pnl": 0.0, "daily_trades_count": 1, "daily_halted": False,
            "current_equity": 24400.0, "peak_equity": 25000.0, "available_cash": 24400.0,
        }
        c3 = MagicMock()
        # daily_pnl = -600; daily_max_loss = 24400*0.045 = 1098 -> remaining = 498 < risk_per_trade (610)
        c3.get_live_equity_and_positions.return_value = (24400.0, 24400.0, 0.0, [])
        with (patch.object(se, "SurvivorDhanClient", return_value=c3),
              patch.object(se, "load_state", return_value=state),
              patch.object(se, "save_state"),
              patch.object(se, "_recovery_pending", return_value=False),
              patch.object(se, "_safe_get_positions", return_value=[]),
              patch.object(se, "_resume_entry", return_value="idle"),
              patch.object(se, "_entry_market_open", return_value=True),
              patch.object(se, "INDEX_UNIVERSE", {}),
              patch.object(se, "scan_equity_candidates", side_effect=AssertionError("should skip 18-stock scan")),
              patch.object(se, "datetime", _FixedDateTime)):
            se._tick_with_state(policy=RolePolicy(trade=True), quiet_scan=True, owner_fd=None)

    def test_p1_5_shared_true_range_and_direct_ist_epoch_match_exact_results(self):
        import test_strategy_and_candles as tsc

        closes = [100.0 + i * 1.3 for i in range(25)] + [132.0 - i * 2.5 for i in range(1, 15)]
        df = tsc._make_ohlcv("2026-11-23T09:15:00+05:30", closes, spread=3.0)
        ind = se.compute_indicators(df)
        st_line, st_dir = se.compute_supertrend(df, period=10, multiplier=2.0)
        self.assertTrue((ind["supertrend"].round(8) == st_line.round(8)).all())
        self.assertTrue((ind["st_dir"] == st_dir).all())

        # Direct epoch -> IST matches UTC -> IST conversion exactly
        ts = datetime(2026, 11, 23, 9, 15, tzinfo=IST)
        self.assertEqual(market_preflight.instant(int(ts.timestamp())), ts)
        self.assertEqual(market_preflight.instant(int(ts.timestamp())).utcoffset(), timedelta(hours=5, minutes=30))

    def test_parallel_fetch_rate_limiter_paces_workers_and_logs_warnings_on_failure(self):
        import time as _time

        # 0. Default pacing is 0.25s (4 req/s, leaving headroom under Dhan v2's 5 req/s Data API limit)
        self.assertEqual(se.CANDLE_FETCH_MIN_INTERVAL_S, 0.25)
        recorded_sleeps = []
        default_limiter = se._CandleRateLimiter()
        with (patch.object(se, "monotonic", return_value=100.0),
              patch.object(se.time, "sleep", side_effect=recorded_sleeps.append)):
            for _ in range(5):
                default_limiter.acquire()
        self.assertEqual([round(s, 4) for s in recorded_sleeps], [0.25, 0.5, 0.75, 1.0])

        # 1. Parallel equity scan paces concurrent fetches via _PARALLEL_FETCH_LIMITER
        #    at the default 0.25s interval and logs worker exceptions at WARNING level
        timestamps = []
        limiter = se._CandleRateLimiter()

        def _fake_fetch(sec_id, **kwargs):
            timestamps.append(_time.monotonic())
            if sec_id == "BAD":
                raise RuntimeError("HTTP 429 rate limited")
            return se.pd.DataFrame()

        client = MagicMock()
        client.fetch_candles.side_effect = _fake_fetch
        universe = {"SYM1": "1", "SYM2": "2", "SYM3": "BAD", "SYM4": "4"}

        with (patch.object(se, "LIQUID_EQUITY_UNIVERSE", universe),
              patch.object(se, "_PARALLEL_FETCH_LIMITER", limiter),
              self.assertLogs("survivor", level="WARNING") as eq_logs):
            res = se.scan_equity_candidates(client)

        self.assertIsNone(res)
        self.assertEqual(len(timestamps), 4)
        timestamps.sort()
        # 4 paced calls at 0.25s default interval must span >= 0.70s (3 intervals with small scheduling margin)
        self.assertGreaterEqual(timestamps[-1] - timestamps[0], 0.70)
        self.assertTrue(any("SYM3" in msg and "HTTP 429" in msg for msg in eq_logs.output), eq_logs.output)

        # 2. SurvivorDhanClient.fetch_candles logs WARNING on broker/validation exception
        raw_client = object.__new__(se.SurvivorDhanClient)
        raw_client.dhan = MagicMock()
        raw_client.dhan.intraday_minute_data.side_effect = TimeoutError("broker timeout")
        with self.assertLogs("survivor", level="WARNING") as fc_logs:
            df = raw_client.fetch_candles("13", exchange_segment="IDX_I", instrument_type="INDEX")
        self.assertTrue(df.empty)
        self.assertTrue(any("IDX_I:13" in msg and "broker timeout" in msg for msg in fc_logs.output), fc_logs.output)

        # 3. _tick_with_state parallel index scan paces fetches and logs WARNING on index exception
        now = datetime(2026, 11, 23, 10, 15, tzinfo=IST)

        class _FixedDateTime(datetime):
            @classmethod
            def now(cls, tz=None):
                return now if tz is not None else now.replace(tzinfo=None)

        state = {
            "status": "ALIVE", "mortality_armed": True, "active_trade": None,
            "daily_date": "2026-11-23", "daily_start_equity": 25000.0,
            "daily_pnl": 0.0, "daily_trades_count": 0, "daily_halted": False,
            "current_equity": 25000.0, "peak_equity": 25000.0, "available_cash": 25000.0,
        }
        c3 = MagicMock()
        c3.get_live_equity_and_positions.return_value = (25000.0, 25000.0, 0.0, [])
        c3.fetch_candles.side_effect = RuntimeError("index feed down")
        idx_limiter = MagicMock()
        idx_universe = {
            "NIFTY": {"security_id": 13, "lot_size": 65},
            "BANKNIFTY": {"security_id": 25, "lot_size": 30},
        }
        with (patch.object(se, "SurvivorDhanClient", return_value=c3),
              patch.object(se, "load_state", return_value=state),
              patch.object(se, "save_state"),
              patch.object(se, "_recovery_pending", return_value=False),
              patch.object(se, "_safe_get_positions", return_value=[]),
              patch.object(se, "_resume_entry", return_value="idle"),
              patch.object(se, "_entry_market_open", return_value=True),
              patch.object(se, "INDEX_UNIVERSE", idx_universe),
              patch.object(se, "DISABLED_INDICES", set()),
              patch.object(se, "_PARALLEL_FETCH_LIMITER", idx_limiter),
              patch.object(se, "scan_equity_candidates", return_value=None),
              patch.object(se, "datetime", _FixedDateTime),
              self.assertLogs("survivor", level="WARNING") as idx_logs):
            se._tick_with_state(policy=RolePolicy(trade=True), quiet_scan=True, owner_fd=None)

        self.assertEqual(idx_limiter.acquire.call_count, 2)
        self.assertTrue(any("Index scan failed for NIFTY" in msg for msg in idx_logs.output), idx_logs.output)
        self.assertTrue(any("Index scan failed for BANKNIFTY" in msg for msg in idx_logs.output), idx_logs.output)

    def test_monitor_persists_heartbeat_at_least_every_60s_while_trade_open(self):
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
        # 1. Flat 260s window at 5s poll: saves at 60, 120, 180, 240s (4 saves vs 52 before)
        state = {"status": "ALIVE", "active_trade": dict(active), "last_heartbeat": now.isoformat()}
        save_times = []
        clock = [0.0]
        ticks = iter([0.0] + [float(t) for t in range(0, 265, 5)])

        def _next_time():
            clock[0] = next(ticks, 260.0)
            return clock[0]

        with (patch.object(se, "_recovery_pending", return_value=False),
              patch.object(se, "_safe_get_positions", return_value=[{"securityId": "1964", "netQty": 10}]),
              patch.object(se, "_inspect_active_stop", return_value="RESTING"),
              patch.object(se, "_get_latest_tick_ltp", return_value=3000.0),
              patch.object(se, "save_state", side_effect=lambda s: save_times.append(clock[0])),
              patch.object(se, "datetime", _FixedDateTime),
              patch.object(se.time, "time", side_effect=_next_time),
              patch.object(se.time, "sleep")):
            se.monitor_active_trade_loop(MagicMock(), state, max_seconds=260, quiet_scan=True)
        self.assertEqual(save_times, [60.0, 120.0, 180.0, 240.0])

        # 2. Handoff with 45s-old persisted heartbeat: first save triggers at +15s (<=60s total gap)
        stale_hb = (now - timedelta(seconds=45)).isoformat()
        state2 = {"status": "ALIVE", "active_trade": dict(active), "last_heartbeat": stale_hb}
        save_times2 = []
        clock2 = [0.0]
        ticks2 = iter([0.0] + [float(t) for t in range(0, 85, 5)])

        def _next_time2():
            clock2[0] = next(ticks2, 80.0)
            return clock2[0]

        with (patch.object(se, "_recovery_pending", return_value=False),
              patch.object(se, "_safe_get_positions", return_value=[{"securityId": "1964", "netQty": 10}]),
              patch.object(se, "_inspect_active_stop", return_value="RESTING"),
              patch.object(se, "_get_latest_tick_ltp", return_value=3000.0),
              patch.object(se, "save_state", side_effect=lambda s: save_times2.append(clock2[0])),
              patch.object(se, "datetime", _FixedDateTime),
              patch.object(se.time, "time", side_effect=_next_time2),
              patch.object(se.time, "sleep")):
            se.monitor_active_trade_loop(MagicMock(), state2, max_seconds=80, quiet_scan=True)
        self.assertEqual(save_times2, [15.0, 75.0])

    def test_logging_setup_deferred_out_of_import_time(self):
        # In-process isolated load (works inside offline.py sandbox where subprocess.Popen is denied)
        with tempfile.TemporaryDirectory() as tmp:
            log_path = Path(tmp) / "survivor_engine.log"
            with (patch.object(logging, "basicConfig") as basic_mock,
                  patch.object(logging.handlers, "RotatingFileHandler") as rotating_mock):
                spec = importlib.util.spec_from_file_location("_isolated_se_log", APP_DIR / "survivor_engine.py")
                mod = importlib.util.module_from_spec(spec)
                spec.loader.exec_module(mod)
                basic_mock.assert_not_called()
                rotating_mock.assert_not_called()
            self.assertFalse(log_path.exists())

            root = logging.getLogger()
            saved_handlers = list(root.handlers)
            saved_level = root.level
            try:
                for h in saved_handlers:
                    root.removeHandler(h)
                mod.LOG_FILE = str(log_path)
                mod._configure_logging()
                attached = list(root.handlers)
                self.assertTrue(any(isinstance(h, logging.handlers.RotatingFileHandler) for h in attached), attached)
                mod.logger.info("startup ok")
                for h in attached:
                    root.removeHandler(h)
                    h.close()
                self.assertTrue(log_path.exists())
            finally:
                for h in list(root.handlers):
                    root.removeHandler(h)
                for h in saved_handlers:
                    root.addHandler(h)
                root.setLevel(saved_level)


if __name__ == "__main__":
    unittest.main()
