"""Regression tests verifying Phase 1 P0 fixes across broker, exits, engine, and scripts."""

from contextlib import redirect_stderr, redirect_stdout
from datetime import datetime, timedelta
import io
import json
import os
from pathlib import Path
import runpy
import subprocess
import sys
import tempfile
import time
from types import SimpleNamespace
import unittest
from unittest.mock import MagicMock, patch

REPO_ROOT = Path(__file__).resolve().parents[1]
APP_DIR = REPO_ROOT / "app"
if str(APP_DIR) not in sys.path:
    sys.path.insert(0, str(APP_DIR))

from cloud_guard import RolePolicy
import dhan_broker
import entry_protection
from eod_ownership import IST
import survivor_engine as se
import verified_exit


class P0RegressionTests(unittest.TestCase):
    def test_p0_4_token_renewal_retries_on_502_html_response(self):
        def _bad_json():
            raise json.JSONDecodeError("Expecting value", "<html>502 Bad Gateway</html>", 0)

        with tempfile.TemporaryDirectory() as tmp:
            state_path = Path(tmp) / "token.json"
            responses = [
                SimpleNamespace(status_code=502, text="<html>502 Bad Gateway</html>", json=_bad_json),
                SimpleNamespace(status_code=200, text="{}", json=lambda: {
                    "accessToken": "recovered-after-502",
                    "dhanClientName": "Tester",
                    "dhanClientId": "cid",
                }),
            ]
            fake_requests = SimpleNamespace(post=MagicMock(side_effect=responses))
            fake_pyotp = SimpleNamespace(TOTP=lambda seed: SimpleNamespace(now=lambda: "123456"))
            sleeps = []

            with (patch.object(dhan_broker, "TOKEN_STATE_FILE", str(state_path)),
                  patch.dict(sys.modules, {"requests": fake_requests, "pyotp": fake_pyotp}),
                  patch.object(dhan_broker.time, "time", return_value=10.0),
                  patch.object(dhan_broker.time, "sleep", side_effect=sleeps.append)):
                tm = dhan_broker.DhanTokenManager(
                    client_id="cid", pin="1234", totp="SECRET",
                    policy=RolePolicy(renew_token=True),
                )
                self.assertEqual(tm.get_token(), "recovered-after-502")
                self.assertEqual(fake_requests.post.call_count, 2)
                self.assertEqual(sleeps, [15])

    def test_p0_4_token_renewal_reclaims_stale_lock_and_skips_final_sleep(self):
        with tempfile.TemporaryDirectory() as tmp:
            state_path = Path(tmp) / "token.json"
            lock_path = Path(str(state_path) + ".lock")
            lock_path.write_text("", encoding="utf-8")
            stale_ts = time.time() - (dhan_broker.TOKEN_LOCK_STALE_SECONDS + 30)
            os.utime(lock_path, (stale_ts, stale_ts))

            fake_requests = SimpleNamespace(
                post=MagicMock(return_value=SimpleNamespace(
                    status_code=500, text="err", json=lambda: {"message": "down"}
                ))
            )
            fake_pyotp = SimpleNamespace(TOTP=lambda seed: SimpleNamespace(now=lambda: "123456"))
            sleeps = []

            with (patch.object(dhan_broker, "TOKEN_STATE_FILE", str(state_path)),
                  patch.dict(sys.modules, {"requests": fake_requests, "pyotp": fake_pyotp}),
                  patch.object(dhan_broker.time, "sleep", side_effect=sleeps.append)):
                tm = dhan_broker.DhanTokenManager(
                    client_id="cid", pin="1234", totp="SECRET",
                    policy=RolePolicy(renew_token=True),
                )
                with self.assertRaisesRegex(Exception, "Token renewal failed after 3 attempts"):
                    tm.get_token()

            # 3s contention sleep + only 2 retry sleeps (no wasted 15s sleep after 3rd final attempt)
            self.assertEqual(sleeps.count(15), 2)
            self.assertFalse(lock_path.exists())

    def test_p0_4_token_manager_handles_timezone_aware_expiry(self):
        with tempfile.TemporaryDirectory() as tmp:
            state_path = Path(tmp) / "token.json"
            future_ist = (datetime.now(IST) + timedelta(hours=5)).isoformat()
            state_path.write_text(json.dumps({"access_token": "aware-tok", "expiry": future_ist}), encoding="utf-8")
            with patch.object(dhan_broker, "TOKEN_STATE_FILE", str(state_path)):
                tm = dhan_broker.DhanTokenManager(client_id="cid")
                self.assertEqual(tm.get_token(), "aware-tok")

    def test_p0_6_board_mirror_handles_mixed_missing_and_iso_done_dates_and_nonzero_exit(self):
        script = REPO_ROOT / "scripts" / "survivor_board_mirror.py"
        tasks = [
            {"id": "T-1", "status": "done", "title": "Undated legacy task"},
            {"id": "T-2", "status": "done", "title": "Dated task", "completed_at": "2026-11-29T10:00:00Z"},
        ]
        ok_proc = SimpleNamespace(stdout=json.dumps(tasks), stderr="", returncode=0)
        buf = io.StringIO()
        with patch.object(subprocess, "run", return_value=ok_proc), redirect_stdout(buf):
            runpy.run_path(str(script), run_name="__main__")
        self.assertIn("Latest done: T-2 Dated task", buf.getvalue())

        # Non-zero returncode must fail closed even when stdout is valid JSON
        err_proc = SimpleNamespace(stdout="[]", stderr="auth error", returncode=1)
        err_buf = io.StringIO()
        with patch.object(subprocess, "run", return_value=err_proc), redirect_stderr(err_buf):
            with self.assertRaises(SystemExit) as ctx:
                runpy.run_path(str(script), run_name="__main__")
        self.assertEqual(ctx.exception.code, 1)
        self.assertIn("auth error", err_buf.getvalue())

    def test_p0_3_get_live_equity_and_positions_fails_closed_on_positions_error(self):
        client = object.__new__(se.SurvivorDhanClient)
        client.dhan = MagicMock()
        client.dhan.get_fund_limits.return_value = {
            "status": "success",
            "data": {"availabelBalance": 10000.0, "utilizedAmount": 5000.0},
        }
        client.dhan.get_positions.return_value = {"status": "failure", "remarks": "broker timeout"}

        with self.assertRaises(RuntimeError):
            client.get_live_equity_and_positions()

    def test_p0_2_equity_long_trailing_stop_ignores_sub_noise_and_trails_on_scaled_move(self):
        now = datetime(2026, 11, 23, 10, 15, tzinfo=IST)

        class _FixedDateTime(datetime):
            @classmethod
            def now(cls, tz=None):
                return now if tz is not None else now.replace(tzinfo=None)

        def _run_one_tick(ltp: float):
            active = {
                "symbol": "TRENT",
                "security_id": "1964",
                "exchange_segment": "NSE_EQ",
                "instrument_type": "EQUITY",
                "weapon": "EQUITY_5X",
                "direction": "LONG",
                "entry_side": "BUY",
                "quantity": 10,
                "entry_price": 3000.0,
                "stop_loss": 2955.0,
                "target_price": 3120.0,
                "sl_order_id": "sl-1",
                "tick_size": 0.05,
                "entry_time": datetime(2026, 11, 23, 10, 10, tzinfo=IST).isoformat(),
                "peak_pts_gain": 0.0,
            }
            state = {"status": "ALIVE", "active_trade": active}
            amended = []

            def fake_inspect(c, st, act, ts, *, trigger=None):
                if trigger is not None:
                    amended.append(trigger)
                return "RESTING"

            ticks = iter([0.0, 0.1, 10.0, 10.0])
            with (patch.object(se, "_recovery_pending", return_value=False),
                  patch.object(se, "_safe_get_positions", return_value=[{"securityId": "1964", "netQty": 10}]),
                  patch.object(se, "_inspect_active_stop", side_effect=fake_inspect),
                  patch.object(se, "_get_latest_tick_ltp", return_value=ltp),
                  patch.object(se, "save_state"),
                  patch.object(se, "datetime", _FixedDateTime),
                  patch.object(se.time, "time", side_effect=lambda: next(ticks, 10.0)),
                  patch.object(se.time, "sleep")):
                se.monitor_active_trade_loop(MagicMock(), state, max_seconds=1)
            return amended

        # +Rs 1.50 (+0.05% noise) on Rs 3000 stock must NOT trigger breakeven trail
        self.assertEqual(_run_one_tick(3001.50), [])
        # +Rs 45 (+1.5%) triggers breakeven lock (+0.3% -> 3009.0)
        self.assertEqual(_run_one_tick(3045.0), [3009.0])
        # +Rs 95 (+3.17%, >= 3.0%) trails 50% of peak gain (3047.5)
        self.assertEqual(_run_one_tick(3095.0), [3047.5])

    def test_p0_2_equity_short_tracks_peak_and_triggers_reversal_bailout(self):
        now = datetime(2026, 11, 23, 10, 15, tzinfo=IST)

        class _FixedDateTime(datetime):
            @classmethod
            def now(cls, tz=None):
                return now if tz is not None else now.replace(tzinfo=None)

        active = {
            "symbol": "SBIN",
            "security_id": "3045",
            "exchange_segment": "NSE_EQ",
            "instrument_type": "EQUITY",
            "weapon": "EQUITY_5X",
            "direction": "SHORT",
            "entry_side": "SELL",
            "quantity": 10,
            "entry_price": 800.0,
            "stop_loss": 812.0,
            "target_price": 776.0,
            "sl_order_id": "sl-2",
            "tick_size": 0.05,
            "entry_time": datetime(2026, 11, 23, 10, 10, tzinfo=IST).isoformat(),
            "peak_pts_gain": 6.0,  # peaked at 794 (>= max(2.0, 800*0.005)=4.0)
        }
        state = {"status": "ALIVE", "active_trade": active}
        flatten_reasons = []

        def fake_flatten(c, st, act, reason):
            flatten_reasons.append(reason)
            return 0

        ticks = iter([0.0, 0.1, 10.0])
        with (patch.object(se, "_recovery_pending", return_value=False),
              patch.object(se, "_safe_get_positions", return_value=[{"securityId": "3045", "netQty": -10}]),
              patch.object(se, "_inspect_active_stop", return_value="RESTING"),
              patch.object(se, "_get_latest_tick_ltp", return_value=804.0),  # pts_gain = -4.0 <= -3.6
              patch.object(se, "_flatten_trade", side_effect=fake_flatten),
              patch.object(se, "save_state"),
              patch.object(se, "datetime", _FixedDateTime),
              patch.object(se.time, "time", side_effect=lambda: next(ticks, 10.0)),
              patch.object(se.time, "sleep")):
            se.monitor_active_trade_loop(MagicMock(), state, max_seconds=1)

        self.assertEqual(flatten_reasons, ["REVERSAL_BAILOUT"])

    def test_p0_5_cancel_rejection_handles_integer_order_id_and_enter_fast_fails_closed_window(self):
        with tempfile.TemporaryDirectory() as tmp:
            ledger_path = Path(tmp) / "exits.json"
            broker = MagicMock()
            broker.cancel_order.return_value = {
                "status": "failure",
                "data": {"orderId": 12345, "orderStatus": "REJECTED"},
            }
            coord = verified_exit.ExitCoordinator(broker, ledger_path, lambda m: True, polls=2, interval=0, deadline=30)
            state = {"cycle": {"exposure": {}, "pending_by_key": {}}, "alerts": {}, "fills": {}, "flat_book": None}
            row = {
                "orderId": "12345", "securityId": "99", "exchangeSegment": "NSE_EQ",
                "productType": "INTRADAY", "transactionType": "SELL", "orderStatus": "PENDING",
                "quantity": 10, "filledQty": 0,
            }
            coord.cancel(state, state["cycle"], "12345", row, row, {("99", "NSE_EQ", "INTRADAY"): 10}, key_id="k1")
            self.assertTrue(state["cycle"]["pending_by_key"]["k1"]["cancel_rejected"])

            # Fast-fail enter() when entry window is closed must not create any cycle on disk
            ledger_closed = Path(tmp) / "exits_closed.json"
            broker2 = MagicMock()
            broker2.get_order_list.return_value = {"status": "success", "data": []}
            broker2.get_positions.return_value = {"status": "success", "data": []}
            coord2 = verified_exit.ExitCoordinator(
                broker2, ledger_closed, lambda m: True,
                polls=2, interval=0, deadline=30, entry_allowed=lambda: False,
            )
            oid = coord2.enter({
                "security_id": "99", "exchange_segment": "NSE_EQ", "product_type": "INTRADAY",
                "transaction_type": "BUY", "order_type": "LIMIT", "quantity": 5, "price": 100.0,
            })
            self.assertIsNone(oid)
            self.assertFalse(ledger_closed.exists())
            broker2.place_order.assert_not_called()

    def test_p0_7_setup3_respects_rsi_constants(self):
        import test_strategy_and_candles as tsc

        df = tsc._make_indicator_frame(30, start_ist="2026-11-23T10:00:00+05:30")
        df.iloc[-4, df.columns.get_loc("ema21")] = 24000.0
        df.iloc[-1, df.columns.get_loc("ema21")] = 24010.0
        df.iloc[-1, df.columns.get_loc("ema9")] = 24020.0
        df.iloc[-1, df.columns.get_loc("vwap")] = 24015.0
        df.iloc[-2, df.columns.get_loc("high")] = 24030.0
        df.iloc[-2, df.columns.get_loc("macd_hist")] = 2.0
        df.iloc[-1, df.columns.get_loc("close")] = 24040.0
        df.iloc[-1, df.columns.get_loc("macd_hist")] = 4.5
        df.iloc[-1, df.columns.get_loc("rsi")] = 68.0

        # Lowering ENTRY_RSI_CEILING_LONG to 65 must now block RSI 68 (proving constant is wired, not hardcoded 72)
        with (patch.object(se, "compute_indicators", return_value=df),
              patch.object(se, "ENTRY_RSI_CEILING_LONG", 65.0)):
            sig = se.evaluate_index_signal(df)
        self.assertEqual(sig["signal"], "NONE")

    def test_p0_2_equity_short_reentry_cap_blocks_chasing_lower_and_allows_higher(self):
        now = datetime(2026, 11, 23, 10, 15, tzinfo=IST)

        class _FixedDateTime(datetime):
            @classmethod
            def now(cls, tz=None):
                return now if tz is not None else now.replace(tzinfo=None)

        prior_journal = [{
            "security_id": "3045",
            "direction": "SHORT",
            "entry_price": 800.0,
            "entry_time": "2026-11-23T09:40:00+05:30",
        }]

        def _try_short_reentry(ltp: float):
            started = []
            client = MagicMock()
            client.get_live_equity_and_positions.return_value = (25000.0, 25000.0, 0.0, [])
            client.dhan.SELL = "SELL"
            client.dhan.LIMIT = "LIMIT"
            state = {
                "status": "ALIVE",
                "mortality_armed": True,
                "active_trade": None,
                "daily_date": "2026-11-23",
                "daily_start_equity": 25000.0,
                "daily_pnl": 0.0,
                "daily_trades_count": 1,
                "daily_halted": False,
                "current_equity": 25000.0,
                "peak_equity": 25000.0,
                "available_cash": 25000.0,
            }
            cand = {
                "symbol": "SBIN", "security_id": "3045", "exchange_segment": "NSE_EQ",
                "instrument_type": "EQUITY", "regime": "TRENDING", "direction": "SHORT",
                "ltp": ltp, "atr": 4.0, "reason": "test short",
            }
            with (patch.object(se, "SurvivorDhanClient", return_value=client),
                  patch.object(se, "load_state", return_value=state),
                  patch.object(se, "save_state"),
                  patch.object(se, "_recovery_pending", return_value=False),
                  patch.object(se, "_safe_get_positions", return_value=[]),
                  patch.object(se, "_entry_market_open", return_value=True),
                  patch.object(se, "INDEX_UNIVERSE", {}),
                  patch.object(se, "scan_equity_candidates", return_value=cand),
                  patch.object(se, "_get_latest_tick_ltp", return_value=ltp),
                  patch.object(se, "load_journal", return_value=prior_journal),
                  patch.object(se, "_get_tick_size", return_value=0.05),
                  patch.object(se, "_instrument_metadata", return_value={"lot_size": 1}),
                  patch.object(se, "_start_entry", side_effect=lambda *a, **k: (started.append(ltp), "flat")[1]),
                  patch.object(se, "_entry_tick_result", return_value=0),
                  patch.object(se, "_resume_entry", return_value="idle"),
                  patch.object(se, "datetime", _FixedDateTime)):
                se._tick_with_state(policy=RolePolicy(trade=True), quiet_scan=True, owner_fd=None)
            return started

        # Chasing SHORT lower than prior 800.0 (e.g., 795.0) must be blocked
        self.assertEqual(_try_short_reentry(795.0), [])
        # Re-shorting at a higher/better price (e.g., 805.0) must be allowed
        self.assertEqual(_try_short_reentry(805.0), [805.0])


if __name__ == "__main__":
    unittest.main()
