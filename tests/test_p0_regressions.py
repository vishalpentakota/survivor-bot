"""Regression tests verifying Phase 1 P0 fixes and strategy review decisions."""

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
from types import SimpleNamespace
import unittest
from unittest.mock import MagicMock, patch

REPO_ROOT = Path(__file__).resolve().parents[1]
APP_DIR = REPO_ROOT / "app"
if str(APP_DIR) not in sys.path:
    sys.path.insert(0, str(APP_DIR))

from cloud_guard import RolePolicy
import dhan_broker
from eod_ownership import EodStore, IST
import survivor_engine as se
import verified_exit


class P0RegressionTests(unittest.TestCase):
    def test_p0_1_send_alert_acknowledges_and_clears_alerts_and_eod_outbox(self):
        with tempfile.TemporaryDirectory() as tmp:
            # 1. ExitCoordinator.deliver clears survivor_exits.json["alerts"] after emission
            ledger_path = Path(tmp) / "exits.json"
            state = {"cycle": None, "alerts": {"a1": "Exposure UNKNOWN"}, "fills": {}, "flat_book": None}
            verified_exit.persist(ledger_path, state)
            coord = verified_exit.ExitCoordinator(MagicMock(), ledger_path, se.send_alert, polls=1, interval=0, deadline=30)
            buf = io.StringIO()
            with redirect_stdout(buf):
                with verified_exit.locked(ledger_path) as loaded:
                    coord.deliver(loaded)
            self.assertIn("Exposure UNKNOWN", buf.getvalue())
            self.assertEqual(json.loads(ledger_path.read_text(encoding="utf-8"))["alerts"], {})

            # 2. EodStore.drain marks outbox acknowledged=1 so alerts do not replay on next drain
            store = EodStore(Path(tmp) / "eod.sqlite3")
            store.record("2026-11-23", "deadline_breach", "EOD breach")
            buf1, buf2 = io.StringIO(), io.StringIO()
            with redirect_stdout(buf1):
                store.drain(se.send_alert)
            with redirect_stdout(buf2):
                store.drain(se.send_alert)
            self.assertIn("EOD breach", buf1.getvalue())
            self.assertEqual(buf2.getvalue(), "")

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

    def test_p0_4_token_renewal_never_leaks_pin_or_totp_in_logs_or_exceptions(self):
        import traceback

        secret_pin = "SECRETPIN"
        secret_totp = "SECRETTOTP"
        secret_seed = "JBSWY3DPEHPK3PXP"
        leaking_exc = ConnectionError(
            f"Max retries exceeded with url: /app/generateAccessToken"
            f"?dhanClientId=cid&pin={secret_pin}&totp={secret_totp}"
        )

        with tempfile.TemporaryDirectory() as tmp:
            state_path = Path(tmp) / "token.json"
            fake_requests = SimpleNamespace(post=MagicMock(side_effect=leaking_exc))
            fake_pyotp = SimpleNamespace(TOTP=lambda seed: SimpleNamespace(now=lambda: secret_totp))

            with (patch.object(dhan_broker, "TOKEN_STATE_FILE", str(state_path)),
                  patch.dict(sys.modules, {"requests": fake_requests, "pyotp": fake_pyotp}),
                  patch.object(dhan_broker.time, "time", return_value=10.0),
                  patch.object(dhan_broker.time, "sleep"),
                  self.assertLogs("dhan_broker", level="WARNING") as logs):
                tm = dhan_broker.DhanTokenManager(
                    client_id="cid", pin=secret_pin, totp=secret_seed,
                    policy=RolePolicy(renew_token=True),
                )
                with self.assertRaises(Exception) as err_ctx:
                    tm.get_token()

            exc = err_ctx.exception
            self.assertIsNone(exc.__cause__)
            self.assertIsNone(exc.__context__)
            formatted_tb = "".join(traceback.format_exception(exc))
            combined = "\n".join(logs.output) + "\n" + str(exc) + "\n" + formatted_tb
            for forbidden in (secret_pin, secret_totp, secret_seed, "pin=", "totp=", "generateAccessToken?"):
                self.assertNotIn(forbidden, combined, f"Leaked credential fragment {forbidden!r}: {combined}")
            self.assertEqual(str(exc), "Token renewal failed after 3 attempts: ConnectionError")

            # Non-JSON HTML/text response echoing credentials must also be redacted
            state_path_html = Path(tmp) / "token_html.json"
            echo_html = SimpleNamespace(
                status_code=502,
                text=f"<html>Error on /app/generateAccessToken?pin={secret_pin}&totp={secret_totp}</html>",
                json=MagicMock(side_effect=ValueError("not json")),
            )
            fake_requests_html = SimpleNamespace(post=MagicMock(return_value=echo_html))
            with (patch.object(dhan_broker, "TOKEN_STATE_FILE", str(state_path_html)),
                  patch.dict(sys.modules, {"requests": fake_requests_html, "pyotp": fake_pyotp}),
                  patch.object(dhan_broker.time, "time", return_value=10.0),
                  patch.object(dhan_broker.time, "sleep"),
                  self.assertLogs("dhan_broker", level="WARNING") as logs_html):
                tm_html = dhan_broker.DhanTokenManager(
                    client_id="cid", pin=secret_pin, totp=secret_seed,
                    policy=RolePolicy(renew_token=True),
                )
                with self.assertRaises(Exception) as err_html:
                    tm_html.get_token()
            self.assertEqual(fake_requests_html.post.call_count, 3)
            self.assertIsNone(err_html.exception.__cause__)
            self.assertIsNone(err_html.exception.__context__)
            combined_html = (
                "\n".join(logs_html.output) + "\n"
                + str(err_html.exception) + "\n"
                + "".join(traceback.format_exception(err_html.exception))
            )
            for forbidden in (secret_pin, secret_totp, "pin=", "totp="):
                self.assertNotIn(forbidden, combined_html, f"Leaked credential in HTML snippet {forbidden!r}: {combined_html}")

            # Error JSON echoing credentials must also be redacted
            state_path_json = Path(tmp) / "token_json.json"
            echo_resp = SimpleNamespace(
                status_code=401,
                text="",
                json=lambda: {"message": f"Denied for https://auth.dhan.co/app/generateAccessToken?pin={secret_pin}&totp={secret_totp}"},
            )
            fake_requests2 = SimpleNamespace(post=MagicMock(return_value=echo_resp))
            with (patch.object(dhan_broker, "TOKEN_STATE_FILE", str(state_path_json)),
                  patch.dict(sys.modules, {"requests": fake_requests2, "pyotp": fake_pyotp}),
                  patch.object(dhan_broker.time, "time", return_value=10.0),
                  patch.object(dhan_broker.time, "sleep"),
                  self.assertLogs("dhan_broker", level="WARNING") as logs2):
                tm2 = dhan_broker.DhanTokenManager(
                    client_id="cid", pin=secret_pin, totp=secret_seed,
                    policy=RolePolicy(renew_token=True),
                )
                with self.assertRaises(Exception) as err_ctx2:
                    tm2.get_token()
            self.assertEqual(fake_requests2.post.call_count, 3)
            self.assertIsNone(err_ctx2.exception.__cause__)
            self.assertIsNone(err_ctx2.exception.__context__)
            combined2 = (
                "\n".join(logs2.output) + "\n"
                + str(err_ctx2.exception) + "\n"
                + "".join(traceback.format_exception(err_ctx2.exception))
            )
            for forbidden in (secret_pin, secret_totp, "pin=", "totp="):
                self.assertNotIn(forbidden, combined2, f"Leaked credential in JSON error {forbidden!r}: {combined2}")

    def test_p0_4_token_renewal_flock_recovers_leftover_lockfile_immediately_and_skips_final_sleep(self):
        with tempfile.TemporaryDirectory() as tmp:
            state_path = Path(tmp) / "token.json"
            lock_path = Path(str(state_path) + ".flock")
            # Leftover unowned lockfile from a dead/crashed process (0s old) must NOT block under flock
            lock_path.write_text("", encoding="utf-8")

            fake_requests = SimpleNamespace(
                post=MagicMock(return_value=SimpleNamespace(
                    status_code=500, text="err", json=lambda: {"message": "down"}
                ))
            )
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
                with self.assertRaisesRegex(Exception, "Token renewal failed after 3 attempts"):
                    tm.get_token()

            # No 3s contention sleep on leftover unowned file; only 2 retry sleeps (not 3)
            self.assertEqual(sleeps, [15, 15])
            # Lock must be cleanly released on failure so another caller can acquire immediately
            probe_fd = os.open(str(lock_path), os.O_CREAT | os.O_RDWR, 0o600)
            try:
                verified_exit._flock_exclusive(probe_fd, nonblocking=True)
            finally:
                os.close(probe_fd)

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

    def _run_equity_monitor_sequence(self, *, entry_px: float, stop_dist: float, direction: str, ltps):
        """Run consecutive 1-tick monitor steps with broker-confirmed SL ratchets."""
        now = datetime(2026, 11, 23, 10, 15, tzinfo=IST)

        class _FixedDateTime(datetime):
            @classmethod
            def now(cls, tz=None):
                return now if tz is not None else now.replace(tzinfo=None)

        is_long = direction == "LONG"
        sl_px = se.round_tick(entry_px - stop_dist, 0.05) if is_long else se.round_tick(entry_px + stop_dist, 0.05)
        tp_px = se.round_tick(entry_px + 2.0 * stop_dist, 0.05) if is_long else se.round_tick(entry_px - 2.0 * stop_dist, 0.05)
        active = {
            "symbol": "TESTEQ",
            "security_id": "1964",
            "exchange_segment": "NSE_EQ",
            "instrument_type": "EQUITY",
            "weapon": "EQUITY_5X",
            "direction": direction,
            "entry_side": "BUY" if is_long else "SELL",
            "quantity": 10,
            "entry_price": entry_px,
            "stop_loss": sl_px,
            "initial_stop_loss": sl_px,
            "target_price": tp_px,
            "sl_order_id": "sl-1",
            "tick_size": 0.05,
            "entry_time": datetime(2026, 11, 23, 10, 10, tzinfo=IST).isoformat(),
            "peak_pts_gain": 0.0,
        }
        state = {"status": "ALIVE", "active_trade": active}
        per_tick_amends = []
        net_qty = 10 if is_long else -10

        for ltp in ltps:
            tick_amends = []

            def fake_inspect(c, st, act, ts, *, trigger=None):
                if trigger is not None:
                    tick_amends.append(trigger)
                    act["stop_loss"] = trigger
                return "RESTING"

            ticks = iter([0.0, 0.1, 10.0, 10.0])
            with (patch.object(se, "_recovery_pending", return_value=False),
                  patch.object(se, "_safe_get_positions", return_value=[{"securityId": "1964", "netQty": net_qty}]),
                  patch.object(se, "_inspect_active_stop", side_effect=fake_inspect),
                  patch.object(se, "_get_latest_tick_ltp", return_value=ltp),
                  patch.object(se, "save_state"),
                  patch.object(se, "datetime", _FixedDateTime),
                  patch.object(se.time, "time", side_effect=lambda: next(ticks, 10.0)),
                  patch.object(se.time, "sleep")):
                se.monitor_active_trade_loop(MagicMock(), state, max_seconds=1)
            per_tick_amends.append(tick_amends)
        return per_tick_amends, active

    def test_p0_2_equity_r_multiple_trail_fires_both_steps_before_target_for_150_and_5000_stocks(self):
        # Rs 150 stock (stop_dist = Rs 2.00 -> 1.0R=2.0, 1.5R=3.0, target=2.0R=4.0)
        # LONG: noise (+1.50 < 1R) -> no amend; 1.0R (+2.00, LTP 152 < 154 target) -> 150.20; 1.5R (+3.20, LTP 153.20 < 154) -> 151.60
        amends_150_long, act_150_l = self._run_equity_monitor_sequence(
            entry_px=150.0, stop_dist=2.0, direction="LONG", ltps=[151.50, 152.00, 153.20]
        )
        self.assertEqual(amends_150_long, [[], [150.20], [151.60]])
        self.assertEqual(act_150_l["stop_loss"], 151.60)
        self.assertLess(153.20, act_150_l["target_price"])

        # SHORT mirror for Rs 150 stock (target = 146.0)
        amends_150_short, act_150_s = self._run_equity_monitor_sequence(
            entry_px=150.0, stop_dist=2.0, direction="SHORT", ltps=[148.50, 148.00, 146.80]
        )
        self.assertEqual(amends_150_short, [[], [149.80], [148.40]])
        self.assertEqual(act_150_s["stop_loss"], 148.40)
        self.assertGreater(146.80, act_150_s["target_price"])

        # Rs 5000 stock (stop_dist = Rs 60.00 -> 1.0R=60, 1.5R=90, target=2.0R=120)
        # LONG: sub-noise (+1.50) & (+50 < 1R) -> no amend; 1.0R (+60, LTP 5060 < 5120) -> 5006.0; 1.5R (+95, LTP 5095 < 5120) -> 5047.5
        amends_5000_long, act_5000_l = self._run_equity_monitor_sequence(
            entry_px=5000.0, stop_dist=60.0, direction="LONG", ltps=[5001.50, 5050.0, 5060.0, 5095.0]
        )
        self.assertEqual(amends_5000_long, [[], [], [5006.0], [5047.5]])
        self.assertEqual(act_5000_l["stop_loss"], 5047.5)
        self.assertLess(5095.0, act_5000_l["target_price"])

        # SHORT mirror for Rs 5000 stock (target = 4880.0)
        amends_5000_short, act_5000_s = self._run_equity_monitor_sequence(
            entry_px=5000.0, stop_dist=60.0, direction="SHORT", ltps=[4998.50, 4950.0, 4940.0, 4905.0]
        )
        self.assertEqual(amends_5000_short, [[], [], [4994.0], [4952.5]])
        self.assertEqual(act_5000_s["stop_loss"], 4952.5)
        self.assertGreater(4905.0, act_5000_s["target_price"])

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
            "initial_stop_loss": 812.0,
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

    def test_p0_7_setup2_and_setup3_rsi_constants(self):
        import test_strategy_and_candles as tsc

        # Setup 3 LONG respects ENTRY_RSI_CEILING_LONG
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
        with (patch.object(se, "compute_indicators", return_value=df),
              patch.object(se, "ENTRY_RSI_CEILING_LONG", 65.0)):
            self.assertEqual(se.evaluate_index_signal(df)["signal"], "NONE")

        # Setup 3 SHORT uses its own SETUP3_RSI_FLOOR_SHORT == 30.0 (not ENTRY_RSI_FLOOR_SHORT == 28.0)
        self.assertEqual(se.SETUP3_RSI_FLOOR_SHORT, 30.0)
        self.assertEqual(se.ENTRY_RSI_FLOOR_SHORT, 28.0)
        df_s3 = tsc._make_indicator_frame(30, start_ist="2026-11-23T10:00:00+05:30")
        df_s3.iloc[-4, df_s3.columns.get_loc("ema21")] = 24020.0
        df_s3.iloc[-1, df_s3.columns.get_loc("ema21")] = 24010.0
        df_s3.iloc[-1, df_s3.columns.get_loc("ema9")] = 24000.0
        df_s3.iloc[-1, df_s3.columns.get_loc("vwap")] = 24005.0
        df_s3.iloc[-2, df_s3.columns.get_loc("low")] = 23990.0
        df_s3.iloc[-2, df_s3.columns.get_loc("macd_hist")] = -2.0
        df_s3.iloc[-1, df_s3.columns.get_loc("close")] = 23980.0
        df_s3.iloc[-1, df_s3.columns.get_loc("macd_hist")] = -4.5
        df_s3.iloc[-2, df_s3.columns.get_loc("st_dir")] = -1
        df_s3.iloc[-1, df_s3.columns.get_loc("st_dir")] = -1

        df_s3.iloc[-1, df_s3.columns.get_loc("rsi")] = 29.0
        with patch.object(se, "compute_indicators", return_value=df_s3):
            self.assertEqual(se.evaluate_index_signal(df_s3)["signal"], "NONE")

        df_s3.iloc[-1, df_s3.columns.get_loc("rsi")] = 31.0
        with patch.object(se, "compute_indicators", return_value=df_s3):
            sig = se.evaluate_index_signal(df_s3)
        self.assertEqual((sig["signal"], sig["setup"]), ("SHORT", "FAST_STRIKE_TREND"))

        # Setup 2 (SUPERTREND_FLIP) keeps ENTRY_RSI_CEILING_LONG=72 / ENTRY_RSI_FLOOR_SHORT=28
        df_s2 = tsc._make_indicator_frame(30, start_ist="2026-11-23T10:00:00+05:30")
        df_s2.iloc[-2, df_s2.columns.get_loc("st_dir")] = 1
        df_s2.iloc[-1, df_s2.columns.get_loc("st_dir")] = -1
        df_s2.iloc[-1, df_s2.columns.get_loc("close")] = 23900.0
        df_s2.iloc[-1, df_s2.columns.get_loc("ema9")] = 23920.0
        df_s2.iloc[-1, df_s2.columns.get_loc("vwap")] = 23950.0
        df_s2.iloc[-1, df_s2.columns.get_loc("rsi")] = 29.0
        with patch.object(se, "compute_indicators", return_value=df_s2):
            self.assertEqual(se.evaluate_index_signal(df_s2)["setup"], "SUPERTREND_FLIP")
        df_s2.iloc[-1, df_s2.columns.get_loc("rsi")] = 27.0
        with patch.object(se, "compute_indicators", return_value=df_s2):
            self.assertEqual(se.evaluate_index_signal(df_s2)["signal"], "NONE")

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
