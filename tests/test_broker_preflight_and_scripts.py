"""Baseline unit tests for uncovered DhanTokenManager, market_preflight, and board mirror paths."""

from datetime import datetime, timedelta
import json
from pathlib import Path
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
from eod_ownership import IST
import market_preflight


class DhanTokenManagerBaselineTests(unittest.TestCase):
    def test_load_state_corrupt_json_and_bad_expiry_clear_token(self):
        with tempfile.TemporaryDirectory() as tmp:
            state_path = Path(tmp) / "token.json"
            state_path.write_text("{corrupt", encoding="utf-8")
            with patch.object(dhan_broker, "TOKEN_STATE_FILE", str(state_path)):
                tm = dhan_broker.DhanTokenManager(client_id="cid")
            self.assertIsNone(tm.access_token)

            state_path.write_text(json.dumps({"access_token": "abc", "expiry": "not-a-date"}), encoding="utf-8")
            with patch.object(dhan_broker, "TOKEN_STATE_FILE", str(state_path)):
                tm = dhan_broker.DhanTokenManager(client_id="cid")
            self.assertIsNone(tm.access_token)

    def test_renew_token_pin_totp_retries_and_succeeds(self):
        with tempfile.TemporaryDirectory() as tmp:
            state_path = Path(tmp) / "token.json"
            responses = [
                SimpleNamespace(status_code=502, json=lambda: {"message": "bad gateway"}),
                SimpleNamespace(status_code=200, json=lambda: {"message": "cooldown"}),
                SimpleNamespace(status_code=200, json=lambda: {
                    "accessToken": "fresh-tok-123",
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
                token = tm.get_token()

            self.assertEqual(token, "fresh-tok-123")
            self.assertEqual(fake_requests.post.call_count, 3)
            self.assertEqual(sleeps, [15, 15])
            persisted = json.loads(state_path.read_text(encoding="utf-8"))
            self.assertEqual(persisted["access_token"], "fresh-tok-123")

    def test_renew_token_waits_past_totp_boundary_and_fails_after_3_attempts(self):
        with tempfile.TemporaryDirectory() as tmp:
            state_path = Path(tmp) / "token.json"
            fake_requests = SimpleNamespace(
                post=MagicMock(return_value=SimpleNamespace(status_code=429, json=lambda: {"message": "rate limit"}))
            )
            fake_pyotp = SimpleNamespace(TOTP=lambda seed: SimpleNamespace(now=lambda: "654321"))
            sleeps = []

            with (patch.object(dhan_broker, "TOKEN_STATE_FILE", str(state_path)),
                  patch.dict(sys.modules, {"requests": fake_requests, "pyotp": fake_pyotp}),
                  patch.object(dhan_broker.time, "time", return_value=29.0),  # rem_in_window == 1 <= 2
                  patch.object(dhan_broker.time, "sleep", side_effect=sleeps.append)):
                tm = dhan_broker.DhanTokenManager(
                    client_id="cid", pin="1234", totp="SECRET",
                    policy=RolePolicy(renew_token=True),
                )
                with self.assertRaisesRegex(Exception, "Token renewal failed after 3 attempts"):
                    tm.get_token()

            self.assertEqual(fake_requests.post.call_count, 3)
            self.assertIn(2, sleeps)  # rem_in_window (1) + 1 boundary wait
            self.assertEqual(sleeps.count(15), 2)  # P0.4: no wasted 15s sleep after 3rd final attempt
            # Stable-inode flock must be released on failure (immediately re-acquirable)
            import os as _os
            from verified_exit import _flock_exclusive
            probe_fd = _os.open(str(state_path) + ".flock", _os.O_CREAT | _os.O_RDWR, 0o600)
            try:
                _flock_exclusive(probe_fd, nonblocking=True)
            finally:
                _os.close(probe_fd)

    def test_renew_token_missing_credentials_raises(self):
        with tempfile.TemporaryDirectory() as tmp:
            state_path = Path(tmp) / "token.json"
            with (patch.object(dhan_broker, "TOKEN_STATE_FILE", str(state_path)),
                  patch.dict("os.environ", {"DHAN_PIN": "", "DHAN_TOTP": "", "DHAN_APP_ID": "", "DHAN_APP_SECRET": ""}),
                  patch.dict(sys.modules, {"requests": SimpleNamespace(), "pyotp": SimpleNamespace()})):
                tm = dhan_broker.DhanTokenManager(client_id="cid", policy=RolePolicy(renew_token=True))
                with self.assertRaisesRegex(Exception, "No credentials configured"):
                    tm.get_token()

    def test_refresh_token_lock_contention_without_cache_raises_unavailable(self):
        # P0.4: live flock contention blocks concurrent renewal while unowned lockfiles recover immediately.
        import os as _os
        from verified_exit import _flock_exclusive

        with tempfile.TemporaryDirectory() as tmp:
            state_path = Path(tmp) / "token.json"
            lock_path = Path(str(state_path) + ".flock")
            holder_fd = _os.open(str(lock_path), _os.O_CREAT | _os.O_RDWR, 0o600)
            try:
                _flock_exclusive(holder_fd, nonblocking=True)
                with (patch.object(dhan_broker, "TOKEN_STATE_FILE", str(state_path)),
                      patch.object(dhan_broker.time, "sleep")):
                    tm = dhan_broker.DhanTokenManager(
                        client_id="cid", pin="1234", totp="SECRET",
                        policy=RolePolicy(renew_token=True),
                    )
                    with self.assertRaises(dhan_broker.CachedTokenUnavailable):
                        tm.get_token()
            finally:
                _os.close(holder_fd)


class MarketPreflightUncoveredBranchTests(unittest.TestCase):
    def _write_calendar(self, tmp: str, payload: dict):
        Path(tmp, "exchange_calendar.json").write_text(json.dumps(payload), encoding="utf-8")

    def test_exchange_calendar_rejects_malformed_configs(self):
        bad_payloads = [
            {"source": "   ", "sessions": {"2026-11-23": ["09:15", "15:30"]}},
            {"source": "NSE", "min_expiry_days": -1, "sessions": {"2026-11-23": ["09:15", "15:30"]}},
            {"source": "NSE", "min_expiry_days": True, "sessions": {"2026-11-23": ["09:15", "15:30"]}},
            {"source": "NSE", "sessions": {"2026-11-23": ["9:15", "15:30"]}},
            {"source": "NSE", "sessions": {"2026-11-23": ["15:30", "09:15"]}},
            {"source": "NSE", "sessions": {"2026-11-23": ["09:15"]}},
        ]
        for payload in bad_payloads:
            with self.subTest(payload=payload), tempfile.TemporaryDirectory() as tmp:
                self._write_calendar(tmp, payload)
                with self.assertRaises(ValueError):
                    market_preflight.ExchangeCalendar(tmp)

    def test_checked_bars_ohlc_monotonic_subminute_and_zero_volume(self):
        t0 = datetime(2026, 11, 23, 9, 15, tzinfo=IST)
        t1 = datetime(2026, 11, 23, 9, 16, tzinfo=IST)
        now = datetime(2026, 11, 23, 9, 17, tzinfo=IST)

        # Zero volume is permitted, zero price is rejected
        ok_zero_vol = {
            "status": "success",
            "data": {
                "timestamp": [int(t0.timestamp()), int(t1.timestamp())],
                "open": [100.0, 101.0], "high": [102.0, 103.0],
                "low": [99.0, 100.0], "close": [101.0, 102.0], "volume": [0, 0],
            },
        }
        times, cols = market_preflight.checked_bars(ok_zero_vol, now)
        self.assertEqual(len(times), 2)
        self.assertEqual(cols["volume"], [0.0, 0.0])

        # Invalid OHLC (low > open)
        bad_ohlc = {
            "status": "success",
            "data": {
                "timestamp": [int(t0.timestamp())],
                "open": [100.0], "high": [105.0], "low": [101.0], "close": [102.0], "volume": [10],
            },
        }
        with self.assertRaisesRegex(ValueError, "Invalid OHLC"):
            market_preflight.checked_bars(bad_ohlc, now)

        # Non-monotonic timestamps
        non_mono = {
            "status": "success",
            "data": {
                "timestamp": [int(t1.timestamp()), int(t0.timestamp())],
                "open": [100.0, 100.0], "high": [101.0, 101.0],
                "low": [99.0, 99.0], "close": [100.0, 100.0], "volume": [1, 1],
            },
        }
        with self.assertRaisesRegex(ValueError, "Invalid bar timestamps"):
            market_preflight.checked_bars(non_mono, now)

        # Non-zero seconds in bar timestamp
        sub_min = {
            "status": "success",
            "data": {
                "timestamp": [int((t0 + timedelta(seconds=15)).timestamp())],
                "open": [100.0], "high": [101.0], "low": [99.0], "close": [100.0], "volume": [1],
            },
        }
        with self.assertRaisesRegex(ValueError, "Invalid bar timestamps"):
            market_preflight.checked_bars(sub_min, now)

    def test_latest_quote_broker_unavailable_invalid_price_and_preopen_stale(self):
        with (tempfile.TemporaryDirectory() as tmp,
              patch.object(market_preflight, "QUOTE_RATE_LIMIT_FILE",
                           str(Path(tmp) / ".dhan_quote_rate_limit.lock")),
              patch.object(market_preflight, "QUOTE_MIN_INTERVAL_SECONDS", 0.0)):
            self._write_calendar(tmp, {"source": "NSE", "sessions": {"2026-11-23": ["09:15", "15:30"]}})
            cal = market_preflight.ExchangeCalendar(tmp)
            now = datetime(2026, 11, 23, 9, 15, 20, tzinfo=IST)

            # Broker exception -> cause=broker-unavailable
            broker = MagicMock()
            broker.quote_data.side_effect = ConnectionError("network down")
            with self.assertLogs(market_preflight.logger, level="WARNING") as logs:
                with self.assertRaises(ConnectionError):
                    market_preflight.latest_quote(broker, "13", "IDX_I", cal, lambda: now)
            self.assertTrue(any("cause=broker-unavailable" in m for m in logs.output))

            # Pre-open timestamp (09:14:55 < 09:15:00 opening even though age is only 25s) -> stale-timestamp
            broker.quote_data.side_effect = None
            broker.quote_data.return_value = {
                "status": "success",
                "data": {"data": {"IDX_I": {"13": {
                    "last_trade_time": "23/11/2026 09:14:55",
                    "last_price": 24000.0,
                }}}},
            }
            with self.assertLogs(market_preflight.logger, level="WARNING") as logs:
                with self.assertRaisesRegex(ValueError, "Stale or future"):
                    market_preflight.latest_quote(broker, "13", "IDX_I", cal, lambda: now)
            self.assertTrue(any("cause=stale-timestamp" in m for m in logs.output))

            # Zero last_price -> cause=invalid-price
            broker.quote_data.return_value = {
                "status": "success",
                "data": {"data": {"IDX_I": {"13": {
                    "last_trade_time": "23/11/2026 09:15:15",
                    "last_price": 0,
                }}}},
            }
            with self.assertLogs(market_preflight.logger, level="WARNING") as logs:
                with self.assertRaises(ValueError):
                    market_preflight.latest_quote(broker, "13", "IDX_I", cal, lambda: now)
            self.assertTrue(any("cause=invalid-price" in m for m in logs.output))

    def test_pending_orders_edge_classifications_and_rejections(self):
        pos = {("99", "NSE_EQ", "INTRADAY"): 10}

        def _broker_with(rows):
            b = MagicMock()
            b.get_order_list.return_value = {"status": "success", "data": rows}
            return b

        # Stop with remaining > abs(net) is classified as entry-capable (can flip position)
        oversized_stop = [{
            "orderId": "1", "orderStatus": "TRIGGER_PENDING", "securityId": "99",
            "exchangeSegment": "NSE_EQ", "productType": "INTRADAY",
            "transactionType": "SELL", "orderType": "STOP_LOSS",
            "quantity": 15, "filledQty": 0, "triggerPrice": 95.0,
        }]
        self.assertEqual(market_preflight.pending_orders(_broker_with(oversized_stop), pos),
                         {"protective": 0, "entry-capable": 1})

        # Invalid orderType / bad triggerPrice / bad transactionType fail closed
        for bad_patch in (
            {"orderType": "BRACKET"},
            {"transactionType": "HOLD"},
            {"triggerPrice": 0},
            {"filledQty": 10},  # remaining == 0 while working
        ):
            row = {
                "orderId": "2", "orderStatus": "TRIGGER_PENDING", "securityId": "99",
                "exchangeSegment": "NSE_EQ", "productType": "INTRADAY",
                "transactionType": "SELL", "orderType": "STOP_LOSS",
                "quantity": 10, "filledQty": 0, "triggerPrice": 95.0,
            }
            row.update(bad_patch)
            with self.subTest(bad_patch=bad_patch):
                with self.assertRaises(ValueError):
                    market_preflight.pending_orders(_broker_with([row]), pos)


class BoardMirrorScriptBaselineTests(unittest.TestCase):
    def test_board_mirror_renders_summary_and_handles_invalid_json(self):
        script = REPO_ROOT / "scripts" / "survivor_board_mirror.py"
        self.assertTrue(script.is_file(), f"Missing packaged script: {script}")
        sample_tasks = [
            {"id": "T-1", "status": "running", "title": "Watch live tick"},
            {"id": "T-2", "status": "blocked", "title": "Wait for Dhan IP"},
            {"id": "T-3", "status": "done", "title": "Older done", "completed_at": "2026-11-28T10:00:00Z"},
            {"id": "T-4", "status": "done", "title": "Newest done", "completed_at": "2026-11-29T10:00:00Z"},
        ]
        # Execute script in-process via subprocess with a tiny PATH-less shim? Better: runpy with patched subprocess.run
        import io
        import runpy
        from contextlib import redirect_stdout, redirect_stderr

        ok_proc = SimpleNamespace(stdout=json.dumps(sample_tasks), stderr="", returncode=0)
        buf = io.StringIO()
        with patch.object(subprocess, "run", return_value=ok_proc), redirect_stdout(buf):
            runpy.run_path(str(script), run_name="__main__")
        out = buf.getvalue()
        self.assertIn("SURVIVOR BOARD (read-only mirror)", out)
        self.assertIn("[running] T-1 Watch live tick", out)
        self.assertIn("Blockers:", out)
        self.assertIn("T-2 Wait for Dhan IP", out)
        self.assertIn("Latest done: T-4 Newest done", out)

        bad_proc = SimpleNamespace(stdout="not-json", stderr="hermes crashed", returncode=1)
        err_buf = io.StringIO()
        with patch.object(subprocess, "run", return_value=bad_proc), redirect_stderr(err_buf):
            with self.assertRaises(SystemExit) as ctx:
                runpy.run_path(str(script), run_name="__main__")
        self.assertEqual(ctx.exception.code, 1)
        self.assertIn("kanban list failed", err_buf.getvalue())


if __name__ == "__main__":
    unittest.main()
