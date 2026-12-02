"""Executable failing regression tests for P0 bugs, marked expectedFailure in Phase 0.

Each test proves the bug reproduces on the pre-Phase-1 baseline while keeping Phase 0 green.
Remove @unittest.expectedFailure as each P0 fix lands in Phase 1.
"""

from contextlib import redirect_stdout
from datetime import datetime
import io
import json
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
from eod_ownership import IST
import survivor_engine as se


class P0RegressionTests(unittest.TestCase):
    @unittest.expectedFailure  # P0.4: response.json() called before checking HTTP status/content-type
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

            with (patch.object(dhan_broker, "TOKEN_STATE_FILE", str(state_path)),
                  patch.dict(sys.modules, {"requests": fake_requests, "pyotp": fake_pyotp}),
                  patch.object(dhan_broker.time, "time", return_value=10.0),
                  patch.object(dhan_broker.time, "sleep")):
                tm = dhan_broker.DhanTokenManager(
                    client_id="cid", pin="1234", totp="SECRET",
                    policy=RolePolicy(renew_token=True),
                )
                self.assertEqual(tm.get_token(), "recovered-after-502")
                self.assertEqual(fake_requests.post.call_count, 2)

    @unittest.expectedFailure  # P0.6: max() compares int 0 fallback against ISO str timestamps
    def test_p0_6_board_mirror_handles_mixed_missing_and_iso_done_dates(self):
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

    @unittest.expectedFailure  # P0.3: get_live_equity_and_positions silently treats failed positions as []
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

    @unittest.expectedFailure  # P0.2: flat Rs 1.50 trail snaps SL to breakeven on 0.05% noise on Rs 3000 stock
    def test_p0_2_equity_long_trailing_stop_ignores_sub_noise_move_on_high_priced_stock(self):
        now = datetime(2026, 11, 23, 10, 15, tzinfo=IST)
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
            "target_price": 3090.0,
            "sl_order_id": "sl-1",
            "tick_size": 0.05,
            "entry_time": datetime(2026, 11, 23, 10, 10, tzinfo=IST).isoformat(),
            "peak_pts_gain": 0.0,
        }
        state = {"status": "ALIVE", "active_trade": active}
        client = MagicMock()
        amended_triggers = []

        def fake_inspect(c, st, act, ts, *, trigger=None):
            if trigger is not None:
                amended_triggers.append(trigger)
            return "RESTING"

        class _FixedDateTime(datetime):
            @classmethod
            def now(cls, tz=None):
                return now if tz is not None else now.replace(tzinfo=None)

        # Stop after 1 iteration via wall clock; keep datetime.fromisoformat real so held_mins is numeric
        ticks = iter([0.0, 0.1, 10.0, 10.0])
        with (patch.object(se, "_recovery_pending", return_value=False),
              patch.object(se, "_safe_get_positions", return_value=[{"securityId": "1964", "netQty": 10}]),
              patch.object(se, "_inspect_active_stop", side_effect=fake_inspect),
              patch.object(se, "_get_latest_tick_ltp", return_value=3001.50),  # +Rs 1.50 (+0.05% noise)
              patch.object(se, "save_state"),
              patch.object(se, "datetime", _FixedDateTime),
              patch.object(se.time, "time", side_effect=lambda: next(ticks, 10.0)),
              patch.object(se.time, "sleep")):
            se.monitor_active_trade_loop(client, state, max_seconds=1)

        self.assertEqual(amended_triggers, [],
                         f"0.05% noise (+Rs 1.50 on Rs 3000 stock) should not trigger breakeven trail: {amended_triggers}")


if __name__ == "__main__":
    unittest.main()
