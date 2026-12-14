"""CLI exit-status and write-safety tests for broker-unavailable paths (GH #49)."""
from contextlib import redirect_stderr, redirect_stdout
from copy import deepcopy
from datetime import datetime, timedelta
import io
import json
import os
from pathlib import Path
import runpy
import shutil
import sys
import tempfile
import types
import unittest
from unittest.mock import Mock, patch

import test_write_safety as fixtures

SECRET_TOKEN = "DO-NOT-PRINT-SECRET-TOKEN-999"


class BrokerUnavailableExitStatusTests(unittest.TestCase):
    setUp = fixtures.WriteSafetyTests.setUp

    def _run_engine_cli(self, *argv):
        """Invoke survivor_engine.main() with __main__ exit semantics."""
        stdout = io.StringIO()
        stderr = io.StringIO()
        with (
            patch.object(sys, "argv", ["survivor_engine.py", *argv]),
            redirect_stdout(stdout),
            redirect_stderr(stderr),
        ):
            try:
                rc = self.engine.main()
            except SystemExit as exc:
                code = exc.code if isinstance(exc.code, int) else (1 if exc.code else 0)
            except self.engine.StateUnavailable as exc:
                print(str(exc), file=stdout)
                code = 1
            else:
                code = 1 if rc else 0
        out, err = stdout.getvalue(), stderr.getvalue()
        self.assertNotIn(SECRET_TOKEN, out)
        self.assertNotIn(SECRET_TOKEN, err)
        return code, out, err

    def _assert_no_broker_writes(self):
        self.renew.assert_not_called()
        self.sdk.dhanhq.assert_not_called()
        self.http.put.assert_not_called()
        self.http.post.assert_not_called()

    # ── RED Behavior 1: disarmed tick with CachedTokenUnavailable ────────

    def test_disarmed_tick_broker_unavailable_exits_nonzero_with_no_writes(self):
        for flag, argv in (
            ("0", ("tick",)),
            ("0", ("tick", "--quiet")),
            ("0", ("tick", "--live", "--quiet")),
            ("1", ("tick",)),
            ("1", ("tick", "--quiet")),
        ):
            with self.subTest(flag=flag, argv=argv):
                self.sdk.reset_mock()
                self.renew.reset_mock()
                self.http.reset_mock()
                os.environ[fixtures.FLAG] = flag
                os.environ["DHAN_ACCESS_TOKEN"] = SECRET_TOKEN
                state = {"status": "ALIVE", "mortality_armed": False, "active_trade": None}
                before = deepcopy(state)
                with (
                    patch.object(self.engine, "load_state", return_value=state),
                    patch.object(self.engine, "save_state") as save,
                    patch.object(self.engine, "acquire_engine_lock") as acquire,
                    patch.object(
                        self.engine,
                        "SurvivorDhanClient",
                        side_effect=self.engine.CachedTokenUnavailable(
                            "No valid cached Dhan token for this read-only connection."
                        ),
                    ),
                ):
                    code, out, _ = self._run_engine_cli(*argv)
                self.assertNotEqual(code, 0, f"expected non-zero exit for {argv} (flag={flag}); out={out!r}")
                self.assertIn("TICK UNAVAILABLE", out)
                acquire.assert_not_called()
                save.assert_not_called()
                self.assertEqual(state, before)
                self._assert_no_broker_writes()

    # ── RED Behavior 2: armed tick with no active trade ──────────────────

    def test_armed_tick_no_active_trade_broker_unavailable_exits_nonzero_with_no_writes(self):
        os.environ[fixtures.FLAG] = "1"
        os.environ["DHAN_ACCESS_TOKEN"] = SECRET_TOKEN
        state = {"status": "ALIVE", "mortality_armed": True, "active_trade": None}
        before = deepcopy(state)
        with tempfile.TemporaryDirectory(dir=fixtures.APP.parent) as directory:
            ledger_path = Path(directory) / "exit.json"
            with (
                patch.object(self.engine, "BASE_DIR", directory),
                patch.object(self.engine, "EXIT_LEDGER", ledger_path),
                patch.object(self.engine, "_state_transaction", return_value=unittest.mock.MagicMock()),
                patch.object(self.engine, "load_state", return_value=state),
                patch.object(self.engine, "save_state") as save,
                patch.object(self.engine, "acquire_engine_lock", return_value=9),
                patch.object(self.engine, "release_engine_lock"),
                patch.object(
                    self.engine,
                    "SurvivorDhanClient",
                    side_effect=self.engine.CachedTokenUnavailable(
                        "Token renewal is locked and no usable cached token is available."
                    ),
                ),
            ):
                code, out, _ = self._run_engine_cli("tick", "--live", "--quiet")
            self.assertNotEqual(code, 0, f"expected non-zero exit for armed tick without active trade; out={out!r}")
            self.assertIn("TICK UNAVAILABLE", out)
            save.assert_not_called()
            self.assertEqual(state, before)
            self.assertFalse(ledger_path.exists())
            self._assert_no_broker_writes()

    # ── RED Behavior 3: armed tick with active trade (non-pending) ───────

    def test_armed_tick_with_active_trade_broker_unavailable_exits_nonzero_with_no_writes(self):
        os.environ[fixtures.FLAG] = "1"
        os.environ["DHAN_ACCESS_TOKEN"] = SECRET_TOKEN
        state = {
            "status": "ALIVE",
            "mortality_armed": True,
            "active_trade": {
                "order_id": "ord-1",
                "security_id": "13",
                "exchange_segment": "NSE_FNO",
                "quantity": 5,
                "entry_price": 100.0,
            },
        }
        before = deepcopy(state)
        with tempfile.TemporaryDirectory(dir=fixtures.APP.parent) as directory:
            ledger_path = Path(directory) / "exit.json"
            with (
                patch.object(self.engine, "BASE_DIR", directory),
                patch.object(self.engine, "EXIT_LEDGER", ledger_path),
                patch.object(self.engine, "_state_transaction", return_value=unittest.mock.MagicMock()),
                patch.object(self.engine, "load_state", return_value=state),
                patch.object(self.engine, "save_state") as save,
                patch.object(self.engine, "_finalize_closed_trade", return_value=False),
                patch.object(self.engine, "acquire_engine_lock", return_value=9),
                patch.object(self.engine, "release_engine_lock"),
                patch.object(
                    self.engine,
                    "SurvivorDhanClient",
                    side_effect=self.engine.CachedTokenUnavailable(
                        "Token renewal is locked and no usable cached token is available."
                    ),
                ),
            ):
                code, out, _ = self._run_engine_cli("tick", "--live")
            self.assertNotEqual(code, 0, f"expected non-zero exit for armed tick with active trade; out={out!r}")
            self.assertIn("TICK UNAVAILABLE", out)
            save.assert_not_called()
            self.assertEqual(state, before)
            self.assertFalse(ledger_path.exists())
            self._assert_no_broker_writes()

    # ── Preservation & RED: armed tick real replay-only proof fixture ────

    @staticmethod
    def _stage_real_replay_proof(directory: Path):
        """Write genuine state, journal proof, and exit ledger for replay-only recovery."""
        active_trade = {
            "order_id": "entry-1",
            "security_id": "23",
            "exchange_segment": "NSE_EQ",
            "entry_time": "2026-11-23T10:00:00+05:30",
            "weapon": "EQUITY",
            "direction": "LONG",
            "symbol": "TEST-EQ",
            "quantity": 5,
            "entry_price": 100.0,
            "flatten_pending": True,
            "flatten_reason": "STOP_LOSS_HIT",
        }
        identity = [
            "entry-1", "23", "NSE_EQ", "2026-11-23T10:00:00+05:30", "EQUITY", "LONG",
        ]
        instrument = ["23", "NSE_EQ", "INTRADAY"]
        entry_exec = {
            "id": "entry-1",
            "side": "BUY",
            "instrument": instrument,
            "status": "TRADED",
            "quantity": 5,
            "price": 100.0,
            "broker_charge": 2.0,
        }
        exit_exec = {
            "id": "exit-2",
            "side": "SELL",
            "instrument": instrument,
            "status": "TRADED",
            "quantity": 5,
            "price": 90.0,
            "broker_charge": 3.0,
        }
        epoch = "epoch-proof-1"
        proof = {
            "trade": identity,
            "instrument": instrument,
            "entry": entry_exec,
            "exits": [exit_exec],
            "epoch": epoch,
        }
        journal_row = {
            **active_trade,
            "trade_no": 1,
            "exit_time": "2026-11-23T10:05:00+05:30",
            "exit_reason": "STOP_LOSS_HIT",
            "exit_trigger": "STOP_LOSS_HIT",
            "execution_source": "MARKET_FLATTEN",
            "logged_at": "2026-11-23T10:05:00+05:30",
            "quantity": 5,
            "entry_price": 100.0,
            "exit_price": 90.0,
            "gross_pnl": -50.0,
            "net_pnl": -55.0,
            "pnl_provenance": "broker_actual",
            "actual_broker_charges": 5.0,
            "estimated_roundtrip_charges": 55.0,
            "fills_verified": True,
            "reconciled_with_broker": True,
            "exit_proof": proof,
        }
        ledger = {
            "cycle": None,
            "alerts": {},
            "fills": {},
            "flat_book": None,
            "replay_epoch": epoch,
            "replay_executions": {"entry-1": entry_exec, "exit-2": exit_exec},
        }
        state = {
            "status": "ALIVE",
            "mortality_armed": True,
            "active_trade": active_trade,
            "daily_date": "2026-11-23",
            "daily_consecutive_losses": 1,
            "daily_halted": False,
            "losses": 7,
            "wins": 4,
            "total_trades": 11,
            "realized_pnl_total": 400.0,
            "applied_exit_proofs": [],
        }
        state_path = directory / "survivor_state.json"
        journal_path = directory / "survivor_trades.json"
        ledger_path = directory / "survivor_exits.json"
        state_path.write_text(json.dumps(state), encoding="utf-8")
        journal_path.write_text(json.dumps([journal_row]), encoding="utf-8")
        ledger_path.write_text(json.dumps(ledger), encoding="utf-8")
        return state_path, journal_path, ledger_path, identity, journal_row

    def test_armed_tick_real_proof_replay_persists_flat_and_exits_nonzero_when_broker_unavailable(self):
        os.environ[fixtures.FLAG] = "1"
        os.environ["DHAN_ACCESS_TOKEN"] = SECRET_TOKEN
        with tempfile.TemporaryDirectory(dir=fixtures.APP.parent) as directory:
            stage = Path(directory)
            state_path, journal_path, ledger_path, identity, expected_row = (
                self._stage_real_replay_proof(stage)
            )
            with (
                patch.object(self.engine, "BASE_DIR", str(stage)),
                patch.object(self.engine, "STATE_FILE", str(state_path)),
                patch.object(self.engine, "_STATE_LOCK_FILE", str(stage / "state.lock")),
                patch.object(self.engine, "JOURNAL_FILE", str(journal_path)),
                patch.object(self.engine, "EXIT_LEDGER", ledger_path),
                patch.object(self.engine, "acquire_engine_lock", return_value=9),
                patch.object(self.engine, "release_engine_lock"),
                patch.object(
                    self.engine,
                    "SurvivorDhanClient",
                    side_effect=self.engine.CachedTokenUnavailable("expired token"),
                ) as client_cls,
            ):
                code, out, _ = self._run_engine_cli("tick", "--live")
            self.assertEqual(code, 1, f"expected nonzero exit when broker unavailable after replay; out={out!r}")
            self.assertIn("TICK UNAVAILABLE", out)
            client_cls.assert_called_once()
            persisted = json.loads(state_path.read_text(encoding="utf-8"))
            self.assertIsNone(persisted["active_trade"])
            self.assertEqual(persisted["total_trades"], 12)
            self.assertEqual(persisted["losses"], 8)
            self.assertEqual(persisted["realized_pnl_total"], 345.0)
            self.assertEqual(persisted["actual_realized_pnl_total"], -55.0)
            self.assertEqual(persisted["actual_broker_charges_total"], 5.0)
            self.assertIn(identity, persisted["applied_exit_proofs"])
            self.assertEqual(json.loads(journal_path.read_text(encoding="utf-8")), [expected_row])
            self._assert_no_broker_writes()

    def test_armed_tick_real_proof_replay_exits_zero_without_trading_when_broker_available(self):
        os.environ[fixtures.FLAG] = "1"
        os.environ["DHAN_ACCESS_TOKEN"] = SECRET_TOKEN
        with tempfile.TemporaryDirectory(dir=fixtures.APP.parent) as directory:
            stage = Path(directory)
            state_path, journal_path, ledger_path, identity, expected_row = (
                self._stage_real_replay_proof(stage)
            )
            sdk_instance = self.sdk.dhanhq.return_value
            sdk_instance.reset_mock(side_effect=True, return_value=True)
            sdk_instance.get_positions.return_value = {"status": "success", "data": []}
            sdk_instance.get_order_list.return_value = {"status": "success", "data": []}
            with (
                patch.object(self.engine, "BASE_DIR", str(stage)),
                patch.object(self.engine, "STATE_FILE", str(state_path)),
                patch.object(self.engine, "_STATE_LOCK_FILE", str(stage / "state.lock")),
                patch.object(self.engine, "JOURNAL_FILE", str(journal_path)),
                patch.object(self.engine, "EXIT_LEDGER", ledger_path),
                patch.object(self.engine, "acquire_engine_lock", return_value=9),
                patch.object(self.engine, "release_engine_lock"),
            ):
                code, out, _ = self._run_engine_cli("tick", "--live")
            self.assertEqual(code, 0, f"expected zero exit after replay with valid broker; out={out!r}")
            persisted = json.loads(state_path.read_text(encoding="utf-8"))
            self.assertIsNone(persisted["active_trade"])
            self.assertEqual(persisted["total_trades"], 12)
            self.assertEqual(persisted["losses"], 8)
            self.assertEqual(persisted["realized_pnl_total"], 345.0)
            self.assertEqual(persisted["applied_exit_proofs"], [identity])
            self.assertEqual(json.loads(journal_path.read_text(encoding="utf-8")), [expected_row])
            sdk_instance.get_positions.assert_called_once_with()
            sdk_instance.get_order_list.assert_called_once_with()
            sdk_instance.place_order.assert_not_called()
            sdk_instance.cancel_order.assert_not_called()
            sdk_instance.modify_order.assert_not_called()
            self.renew.assert_not_called()
            self.http.put.assert_not_called()
            self.http.post.assert_not_called()

    def test_verify_broker_available_after_replay_distinguishes_flat_not_flat_and_unavailable(self):
        client = unittest.mock.Mock()

        # Valid flat: empty book and zero-qty + terminal-only orders
        client.dhan.get_positions.return_value = {"status": "success", "data": []}
        client.dhan.get_order_list.return_value = {"status": "success", "data": []}
        self.assertEqual(self.engine._verify_broker_available_after_replay(client), "flat")

        client.dhan.get_positions.return_value = {
            "status": "success",
            "data": [{
                "securityId": "23",
                "exchangeSegment": "NSE_EQ",
                "productType": "INTRADAY",
                "netQty": 0,
            }],
        }
        client.dhan.get_order_list.return_value = {
            "status": "success",
            "data": [{
                "orderId": "done-1",
                "securityId": "23",
                "exchangeSegment": "NSE_EQ",
                "productType": "INTRADAY",
                "transactionType": "SELL",
                "orderType": "MARKET",
                "orderStatus": "TRADED",
                "quantity": 5,
                "filledQty": 5,
            }],
        }
        self.assertEqual(self.engine._verify_broker_available_after_replay(client), "flat")

        # not_flat: nonzero positive or negative exposure
        for qty in (5, -5):
            with self.subTest(not_flat_qty=qty):
                client.dhan.get_positions.reset_mock(side_effect=True, return_value=True)
                client.dhan.get_order_list.reset_mock(side_effect=True, return_value=True)
                client.dhan.get_positions.return_value = {
                    "status": "success",
                    "data": [{
                        "securityId": "23",
                        "exchangeSegment": "NSE_EQ",
                        "productType": "INTRADAY",
                        "netQty": qty,
                    }],
                }
                client.dhan.get_order_list.return_value = {"status": "success", "data": []}
                self.assertEqual(self.engine._verify_broker_available_after_replay(client), "not_flat")

        # not_flat: flat positions but working order present
        client.dhan.get_positions.reset_mock(side_effect=True, return_value=True)
        client.dhan.get_order_list.reset_mock(side_effect=True, return_value=True)
        client.dhan.get_positions.return_value = {"status": "success", "data": []}
        client.dhan.get_order_list.return_value = {
            "status": "success",
            "data": [{
                "orderId": "working-9",
                "securityId": "23",
                "exchangeSegment": "NSE_EQ",
                "productType": "INTRADAY",
                "transactionType": "BUY",
                "orderType": "LIMIT",
                "orderStatus": "PENDING",
                "quantity": 5,
                "filledQty": 0,
            }],
        }
        self.assertEqual(self.engine._verify_broker_available_after_replay(client), "not_flat")

        # unavailable: broker read errors and malformed position/order payloads fail closed
        unavailable_cases = [
            ("positions_exception", {"side_effect": ConnectionError("down")}, {"return_value": {"status": "success", "data": []}}),
            ("positions_failure", {"return_value": {"status": "failure"}}, {"return_value": {"status": "success", "data": []}}),
            ("positions_malformed_row_missing_netqty", {"return_value": {"status": "success", "data": [{"securityId": "23", "exchangeSegment": "NSE_EQ", "productType": "INTRADAY"}]}}, {"return_value": {"status": "success", "data": []}}),
            ("positions_malformed_row_bad_netqty", {"return_value": {"status": "success", "data": [{"securityId": "23", "exchangeSegment": "NSE_EQ", "productType": "INTRADAY", "netQty": "bad"}]}}, {"return_value": {"status": "success", "data": []}}),
            ("positions_malformed_row_non_dict", {"return_value": {"status": "success", "data": ["not-a-dict"]}}, {"return_value": {"status": "success", "data": []}}),
            ("orders_exception", {"return_value": {"status": "success", "data": []}}, {"side_effect": RuntimeError("orders down")}),
            ("orders_malformed_row", {"return_value": {"status": "success", "data": []}}, {"return_value": {"status": "success", "data": [{"bad": "order"}]}}),
        ]
        for label, pos_cfg, ord_cfg in unavailable_cases:
            with self.subTest(unavailable=label):
                client.dhan.get_positions.reset_mock(side_effect=True, return_value=True)
                client.dhan.get_order_list.reset_mock(side_effect=True, return_value=True)
                client.dhan.get_positions.configure_mock(**pos_cfg)
                client.dhan.get_order_list.configure_mock(**ord_cfg)
                self.assertEqual(self.engine._verify_broker_available_after_replay(client), "unavailable")

        # Defense-in-depth: malformed rows returned directly by _safe_get_positions must fail closed,
        # not raise an uncaught comprehension exception.
        for bad_positions in ([{"bad": "row"}], ["not-a-dict"], "not-a-list"):
            with self.subTest(patched_safe_positions=bad_positions):
                with patch.object(self.engine, "_safe_get_positions", return_value=bad_positions):
                    self.assertEqual(self.engine._verify_broker_available_after_replay(client), "unavailable")

    def test_armed_tick_real_proof_replay_cached_token_broker_read_failure_exits_nonzero(self):
        """Valid cached token (>1h to expiry) must still verify broker read-only availability after replay."""
        cases = [
            (
                "positions_exception",
                {"side_effect": ConnectionError("broker disconnected")},
                {"return_value": {"status": "success", "data": []}},
            ),
            (
                "positions_non_success",
                {"return_value": {"status": "failure", "remarks": "service unavailable"}},
                {"return_value": {"status": "success", "data": []}},
            ),
            (
                "positions_malformed_row",
                {
                    "return_value": {
                        "status": "success",
                        "data": [{"securityId": "23", "exchangeSegment": "NSE_EQ", "productType": "INTRADAY"}],
                    }
                },
                {"return_value": {"status": "success", "data": []}},
            ),
            (
                "orders_exception",
                {"return_value": {"status": "success", "data": []}},
                {"side_effect": ConnectionError("orders disconnected")},
            ),
            (
                "orders_non_success",
                {"return_value": {"status": "success", "data": []}},
                {"return_value": {"status": "failure", "remarks": "orders unavailable"}},
            ),
        ]
        for label, pos_cfg, ord_cfg in cases:
            with self.subTest(case=label):
                self.sdk.reset_mock()
                self.renew.reset_mock()
                self.http.reset_mock()
                os.environ[fixtures.FLAG] = "1"
                os.environ["DHAN_ACCESS_TOKEN"] = SECRET_TOKEN
                with tempfile.TemporaryDirectory(dir=fixtures.APP.parent) as directory:
                    stage = Path(directory)
                    state_path, journal_path, ledger_path, identity, expected_row = (
                        self._stage_real_replay_proof(stage)
                    )
                    sdk_instance = self.sdk.dhanhq.return_value
                    sdk_instance.reset_mock(side_effect=True, return_value=True)
                    sdk_instance.get_positions.configure_mock(**pos_cfg)
                    sdk_instance.get_order_list.configure_mock(**ord_cfg)
                    with (
                        patch.object(self.engine, "BASE_DIR", str(stage)),
                        patch.object(self.engine, "STATE_FILE", str(state_path)),
                        patch.object(self.engine, "_STATE_LOCK_FILE", str(stage / "state.lock")),
                        patch.object(self.engine, "JOURNAL_FILE", str(journal_path)),
                        patch.object(self.engine, "EXIT_LEDGER", ledger_path),
                        patch.object(self.engine, "acquire_engine_lock", return_value=9),
                        patch.object(self.engine, "release_engine_lock"),
                        patch.object(self.engine, "send_alert", wraps=self.engine.send_alert) as alert,
                    ):
                        code, out, _ = self._run_engine_cli("tick", "--live")
                    self.assertEqual(
                        code, 1,
                        f"expected exit 1 on {label} after replay with valid cached token; out={out!r}",
                    )
                    self.assertIn("TICK UNAVAILABLE", out)
                    self.assertNotIn("STATE MISMATCH", out)
                    alert.assert_not_called()
                    self.assertNotIn("confirmed flat", out.lower())
                    self.assertNotIn("verified flat", out.lower())
                    persisted = json.loads(state_path.read_text(encoding="utf-8"))
                    self.assertIsNone(persisted["active_trade"])
                    self.assertEqual(persisted["total_trades"], 12)
                    self.assertEqual(persisted["losses"], 8)
                    self.assertEqual(persisted["realized_pnl_total"], 345.0)
                    self.assertEqual(persisted["applied_exit_proofs"], [identity])
                    self.assertEqual(json.loads(journal_path.read_text(encoding="utf-8")), [expected_row])
                    sdk_instance.get_positions.assert_called_once_with()
                    sdk_instance.place_order.assert_not_called()
                    sdk_instance.cancel_order.assert_not_called()
                    sdk_instance.modify_order.assert_not_called()
                    self.renew.assert_not_called()
                    self.http.put.assert_not_called()
                    self.http.post.assert_not_called()

    def test_armed_tick_real_proof_replay_not_flat_reports_state_mismatch_alerts_and_exits_nonzero(self):
        """Successful broker read showing exposure or working orders must alert STATE MISMATCH without writes."""
        cases = [
            (
                "unexpected_open_position",
                {
                    "return_value": {
                        "status": "success",
                        "data": [{
                            "securityId": "23",
                            "exchangeSegment": "NSE_EQ",
                            "productType": "INTRADAY",
                            "netQty": 5,
                        }],
                    }
                },
                {"return_value": {"status": "success", "data": []}},
            ),
            (
                "unexpected_pending_order",
                {"return_value": {"status": "success", "data": []}},
                {
                    "return_value": {
                        "status": "success",
                        "data": [{
                            "orderId": "working-9",
                            "securityId": "23",
                            "exchangeSegment": "NSE_EQ",
                            "productType": "INTRADAY",
                            "transactionType": "BUY",
                            "orderType": "LIMIT",
                            "orderStatus": "PENDING",
                            "quantity": 5,
                            "filledQty": 0,
                        }],
                    }
                },
            ),
        ]
        for label, pos_cfg, ord_cfg in cases:
            with self.subTest(case=label):
                self.sdk.reset_mock()
                self.renew.reset_mock()
                self.http.reset_mock()
                os.environ[fixtures.FLAG] = "1"
                os.environ["DHAN_ACCESS_TOKEN"] = SECRET_TOKEN
                with tempfile.TemporaryDirectory(dir=fixtures.APP.parent) as directory:
                    stage = Path(directory)
                    state_path, journal_path, ledger_path, identity, expected_row = (
                        self._stage_real_replay_proof(stage)
                    )
                    sdk_instance = self.sdk.dhanhq.return_value
                    sdk_instance.reset_mock(side_effect=True, return_value=True)
                    sdk_instance.get_positions.configure_mock(**pos_cfg)
                    sdk_instance.get_order_list.configure_mock(**ord_cfg)
                    with (
                        patch.object(self.engine, "BASE_DIR", str(stage)),
                        patch.object(self.engine, "STATE_FILE", str(state_path)),
                        patch.object(self.engine, "_STATE_LOCK_FILE", str(stage / "state.lock")),
                        patch.object(self.engine, "JOURNAL_FILE", str(journal_path)),
                        patch.object(self.engine, "EXIT_LEDGER", ledger_path),
                        patch.object(self.engine, "acquire_engine_lock", return_value=9),
                        patch.object(self.engine, "release_engine_lock"),
                        patch.object(self.engine, "send_alert", wraps=self.engine.send_alert) as alert,
                    ):
                        code, out, _ = self._run_engine_cli("tick", "--live")
                    self.assertEqual(
                        code, 1,
                        f"expected exit 1 on {label} after replay; out={out!r}",
                    )
                    alert.assert_called_once()
                    alert_msg = alert.call_args.args[0]
                    self.assertIn("STATE MISMATCH", alert_msg)
                    self.assertIn("possible live exposure", alert_msg.lower())
                    self.assertIn("STATE MISMATCH", out)
                    self.assertIn("possible live exposure", out.lower())
                    self.assertNotIn("TICK UNAVAILABLE", out)
                    self.assertNotIn("confirmed flat", out.lower())
                    self.assertNotIn("verified flat", out.lower())
                    persisted = json.loads(state_path.read_text(encoding="utf-8"))
                    self.assertIsNone(persisted["active_trade"])
                    self.assertEqual(persisted["total_trades"], 12)
                    self.assertEqual(persisted["losses"], 8)
                    self.assertEqual(persisted["realized_pnl_total"], 345.0)
                    self.assertEqual(persisted["applied_exit_proofs"], [identity])
                    self.assertEqual(json.loads(journal_path.read_text(encoding="utf-8")), [expected_row])
                    sdk_instance.get_positions.assert_called_once_with()
                    sdk_instance.place_order.assert_not_called()
                    sdk_instance.cancel_order.assert_not_called()
                    sdk_instance.modify_order.assert_not_called()
                    self.renew.assert_not_called()
                    self.http.put.assert_not_called()
                    self.http.post.assert_not_called()

    def test_armed_tick_preserves_entry_protection_alert_on_broker_unavailable(self):
        os.environ[fixtures.FLAG] = "1"
        state = {"status": "ALIVE", "mortality_armed": True, "active_trade": None}
        with tempfile.TemporaryDirectory(dir=fixtures.APP.parent) as directory:
            ledger_path = Path(directory) / "exit.json"
            self.engine.persist_exit_data(
                ledger_path,
                {
                    "cycle": {"id": "cyc-1", "entry_workflow": {"status": "protecting"}},
                    "alerts": {},
                    "fills": {},
                    "flat_book": None,
                },
            )
            with (
                patch.object(self.engine, "BASE_DIR", directory),
                patch.object(self.engine, "EXIT_LEDGER", ledger_path),
                patch.object(self.engine, "_state_transaction", return_value=unittest.mock.MagicMock()),
                patch.object(self.engine, "load_state", return_value=state),
                patch.object(self.engine, "save_state") as save,
                patch.object(self.engine, "acquire_engine_lock", return_value=9),
                patch.object(self.engine, "release_engine_lock"),
                patch.object(self.engine, "protection_alert") as alert,
                patch.object(
                    self.engine,
                    "SurvivorDhanClient",
                    side_effect=self.engine.CachedTokenUnavailable("broker down"),
                ),
            ):
                code, out, _ = self._run_engine_cli("tick", "--live")
            self.assertEqual(code, 1)
            self.assertIn("TICK UNAVAILABLE", out)
            alert.assert_called_once()
            save.assert_not_called()
            self._assert_no_broker_writes()

    # ── RED Behavior 4: status CLI with CachedTokenUnavailable ───────────

    def test_status_cli_broker_unavailable_exits_nonzero_with_no_writes(self):
        for flag in ("0", "1"):
            with self.subTest(flag=flag):
                self.sdk.reset_mock()
                self.renew.reset_mock()
                self.http.reset_mock()
                os.environ[fixtures.FLAG] = flag
                os.environ["DHAN_ACCESS_TOKEN"] = SECRET_TOKEN
                state = {"status": "ALIVE", "mortality_armed": False}
                before = deepcopy(state)
                with (
                    patch.object(self.engine, "load_state", return_value=state),
                    patch.object(self.engine, "save_state") as save,
                    patch.object(
                        self.engine,
                        "SurvivorDhanClient",
                        side_effect=self.engine.CachedTokenUnavailable(
                            "No valid cached Dhan token for this read-only connection."
                        ),
                    ),
                ):
                    code, out, _ = self._run_engine_cli("status")
                self.assertNotEqual(code, 0, f"expected non-zero exit for status (flag={flag}); out={out!r}")
                self.assertIn("STATUS UNAVAILABLE", out)
                save.assert_not_called()
                self.assertEqual(state, before)
                self._assert_no_broker_writes()

    # ── Audit coverage: premarket, reconcile, flatten (manual + EOD), probe, market_preflight

    def test_premarket_cli_broker_unavailable_exits_nonzero_with_no_writes(self):
        for flag, argv in (("0", ("premarket",)), ("1", ("premarket", "--live", "--repair"))):
            with self.subTest(flag=flag, argv=argv):
                self.sdk.reset_mock()
                self.renew.reset_mock()
                self.http.reset_mock()
                os.environ[fixtures.FLAG] = flag
                os.environ["DHAN_ACCESS_TOKEN"] = SECRET_TOKEN
                state = {"status": "ALIVE"}
                before = deepcopy(state)
                with (
                    patch.object(self.engine, "_state_transaction", return_value=unittest.mock.MagicMock()),
                    patch.object(self.engine, "load_state", return_value=state),
                    patch.object(self.engine, "save_state") as save,
                    patch.object(
                        self.engine,
                        "SurvivorDhanClient",
                        side_effect=self.engine.CachedTokenUnavailable("broker down"),
                    ),
                ):
                    code, out, _ = self._run_engine_cli(*argv)
                self.assertEqual(code, 1)
                self.assertIn("PRE-MARKET ACTION REQUIRED", out)
                save.assert_not_called()
                self.assertEqual(state, before)
                self._assert_no_broker_writes()

    def test_reconcile_cli_broker_unavailable_exits_nonzero_with_no_state_writes(self):
        os.environ[fixtures.FLAG] = "0"
        os.environ["DHAN_ACCESS_TOKEN"] = SECRET_TOKEN
        state = {"status": "ALIVE", "active_trade": None}
        before = deepcopy(state)
        with tempfile.TemporaryDirectory(dir=fixtures.APP.parent) as directory:
            with (
                patch.object(self.engine, "BASE_DIR", directory),
                patch.object(self.engine, "_state_transaction", return_value=unittest.mock.MagicMock()),
                patch.object(self.engine, "load_state", return_value=state),
                patch.object(self.engine, "save_state") as save,
                patch.object(self.engine, "persist_exit_data") as persist_exit,
                patch.object(self.engine, "acquire_engine_lock", return_value=9),
                patch.object(self.engine, "release_engine_lock"),
                patch.object(
                    self.engine,
                    "SurvivorDhanClient",
                    side_effect=self.engine.CachedTokenUnavailable("broker down"),
                ),
            ):
                code, out, _ = self._run_engine_cli("reconcile")
            self.assertEqual(code, 1)
            self.assertIn("EOD reconciliation INCOMPLETE", out)
            save.assert_not_called()
            persist_exit.assert_not_called()
            self.assertEqual(state, before)
            self._assert_no_broker_writes()

    def test_flatten_manual_and_scheduled_broker_unavailable_exit_nonzero(self):
        os.environ[fixtures.FLAG] = "1"
        os.environ["DHAN_ACCESS_TOKEN"] = SECRET_TOKEN
        state = {"status": "ALIVE", "active_trade": None}
        with tempfile.TemporaryDirectory(dir=fixtures.APP.parent) as directory:
            with (
                patch.object(self.engine, "BASE_DIR", directory),
                patch.object(self.engine, "_state_transaction", return_value=unittest.mock.MagicMock()),
                patch.object(self.engine, "load_state", return_value=deepcopy(state)),
                patch.object(self.engine, "save_state"),
                patch.object(self.engine, "acquire_engine_lock", return_value=9),
                patch.object(self.engine, "release_engine_lock"),
                patch.object(
                    self.engine,
                    "SurvivorDhanClient",
                    side_effect=self.engine.CachedTokenUnavailable("broker down"),
                ),
            ):
                code, out, _ = self._run_engine_cli("flatten", "--live")
            self.assertEqual(code, 1)
            self.assertIn("Emergency flatten unavailable", out)
            self._assert_no_broker_writes()

        with tempfile.TemporaryDirectory(dir=fixtures.APP.parent) as directory:
            slot_time = datetime(2026, 1, 5, 15, 10, 0, tzinfo=self.engine.IST)
            with (
                patch.object(self.engine, "BASE_DIR", directory),
                patch.object(self.engine, "datetime") as mock_dt,
                patch.object(self.engine, "acquire_engine_lock", return_value=9),
                patch.object(self.engine, "release_engine_lock"),
                patch.object(
                    self.engine,
                    "SurvivorDhanClient",
                    side_effect=self.engine.CachedTokenUnavailable("broker down"),
                ),
            ):
                mock_dt.now.return_value = slot_time
                code, out, _ = self._run_engine_cli("flatten", "--live", "--scheduled")
            self.assertEqual(code, 1)
            self.assertIn("Exposure UNKNOWN", out)
            self._assert_no_broker_writes()

    def test_cloud_probe_broker_unavailable_exits_nonzero_with_no_writes(self):
        os.environ[fixtures.FLAG] = "0"
        os.environ["DHAN_ACCESS_TOKEN"] = SECRET_TOKEN
        probe = fixtures.APP / "cloud_probe.py"
        stdout = io.StringIO()
        stderr = io.StringIO()
        with (
            patch.object(sys, "argv", [str(probe), "--broker"]),
            patch.object(self.token_module.DhanTokenManager, "_load_state", return_value=None),
            redirect_stdout(stdout),
            redirect_stderr(stderr),
        ):
            with self.assertRaises(self.token_module.CachedTokenUnavailable):
                runpy.run_path(str(probe), run_name="__main__")
        self.assertNotIn(SECRET_TOKEN, stdout.getvalue())
        self.assertNotIn(SECRET_TOKEN, stderr.getvalue())
        self._assert_no_broker_writes()

    def test_market_preflight_latest_quote_raises_on_broker_disconnect(self):
        import market_preflight

        broker = Mock()
        broker.quote_data.side_effect = self.token_module.CachedTokenUnavailable("broker down")
        calendar = Mock()
        market_preflight._QUOTE_RATE_LIMITER.reset()
        with (
            tempfile.TemporaryDirectory(prefix="survivor_qrl_") as qrl_dir,
            patch.object(
                market_preflight,
                "QUOTE_RATE_LIMIT_FILE",
                os.path.join(qrl_dir, ".dhan_quote_rate_limit.lock"),
            ),
            patch.object(market_preflight, "QUOTE_MIN_INTERVAL_SECONDS", 0.0),
            self.assertRaises(self.token_module.CachedTokenUnavailable),
        ):
            market_preflight.latest_quote(
                broker, "13", "IDX_I", calendar, lambda: datetime(2026, 1, 5, 10, 0, tzinfo=self.engine.IST)
            )

    # ── Real __main__ entrypoint in-process runpy tests (sandbox-safe) ───

    @staticmethod
    def _build_inprocess_sdk_module(*, sdk_calls, positions_fn=None, orders_fn=None):
        """Build an in-process dhanhq stub module that fails loudly on any write or unexpected call."""
        mod = types.ModuleType("dhanhq")
        if positions_fn is None and orders_fn is None:
            class DhanContext:
                def __init__(self, *a, **kw):
                    raise AssertionError("unexpected DhanContext in offline sandbox")

            class dhanhq:
                def __init__(self, *a, **kw):
                    raise AssertionError("unexpected dhanhq SDK construction in offline sandbox")

                def quote_data(self, *a, **kw):
                    raise AssertionError("unexpected quote_data in offline sandbox")
        else:
            class DhanContext:
                def __init__(self, client_id, token):
                    self.client_id = client_id
                    self.token = token

            class dhanhq:
                def __init__(self, ctx):
                    self.ctx = ctx

                def get_positions(self):
                    sdk_calls.append("get_positions")
                    return positions_fn()

                def get_order_list(self):
                    sdk_calls.append("get_order_list")
                    return orders_fn()

                def place_order(self, *a, **kw):
                    raise AssertionError("place_order forbidden")

                def cancel_order(self, *a, **kw):
                    raise AssertionError("cancel_order forbidden")

                def modify_order(self, *a, **kw):
                    raise AssertionError("modify_order forbidden")

                def quote_data(self, *a, **kw):
                    raise AssertionError("unexpected quote_data in offline sandbox")

        mod.DhanContext = DhanContext
        mod.dhanhq = dhanhq
        return mod

    def _run_sandbox_main_inprocess(
        self,
        argv,
        *,
        live_flag="0",
        stage_replay=False,
        cached_token_valid=False,
        positions_fn=None,
        orders_fn=None,
    ):
        """Execute app/survivor_engine.py as __main__ via runpy in an isolated scratch dir."""
        with tempfile.TemporaryDirectory(dir=fixtures.APP.parent) as tmp:
            root = Path(tmp)
            app_copy = root / "app"
            app_copy.mkdir()
            app_stems = []
            for py_file in fixtures.APP.glob("*.py"):
                shutil.copy2(py_file, app_copy / py_file.name)
                app_stems.append(py_file.stem)

            expiry = (
                datetime.now() + timedelta(hours=2)
                if cached_token_valid
                else datetime.now() - timedelta(hours=2)
            ).isoformat()
            (app_copy / ".dhan_token_state.json").write_text(
                json.dumps({"access_token": SECRET_TOKEN, "expiry": expiry}),
                encoding="utf-8",
            )

            identity = None
            expected_row = None
            if stage_replay:
                _, _, _, identity, expected_row = self._stage_real_replay_proof(app_copy)
            else:
                (app_copy / "survivor_state.json").write_text(
                    json.dumps({
                        "status": "ALIVE",
                        "mortality_armed": live_flag == "1",
                        "active_trade": None,
                    }),
                    encoding="utf-8",
                )

            sdk_calls = []
            dhanhq_mod = self._build_inprocess_sdk_module(
                sdk_calls=sdk_calls,
                positions_fn=positions_fn,
                orders_fn=orders_fn,
            )

            requests_mod = types.ModuleType("requests")

            def _fail_net(*a, **kw):
                raise AssertionError("network call forbidden in offline sandbox")

            requests_mod.get = requests_mod.post = requests_mod.put = requests_mod.delete = requests_mod.request = _fail_net

            pyotp_mod = types.ModuleType("pyotp")

            class _ForbiddenTOTP:
                def __init__(self, *a, **kw):
                    raise AssertionError("TOTP auth forbidden in offline sandbox")

            pyotp_mod.TOTP = _ForbiddenTOTP

            env = {
                fixtures.FLAG: live_flag,
                "DHAN_CLIENT_ID": "sandbox-client",
                "DHAN_ACCESS_TOKEN": SECRET_TOKEN,
            }

            orig_app_abs = os.path.abspath(str(fixtures.APP))
            sandbox_sys_path = [
                str(app_copy),
                *(p for p in sys.path if os.path.abspath(p) != orig_app_abs),
            ]

            stdout = io.StringIO()
            stderr = io.StringIO()
            lock_fd = None
            try:
                if live_flag == "1" and not cached_token_valid:
                    # Hold the renewal flock on a separate open file description so live roles
                    # raise CachedTokenUnavailable deterministically without attempting renewal.
                    lock_path = app_copy / ".dhan_token_state.json.flock"
                    lock_fd = os.open(str(lock_path), os.O_CREAT | os.O_RDWR, 0o600)
                    self.engine._flock_exclusive(lock_fd, nonblocking=True)

                with (
                    patch.dict(os.environ, env, clear=True),
                    patch.object(sys, "path", sandbox_sys_path),
                    patch.object(sys, "argv", [str(app_copy / "survivor_engine.py"), *argv]),
                    patch.dict(sys.modules, {"dhanhq": dhanhq_mod, "requests": requests_mod, "pyotp": pyotp_mod}),
                    redirect_stdout(stdout),
                    redirect_stderr(stderr),
                ):
                    saved_app_modules = {}
                    for stem in app_stems:
                        if stem in sys.modules:
                            saved_app_modules[stem] = sys.modules.pop(stem)
                    try:
                        runpy.run_path(str(app_copy / "survivor_engine.py"), run_name="__main__")
                    except SystemExit as exc:
                        code = exc.code if isinstance(exc.code, int) else (1 if exc.code else 0)
                    else:
                        code = 0
                    finally:
                        for stem in app_stems:
                            sys.modules.pop(stem, None)
                        sys.modules.update(saved_app_modules)
            finally:
                if lock_fd is not None:
                    os.close(lock_fd)

            out, err = stdout.getvalue(), stderr.getvalue()
            self.assertNotIn(SECRET_TOKEN, out)
            self.assertNotIn(SECRET_TOKEN, err)
            persisted_state = json.loads((app_copy / "survivor_state.json").read_text(encoding="utf-8"))
            if expected_row is not None:
                persisted_journal = json.loads((app_copy / "survivor_trades.json").read_text(encoding="utf-8"))
                self.assertEqual(persisted_journal, [expected_row])
            return code, out, err, persisted_state, identity, sdk_calls

    def test_main_entrypoint_inprocess_broker_unavailable_exits_nonzero(self):
        cases = [
            (("status",), "0", "STATUS UNAVAILABLE"),
            (("status",), "1", "STATUS UNAVAILABLE"),
            (("tick", "--quiet"), "0", "TICK UNAVAILABLE"),
            (("tick", "--live", "--quiet"), "0", "TICK UNAVAILABLE"),
            (("tick", "--live", "--quiet"), "1", "TICK UNAVAILABLE"),
            (("premarket",), "0", "PRE-MARKET ACTION REQUIRED"),
            (("reconcile",), "0", "EOD reconciliation INCOMPLETE"),
            (("flatten", "--live"), "1", "Emergency flatten unavailable"),
        ]
        for argv, flag, expected_msg in cases:
            with self.subTest(argv=argv, flag=flag):
                rc, out, err, _, _, _ = self._run_sandbox_main_inprocess(argv, live_flag=flag)
                self.assertNotEqual(rc, 0, f"__main__ {argv} (flag={flag}) returned 0; out={out!r} err={err!r}")
                self.assertIn(expected_msg, out)

    def test_main_entrypoint_inprocess_armed_replay_with_expired_token_persists_flat_and_exits_nonzero(self):
        rc, out, err, persisted, identity, _ = self._run_sandbox_main_inprocess(
            ("tick", "--live"), live_flag="1", stage_replay=True
        )
        self.assertEqual(rc, 1, f"expected __main__ exit 1 after replay with expired token; out={out!r} err={err!r}")
        self.assertIn("TICK UNAVAILABLE", out)
        self.assertIsNone(persisted["active_trade"])
        self.assertEqual(persisted["total_trades"], 12)
        self.assertEqual(persisted["losses"], 8)
        self.assertEqual(persisted["realized_pnl_total"], 345.0)
        self.assertIn(identity, persisted["applied_exit_proofs"])

    def test_main_entrypoint_inprocess_armed_replay_cached_token_sdk_failure_exits_nonzero(self):
        def _fail_positions():
            raise RuntimeError("dhan service disconnected")

        rc, out, err, persisted, identity, sdk_calls = self._run_sandbox_main_inprocess(
            ("tick", "--live"),
            live_flag="1",
            stage_replay=True,
            cached_token_valid=True,
            positions_fn=_fail_positions,
            orders_fn=lambda: {"status": "success", "data": []},
        )
        self.assertEqual(rc, 1, f"expected __main__ exit 1 when SDK read fails; out={out!r} err={err!r}")
        self.assertIn("TICK UNAVAILABLE", out)
        self.assertIsNone(persisted["active_trade"])
        self.assertEqual(persisted["total_trades"], 12)
        self.assertEqual(persisted["losses"], 8)
        self.assertEqual(persisted["realized_pnl_total"], 345.0)
        self.assertEqual(persisted["applied_exit_proofs"], [identity])
        self.assertEqual(sdk_calls, ["get_positions"])

    def test_main_entrypoint_inprocess_armed_replay_cached_token_sdk_success_exits_zero(self):
        rc, out, err, persisted, identity, sdk_calls = self._run_sandbox_main_inprocess(
            ("tick", "--live"),
            live_flag="1",
            stage_replay=True,
            cached_token_valid=True,
            positions_fn=lambda: {"status": "success", "data": []},
            orders_fn=lambda: {"status": "success", "data": []},
        )
        self.assertEqual(rc, 0, f"expected __main__ exit 0 when SDK read verifies flat; out={out!r} err={err!r}")
        self.assertIsNone(persisted["active_trade"])
        self.assertEqual(persisted["total_trades"], 12)
        self.assertEqual(persisted["losses"], 8)
        self.assertEqual(persisted["realized_pnl_total"], 345.0)
        self.assertEqual(persisted["applied_exit_proofs"], [identity])
        self.assertEqual(sdk_calls, ["get_positions", "get_order_list"])

    def test_main_entrypoint_inprocess_armed_replay_cached_token_not_flat_alerts_and_exits_nonzero(self):
        cases = [
            (
                "open_exposure",
                lambda: {
                    "status": "success",
                    "data": [{
                        "securityId": "23",
                        "exchangeSegment": "NSE_EQ",
                        "productType": "INTRADAY",
                        "netQty": 5,
                    }],
                },
                lambda: {"status": "success", "data": []},
                ["get_positions"],
            ),
            (
                "working_order",
                lambda: {"status": "success", "data": []},
                lambda: {
                    "status": "success",
                    "data": [{
                        "orderId": "working-9",
                        "securityId": "23",
                        "exchangeSegment": "NSE_EQ",
                        "productType": "INTRADAY",
                        "transactionType": "BUY",
                        "orderType": "LIMIT",
                        "orderStatus": "PENDING",
                        "quantity": 5,
                        "filledQty": 0,
                    }],
                },
                ["get_positions", "get_order_list"],
            ),
        ]
        for label, pos_fn, ord_fn, expected_calls in cases:
            with self.subTest(case=label):
                rc, out, err, persisted, identity, sdk_calls = self._run_sandbox_main_inprocess(
                    ("tick", "--live"),
                    live_flag="1",
                    stage_replay=True,
                    cached_token_valid=True,
                    positions_fn=pos_fn,
                    orders_fn=ord_fn,
                )
                self.assertEqual(rc, 1, f"expected __main__ exit 1 on {label}; out={out!r} err={err!r}")
                self.assertIn("STATE MISMATCH", out)
                self.assertIn("possible live exposure", out.lower())
                self.assertNotIn("TICK UNAVAILABLE", out)
                self.assertIsNone(persisted["active_trade"])
                self.assertEqual(persisted["total_trades"], 12)
                self.assertEqual(persisted["losses"], 8)
                self.assertEqual(persisted["realized_pnl_total"], 345.0)
                self.assertEqual(persisted["applied_exit_proofs"], [identity])
                self.assertEqual(sdk_calls, expected_calls)

    def test_main_entrypoint_inprocess_armed_replay_cached_token_malformed_position_fails_closed(self):
        rc, out, err, persisted, identity, sdk_calls = self._run_sandbox_main_inprocess(
            ("tick", "--live"),
            live_flag="1",
            stage_replay=True,
            cached_token_valid=True,
            positions_fn=lambda: {
                "status": "success",
                "data": [{"securityId": "23", "exchangeSegment": "NSE_EQ", "productType": "INTRADAY", "netQty": "bad"}],
            },
            orders_fn=lambda: {"status": "success", "data": []},
        )
        self.assertEqual(rc, 1, f"expected __main__ exit 1 on malformed position; out={out!r} err={err!r}")
        self.assertIn("TICK UNAVAILABLE", out)
        self.assertNotIn("STATE MISMATCH", out)
        self.assertEqual(err, "")
        self.assertIsNone(persisted["active_trade"])
        self.assertEqual(persisted["total_trades"], 12)
        self.assertEqual(persisted["losses"], 8)
        self.assertEqual(persisted["realized_pnl_total"], 345.0)
        self.assertEqual(persisted["applied_exit_proofs"], [identity])
        self.assertEqual(sdk_calls, ["get_positions"])

    def test_inprocess_runpy_helper_restores_sys_modules_for_copied_app_modules(self):
        app_stems = sorted(py_file.stem for py_file in fixtures.APP.glob("*.py"))
        before = {stem: sys.modules.get(stem) for stem in app_stems}
        self.assertIsNotNone(before.get("survivor_engine"))
        self.assertIsNotNone(before.get("dhan_broker"))

        rc, out, _, _, _, _ = self._run_sandbox_main_inprocess(("status",), live_flag="0")
        self.assertNotEqual(rc, 0)
        self.assertIn("STATUS UNAVAILABLE", out)

        for stem in app_stems:
            if before[stem] is None:
                self.assertNotIn(stem, sys.modules, f"copied app module {stem!r} leaked into sys.modules")
            else:
                self.assertIs(
                    sys.modules.get(stem),
                    before[stem],
                    f"sys.modules[{stem!r}] was not restored to its original module object",
                )
        self.assertEqual(
            Path(sys.modules["survivor_engine"].__file__).resolve(),
            (fixtures.APP / "survivor_engine.py").resolve(),
        )

    def test_dead_coma_short_circuit_does_not_induce_broker_calls(self):
        os.environ[fixtures.FLAG] = "0"
        state = {"status": "DEAD_COMA", "death_timestamp": "2026-11-23T10:00:00+05:30", "death_reason": "floor"}
        for argv in (("status",), ("tick", "--quiet")):
            with self.subTest(argv=argv):
                self.sdk.reset_mock()
                self.renew.reset_mock()
                self.http.reset_mock()
                with (
                    patch.object(self.engine, "load_state", return_value=deepcopy(state)),
                    patch.object(self.engine, "SurvivorDhanClient") as client_cls,
                ):
                    code, _, _ = self._run_engine_cli(*argv)
                self.assertEqual(code, 0)
                client_cls.assert_not_called()
                self._assert_no_broker_writes()


if __name__ == "__main__":
    unittest.main()
