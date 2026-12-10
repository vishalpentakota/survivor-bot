"""Portable integration tests for real __main__ subprocesses and repo shell stubs (GH #49).

Named ``testintegration_*.py`` so:
- Full in-tree discovery (``python -m unittest discover -s tests``) executes them.
- Explicit CI portable integration gate
  (``python -m unittest discover -s tests -p "testintegration_*.py"``)
  executes them directly with zero skips and no host filesystem or network dependency.
- Packaged offline gate (``release/parity.py`` / ``release/offline.py``), which exports and
  discovers ``test_*.py`` under a process-denying and scratch-confined sandbox, instead
  executes the equivalent in-process ``runpy`` ``__main__`` suite in
  ``tests/test_broker_unavailable_exit_status.py`` with zero skips.
- Host-specific wrapper checks live separately in
  ``tests/hostcheck_broker_unavailable_exit_status.py`` and are invoked explicitly only
  on the deployment host.
"""
from datetime import datetime, timedelta
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import unittest

import test_broker_unavailable_exit_status as unit_tests
import test_write_safety as fixtures

SECRET_TOKEN = unit_tests.SECRET_TOKEN


class BrokerUnavailableIntegrationTests(unittest.TestCase):
    setUp = fixtures.WriteSafetyTests.setUp

    # ── Real __main__ entrypoint sandbox subprocess tests ────────────────

    def _run_sandbox_main_subprocess(
        self,
        argv,
        *,
        live_flag="0",
        stage_replay=False,
        cached_token_valid=False,
        sdk_stub_source=None,
    ):
        """Execute app/survivor_engine.py as __main__ in an isolated temp dir with stubbed broker/network."""
        with tempfile.TemporaryDirectory(dir=fixtures.APP.parent) as tmp:
            root = Path(tmp)
            app_copy = root / "app"
            stubs = root / "stubs"
            app_copy.mkdir()
            stubs.mkdir()
            for py_file in fixtures.APP.glob("*.py"):
                shutil.copy2(py_file, app_copy / py_file.name)

            # Stub broker SDK and HTTP/OTP libraries so any real auth/network attempt fails loudly.
            default_sdk_stub = (
                "class DhanContext:\n"
                "    def __init__(self, *a, **kw):\n"
                "        raise AssertionError('unexpected DhanContext in offline sandbox')\n"
                "class dhanhq:\n"
                "    def __init__(self, *a, **kw):\n"
                "        raise AssertionError('unexpected dhanhq SDK construction in offline sandbox')\n"
            )
            (stubs / "dhanhq.py").write_text(
                sdk_stub_source if sdk_stub_source is not None else default_sdk_stub,
                encoding="utf-8",
            )
            (stubs / "requests.py").write_text(
                "def _fail(*a, **kw):\n"
                "    raise AssertionError('network call forbidden in offline sandbox')\n"
                "get = post = put = delete = request = _fail\n",
                encoding="utf-8",
            )
            (stubs / "pyotp.py").write_text(
                "class TOTP:\n"
                "    def __init__(self, *a, **kw):\n"
                "        raise AssertionError('TOTP auth forbidden in offline sandbox')\n",
                encoding="utf-8",
            )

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
            if stage_replay:
                _, _, _, identity, _ = unit_tests.BrokerUnavailableExitStatusTests._stage_real_replay_proof(app_copy)
            else:
                (app_copy / "survivor_state.json").write_text(
                    json.dumps({
                        "status": "ALIVE",
                        "mortality_armed": live_flag == "1",
                        "active_trade": None,
                    }),
                    encoding="utf-8",
                )

            sdk_log_path = root / "sdk_calls.json"
            env = {
                "PATH": os.environ.get("PATH", ""),
                "PYTHONPATH": str(stubs),
                fixtures.FLAG: live_flag,
                "DHAN_CLIENT_ID": "sandbox-client",
                "DHAN_ACCESS_TOKEN": SECRET_TOKEN,
                "SANDBOX_SDK_LOG": str(sdk_log_path),
            }
            lock_fd = None
            try:
                if live_flag == "1" and not cached_token_valid:
                    # Hold the renewal flock so live roles raise CachedTokenUnavailable deterministically
                    # without attempting any network/credential renewal.
                    lock_path = app_copy / ".dhan_token_state.json.flock"
                    lock_fd = os.open(str(lock_path), os.O_CREAT | os.O_RDWR, 0o600)
                    self.engine._flock_exclusive(lock_fd, nonblocking=True)
                proc = subprocess.run(
                    [sys.executable, str(app_copy / "survivor_engine.py"), *argv],
                    cwd=str(root),
                    env=env,
                    capture_output=True,
                    text=True,
                    timeout=30,
                )
            finally:
                if lock_fd is not None:
                    os.close(lock_fd)
            self.assertNotIn(SECRET_TOKEN, proc.stdout)
            self.assertNotIn(SECRET_TOKEN, proc.stderr)
            persisted_state = json.loads((app_copy / "survivor_state.json").read_text(encoding="utf-8"))
            sdk_calls = json.loads(sdk_log_path.read_text(encoding="utf-8")) if sdk_log_path.exists() else []
            return proc.returncode, proc.stdout, proc.stderr, persisted_state, identity, sdk_calls

    def test_main_entrypoint_subprocess_broker_unavailable_exits_nonzero(self):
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
                rc, out, err, _, _, _ = self._run_sandbox_main_subprocess(argv, live_flag=flag)
                self.assertNotEqual(rc, 0, f"__main__ {argv} (flag={flag}) returned 0; out={out!r} err={err!r}")
                self.assertIn(expected_msg, out)

    def test_main_entrypoint_subprocess_armed_replay_with_expired_token_persists_flat_and_exits_nonzero(self):
        rc, out, err, persisted, identity, _ = self._run_sandbox_main_subprocess(
            ("tick", "--live"), live_flag="1", stage_replay=True
        )
        self.assertEqual(rc, 1, f"expected __main__ exit 1 after replay with expired token; out={out!r} err={err!r}")
        self.assertIn("TICK UNAVAILABLE", out)
        self.assertIsNone(persisted["active_trade"])
        self.assertEqual(persisted["total_trades"], 12)
        self.assertEqual(persisted["losses"], 8)
        self.assertEqual(persisted["realized_pnl_total"], 345.0)
        self.assertIn(identity, persisted["applied_exit_proofs"])

    @staticmethod
    def _build_cached_token_sdk_stub(*, positions_body: str, orders_body: str) -> str:
        return (
            "import json, os\n"
            "def _log(name):\n"
            "    path = os.environ['SANDBOX_SDK_LOG']\n"
            "    data = json.loads(open(path).read()) if os.path.exists(path) else []\n"
            "    data.append(name)\n"
            "    open(path, 'w').write(json.dumps(data))\n"
            "class DhanContext:\n"
            "    def __init__(self, client_id, token):\n"
            "        self.client_id = client_id\n"
            "        self.token = token\n"
            "class dhanhq:\n"
            "    def __init__(self, ctx):\n"
            "        self.ctx = ctx\n"
            "    def get_positions(self):\n"
            "        _log('get_positions')\n"
            f"        {positions_body}\n"
            "    def get_order_list(self):\n"
            "        _log('get_order_list')\n"
            f"        {orders_body}\n"
            "    def place_order(self, *a, **kw):\n"
            "        raise AssertionError('place_order forbidden')\n"
            "    def cancel_order(self, *a, **kw):\n"
            "        raise AssertionError('cancel_order forbidden')\n"
            "    def modify_order(self, *a, **kw):\n"
            "        raise AssertionError('modify_order forbidden')\n"
        )

    def test_main_entrypoint_subprocess_armed_replay_cached_token_sdk_failure_exits_nonzero(self):
        sdk_stub = self._build_cached_token_sdk_stub(
            positions_body="raise RuntimeError('dhan service disconnected')",
            orders_body="return {'status': 'success', 'data': []}",
        )
        rc, out, err, persisted, identity, sdk_calls = self._run_sandbox_main_subprocess(
            ("tick", "--live"),
            live_flag="1",
            stage_replay=True,
            cached_token_valid=True,
            sdk_stub_source=sdk_stub,
        )
        self.assertEqual(rc, 1, f"expected __main__ exit 1 when SDK read fails; out={out!r} err={err!r}")
        self.assertIn("TICK UNAVAILABLE", out)
        self.assertIsNone(persisted["active_trade"])
        self.assertEqual(persisted["total_trades"], 12)
        self.assertEqual(persisted["losses"], 8)
        self.assertEqual(persisted["realized_pnl_total"], 345.0)
        self.assertEqual(persisted["applied_exit_proofs"], [identity])
        self.assertEqual(sdk_calls, ["get_positions"])

    def test_main_entrypoint_subprocess_armed_replay_cached_token_sdk_success_exits_zero(self):
        sdk_stub = self._build_cached_token_sdk_stub(
            positions_body="return {'status': 'success', 'data': []}",
            orders_body="return {'status': 'success', 'data': []}",
        )
        rc, out, err, persisted, identity, sdk_calls = self._run_sandbox_main_subprocess(
            ("tick", "--live"),
            live_flag="1",
            stage_replay=True,
            cached_token_valid=True,
            sdk_stub_source=sdk_stub,
        )
        self.assertEqual(rc, 0, f"expected __main__ exit 0 when SDK read verifies flat; out={out!r} err={err!r}")
        self.assertIsNone(persisted["active_trade"])
        self.assertEqual(persisted["total_trades"], 12)
        self.assertEqual(persisted["losses"], 8)
        self.assertEqual(persisted["realized_pnl_total"], 345.0)
        self.assertEqual(persisted["applied_exit_proofs"], [identity])
        self.assertEqual(sdk_calls, ["get_positions", "get_order_list"])

    def test_main_entrypoint_subprocess_armed_replay_cached_token_not_flat_alerts_and_exits_nonzero(self):
        cases = [
            (
                "open_exposure",
                "return {'status': 'success', 'data': [{'securityId': '23', 'exchangeSegment': 'NSE_EQ', 'productType': 'INTRADAY', 'netQty': 5}]}",
                "return {'status': 'success', 'data': []}",
                ["get_positions"],
            ),
            (
                "working_order",
                "return {'status': 'success', 'data': []}",
                "return {'status': 'success', 'data': [{'orderId': 'working-9', 'securityId': '23', 'exchangeSegment': 'NSE_EQ', 'productType': 'INTRADAY', 'transactionType': 'BUY', 'orderType': 'LIMIT', 'orderStatus': 'PENDING', 'quantity': 5, 'filledQty': 0}]}",
                ["get_positions", "get_order_list"],
            ),
        ]
        for label, pos_body, ord_body, expected_calls in cases:
            with self.subTest(case=label):
                sdk_stub = self._build_cached_token_sdk_stub(
                    positions_body=pos_body,
                    orders_body=ord_body,
                )
                rc, out, err, persisted, identity, sdk_calls = self._run_sandbox_main_subprocess(
                    ("tick", "--live"),
                    live_flag="1",
                    stage_replay=True,
                    cached_token_valid=True,
                    sdk_stub_source=sdk_stub,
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

    def test_main_entrypoint_subprocess_armed_replay_cached_token_malformed_position_fails_closed(self):
        sdk_stub = self._build_cached_token_sdk_stub(
            positions_body="return {'status': 'success', 'data': [{'securityId': '23', 'exchangeSegment': 'NSE_EQ', 'productType': 'INTRADAY', 'netQty': 'bad'}]}",
            orders_body="return {'status': 'success', 'data': []}",
        )
        rc, out, err, persisted, identity, sdk_calls = self._run_sandbox_main_subprocess(
            ("tick", "--live"),
            live_flag="1",
            stage_replay=True,
            cached_token_valid=True,
            sdk_stub_source=sdk_stub,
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

    # ── Wrapper propagation tests (portable repo stubs only; host wrappers in hostcheck_*.py)

    def test_repo_shell_wrapper_stubs_propagate_nonzero_exit_in_isolated_target(self):
        scripts_dir = fixtures.APP.parent / "scripts"
        for name in (
            "survivor_tick.sh",
            "survivor_premarket.sh",
            "survivor_reconcile.sh",
            "survivor_probe.sh",
            "survivor_eod.sh",
        ):
            original = (scripts_dir / name).read_text(encoding="utf-8")
            with self.subTest(script=name):
                self.assertIn('exec bash "$TARGET" "$@"', original)
                self.assertNotIn("|| true", original)
                self.assertNotIn("exit 0", original)
                with tempfile.TemporaryDirectory(dir=fixtures.APP.parent) as tmp:
                    root = Path(tmp)
                    fake_target = root / "fake_target.sh"
                    fake_target.write_text("#!/usr/bin/env bash\necho \"args:$*\"\nexit 42\n", encoding="utf-8")
                    fake_target.chmod(0o755)
                    stub_copy = root / name
                    env = {
                        "PATH": os.environ.get("PATH", "/usr/bin:/bin"),
                        "SURVIVOR_TICK_HEARTBEAT_URL_FILE": "",
                    }
                    default_target = f"/opt/data/Projects/Survivor-bot/scripts/{name}"
                    literal_assign = f'TARGET="{default_target}"'
                    env_override_assign = f'TARGET="${{SURVIVOR_TICK_TARGET:-{default_target}}}"'
                    if literal_assign in original:
                        rewritten = original.replace(literal_assign, f'TARGET="{fake_target}"', 1)
                        self.assertNotEqual(rewritten, original)
                        stub_copy.write_text(rewritten, encoding="utf-8")
                        stub_copy.chmod(0o755)
                        proc = subprocess.run(
                            ["bash", str(stub_copy), "--probe-arg"],
                            env=env,
                            capture_output=True,
                            text=True,
                            timeout=10,
                        )
                        self.assertEqual(proc.returncode, 42)
                        self.assertIn("args:--probe-arg", proc.stdout)
                    elif env_override_assign in original:
                        # 1. Real unmodified wrapper with env override (exact real wrapper semantics)
                        proc_env = subprocess.run(
                            ["bash", str(scripts_dir / name), "--probe-arg"],
                            env={**env, "SURVIVOR_TICK_TARGET": str(fake_target)},
                            capture_output=True,
                            text=True,
                            timeout=10,
                        )
                        self.assertEqual(proc_env.returncode, 42)
                        self.assertIn("args:--probe-arg", proc_env.stdout)
                        # 2. Default-target fallback path with SURVIVOR_TICK_TARGET unset
                        rewritten = original.replace(
                            env_override_assign,
                            f'TARGET="${{SURVIVOR_TICK_TARGET:-{fake_target}}}"',
                            1,
                        )
                        self.assertNotEqual(rewritten, original)
                        stub_copy.write_text(rewritten, encoding="utf-8")
                        stub_copy.chmod(0o755)
                        proc_default = subprocess.run(
                            ["bash", str(stub_copy), "--probe-arg"],
                            env=env,
                            capture_output=True,
                            text=True,
                            timeout=10,
                        )
                        self.assertEqual(proc_default.returncode, 42)
                        self.assertIn("args:--probe-arg", proc_default.stdout)
                    else:
                        self.fail(f"Unexpected TARGET assignment format in {name}")


if __name__ == "__main__":
    unittest.main()
