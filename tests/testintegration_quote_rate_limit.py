"""Portable integration tests for fresh-spawn quote rate-limit subprocess behavior.

Named ``testintegration_*.py`` so:
- Full in-tree discovery (``python -m unittest discover -s tests``) executes them.
- Explicit CI portable integration gate
  (``python -m unittest discover -s tests -p "testintegration_*.py"``)
  executes them directly with zero skips and no network or broker dependency.
- Packaged offline gate (``release/parity.py`` / ``release/offline.py``), which exports and
  discovers ``test_*.py`` under a subprocess-denying sandbox, instead executes the
  equivalent in-process and fork tests in ``tests/test_quote_rate_limit.py`` with zero skips.
"""

import json
import os
from pathlib import Path
import pwd
import shutil
import subprocess
import sys
import tempfile
import unittest

APP = Path(__file__).resolve().parents[1] / "app"


class QuoteRateLimitIntegrationTests(unittest.TestCase):
    def setUp(self):
        self.tmp = self.enterContext(tempfile.TemporaryDirectory(prefix="survivor_qrl_int_"))

    def test_default_lock_path_shared_across_two_checkouts_in_independent_processes(self):
        """Two independent processes importing market_preflight from two distinct checkouts
        with differing HOME/XDG_STATE_HOME must resolve the same canonical UID-based default
        lock path outside both checkouts and pace calls.
        Stubs pwd.getpwuid in child processes to point at a temp canonical home so the real
        host default lock path is never created or modified.
        """
        interval = 0.15
        calls_per_proc = 2
        checkout_a_app = Path(self.tmp) / "checkout_a" / "app"
        checkout_b_app = Path(self.tmp) / "checkout_b" / "app"
        injected_canonical_home = Path(self.tmp) / "injected_canonical_home"
        injected_canonical_home.mkdir(mode=0o700)
        for dest in (checkout_a_app, checkout_b_app):
            dest.mkdir(parents=True)
            for fname in ("market_preflight.py", "eod_ownership.py", "verified_exit.py"):
                shutil.copy2(APP / fname, dest / fname)

        log_path = os.path.join(self.tmp, "two_checkouts.jsonl")
        start_file = os.path.join(self.tmp, "two_checkouts_go.flag")

        child_code = """
import json, os, pwd, sys, time, types
injected_pw_dir = sys.argv[7]
pwd.getpwuid = lambda uid: types.SimpleNamespace(pw_dir=injected_pw_dir)
sys.path.insert(0, sys.argv[1])
import market_preflight

checkout_tag = sys.argv[2]
interval = float(sys.argv[3])
calls = int(sys.argv[4])
log_path = sys.argv[5]
start_file = sys.argv[6]

# Do NOT override QUOTE_RATE_LIMIT_FILE: exercise real default path resolution
resolved_lock = os.path.abspath(market_preflight.QUOTE_RATE_LIMIT_FILE)
market_preflight.QUOTE_MIN_INTERVAL_SECONDS = interval
market_preflight.QUOTE_MAX_WAIT_SECONDS = 5.0

while not os.path.exists(start_file):
    time.sleep(0.005)

def fake_quote():
    ts = time.monotonic()
    with open(log_path, "a", encoding="utf-8") as f:
        f.write(json.dumps({
            "checkout": checkout_tag,
            "pid": os.getpid(),
            "lock_path": resolved_lock,
            "mono": ts,
        }) + "\\n")
        f.flush()
    return {"status": "success"}

for _ in range(calls):
    res = market_preflight.paced_quote_data(fake_quote)
    assert res["status"] == "success"
"""
        base_env = {
            k: v for k, v in os.environ.items()
            if k not in (
                "PYTHONPATH",
                "HOME",
                "XDG_STATE_HOME",
                "SURVIVOR_QUOTE_RATE_LIMIT_FILE",
                "SURVIVOR_QUOTE_RATE_LIMIT_DIR",
            )
        }
        env_a = dict(
            base_env,
            HOME=os.path.join(self.tmp, "env_home_a"),
            XDG_STATE_HOME=os.path.join(self.tmp, "env_xdg_a"),
        )
        env_b = dict(
            base_env,
            HOME=os.path.join(self.tmp, "env_home_b"),
            XDG_STATE_HOME=os.path.join(self.tmp, "env_xdg_b"),
        )

        pa = subprocess.Popen(
            [sys.executable, "-c", child_code, str(checkout_a_app), "A", str(interval),
             str(calls_per_proc), log_path, start_file, str(injected_canonical_home)],
            env=env_a,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )
        pb = subprocess.Popen(
            [sys.executable, "-c", child_code, str(checkout_b_app), "B", str(interval),
             str(calls_per_proc), log_path, start_file, str(injected_canonical_home)],
            env=env_b,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )
        try:
            Path(start_file).write_text("GO", encoding="utf-8")
            out_a, err_a = pa.communicate(timeout=15)
            out_b, err_b = pb.communicate(timeout=15)
            self.assertEqual(pa.returncode, 0, f"Checkout A failed: stdout={out_a} stderr={err_a}")
            self.assertEqual(pb.returncode, 0, f"Checkout B failed: stdout={out_b} stderr={err_b}")
        finally:
            for p in (pa, pb):
                if p.poll() is None:
                    p.kill()
                    p.wait(timeout=2)

        rows = [json.loads(line) for line in Path(log_path).read_text(encoding="utf-8").splitlines() if line.strip()]
        self.assertEqual(len(rows), 2 * calls_per_proc)
        self.assertEqual({r["checkout"] for r in rows}, {"A", "B"})
        self.assertEqual(len({r["pid"] for r in rows}), 2)

        lock_paths = {r["lock_path"] for r in rows}
        self.assertEqual(
            len(lock_paths), 1,
            f"Separate checkouts resolved different default lock paths: {lock_paths}",
        )
        common_lock = next(iter(lock_paths))
        self.assertFalse(
            common_lock.startswith(str(checkout_a_app.parent) + os.sep),
            f"Default lock path still inside checkout A: {common_lock}",
        )
        self.assertFalse(
            common_lock.startswith(str(checkout_b_app.parent) + os.sep),
            f"Default lock path still inside checkout B: {common_lock}",
        )
        self.assertTrue(
            common_lock.startswith(str(injected_canonical_home) + os.sep),
            f"Default lock path escaped injected canonical home: {common_lock}",
        )
        self.assertTrue(os.path.exists(common_lock))

        rows.sort(key=lambda r: r["mono"])
        gaps = [b["mono"] - a["mono"] for a, b in zip(rows, rows[1:])]
        for gap in gaps:
            self.assertGreaterEqual(
                gap, interval - 0.02,
                f"Cross-checkout quote burst violated shared pacing: {gaps}",
            )

    def test_fresh_spawn_bootstrap_installs_class_patch_before_first_quote_and_fails_closed(self):
        """Fresh spawned Python processes (no fork inheritance) with network denied must:
        1) Install class-level _PacedQuoteDescriptor on fake dhanhq during module import
           BEFORE the first direct sdk.quote_data(...) call and pace subsequent calls.
        2) Fail closed with QuoteRateLimitError on unsupported dhanhq SDK shapes.
        3) Import survivor_engine with real installed dhanhq and network denied without
           triggering any network/broker request while patching dhanhq.
        """
        spawn_state_dir = Path(self.tmp) / "spawn_state"
        spawn_state_dir.mkdir(mode=0o700)
        base_env = {
            k: v for k, v in os.environ.items()
            if k not in (
                "PYTHONPATH",
                "XDG_STATE_HOME",
                "SURVIVOR_QUOTE_RATE_LIMIT_FILE",
                "SURVIVOR_QUOTE_RATE_LIMIT_DIR",
            )
        }
        base_env["SURVIVOR_QUOTE_RATE_LIMIT_DIR"] = str(spawn_state_dir)

        # 1. Valid fake dhanhq package on sys.path + network denied BEFORE any import
        valid_sdk_dir = Path(self.tmp) / "fake_valid_sdk"
        (valid_sdk_dir / "dhanhq").mkdir(parents=True)
        (valid_sdk_dir / "dhanhq" / "__init__.py").write_text(
            "import time\n"
            "class MarketFeed:\n"
            "    def quote_data(self, *, securities):\n"
            "        self.calls.append(time.monotonic())\n"
            "        return {'status': 'success', 'securities': securities}\n"
            "class dhanhq(MarketFeed):\n"
            "    def __init__(self, ctx):\n"
            "        self.ctx = ctx\n"
            "        self.calls = []\n",
            encoding="utf-8",
        )

        valid_child = """
import os, socket, sys
def _deny_net(*args, **kwargs):
    raise AssertionError("Network access denied in fresh spawn bootstrap test")
socket.socket.__init__ = _deny_net
socket.socket.connect = _deny_net
socket.create_connection = _deny_net
socket.getaddrinfo = _deny_net

sys.path.insert(0, sys.argv[1])  # fake_valid_sdk
sys.path.insert(1, sys.argv[2])  # app/

import market_preflight
import dhanhq as dhanhq_pkg
from dhanhq import MarketFeed, dhanhq

# Must ALREADY be patched at bootstrap before constructing or calling quote_data
assert type(MarketFeed.__dict__["quote_data"]) is market_preflight._PacedQuoteDescriptor
assert market_preflight.is_quote_rate_limited(dhanhq)
assert os.path.abspath(market_preflight.QUOTE_RATE_LIMIT_FILE).startswith(
    os.path.abspath(os.environ["SURVIVOR_QUOTE_RATE_LIMIT_DIR"]) + os.sep
), f"Lock path escaped explicit test dir override: {market_preflight.QUOTE_RATE_LIMIT_FILE}"

market_preflight.QUOTE_MIN_INTERVAL_SECONDS = 0.15
market_preflight.QUOTE_MAX_WAIT_SECONDS = 5.0

sdk = dhanhq("synthetic-ctx")
assert type(sdk.quote_data) is market_preflight._PacedQuoteCallable
r1 = sdk.quote_data(securities={"NSE_EQ": [23]})
r2 = sdk.quote_data(securities={"NSE_EQ": [23]})
assert r1["status"] == "success" and r2["status"] == "success"
assert len(sdk.calls) == 2
gap = sdk.calls[1] - sdk.calls[0]
assert gap >= 0.13, f"Expected paced gap >= 0.13s, got {gap:.4f}s"
"""
        proc = subprocess.run(
            [sys.executable, "-c", valid_child, str(valid_sdk_dir), str(APP)],
            env=base_env,
            capture_output=True,
            text=True,
            timeout=15,
        )
        self.assertEqual(proc.returncode, 0, f"Fresh spawn valid bootstrap failed:\n{proc.stdout}\n{proc.stderr}")

        # 2. Unsupported fake dhanhq packages must fail closed with QuoteRateLimitError on import
        unsupported_cases = {
            "missing_quote_data": "class dhanhq:\n    pass\n",
            "non_class_dhanhq": "dhanhq = object()\n",
            "non_callable_quote_data": "class dhanhq:\n    quote_data = 42\n",
        }
        unsupported_child = """
import socket, sys
def _deny_net(*args, **kwargs):
    raise AssertionError("Network access denied in fresh spawn bootstrap test")
socket.socket.__init__ = _deny_net
socket.socket.connect = _deny_net
socket.create_connection = _deny_net
socket.getaddrinfo = _deny_net

sys.path.insert(0, sys.argv[1])  # fake unsupported sdk
sys.path.insert(1, sys.argv[2])  # app/

try:
    import market_preflight
except Exception as exc:
    assert type(exc).__name__ == "QuoteRateLimitError", f"Unexpected exception: {type(exc).__name__}: {exc}"
    sys.exit(0)
raise AssertionError("Unsupported dhanhq SDK did not fail closed on bootstrap import")
"""
        for label, sdk_src in unsupported_cases.items():
            bad_dir = Path(self.tmp) / f"fake_bad_sdk_{label}"
            (bad_dir / "dhanhq").mkdir(parents=True)
            (bad_dir / "dhanhq" / "__init__.py").write_text(sdk_src, encoding="utf-8")
            bad_proc = subprocess.run(
                [sys.executable, "-c", unsupported_child, str(bad_dir), str(APP)],
                env=base_env,
                capture_output=True,
                text=True,
                timeout=15,
            )
            self.assertEqual(
                bad_proc.returncode, 0,
                f"Unsupported SDK case {label!r} failed:\n{bad_proc.stdout}\n{bad_proc.stderr}",
            )

        # 3. Fresh spawn importing survivor_engine with real installed dhanhq and network denied
        real_child = """
import socket, sys
def _deny_net(*args, **kwargs):
    raise AssertionError("Network access denied during survivor_engine import")
socket.socket.__init__ = _deny_net
socket.socket.connect = _deny_net
socket.create_connection = _deny_net
socket.getaddrinfo = _deny_net

sys.path.insert(0, sys.argv[1])  # app/

import survivor_engine
import market_preflight
from dhanhq import dhanhq
from dhanhq._market_feed import MarketFeed

assert type(MarketFeed.__dict__["quote_data"]) is market_preflight._PacedQuoteDescriptor
assert market_preflight.is_quote_rate_limited(dhanhq)
assert type(dhanhq.quote_data) is market_preflight._PacedQuoteCallable
"""
        real_proc = subprocess.run(
            [sys.executable, "-c", real_child, str(APP)],
            env=base_env,
            capture_output=True,
            text=True,
            timeout=15,
        )
        self.assertEqual(
            real_proc.returncode, 0,
            f"Fresh spawn survivor_engine bootstrap failed:\n{real_proc.stdout}\n{real_proc.stderr}",
        )

    def test_default_lock_path_ignores_xdg_and_home_env_differences_for_same_uid(self):
        """Two subprocesses under the same UID with different XDG_STATE_HOME and HOME
        (and no explicit quote-limit override) must resolve the exact same canonical
        default lock path without creating or modifying the host default lock.
        """
        expected_home = os.path.abspath(pwd.getpwuid(os.geteuid()).pw_dir)
        expected_default = os.path.join(
            expected_home, ".local", "state", "survivor-bot", ".dhan_quote_rate_limit.lock"
        )
        host_default_existed_before = os.path.exists(expected_default)
        host_default_mtime_before = (
            os.stat(expected_default).st_mtime_ns if host_default_existed_before else None
        )

        home_a = os.path.join(self.tmp, "cron_home_a")
        home_b = os.path.join(self.tmp, "cron_home_b")
        xdg_a = os.path.join(self.tmp, "cron_xdg_a")
        xdg_b = os.path.join(self.tmp, "cron_xdg_b")

        probe_code = """
import json, sys
sys.path.insert(0, sys.argv[1])
import market_preflight
print(json.dumps({
    "module_default": market_preflight.QUOTE_RATE_LIMIT_FILE,
    "fn_default": market_preflight.default_quote_rate_limit_file(),
}))
"""
        clean_base = {
            k: v for k, v in os.environ.items()
            if k not in (
                "PYTHONPATH",
                "HOME",
                "XDG_STATE_HOME",
                "SURVIVOR_QUOTE_RATE_LIMIT_FILE",
                "SURVIVOR_QUOTE_RATE_LIMIT_DIR",
            )
        }
        env_a = dict(clean_base, HOME=home_a, XDG_STATE_HOME=xdg_a)
        env_b = dict(clean_base, HOME=home_b, XDG_STATE_HOME=xdg_b)
        env_unset = dict(clean_base)

        results = []
        for label, env in (("A", env_a), ("B", env_b), ("unset", env_unset)):
            proc = subprocess.run(
                [sys.executable, "-c", probe_code, str(APP)],
                env=env,
                capture_output=True,
                text=True,
                timeout=15,
            )
            self.assertEqual(proc.returncode, 0, f"Probe {label} failed:\n{proc.stdout}\n{proc.stderr}")
            data = json.loads(proc.stdout.strip())
            self.assertEqual(data["module_default"], data["fn_default"])
            results.append((label, data["module_default"]))

        resolved_paths = {path for _, path in results}
        self.assertEqual(
            len(resolved_paths), 1,
            f"Same-UID subprocesses with different HOME/XDG_STATE_HOME diverged: {results}",
        )
        canonical = next(iter(resolved_paths))
        self.assertEqual(canonical, expected_default)
        for bad_prefix in (home_a, home_b, xdg_a, xdg_b):
            self.assertFalse(canonical.startswith(bad_prefix + os.sep))

        # Explicit overrides remain supported for tests/operators and intentionally partition
        override_file_a = os.path.join(self.tmp, "override_a.lock")
        override_dir_b = os.path.join(self.tmp, "override_dir_b")
        env_ov_a = dict(env_a, SURVIVOR_QUOTE_RATE_LIMIT_FILE=override_file_a)
        env_ov_b = dict(env_b, SURVIVOR_QUOTE_RATE_LIMIT_DIR=override_dir_b)
        proc_ov_a = subprocess.run(
            [sys.executable, "-c", probe_code, str(APP)],
            env=env_ov_a, capture_output=True, text=True, timeout=15,
        )
        proc_ov_b = subprocess.run(
            [sys.executable, "-c", probe_code, str(APP)],
            env=env_ov_b, capture_output=True, text=True, timeout=15,
        )
        self.assertEqual(proc_ov_a.returncode, 0, proc_ov_a.stderr)
        self.assertEqual(proc_ov_b.returncode, 0, proc_ov_b.stderr)
        self.assertEqual(json.loads(proc_ov_a.stdout.strip())["module_default"], os.path.abspath(override_file_a))
        self.assertEqual(
            json.loads(proc_ov_b.stdout.strip())["module_default"],
            os.path.join(os.path.abspath(override_dir_b), ".dhan_quote_rate_limit.lock"),
        )

        # Ensure actual host default lock was never created or modified
        self.assertEqual(os.path.exists(expected_default), host_default_existed_before)
        if host_default_existed_before:
            self.assertEqual(os.stat(expected_default).st_mtime_ns, host_default_mtime_before)


if __name__ == "__main__":
    unittest.main()
