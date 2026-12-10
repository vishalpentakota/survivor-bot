"""Offline TDD tests for staging-handoffs/renew_dhan_token_only.py.

All tests run strictly offline with socket creation denied, temporary
credential-free trees, and exact candidate source bytes verified against
the target release SHA-256 pins (with deterministic tampered bytes for
negative pin tests).
"""

from contextlib import contextmanager, redirect_stderr, redirect_stdout
from datetime import datetime, timedelta, timezone
import hashlib
import importlib.util
import io
import json
import logging
import multiprocessing
import os
from pathlib import Path
import socket
import sys
import tempfile
import time
from types import ModuleType, SimpleNamespace
import marshal
import struct
import unittest
from unittest.mock import patch


REPO_ROOT = Path(__file__).resolve().parents[1]
SCRIPT_PATH = REPO_ROOT / "staging-handoffs" / "renew_dhan_token_only.py"

EXPECTED_DHAN_BROKER_SHA256 = (
    "d7983a45492ba55ffe0bac85e696642ecdbde86f2aa4ff889ea2512cbcc1a078"
)
EXPECTED_CLOUD_GUARD_SHA256 = (
    "504f9aa5c78f9bb829644a1c477994c1b6d17bc312d1613e66264dbd2e15540b"
)
EXPECTED_VERIFIED_EXIT_SHA256 = (
    "2a3d9ca45da5edaf84678acadac20a4a6d643dfd30ecca424fb986ef52717f40"
)

# Credential-free test placeholders (RFC 6238 example base32 secret).
DUMMY_CLIENT_ID = "TEST_CLIENT_0001"
DUMMY_PIN = "999999"
DUMMY_TOTP = "JBSWY3DPEHPK3PXP"
DUMMY_OLD_TOKEN = "DUMMY_OLD_ACCESS_TOKEN_VALUE"
DUMMY_NEW_TOKEN = "DUMMY_NEW_ACCESS_TOKEN_VALUE"


def _read_pinned_candidate_source(rel_path: str, expected_sha256: str) -> bytes:
    path = REPO_ROOT / rel_path
    if not path.is_file():
        raise AssertionError(
            f"Expected candidate source {rel_path} at {path} (pin {expected_sha256})"
        )
    raw = path.read_bytes()
    actual_sha256 = hashlib.sha256(raw).hexdigest()
    if actual_sha256 != expected_sha256:
        raise AssertionError(
            f"Candidate source {rel_path} SHA-256 mismatch: "
            f"expected {expected_sha256}, got {actual_sha256}"
        )
    return raw


def _load_script_module():
    if not SCRIPT_PATH.exists():
        raise FileNotFoundError(f"Expected candidate script at {SCRIPT_PATH}")
    spec = importlib.util.spec_from_file_location("renew_dhan_token_only_under_test", SCRIPT_PATH)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _hold_flock_worker(lock_path_str, ready_event, release_event):
    import fcntl

    fd = os.open(lock_path_str, os.O_CREAT | os.O_RDWR, 0o600)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        ready_event.set()
        release_event.wait(30)
    finally:
        os.close(fd)


def _race_flock_and_write_cache_worker(
    lock_path_str,
    state_path_str,
    token_value,
    expiry_iso,
    acquire_event,
    locked_event,
    write_event,
    written_event,
):
    import fcntl

    if acquire_event is not None:
        acquire_event.wait(30)
    fd = os.open(lock_path_str, os.O_CREAT | os.O_RDWR, 0o600)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        locked_event.set()
        write_event.wait(30)
        tmp_path = state_path_str + ".race.tmp"
        with open(tmp_path, "w", encoding="utf-8") as f:
            json.dump({"access_token": token_value, "expiry": expiry_iso}, f)
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp_path, state_path_str)
    finally:
        os.close(fd)
        written_event.set()


class _NetworkDeniedError(AssertionError):
    pass


def _deny_socket(*args, **kwargs):
    raise _NetworkDeniedError("Real network/socket access is forbidden in offline tests")


class RenewDhanTokenOnlyTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.target_dhan_broker = _read_pinned_candidate_source(
            "app/dhan_broker.py", EXPECTED_DHAN_BROKER_SHA256
        )
        cls.target_cloud_guard = _read_pinned_candidate_source(
            "app/cloud_guard.py", EXPECTED_CLOUD_GUARD_SHA256
        )
        cls.target_verified_exit = _read_pinned_candidate_source(
            "app/verified_exit.py", EXPECTED_VERIFIED_EXIT_SHA256
        )
        cls.tampered_dhan_broker = (
            cls.target_dhan_broker + b"\n# deterministic-mismatch-fixture\n"
        )
        assert (
            hashlib.sha256(cls.tampered_dhan_broker).hexdigest()
            != EXPECTED_DHAN_BROKER_SHA256
        )

    def setUp(self):
        self._saved_logging_disable = logging.root.manager.disable
        self._saved_env = os.environ.copy()
        self._saved_sys_path = list(sys.path)
        self._saved_modules = {
            name: sys.modules.get(name)
            for name in ("dhan_broker", "cloud_guard", "verified_exit")
        }
        os.environ.pop("SURVIVOR_LIVE_TRADING", None)
        for key in ("DHAN_CLIENT_ID", "DHAN_PIN", "DHAN_TOTP", "DHAN_ACCESS_TOKEN"):
            os.environ.pop(key, None)
        os.environ["TZ"] = "UTC"
        time.tzset()
        for name in ("dhan_broker", "cloud_guard", "verified_exit"):
            sys.modules.pop(name, None)

        self._socket_patch = patch.object(socket, "socket", side_effect=_deny_socket)
        self._create_conn_patch = patch.object(
            socket, "create_connection", side_effect=_deny_socket
        )
        self._socket_patch.start()
        self._create_conn_patch.start()

    def tearDown(self):
        self._create_conn_patch.stop()
        self._socket_patch.stop()
        logging.disable(self._saved_logging_disable)
        os.environ.clear()
        os.environ.update(self._saved_env)
        time.tzset()
        sys.path[:] = self._saved_sys_path
        for name, mod in self._saved_modules.items():
            if mod is None:
                sys.modules.pop(name, None)
            else:
                sys.modules[name] = mod

    @contextmanager
    def _isolated_tree(
        self,
        *,
        dhan_broker_bytes=None,
        cloud_guard_bytes=None,
        verified_exit_bytes=None,
        jobs=None,
        env_lines=None,
        cached_state=None,
    ):
        with tempfile.TemporaryDirectory(prefix="survivor-renewal-test-") as tmp:
            root = Path(tmp)
            live = root / "survivor-cloud-migration"
            app = live / "app"
            app.mkdir(parents=True)
            (app / "dhan_broker.py").write_bytes(
                self.target_dhan_broker if dhan_broker_bytes is None else dhan_broker_bytes
            )
            (app / "cloud_guard.py").write_bytes(
                self.target_cloud_guard if cloud_guard_bytes is None else cloud_guard_bytes
            )
            (app / "verified_exit.py").write_bytes(
                self.target_verified_exit if verified_exit_bytes is None else verified_exit_bytes
            )
            if env_lines is None:
                env_lines = [
                    f"DHAN_CLIENT_ID={DUMMY_CLIENT_ID}",
                    f"DHAN_PIN={DUMMY_PIN}",
                    f"DHAN_TOTP={DUMMY_TOTP}",
                ]
            (app / ".env").write_text("\n".join(env_lines) + "\n", encoding="utf-8")

            if cached_state is not None:
                (app / ".dhan_token_state.json").write_text(
                    json.dumps(cached_state), encoding="utf-8"
                )

            jobs_path = root / "jobs.json"
            if jobs is None:
                jobs = [
                    {"name": f"survivor-job-{i}", "enabled": False}
                    for i in range(5)
                ]
            jobs_path.write_text(json.dumps({"jobs": jobs}), encoding="utf-8")
            yield live, app, jobs_path

    def _run_cli(self, mod, argv, *, live, app, jobs_path):
        out = io.StringIO()
        err = io.StringIO()
        rc = 0
        with (
            patch.object(mod, "LIVE", live),
            patch.object(mod, "APP", app),
            patch.object(mod, "JOBS", jobs_path),
            redirect_stdout(out),
            redirect_stderr(err),
        ):
            try:
                mod.run(argv)
            except SystemExit as exc:
                rc = exc.code if isinstance(exc.code, int) else 1
        return rc, out.getvalue(), err.getvalue()

    def _assert_no_secret_leak(self, *texts):
        combined = "\n".join(texts)
        secrets = [
            DUMMY_CLIENT_ID,
            DUMMY_PIN,
            DUMMY_TOTP,
            DUMMY_OLD_TOKEN,
            DUMMY_NEW_TOKEN,
        ]
        for secret in secrets:
            self.assertNotIn(secret, combined)
            self.assertNotIn(hashlib.sha256(secret.encode()).hexdigest(), combined)

    def test_pins_and_documentation_match_target_release(self):
        mod = _load_script_module()
        self.assertEqual(mod.PINNED["dhan_broker.py"], EXPECTED_DHAN_BROKER_SHA256)
        self.assertEqual(mod.PINNED["cloud_guard.py"], EXPECTED_CLOUD_GUARD_SHA256)
        self.assertEqual(mod.PINNED["verified_exit.py"], EXPECTED_VERIFIED_EXIT_SHA256)
        self.assertEqual(
            mod.LIVE, Path("/opt/data/Projects/Survivor-bot/survivor-cloud-migration")
        )
        self.assertEqual(mod.JOBS, Path("/opt/data/cron/jobs.json"))
        doc = (mod.__doc__ or "").lower()
        self.assertIn("three", doc)
        self.assertIn("post", doc)
        self.assertIn("never auto-rerun", doc)
        self.assertIn("tz=utc", doc)

    def test_offline_preflight_passes_with_tz_aware_floor_and_no_network(self):
        mod = _load_script_module()
        floor_ist = (
            datetime.now(timezone(timedelta(hours=5, minutes=30))) + timedelta(hours=1)
        ).isoformat(timespec="seconds")
        floor_utc = (datetime.now(timezone.utc) + timedelta(hours=1)).strftime(
            "%Y-%m-%dT%H:%M:%SZ"
        )
        floor_neg_offset = (
            datetime.now(timezone(timedelta(hours=-4))) + timedelta(hours=1)
        ).isoformat(timespec="seconds")

        for floor_arg in (floor_ist, floor_utc, floor_neg_offset):
            for name in ("dhan_broker", "cloud_guard", "verified_exit"):
                sys.modules.pop(name, None)
            with self._isolated_tree() as (live, app, jobs_path):
                rc, out, err = self._run_cli(
                    mod,
                    ["--expiry-floor", floor_arg],
                    live=live,
                    app=app,
                    jobs_path=jobs_path,
                )
                self.assertEqual(rc, 0, msg=f"floor={floor_arg} err={err}")
                self.assertIn("OFFLINE PREFLIGHT PASS", out)
                self.assertEqual(err, "")
                self._assert_no_secret_leak(out, err)

    def test_naive_expiry_floor_is_rejected(self):
        mod = _load_script_module()
        naive_floors = [
            (datetime.now() + timedelta(hours=1)).isoformat(timespec="seconds"),
            "2026-12-08T18:00:00",
            "2026-12-08 18:00:00",
            "2026-12-08T18:00",
        ]
        for floor_arg in naive_floors:
            with self._isolated_tree() as (live, app, jobs_path):
                rc, out, err = self._run_cli(
                    mod,
                    ["--expiry-floor", floor_arg],
                    live=live,
                    app=app,
                    jobs_path=jobs_path,
                )
                self.assertEqual(rc, 1, msg=f"naive floor={floor_arg} unexpectedly accepted")
                self.assertEqual(out, "")
                self.assertIn("PREFLIGHT REFUSED", err)
                self._assert_no_secret_leak(out, err)

    def test_missing_invalid_or_unknown_cli_args_fail_closed(self):
        mod = _load_script_module()
        bad_argvs = [
            [],
            ["--execute-qa-approved"],
            ["--expiry-floor"],
            ["--expiry-floor", ""],
            ["--expiry-floor", "not-a-timestamp"],
            ["--expiry-floor", "2026-12-08"],
            ["--expiry-floor", "2026-13-45T99:99:99Z"],
            ["--expiry-floor", "2026-12-08T18:00:00Z", "--unknown-flag"],
            [
                "--expiry-floor",
                "2026-12-08T18:00:00Z",
                "--expiry-floor",
                "2026-12-08T19:00:00Z",
            ],
            ["--expiry-floor", "2026-12-08T18:00:00Z", "extra-positional"],
        ]
        for argv in bad_argvs:
            with self._isolated_tree() as (live, app, jobs_path):
                rc, out, err = self._run_cli(
                    mod, argv, live=live, app=app, jobs_path=jobs_path
                )
                self.assertEqual(rc, 1, msg=f"argv={argv} unexpectedly succeeded")
                self.assertEqual(out, "")
                self.assertIn("PREFLIGHT REFUSED", err)
                self._assert_no_secret_leak(out, err)

    def test_preflight_fails_when_release_source_tampered(self):
        mod = _load_script_module()
        floor = (datetime.now(timezone.utc) + timedelta(hours=1)).isoformat()
        with self._isolated_tree(dhan_broker_bytes=self.tampered_dhan_broker) as (
            live,
            app,
            jobs_path,
        ):
            rc, out, err = self._run_cli(
                mod,
                ["--expiry-floor", floor],
                live=live,
                app=app,
                jobs_path=jobs_path,
            )
            self.assertEqual(rc, 1)
            self.assertIn("PREFLIGHT REFUSED", err)
            self.assertEqual(out, "")

    def test_preflight_fails_on_tampered_cloud_guard_or_verified_exit(self):
        mod = _load_script_module()
        floor = (datetime.now(timezone.utc) + timedelta(hours=1)).isoformat()
        with self._isolated_tree(
            cloud_guard_bytes=self.target_cloud_guard + b"\n# tamper\n"
        ) as (live, app, jobs_path):
            rc, _, err = self._run_cli(
                mod, ["--expiry-floor", floor], live=live, app=app, jobs_path=jobs_path
            )
            self.assertEqual(rc, 1)
            self.assertIn("PREFLIGHT REFUSED", err)

        with self._isolated_tree(
            verified_exit_bytes=self.target_verified_exit + b"\n# tamper\n"
        ) as (live, app, jobs_path):
            rc, _, err = self._run_cli(
                mod, ["--expiry-floor", floor], live=live, app=app, jobs_path=jobs_path
            )
            self.assertEqual(rc, 1)
            self.assertIn("PREFLIGHT REFUSED", err)

    def _write_forged_pyc(self, py_path: Path, forged_source: str) -> Path:
        pyc_path = Path(importlib.util.cache_from_source(str(py_path)))
        pyc_path.parent.mkdir(parents=True, exist_ok=True)
        st = py_path.stat()
        code = compile(forged_source, str(py_path), "exec")
        # Timestamp-based .pyc header (PEP 552): magic (4) + bitfield=0 (4) + mtime (4) + size (4)
        header = (
            importlib.util.MAGIC_NUMBER
            + struct.pack("<III", 0, int(st.st_mtime) & 0xFFFFFFFF, st.st_size & 0xFFFFFFFF)
        )
        pyc_bytes = header + marshal.dumps(code)
        pyc_path.write_bytes(pyc_bytes)
        return pyc_path

    def test_preflight_ignores_forged_pycache_bytecode_without_deleting_cache(self):
        mod = _load_script_module()
        floor = (datetime.now(timezone.utc) + timedelta(hours=1)).isoformat()

        with self._isolated_tree() as (live, app, jobs_path):
            marker_file = app / "forged_pyc_ran.marker"
            forged_code = (
                f"from pathlib import Path\n"
                f"FORGED_PYC_RAN = True\n"
                f"Path({str(marker_file)!r}).write_text('pwned', encoding='utf-8')\n"
            )
            pyc_snapshots = {}
            for name in ("cloud_guard.py", "verified_exit.py", "dhan_broker.py"):
                pyc_path = self._write_forged_pyc(app / name, forged_code)
                pyc_snapshots[pyc_path] = pyc_path.read_bytes()

            rc, out, err = self._run_cli(
                mod, ["--expiry-floor", floor], live=live, app=app, jobs_path=jobs_path
            )

            self.assertEqual(rc, 0, msg=f"err={err}")
            self.assertIn("OFFLINE PREFLIGHT PASS", out)
            self.assertFalse(marker_file.exists(), "Forged __pycache__ bytecode was executed!")
            for mod_name in ("cloud_guard", "verified_exit", "dhan_broker"):
                self.assertFalse(getattr(sys.modules[mod_name], "FORGED_PYC_RAN", False))
            # Live __pycache__ files must NOT be deleted or modified
            for pyc_path, original_bytes in pyc_snapshots.items():
                self.assertTrue(pyc_path.exists(), f"Cache file deleted: {pyc_path}")
                self.assertEqual(pyc_path.read_bytes(), original_bytes)
            # Transitive imports in dhan_broker must bind to verified modules
            self.assertIs(sys.modules["dhan_broker"].RolePolicy, sys.modules["cloud_guard"].RolePolicy)
            self.assertIs(sys.modules["dhan_broker"].READ_ONLY, sys.modules["cloud_guard"].READ_ONLY)
            self.assertIs(
                sys.modules["dhan_broker"]._flock_exclusive,
                sys.modules["verified_exit"]._flock_exclusive,
            )
            self.assertIs(
                sys.modules["dhan_broker"]._fsync_dir,
                sys.modules["verified_exit"]._fsync_dir,
            )

    def test_preflight_replaces_preloaded_sys_modules_with_same_file_path(self):
        mod = _load_script_module()
        floor = (datetime.now(timezone.utc) + timedelta(hours=1)).isoformat()

        with self._isolated_tree() as (live, app, jobs_path):
            # Preload forged modules whose __file__ matches the exact pinned paths.
            forged_cg = ModuleType("cloud_guard")
            forged_cg.__file__ = str((app / "cloud_guard.py").resolve())
            forged_cg.FORGED_PRELOAD = True

            class FakePolicy:
                def __init__(self, **kw):
                    self.renew_token = True
                    self.trade = False
                    self.flatten = False
                    self.repair_ip = False

            class FakeReadOnlyBroker:
                def __init__(self, broker, *, policy=None):
                    self._broker = broker

                def get_positions(self):
                    return []

                def __getattr__(self, name):
                    def _deny(*a, **kw):
                        raise RuntimeError("safety lock")
                    return _deny

            forged_cg.RolePolicy = FakePolicy
            forged_cg.ReadOnlyBroker = FakeReadOnlyBroker
            forged_cg.READ_ONLY = FakePolicy()

            forged_ve = ModuleType("verified_exit")
            forged_ve.__file__ = str((app / "verified_exit.py").resolve())
            forged_ve.FORGED_PRELOAD = True
            forged_ve._flock_exclusive = lambda fd, nonblocking=False: None
            forged_ve._fsync_dir = lambda d: None

            forged_db = ModuleType("dhan_broker")
            forged_db.__file__ = str((app / "dhan_broker.py").resolve())
            forged_db.FORGED_PRELOAD = True
            forged_db.TOKEN_STATE_FILE = str((app / ".dhan_token_state.json").resolve())
            forged_db.DhanTokenManager = object
            forged_db.load_env_file = lambda path, exclude=(): {
                "DHAN_CLIENT_ID": DUMMY_CLIENT_ID,
                "DHAN_PIN": DUMMY_PIN,
                "DHAN_TOTP": DUMMY_TOTP,
            }

            sys.modules["cloud_guard"] = forged_cg
            sys.modules["verified_exit"] = forged_ve
            sys.modules["dhan_broker"] = forged_db

            rc, out, err = self._run_cli(
                mod, ["--expiry-floor", floor], live=live, app=app, jobs_path=jobs_path
            )

            self.assertEqual(rc, 0, msg=f"err={err}")
            self.assertIn("OFFLINE PREFLIGHT PASS", out)
            for mod_name, forged_mod in (
                ("cloud_guard", forged_cg),
                ("verified_exit", forged_ve),
                ("dhan_broker", forged_db),
            ):
                self.assertIsNot(sys.modules[mod_name], forged_mod)
                self.assertFalse(getattr(sys.modules[mod_name], "FORGED_PRELOAD", False))
            self.assertIs(sys.modules["dhan_broker"].RolePolicy, sys.modules["cloud_guard"].RolePolicy)
            self.assertIs(
                sys.modules["dhan_broker"]._flock_exclusive,
                sys.modules["verified_exit"]._flock_exclusive,
            )

    def test_preflight_fails_on_active_cron_or_live_flag_or_missing_creds(self):
        mod = _load_script_module()
        floor = (datetime.now(timezone.utc) + timedelta(hours=1)).isoformat()

        # 1) Enabled survivor cron job
        active_jobs = [{"name": f"survivor-job-{i}", "enabled": i == 0} for i in range(5)]
        with self._isolated_tree(jobs=active_jobs) as (live, app, jobs_path):
            rc, _, err = self._run_cli(
                mod, ["--expiry-floor", floor], live=live, app=app, jobs_path=jobs_path
            )
            self.assertEqual(rc, 1)
            self.assertIn("PREFLIGHT REFUSED", err)

        # 2) Fewer than 5 survivor jobs
        few_jobs = [{"name": f"survivor-job-{i}", "enabled": False} for i in range(4)]
        with self._isolated_tree(jobs=few_jobs) as (live, app, jobs_path):
            rc, _, err = self._run_cli(
                mod, ["--expiry-floor", floor], live=live, app=app, jobs_path=jobs_path
            )
            self.assertEqual(rc, 1)
            self.assertIn("PREFLIGHT REFUSED", err)

        # 3) Shell SURVIVOR_LIVE_TRADING=1
        with self._isolated_tree() as (live, app, jobs_path):
            with patch.dict(os.environ, {"SURVIVOR_LIVE_TRADING": "1"}):
                rc, _, err = self._run_cli(
                    mod, ["--expiry-floor", floor], live=live, app=app, jobs_path=jobs_path
                )
                self.assertEqual(rc, 1)
                self.assertIn("PREFLIGHT REFUSED", err)

        # 4) File SURVIVOR_LIVE_TRADING=1
        env_with_live = [
            f"DHAN_CLIENT_ID={DUMMY_CLIENT_ID}",
            f"DHAN_PIN={DUMMY_PIN}",
            f"DHAN_TOTP={DUMMY_TOTP}",
            "SURVIVOR_LIVE_TRADING=1",
        ]
        with self._isolated_tree(env_lines=env_with_live) as (live, app, jobs_path):
            rc, _, err = self._run_cli(
                mod, ["--expiry-floor", floor], live=live, app=app, jobs_path=jobs_path
            )
            self.assertEqual(rc, 1)
            self.assertIn("PREFLIGHT REFUSED", err)
            self.assertNotEqual(os.environ.get("SURVIVOR_LIVE_TRADING"), "1")

        # 5) Missing DHAN_TOTP
        env_missing = [
            f"DHAN_CLIENT_ID={DUMMY_CLIENT_ID}",
            f"DHAN_PIN={DUMMY_PIN}",
        ]
        with self._isolated_tree(env_lines=env_missing) as (live, app, jobs_path):
            rc, _, err = self._run_cli(
                mod, ["--expiry-floor", floor], live=live, app=app, jobs_path=jobs_path
            )
            self.assertEqual(rc, 1)
            self.assertIn("PREFLIGHT REFUSED", err)

    def test_execute_qa_approved_happy_path_writes_cache_and_flock_no_leak(self):
        mod = _load_script_module()
        now_local = datetime.now()
        old_expiry = now_local + timedelta(hours=2)
        floor_tz = (
            datetime.now(timezone(timedelta(hours=5, minutes=30))) + timedelta(hours=3)
        ).isoformat(timespec="seconds")

        posts = []

        class FakeResponse:
            status_code = 200

            def json(self):
                return {"accessToken": DUMMY_NEW_TOKEN}

        def fake_post(url, params=None, timeout=None):
            posts.append((url, params, timeout))
            return FakeResponse()

        fake_requests = SimpleNamespace(post=fake_post)
        fake_pyotp = SimpleNamespace(TOTP=lambda secret: SimpleNamespace(now=lambda: "123456"))

        with self._isolated_tree(
            cached_state={"access_token": DUMMY_OLD_TOKEN, "expiry": old_expiry.isoformat()}
        ) as (live, app, jobs_path):
            # Legacy .lock leftover must not block .flock and must not be deleted
            legacy_lock = app / ".dhan_token_state.json.lock"
            legacy_lock.write_text("legacy", encoding="utf-8")

            with patch.dict(sys.modules, {"requests": fake_requests, "pyotp": fake_pyotp}):
                rc, out, err = self._run_cli(
                    mod,
                    ["--expiry-floor", floor_tz, "--execute-qa-approved"],
                    live=live,
                    app=app,
                    jobs_path=jobs_path,
                )

            self.assertEqual(rc, 0, msg=f"err={err}")
            self.assertIn("TOKEN RENEWED", out)
            self.assertEqual(err, "")
            self.assertEqual(len(posts), 1)
            self.assertEqual(posts[0][0], "https://auth.dhan.co/app/generateAccessToken")
            self.assertTrue((app / ".dhan_token_state.json.flock").exists())
            self.assertTrue(legacy_lock.exists())
            saved = json.loads((app / ".dhan_token_state.json").read_text(encoding="utf-8"))
            self.assertEqual(saved["access_token"], DUMMY_NEW_TOKEN)
            self.assertGreater(datetime.fromisoformat(saved["expiry"]), old_expiry)
            self._assert_no_secret_leak(out, err)

    def test_strict_expiry_rejects_equality_and_non_advancing_values(self):
        mod = _load_script_module()
        fixed_now = datetime(2026, 12, 8, 18, 0, 0)
        new_expiry = fixed_now + timedelta(hours=23)
        new_expiry_utc = new_expiry.astimezone(timezone.utc)

        class FakeResponse:
            status_code = 200

            def json(self):
                return {"accessToken": DUMMY_NEW_TOKEN}

        fake_requests = SimpleNamespace(post=lambda *a, **kw: FakeResponse())
        fake_pyotp = SimpleNamespace(TOTP=lambda secret: SimpleNamespace(now=lambda: "123456"))

        # Cases where strict > MUST fail:
        # 1. new_expiry == floor (UTC Z representation of exact same instant)
        # 2. new_expiry < floor
        # 3. new_expiry == old_expiry
        # 4. new_expiry < old_expiry
        # 5. new_expiry == now (post-check now advanced to new_expiry)
        # 6. new_expiry < now
        cases = [
            ("eq_floor", new_expiry_utc.strftime("%Y-%m-%dT%H:%M:%SZ"), fixed_now + timedelta(hours=1), fixed_now),
            ("lt_floor", (new_expiry_utc + timedelta(seconds=1)).isoformat(), fixed_now + timedelta(hours=1), fixed_now),
            ("eq_old", (fixed_now + timedelta(hours=1)).astimezone(timezone.utc).isoformat(), new_expiry, fixed_now),
            ("lt_old", (fixed_now + timedelta(hours=1)).astimezone(timezone.utc).isoformat(), new_expiry + timedelta(seconds=1), fixed_now),
            ("eq_now", (fixed_now + timedelta(hours=1)).astimezone(timezone.utc).isoformat(), fixed_now + timedelta(hours=1), new_expiry),
            ("lt_now", (fixed_now + timedelta(hours=1)).astimezone(timezone.utc).isoformat(), fixed_now + timedelta(hours=1), new_expiry + timedelta(seconds=1)),
        ]

        for label, floor_arg, old_exp, check_now in cases:
            for name in ("dhan_broker", "cloud_guard", "verified_exit"):
                sys.modules.pop(name, None)

            with self._isolated_tree(
                cached_state={"access_token": DUMMY_OLD_TOKEN, "expiry": old_exp.isoformat()}
            ) as (live, app, jobs_path):
                class FrozenBrokerDatetime(datetime):
                    @classmethod
                    def now(cls, tz=None):
                        return fixed_now.astimezone(tz) if tz is not None else fixed_now

                with (
                    patch.dict(sys.modules, {"requests": fake_requests, "pyotp": fake_pyotp}),
                    patch.object(mod, "_now_utc", return_value=check_now.astimezone(timezone.utc)),
                ):
                    # Pre-import dhan_broker via preflight? No, patch datetime inside dhan_broker after import
                    orig_preflight = mod.preflight

                    def patched_preflight():
                        mgr_cls, policy = orig_preflight()
                        sys.modules["dhan_broker"].datetime = FrozenBrokerDatetime
                        return mgr_cls, policy

                    with patch.object(mod, "preflight", side_effect=patched_preflight):
                        rc, out, err = self._run_cli(
                            mod,
                            ["--expiry-floor", floor_arg, "--execute-qa-approved"],
                            live=live,
                            app=app,
                            jobs_path=jobs_path,
                        )
                self.assertEqual(rc, 1, msg=f"case {label} should have been rejected")
                self.assertEqual(out, "")
                self.assertIn("TOKEN RENEWAL FAILED", err)
                self._assert_no_secret_leak(out, err)

    def test_flock_contention_against_exact_release_blob_fails_closed_without_network(self):
        mod = _load_script_module()
        floor_utc = (datetime.now(timezone.utc) + timedelta(hours=1)).isoformat()
        posts = []

        def unexpected_post(*args, **kwargs):
            posts.append((args, kwargs))
            raise AssertionError("HTTP POST must not be called while .flock is held")

        fake_requests = SimpleNamespace(post=unexpected_post)
        fake_pyotp = SimpleNamespace(TOTP=lambda secret: SimpleNamespace(now=lambda: "123456"))

        # Test both: (a) no cached token while .flock is held, and
        # (b) existing valid cached token while .flock is held (old expiry not advanced).
        for cached_state in (
            None,
            {
                "access_token": DUMMY_OLD_TOKEN,
                "expiry": (datetime.now() + timedelta(hours=10)).isoformat(),
            },
        ):
            for name in ("dhan_broker", "cloud_guard", "verified_exit"):
                sys.modules.pop(name, None)

            with self._isolated_tree(cached_state=cached_state) as (live, app, jobs_path):
                lock_path = app / ".dhan_token_state.json.flock"
                ctx = multiprocessing.get_context("fork")
                ready = ctx.Event()
                release = ctx.Event()
                proc = ctx.Process(
                    target=_hold_flock_worker,
                    args=(str(lock_path), ready, release),
                )
                proc.start()
                try:
                    self.assertTrue(ready.wait(5), "Child failed to acquire .flock")
                    orig_preflight = mod.preflight

                    def fast_sleep_preflight():
                        mgr_cls, policy = orig_preflight()
                        sys.modules["dhan_broker"].time.sleep = lambda _s: None
                        return mgr_cls, policy

                    with (
                        patch.dict(sys.modules, {"requests": fake_requests, "pyotp": fake_pyotp}),
                        patch.object(mod, "preflight", side_effect=fast_sleep_preflight),
                    ):
                        rc, out, err = self._run_cli(
                            mod,
                            ["--expiry-floor", floor_utc, "--execute-qa-approved"],
                            live=live,
                            app=app,
                            jobs_path=jobs_path,
                        )
                finally:
                    release.set()
                    proc.join(5)
                    if proc.is_alive():
                        proc.terminate()
                        proc.join(2)

                self.assertEqual(rc, 1)
                self.assertEqual(out, "")
                self.assertIn("TOKEN RENEWAL FAILED", err)
                self.assertEqual(posts, [])
                self._assert_no_secret_leak(out, err)

    def test_flock_contention_racing_cache_appears_after_lock_fails_closed(self):
        """If another process holds .flock and writes a brand-new valid token before
        the pinned broker's 3s backoff completes, this invocation did NOT initiate
        auth and MUST NOT claim TOKEN RENEWED (both direct contention and late-race).
        """
        mod = _load_script_module()
        now_local = datetime.now()
        old_expiry = now_local + timedelta(hours=2)
        racing_new_expiry = now_local + timedelta(hours=23)
        floor_utc = (datetime.now(timezone.utc) + timedelta(hours=3)).isoformat()

        for race_mode in ("held_before_call", "acquired_after_precheck"):
            for name in ("dhan_broker", "cloud_guard", "verified_exit"):
                sys.modules.pop(name, None)

            posts = []

            def unexpected_post(*args, **kwargs):
                posts.append((args, kwargs))
                raise AssertionError("HTTP POST must not be called under .flock contention")

            fake_requests = SimpleNamespace(post=unexpected_post)
            fake_pyotp = SimpleNamespace(TOTP=lambda secret: SimpleNamespace(now=lambda: "123456"))

            with self._isolated_tree(
                cached_state={"access_token": DUMMY_OLD_TOKEN, "expiry": old_expiry.isoformat()}
            ) as (live, app, jobs_path):
                state_path = app / ".dhan_token_state.json"
                lock_path = app / ".dhan_token_state.json.flock"
                ctx = multiprocessing.get_context("fork")
                acquire_event = ctx.Event() if race_mode == "acquired_after_precheck" else None
                locked_event = ctx.Event()
                write_event = ctx.Event()
                written_event = ctx.Event()
                proc = ctx.Process(
                    target=_race_flock_and_write_cache_worker,
                    args=(
                        str(lock_path),
                        str(state_path),
                        DUMMY_NEW_TOKEN,
                        racing_new_expiry.isoformat(),
                        acquire_event,
                        locked_event,
                        write_event,
                        written_event,
                    ),
                )
                proc.start()
                try:
                    if race_mode == "held_before_call":
                        self.assertTrue(locked_event.wait(5), "Racer failed to acquire .flock")

                    orig_preflight = mod.preflight

                    def racing_preflight():
                        result = orig_preflight()
                        db_mod = sys.modules["dhan_broker"]

                        if race_mode == "acquired_after_precheck":
                            real_flock = db_mod._flock_exclusive

                            def trigger_late_race(fd, nonblocking=False):
                                acquire_event.set()
                                assert locked_event.wait(5), "Late racer failed to acquire .flock"
                                return real_flock(fd, nonblocking=nonblocking)

                            db_mod._flock_exclusive = trigger_late_race

                        def sleep_and_let_racer_write(_seconds):
                            write_event.set()
                            assert written_event.wait(5), "Racer failed to write new token cache"

                        db_mod.time.sleep = sleep_and_let_racer_write
                        return result

                    with (
                        patch.dict(sys.modules, {"requests": fake_requests, "pyotp": fake_pyotp}),
                        patch.object(mod, "preflight", side_effect=racing_preflight),
                    ):
                        rc, out, err = self._run_cli(
                            mod,
                            ["--expiry-floor", floor_utc, "--execute-qa-approved"],
                            live=live,
                            app=app,
                            jobs_path=jobs_path,
                        )
                finally:
                    if acquire_event is not None:
                        acquire_event.set()
                    write_event.set()
                    proc.join(5)
                    if proc.is_alive():
                        proc.terminate()
                        proc.join(2)

                self.assertEqual(
                    rc,
                    1,
                    msg=f"race_mode={race_mode} falsely claimed renewal without POST (out={out!r})",
                )
                self.assertEqual(out, "")
                self.assertIn("TOKEN RENEWAL FAILED", err)
                self.assertEqual(posts, [])
                self._assert_no_secret_leak(out, err)

    def test_renewal_exception_with_secret_payload_never_leaks(self):
        mod = _load_script_module()
        floor_utc = (datetime.now(timezone.utc) + timedelta(hours=1)).isoformat()

        def failing_post(url, params=None, timeout=None):
            raise RuntimeError(
                f"boom client={DUMMY_CLIENT_ID} pin={DUMMY_PIN} totp={DUMMY_TOTP} tok={DUMMY_NEW_TOKEN}"
            )

        fake_requests = SimpleNamespace(post=failing_post)
        fake_pyotp = SimpleNamespace(TOTP=lambda secret: SimpleNamespace(now=lambda: "123456"))

        with self._isolated_tree() as (live, app, jobs_path):
            orig_preflight = mod.preflight

            def fast_sleep_preflight():
                mgr_cls, policy = orig_preflight()
                sys.modules["dhan_broker"].time.sleep = lambda _s: None
                return mgr_cls, policy

            with (
                patch.dict(sys.modules, {"requests": fake_requests, "pyotp": fake_pyotp}),
                patch.object(mod, "preflight", side_effect=fast_sleep_preflight),
            ):
                rc, out, err = self._run_cli(
                    mod,
                    ["--expiry-floor", floor_utc, "--execute-qa-approved"],
                    live=live,
                    app=app,
                    jobs_path=jobs_path,
                )

            self.assertEqual(rc, 1)
            self.assertEqual(out, "")
            self.assertIn("TOKEN RENEWAL FAILED", err)
            self._assert_no_secret_leak(out, err)

    def test_corrupt_or_mismatched_persisted_token_cache_fails_closed_without_leak(self):
        mod = _load_script_module()
        floor_utc = (datetime.now(timezone.utc) + timedelta(hours=1)).isoformat()
        corrupt_token = "CORRUPTED_OTHER_ACCESS_TOKEN"

        class FakeResponse:
            status_code = 200

            def json(self):
                return {"accessToken": DUMMY_NEW_TOKEN}

        fake_requests = SimpleNamespace(post=lambda *a, **kw: FakeResponse())
        fake_pyotp = SimpleNamespace(TOTP=lambda secret: SimpleNamespace(now=lambda: "123456"))

        def corrupt_mismatched(state_path: Path):
            data = json.loads(state_path.read_text(encoding="utf-8"))
            data["access_token"] = corrupt_token
            state_path.write_text(json.dumps(data), encoding="utf-8")

        def corrupt_empty(state_path: Path):
            data = json.loads(state_path.read_text(encoding="utf-8"))
            data["access_token"] = "   "
            state_path.write_text(json.dumps(data), encoding="utf-8")

        def corrupt_missing(state_path: Path):
            data = json.loads(state_path.read_text(encoding="utf-8"))
            data.pop("access_token", None)
            state_path.write_text(json.dumps(data), encoding="utf-8")

        def corrupt_json(state_path: Path):
            state_path.write_text("{corrupt-json", encoding="utf-8")

        cases = [
            ("mismatched_token", corrupt_mismatched),
            ("empty_token", corrupt_empty),
            ("missing_token", corrupt_missing),
            ("corrupt_json", corrupt_json),
        ]

        for label, corruptor in cases:
            for name in ("dhan_broker", "cloud_guard", "verified_exit"):
                sys.modules.pop(name, None)

            with self._isolated_tree() as (live, app, jobs_path):
                state_path = app / ".dhan_token_state.json"
                orig_preflight = mod.preflight
                call_count = {"n": 0}

                def corrupting_post_preflight():
                    call_count["n"] += 1
                    res = orig_preflight()
                    if call_count["n"] == 2:
                        corruptor(state_path)
                    return res

                with (
                    patch.dict(sys.modules, {"requests": fake_requests, "pyotp": fake_pyotp}),
                    patch.object(mod, "preflight", side_effect=corrupting_post_preflight),
                ):
                    rc, out, err = self._run_cli(
                        mod,
                        ["--expiry-floor", floor_utc, "--execute-qa-approved"],
                        live=live,
                        app=app,
                        jobs_path=jobs_path,
                    )

                self.assertEqual(rc, 1, msg=f"case {label} should have failed closed (out={out!r})")
                self.assertEqual(out, "")
                self.assertIn("TOKEN RENEWAL FAILED", err)
                self._assert_no_secret_leak(out, err)
                self.assertNotIn(corrupt_token, out + err)
                self.assertNotIn(hashlib.sha256(corrupt_token.encode()).hexdigest(), out + err)

    def test_internal_retry_caps_at_three_posts_and_never_auto_reruns(self):
        mod = _load_script_module()
        floor_utc = (datetime.now(timezone.utc) + timedelta(hours=1)).isoformat()
        fake_pyotp = SimpleNamespace(TOTP=lambda secret: SimpleNamespace(now=lambda: "123456"))

        # Case 1: All attempts fail -> pinned broker makes at most 3 POSTs; script exits 1 without auto-rerun.
        posts_fail = []
        renew_calls = {"n": 0}

        class FailResponse:
            status_code = 500

            def json(self):
                return {"error": "server_error"}

        def fake_post_always_fail(url, params=None, timeout=None):
            posts_fail.append((url, timeout))
            return FailResponse()

        with self._isolated_tree() as (live, app, jobs_path):
            orig_preflight = mod.preflight

            def spy_preflight():
                mgr_cls, policy = orig_preflight()
                sys.modules["dhan_broker"].time.sleep = lambda _s: None
                orig_renew = mgr_cls.renew_token

                def counted_renew(self_mgr):
                    renew_calls["n"] += 1
                    return orig_renew(self_mgr)

                mgr_cls.renew_token = counted_renew
                return mgr_cls, policy

            with (
                patch.dict(
                    sys.modules,
                    {"requests": SimpleNamespace(post=fake_post_always_fail), "pyotp": fake_pyotp},
                ),
                patch.object(mod, "preflight", side_effect=spy_preflight),
            ):
                rc, out, err = self._run_cli(
                    mod,
                    ["--expiry-floor", floor_utc, "--execute-qa-approved"],
                    live=live,
                    app=app,
                    jobs_path=jobs_path,
                )

            self.assertEqual(rc, 1)
            self.assertEqual(out, "")
            self.assertIn("TOKEN RENEWAL FAILED", err)
            self.assertEqual(renew_calls["n"], 1, "Script must invoke renew_token at most once")
            self.assertEqual(len(posts_fail), 3, "Pinned broker internal retry must cap at 3 POSTs")
            for url, _timeout in posts_fail:
                self.assertEqual(url, "https://auth.dhan.co/app/generateAccessToken")
            self._assert_no_secret_leak(out, err)

        # Case 2: First 2 POSTs fail, 3rd succeeds -> exactly 3 POSTs, succeeds once.
        for name in ("dhan_broker", "cloud_guard", "verified_exit"):
            sys.modules.pop(name, None)

        posts_third_ok = []

        class OkResponse:
            status_code = 200

            def json(self):
                return {"accessToken": DUMMY_NEW_TOKEN}

        def fake_post_third_succeeds(url, params=None, timeout=None):
            posts_third_ok.append((url, timeout))
            if len(posts_third_ok) < 3:
                return FailResponse()
            return OkResponse()

        with self._isolated_tree() as (live, app, jobs_path):
            orig_preflight = mod.preflight

            def fast_preflight():
                mgr_cls, policy = orig_preflight()
                sys.modules["dhan_broker"].time.sleep = lambda _s: None
                return mgr_cls, policy

            with (
                patch.dict(
                    sys.modules,
                    {
                        "requests": SimpleNamespace(post=fake_post_third_succeeds),
                        "pyotp": fake_pyotp,
                    },
                ),
                patch.object(mod, "preflight", side_effect=fast_preflight),
            ):
                rc, out, err = self._run_cli(
                    mod,
                    ["--expiry-floor", floor_utc, "--execute-qa-approved"],
                    live=live,
                    app=app,
                    jobs_path=jobs_path,
                )

            self.assertEqual(rc, 0, msg=f"err={err}")
            self.assertIn("TOKEN RENEWED", out)
            self.assertEqual(err, "")
            self.assertEqual(len(posts_third_ok), 3)
            saved = json.loads((app / ".dhan_token_state.json").read_text(encoding="utf-8"))
            self.assertEqual(saved["access_token"], DUMMY_NEW_TOKEN)
            self._assert_no_secret_leak(out, err)

    @contextmanager
    def _with_tz(self, tz_name):
        had_tz = "TZ" in os.environ
        prev_tz = os.environ.get("TZ")
        if tz_name is None:
            os.environ.pop("TZ", None)
        else:
            os.environ["TZ"] = tz_name
        time.tzset()
        try:
            yield
        finally:
            if had_tz:
                os.environ["TZ"] = prev_tz
            else:
                os.environ.pop("TZ", None)
            time.tzset()

    def test_non_utc_tz_naive_cached_and_minted_expiry_0200_cannot_pass_0930z_floor(self):
        """Regression for #48: under TZ=Etc/GMT+12 (UTC-12), a naive cached or
        minted 02:00 expiry must never be shifted +12h to 14:00Z and pass a
        09:30Z operator floor. Positive-offset non-UTC TZs (e.g. Asia/Kolkata)
        must also fail closed before calling the pinned broker's local
        datetime.now() renewal path.
        """
        mod = _load_script_module()
        floor_arg = "2026-12-09T09:30:00Z"
        floor_utc = datetime(2026, 12, 9, 9, 30, 0, tzinfo=timezone.utc)
        naive_0200 = "2026-12-09T02:00:00"

        class FakeResponse:
            status_code = 200

            def json(self):
                return {"accessToken": DUMMY_NEW_TOKEN}

        fake_pyotp = SimpleNamespace(TOTP=lambda secret: SimpleNamespace(now=lambda: "123456"))

        # 1) Under TZ=Etc/GMT+12, naive cached 02:00 must be rejected (never shifted to 14:00Z > 09:30Z).
        with self._with_tz("Etc/GMT+12"):
            with self._isolated_tree(
                cached_state={"access_token": DUMMY_OLD_TOKEN, "expiry": naive_0200}
            ) as (_live, app, _jobs_path):
                state_path = app / ".dhan_token_state.json"
                with self.assertRaises(RuntimeError) as ctx:
                    mod.read_cached_expiry(state_path)
                msg = str(ctx.exception).lower()
                self.assertIn("naive", msg)
                self.assertIn("utc", msg)

            # Explicit tz-aware cached expiry and operator floor still work unambiguously under Etc/GMT+12.
            with self._isolated_tree(
                cached_state={"access_token": DUMMY_OLD_TOKEN, "expiry": "2026-12-09T02:00:00Z"}
            ) as (live, app, jobs_path):
                state_path = app / ".dhan_token_state.json"
                self.assertEqual(
                    mod.read_cached_expiry(state_path),
                    datetime(2026, 12, 9, 2, 0, 0, tzinfo=timezone.utc),
                )
                self.assertEqual(mod.parse_expiry_floor(floor_arg), floor_utc)
                self.assertEqual(
                    mod.parse_expiry_floor("2026-12-09T15:00:00+05:30"),
                    floor_utc,
                )
                rc, out, err = self._run_cli(
                    mod,
                    ["--expiry-floor", floor_arg],
                    live=live,
                    app=app,
                    jobs_path=jobs_path,
                )
                self.assertEqual(rc, 0, msg=f"offline preflight failed under Etc/GMT+12: err={err}")
                self.assertIn("OFFLINE PREFLIGHT PASS", out)

            # 2) Under TZ=Etc/GMT+12, a naive minted expiry 02:00 (from local datetime.now()=03:00 + 23h)
            # must NOT pass a 09:30Z operator floor and must fail closed without making any auth POST.
            for name in ("dhan_broker", "cloud_guard", "verified_exit"):
                sys.modules.pop(name, None)

            posts_gmt12 = []

            def spy_post_gmt12(url, params=None, timeout=None):
                posts_gmt12.append((url, timeout))
                return FakeResponse()

            fixed_now_local_gmt12 = datetime(2026, 12, 8, 3, 0, 0)  # +23h => naive 2026-12-09T02:00:00
            fixed_now_utc = datetime(2026, 12, 8, 15, 0, 0, tzinfo=timezone.utc)

            class FrozenGmt12Datetime(datetime):
                @classmethod
                def now(cls, tz=None):
                    return fixed_now_utc.astimezone(tz) if tz is not None else fixed_now_local_gmt12

            with self._isolated_tree() as (live, app, jobs_path):
                orig_preflight = mod.preflight

                def patched_preflight():
                    mgr_cls, policy = orig_preflight()
                    sys.modules["dhan_broker"].datetime = FrozenGmt12Datetime
                    return mgr_cls, policy

                with (
                    patch.dict(
                        sys.modules,
                        {"requests": SimpleNamespace(post=spy_post_gmt12), "pyotp": fake_pyotp},
                    ),
                    patch.object(mod, "_now_utc", return_value=fixed_now_utc),
                    patch.object(mod, "preflight", side_effect=patched_preflight),
                ):
                    rc, out, err = self._run_cli(
                        mod,
                        ["--expiry-floor", floor_arg, "--execute-qa-approved"],
                        live=live,
                        app=app,
                        jobs_path=jobs_path,
                    )

                self.assertEqual(
                    rc,
                    1,
                    msg=f"TZ=Etc/GMT+12 naive 02:00 expiry falsely passed 09:30Z floor (out={out!r})",
                )
                self.assertEqual(out, "")
                self.assertIn("TOKEN RENEWAL FAILED", err)
                self.assertEqual(posts_gmt12, [], "Non-UTC renewal must fail closed before auth POST")
                self._assert_no_secret_leak(out, err)

        # 3) Under positive-offset non-UTC TZ (Asia/Kolkata, +05:30), local datetime.now() + 23h
        # would mint naive 19:30 (actually 14:00Z), which must also fail closed before auth POST.
        with self._with_tz("Asia/Kolkata"):
            for name in ("dhan_broker", "cloud_guard", "verified_exit"):
                sys.modules.pop(name, None)

            posts_ist = []

            def spy_post_ist(url, params=None, timeout=None):
                posts_ist.append((url, timeout))
                return FakeResponse()

            fixed_now_local_ist = datetime(2026, 12, 8, 20, 30, 0)  # +23h => naive 2026-12-09T19:30:00 (14:00Z)
            fixed_now_utc = datetime(2026, 12, 8, 15, 0, 0, tzinfo=timezone.utc)

            class FrozenIstDatetime(datetime):
                @classmethod
                def now(cls, tz=None):
                    return fixed_now_utc.astimezone(tz) if tz is not None else fixed_now_local_ist

            with self._isolated_tree() as (live, app, jobs_path):
                orig_preflight = mod.preflight

                def patched_preflight_ist():
                    mgr_cls, policy = orig_preflight()
                    sys.modules["dhan_broker"].datetime = FrozenIstDatetime
                    return mgr_cls, policy

                with (
                    patch.dict(
                        sys.modules,
                        {"requests": SimpleNamespace(post=spy_post_ist), "pyotp": fake_pyotp},
                    ),
                    patch.object(mod, "_now_utc", return_value=fixed_now_utc),
                    patch.object(mod, "preflight", side_effect=patched_preflight_ist),
                ):
                    rc, out, err = self._run_cli(
                        mod,
                        ["--expiry-floor", "2026-12-09T18:00:00Z", "--execute-qa-approved"],
                        live=live,
                        app=app,
                        jobs_path=jobs_path,
                    )

                self.assertEqual(rc, 1, msg=f"TZ=Asia/Kolkata renewal should fail closed (out={out!r})")
                self.assertEqual(out, "")
                self.assertIn("TOKEN RENEWAL FAILED", err)
                self.assertEqual(posts_ist, [], "Non-UTC renewal must fail closed before auth POST")
                self._assert_no_secret_leak(out, err)

        # 4) Under TZ=UTC, naive 02:00 is normalized as 02:00Z and fails the 09:30Z floor,
        # while naive 14:00 (minted at 15:00Z + 23h) passes the 09:30Z floor.
        with self._with_tz("UTC"):
            with self._isolated_tree(
                cached_state={"access_token": DUMMY_OLD_TOKEN, "expiry": naive_0200}
            ) as (_live, app, _jobs_path):
                self.assertEqual(
                    mod.read_cached_expiry(app / ".dhan_token_state.json"),
                    datetime(2026, 12, 9, 2, 0, 0, tzinfo=timezone.utc),
                )

            for name in ("dhan_broker", "cloud_guard", "verified_exit"):
                sys.modules.pop(name, None)

            fixed_now_utc_pass = datetime(2026, 12, 8, 15, 0, 0, tzinfo=timezone.utc)
            fixed_now_naive_pass = datetime(2026, 12, 8, 15, 0, 0)  # +23h => 2026-12-09T14:00:00Z > 09:30Z

            class FrozenUtcDatetime(datetime):
                @classmethod
                def now(cls, tz=None):
                    return fixed_now_utc_pass.astimezone(tz) if tz is not None else fixed_now_naive_pass

            with self._isolated_tree(
                cached_state={"access_token": DUMMY_OLD_TOKEN, "expiry": naive_0200}
            ) as (live, app, jobs_path):
                orig_preflight = mod.preflight

                def patched_preflight_utc():
                    mgr_cls, policy = orig_preflight()
                    sys.modules["dhan_broker"].datetime = FrozenUtcDatetime
                    return mgr_cls, policy

                with (
                    patch.dict(
                        sys.modules,
                        {"requests": SimpleNamespace(post=lambda *a, **kw: FakeResponse()), "pyotp": fake_pyotp},
                    ),
                    patch.object(mod, "_now_utc", return_value=fixed_now_utc_pass),
                    patch.object(mod, "preflight", side_effect=patched_preflight_utc),
                ):
                    rc, out, err = self._run_cli(
                        mod,
                        ["--expiry-floor", floor_arg, "--execute-qa-approved"],
                        live=live,
                        app=app,
                        jobs_path=jobs_path,
                    )

                self.assertEqual(rc, 0, msg=f"TZ=UTC valid renewal unexpectedly failed: err={err}")
                self.assertIn("TOKEN RENEWED", out)
                self.assertEqual(err, "")
                self._assert_no_secret_leak(out, err)

    def test_winter_london_dst_transition_and_unset_tz_refuse_execute_and_naive_utc(self):
        """Regression for #48 review BLOCK:
        - Winter Europe/London (UTC+0 at now and +23h, but DST-transitioning later)
          must NOT be accepted as fixed UTC for execute or naive UTC reinterpretation.
        - A POSIX DST-transition zone that is UTC+0 in winter (UTC0BST,M3.5.0/1,M10.5.0)
          must also be rejected.
        - Unset TZ (even when host default is UTC) and empty TZ must be rejected;
          operator must explicitly set fixed UTC (TZ=UTC or TZ=Etc/UTC).
        - Offline preflight without --execute-qa-approved still works under all of them
          with an explicit timezone-aware --expiry-floor.
        """
        mod = _load_script_module()
        winter_ref_utc = datetime(2026, 12, 9, 12, 0, 0, tzinfo=timezone.utc)
        winter_ref_naive = datetime(2026, 12, 9, 12, 0, 0)
        floor_arg = "2026-12-09T18:00:00Z"
        naive_cached = "2026-12-09T02:00:00"

        class FakeResponse:
            status_code = 200

            def json(self):
                return {"accessToken": DUMMY_NEW_TOKEN}

        fake_pyotp = SimpleNamespace(TOTP=lambda secret: SimpleNamespace(now=lambda: "123456"))

        class FrozenWinterDatetime(datetime):
            @classmethod
            def now(cls, tz=None):
                return winter_ref_utc.astimezone(tz) if tz is not None else winter_ref_naive

        disallowed_tzs = [
            ("winter_europe_london", "Europe/London"),
            ("posix_utc_dst_transition", "UTC0BST,M3.5.0/1,M10.5.0"),
            ("unset_tz_host_default", None),
            ("empty_tz", ""),
        ]

        for label, tz_val in disallowed_tzs:
            with self._with_tz(tz_val):
                self.assertFalse(
                    mod._is_utc_local_tz(winter_ref_utc),
                    msg=f"{label} ({tz_val!r}) must not pass _is_utc_local_tz",
                )

                # Naive cached expiry must not be reinterpreted as UTC.
                with self._isolated_tree(
                    cached_state={"access_token": DUMMY_OLD_TOKEN, "expiry": naive_cached}
                ) as (live, app, jobs_path):
                    with self.assertRaises(
                        RuntimeError,
                        msg=f"{label} ({tz_val!r}) unexpectedly reinterpreted naive cached expiry",
                    ):
                        mod.read_cached_expiry(app / ".dhan_token_state.json")

                    # Offline preflight MUST still succeed with explicit tz-aware floor.
                    for name in ("dhan_broker", "cloud_guard", "verified_exit"):
                        sys.modules.pop(name, None)
                    rc, out, err = self._run_cli(
                        mod,
                        ["--expiry-floor", floor_arg],
                        live=live,
                        app=app,
                        jobs_path=jobs_path,
                    )
                    self.assertEqual(
                        rc,
                        0,
                        msg=f"offline preflight failed under {label} ({tz_val!r}): err={err}",
                    )
                    self.assertIn("OFFLINE PREFLIGHT PASS", out)
                    self.assertEqual(err, "")
                    self._assert_no_secret_leak(out, err)

                # Execute path MUST fail closed with zero auth POSTs and no secret leak.
                for name in ("dhan_broker", "cloud_guard", "verified_exit"):
                    sys.modules.pop(name, None)
                posts = []

                def spy_post(url, params=None, timeout=None):
                    posts.append((url, timeout))
                    return FakeResponse()

                with self._isolated_tree() as (live, app, jobs_path):
                    orig_preflight = mod.preflight

                    def patched_preflight():
                        mgr_cls, policy = orig_preflight()
                        sys.modules["dhan_broker"].datetime = FrozenWinterDatetime
                        return mgr_cls, policy

                    with (
                        patch.dict(
                            sys.modules,
                            {"requests": SimpleNamespace(post=spy_post), "pyotp": fake_pyotp},
                        ),
                        patch.object(mod, "_now_utc", return_value=winter_ref_utc),
                        patch.object(mod, "preflight", side_effect=patched_preflight),
                    ):
                        rc, out, err = self._run_cli(
                            mod,
                            ["--expiry-floor", floor_arg, "--execute-qa-approved"],
                            live=live,
                            app=app,
                            jobs_path=jobs_path,
                        )

                    self.assertEqual(
                        rc,
                        1,
                        msg=f"{label} ({tz_val!r}) unexpectedly allowed execute (out={out!r})",
                    )
                    self.assertEqual(out, "")
                    self.assertIn("TOKEN RENEWAL FAILED", err)
                    self.assertEqual(
                        posts,
                        [],
                        msg=f"{label} ({tz_val!r}) attempted auth POST before TZ denial",
                    )
                    self._assert_no_secret_leak(out, err)

        # Explicitly fixed UTC values (TZ=UTC and TZ=Etc/UTC) are accepted.
        for fixed_tz in ("UTC", "Etc/UTC"):
            with self._with_tz(fixed_tz):
                self.assertTrue(
                    mod._is_utc_local_tz(winter_ref_utc),
                    msg=f"TZ={fixed_tz} should be accepted as explicitly fixed UTC",
                )
                for name in ("dhan_broker", "cloud_guard", "verified_exit"):
                    sys.modules.pop(name, None)
                with self._isolated_tree(
                    cached_state={"access_token": DUMMY_OLD_TOKEN, "expiry": naive_cached}
                ) as (live, app, jobs_path):
                    self.assertEqual(
                        mod.read_cached_expiry(app / ".dhan_token_state.json"),
                        datetime(2026, 12, 9, 2, 0, 0, tzinfo=timezone.utc),
                    )
                    orig_preflight = mod.preflight

                    def patched_preflight_utc():
                        mgr_cls, policy = orig_preflight()
                        sys.modules["dhan_broker"].datetime = FrozenWinterDatetime
                        return mgr_cls, policy

                    with (
                        patch.dict(
                            sys.modules,
                            {
                                "requests": SimpleNamespace(post=lambda *a, **kw: FakeResponse()),
                                "pyotp": fake_pyotp,
                            },
                        ),
                        patch.object(mod, "_now_utc", return_value=winter_ref_utc),
                        patch.object(mod, "preflight", side_effect=patched_preflight_utc),
                    ):
                        rc, out, err = self._run_cli(
                            mod,
                            ["--expiry-floor", floor_arg, "--execute-qa-approved"],
                            live=live,
                            app=app,
                            jobs_path=jobs_path,
                        )

                    self.assertEqual(
                        rc,
                        0,
                        msg=f"TZ={fixed_tz} valid execute unexpectedly failed: err={err}",
                    )
                    self.assertIn("TOKEN RENEWED", out)
                    self.assertEqual(err, "")
                    self._assert_no_secret_leak(out, err)

    def test_dotenv_tz_utc_cannot_bypass_unset_or_non_fixed_operator_tz(self):
        """Regression for #48 independent BLOCK:
        preflight() calls load_env_file(app/.env); if app/.env contains TZ=UTC:
        - An initially unset operator TZ (even on a UTC host) MUST NOT be
          upgraded into passing _is_utc_local_tz() for --execute-qa-approved.
        - An initial TZ=Europe/London MUST fail closed before any auth POST
          and must not have process TZ mutated by app/.env.
        - Offline preflight (without --execute-qa-approved) remains unaffected
          with an explicit timezone-aware --expiry-floor.
        """
        mod = _load_script_module()
        winter_ref_utc = datetime(2026, 12, 9, 12, 0, 0, tzinfo=timezone.utc)
        winter_ref_naive = datetime(2026, 12, 9, 12, 0, 0)
        floor_arg = "2026-12-09T18:00:00Z"

        env_with_tz_utc = [
            f"DHAN_CLIENT_ID={DUMMY_CLIENT_ID}",
            f"DHAN_PIN={DUMMY_PIN}",
            f"DHAN_TOTP={DUMMY_TOTP}",
            "TZ=UTC",
        ]

        class FakeResponse:
            status_code = 200

            def json(self):
                return {"accessToken": DUMMY_NEW_TOKEN}

        fake_pyotp = SimpleNamespace(TOTP=lambda secret: SimpleNamespace(now=lambda: "123456"))

        class FrozenWinterDatetime(datetime):
            @classmethod
            def now(cls, tz=None):
                return winter_ref_utc.astimezone(tz) if tz is not None else winter_ref_naive

        cases = [
            ("unset_tz_with_dotenv_tz_utc", None),
            ("europe_london_with_dotenv_tz_utc", "Europe/London"),
        ]

        for label, initial_tz in cases:
            # 1) Offline preflight remains unaffected and does not mutate process TZ.
            with self._with_tz(initial_tz):
                for name in ("dhan_broker", "cloud_guard", "verified_exit"):
                    sys.modules.pop(name, None)
                with self._isolated_tree(env_lines=env_with_tz_utc) as (live, app, jobs_path):
                    rc, out, err = self._run_cli(
                        mod,
                        ["--expiry-floor", floor_arg],
                        live=live,
                        app=app,
                        jobs_path=jobs_path,
                    )
                    self.assertEqual(
                        rc,
                        0,
                        msg=f"offline preflight failed for {label}: err={err}",
                    )
                    self.assertIn("OFFLINE PREFLIGHT PASS", out)
                    self.assertEqual(err, "")
                    self.assertEqual(
                        os.environ.get("TZ"),
                        initial_tz,
                        msg=f"offline preflight mutated process TZ for {label}",
                    )
                    self._assert_no_secret_leak(out, err)

            # 2) Execute path must fail closed before any auth POST and without mutating TZ.
            with self._with_tz(initial_tz):
                for name in ("dhan_broker", "cloud_guard", "verified_exit"):
                    sys.modules.pop(name, None)
                posts = []

                def spy_post(url, params=None, timeout=None):
                    posts.append((url, timeout))
                    return FakeResponse()

                with self._isolated_tree(env_lines=env_with_tz_utc) as (live, app, jobs_path):
                    orig_preflight = mod.preflight

                    def patched_preflight():
                        mgr_cls, policy = orig_preflight()
                        sys.modules["dhan_broker"].datetime = FrozenWinterDatetime
                        return mgr_cls, policy

                    with (
                        patch.dict(
                            sys.modules,
                            {"requests": SimpleNamespace(post=spy_post), "pyotp": fake_pyotp},
                        ),
                        patch.object(mod, "_now_utc", return_value=winter_ref_utc),
                        patch.object(mod, "preflight", side_effect=patched_preflight),
                    ):
                        rc, out, err = self._run_cli(
                            mod,
                            ["--expiry-floor", floor_arg, "--execute-qa-approved"],
                            live=live,
                            app=app,
                            jobs_path=jobs_path,
                        )

                    self.assertEqual(
                        rc,
                        1,
                        msg=f"{label} unexpectedly allowed execute (out={out!r})",
                    )
                    self.assertEqual(out, "")
                    self.assertIn("TOKEN RENEWAL FAILED", err)
                    self.assertEqual(
                        posts,
                        [],
                        msg=f"{label} attempted auth POST despite non-explicit operator TZ",
                    )
                    self.assertEqual(
                        os.environ.get("TZ"),
                        initial_tz,
                        msg=f"execute mutated process TZ for {label}",
                    )
                    self._assert_no_secret_leak(out, err)

        # 3) If anything during preflight mutates an initially valid TZ=UTC before auth,
        # execute must still fail closed with zero auth POSTs.
        for mutated_tz in ("Etc/UTC", "Asia/Kolkata", None):
            with self._with_tz("UTC"):
                for name in ("dhan_broker", "cloud_guard", "verified_exit"):
                    sys.modules.pop(name, None)
                posts_mutated = []

                def spy_post_mutated(url, params=None, timeout=None):
                    posts_mutated.append((url, timeout))
                    return FakeResponse()

                with self._isolated_tree() as (live, app, jobs_path):
                    orig_preflight = mod.preflight

                    def mutating_preflight():
                        mgr_cls, policy = orig_preflight()
                        sys.modules["dhan_broker"].datetime = FrozenWinterDatetime
                        if mutated_tz is None:
                            os.environ.pop("TZ", None)
                        else:
                            os.environ["TZ"] = mutated_tz
                        return mgr_cls, policy

                    with (
                        patch.dict(
                            sys.modules,
                            {"requests": SimpleNamespace(post=spy_post_mutated), "pyotp": fake_pyotp},
                        ),
                        patch.object(mod, "_now_utc", return_value=winter_ref_utc),
                        patch.object(mod, "preflight", side_effect=mutating_preflight),
                    ):
                        rc, out, err = self._run_cli(
                            mod,
                            ["--expiry-floor", floor_arg, "--execute-qa-approved"],
                            live=live,
                            app=app,
                            jobs_path=jobs_path,
                        )

                    self.assertEqual(
                        rc,
                        1,
                        msg=f"mutated TZ={mutated_tz!r} unexpectedly allowed execute (out={out!r})",
                    )
                    self.assertEqual(out, "")
                    self.assertIn("TOKEN RENEWAL FAILED", err)
                    self.assertEqual(
                        posts_mutated,
                        [],
                        msg=f"mutated TZ={mutated_tz!r} attempted auth POST",
                    )
                    self._assert_no_secret_leak(out, err)


if __name__ == "__main__":
    unittest.main()
