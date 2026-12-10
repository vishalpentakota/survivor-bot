"""RED-GREEN TDD tests for the owner's external tick-start heartbeat hook.

Scope:
- Tick wrapper (`scripts/survivor_tick.sh`) + stdlib helper (`scripts/survivor_tick_heartbeat.py`).
- Strictly best-effort, non-blocking, no-payload tick-start ping even when SURVIVOR_LIVE_TRADING=0.
- Optional endpoint read from a private 0600 file whose path is configurable.
- Zero broker calls, zero trading permission changes, zero order writes, zero real network.
- No secret leaks in stdout, stderr, exceptions, argv/arg-list, or logs.
- Only scheduled tick wrapper pings; other job roles and engine CLI actions do not.
- Schedule simulation proving deliberate pause produces absent pings beyond cron+grace.
"""

from contextlib import redirect_stderr, redirect_stdout
import ctypes
from datetime import datetime, timedelta, timezone
import errno
import importlib.util
import io
import logging
import os
from pathlib import Path
import signal
import socket
import stat
import subprocess
import sys
import tempfile
import time
import unittest
from unittest.mock import MagicMock, patch
import urllib.error


REPO_ROOT = Path(__file__).resolve().parents[1]
SCRIPTS_DIR = REPO_ROOT / "scripts"
APP_DIR = REPO_ROOT / "app"
HEARTBEAT_SCRIPT = SCRIPTS_DIR / "survivor_tick_heartbeat.py"
TICK_WRAPPER = SCRIPTS_DIR / "survivor_tick.sh"
OTHER_WRAPPERS = (
    "survivor_eod.sh",
    "survivor_premarket.sh",
    "survivor_reconcile.sh",
    "survivor_probe.sh",
)

SECRET_TOKEN = "hc-secret-9f8e7d6c5b4a3210-do-not-leak"
SECRET_URL = f"https://hc-ping.example.invalid/{SECRET_TOKEN}"


def _load_heartbeat_module():
    if not HEARTBEAT_SCRIPT.is_file():
        raise FileNotFoundError(f"Missing heartbeat helper: {HEARTBEAT_SCRIPT}")
    spec = importlib.util.spec_from_file_location("survivor_tick_heartbeat", HEARTBEAT_SCRIPT)
    module = importlib.util.module_from_spec(spec)
    assert spec.loader is not None
    spec.loader.exec_module(module)
    return module


def _write_url_file(directory: Path, content: str, mode: int = 0o600, name: str = "hb.url") -> Path:
    path = directory / name
    path.write_text(content, encoding="utf-8")
    os.chmod(path, mode)
    return path


def _matches_tick_cron_utc(dt: datetime) -> bool:
    """Match cron '*/5 3-9 * * 1-5' in UTC (Mon=0..Fri=4, hour 3..9 inclusive, minute % 5 == 0)."""
    assert dt.tzinfo == timezone.utc
    return dt.weekday() <= 4 and 3 <= dt.hour <= 9 and dt.minute % 5 == 0


def _socket_denied_preexec() -> None:
    """Enforce kernel-level socket denial in child process (no-op if already denied)."""
    try:
        sock = socket.socket()
    except PermissionError:
        return
    else:
        sock.close()

    lib = ctypes.CDLL("libseccomp.so.2")
    lib.seccomp_init.argtypes = [ctypes.c_uint32]
    lib.seccomp_init.restype = ctypes.c_void_p
    lib.seccomp_rule_add.argtypes = [ctypes.c_void_p, ctypes.c_uint32, ctypes.c_int, ctypes.c_uint]
    lib.seccomp_syscall_resolve_name.argtypes = [ctypes.c_char_p]
    lib.seccomp_load.argtypes = [ctypes.c_void_p]
    lib.seccomp_release.argtypes = [ctypes.c_void_p]
    ctx = lib.seccomp_init(0x7FFF0000)
    if not ctx:
        raise RuntimeError("seccomp unavailable")
    try:
        for call in (b"socket", b"socketpair", b"connect", b"sendto", b"sendmsg", b"sendmmsg", b"io_uring_setup"):
            number = lib.seccomp_syscall_resolve_name(call)
            if number < 0 or lib.seccomp_rule_add(ctx, 0x00050000 | errno.EPERM, number, 0) != 0:
                raise RuntimeError(f"Cannot deny syscall {call!r}")
        if lib.seccomp_load(ctx) != 0:
            raise RuntimeError("Cannot load seccomp filter")
    finally:
        lib.seccomp_release(ctx)


def _wait_for_file(path: Path, timeout_s: float = 1.5) -> bool:
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        if path.is_file() and path.stat().st_size > 0:
            return True
        time.sleep(0.02)
    return path.is_file() and path.stat().st_size > 0


def _kill_pidfile_if_present(pidfile: Path) -> None:
    if not pidfile.is_file():
        return
    try:
        pid = int(pidfile.read_text(encoding="utf-8").strip())
    except (OSError, ValueError):
        return
    if pid > 1:
        try:
            os.kill(pid, signal.SIGKILL)
        except OSError:
            pass


def _is_process_terminated(pid: int) -> bool:
    """Return True iff pid is no longer executing (reaped or zombie/dead)."""
    if pid <= 0:
        return True
    try:
        os.kill(pid, 0)
    except (ProcessLookupError, PermissionError):
        return True

    # Non-destructive check for direct children (does not reap due to WNOWAIT).
    if hasattr(os, "waitid") and hasattr(os, "WNOWAIT"):
        try:
            info = os.waitid(os.P_PID, pid, os.WEXITED | os.WNOHANG | os.WNOWAIT)
        except ChildProcessError:
            # Not a direct child (e.g., orphaned grandchild); fall through to /proc check.
            pass
        except OSError:
            pass
        else:
            return info is not None and info.si_pid == pid

    # Fallback for non-child processes (e.g., reparented zombies): inspect /proc/<pid>/stat state.
    try:
        stat_text = Path(f"/proc/{pid}/stat").read_text(encoding="utf-8")
    except (FileNotFoundError, ProcessLookupError):
        return True
    except OSError:
        return False

    rparen = stat_text.rfind(")")
    if rparen != -1:
        after = stat_text[rparen + 1 :].lstrip()
        if after and after[0] in ("Z", "X", "x"):
            return True
    return False


class TickHeartbeatUnitTests(unittest.TestCase):
    def setUp(self):
        self.hb = _load_heartbeat_module()

    def test_url_file_missing_unset_and_wrong_perms_are_ignored(self):
        with tempfile.TemporaryDirectory(dir=REPO_ROOT) as tmp:
            tmp_path = Path(tmp)

            # Unset env var with absent default / empty env var -> None
            absent_default = str(tmp_path / "absent-default.url")
            with patch.dict(
                os.environ,
                {"SURVIVOR_TICK_HEARTBEAT_DEFAULT_URL_FILE": absent_default},
                clear=False,
            ):
                os.environ.pop(self.hb.URL_FILE_ENV, None)
                self.assertIsNone(self.hb.load_heartbeat_url())
            with patch.dict(
                os.environ,
                {
                    self.hb.URL_FILE_ENV: "",
                    "SURVIVOR_TICK_HEARTBEAT_DEFAULT_URL_FILE": absent_default,
                },
            ):
                self.assertIsNone(self.hb.load_heartbeat_url())

            # Missing path -> None
            self.assertIsNone(self.hb.load_heartbeat_url(str(tmp_path / "does-not-exist")))

            # Directory -> None
            dir_path = tmp_path / "subdir"
            dir_path.mkdir(mode=0o600)
            self.assertIsNone(self.hb.load_heartbeat_url(str(dir_path)))

            # Wrong permissions (anything other than exact 0o600) -> None
            for bad_mode in (0o644, 0o640, 0o660, 0o666, 0o400, 0o700, 0o604):
                with self.subTest(mode=oct(bad_mode)):
                    p = _write_url_file(tmp_path, SECRET_URL + "\n", mode=bad_mode, name=f"bad_{bad_mode:o}.url")
                    self.assertIsNone(self.hb.load_heartbeat_url(str(p)))

            # Symlink pointing to a valid 0600 file -> rejected (O_NOFOLLOW)
            good = _write_url_file(tmp_path, SECRET_URL + "\n", mode=0o600, name="good.url")
            link = tmp_path / "link.url"
            os.symlink(good, link)
            self.assertIsNone(self.hb.load_heartbeat_url(str(link)))

            # Empty / multiline / non-https / malformed -> None
            for label, content in (
                ("empty", "   \n"),
                ("multiline", f"{SECRET_URL}\nhttps://second.example.invalid/x\n"),
                ("http_scheme", "http://hc-ping.example.invalid/abc\n"),
                ("file_scheme", "file:///etc/passwd\n"),
                ("missing_host", "https:///no-host\n"),
                ("oversize", "https://hc-ping.example.invalid/" + ("a" * 3000)),
            ):
                with self.subTest(case=label):
                    p = _write_url_file(tmp_path, content, mode=0o600, name=f"bad_{label}.url")
                    self.assertIsNone(self.hb.load_heartbeat_url(str(p)))

            # Valid private 0600 https URL -> accepted
            self.assertEqual(self.hb.load_heartbeat_url(str(good)), SECRET_URL)

    def test_disarmed_start_sends_minimal_no_payload_single_get_without_real_network(self):
        with tempfile.TemporaryDirectory(dir=REPO_ROOT) as tmp:
            url_file = _write_url_file(Path(tmp), SECRET_URL + "\n", mode=0o600)
            captured = []

            class _FakeResp:
                def __init__(self):
                    self.closed = False

                def __enter__(self):
                    return self

                def __exit__(self, *exc):
                    self.closed = True
                    return False

            fake_resp = _FakeResp()

            class _FakeOpener:
                def open(self, req, timeout=None):
                    captured.append((req, timeout))
                    return fake_resp

            # Explicitly disarmed: SURVIVOR_LIVE_TRADING=0; also block real socket creation
            with (
                patch.dict(os.environ, {"SURVIVOR_LIVE_TRADING": "0", self.hb.URL_FILE_ENV: str(url_file)}),
                patch.object(socket, "socket", side_effect=AssertionError("real network socket forbidden")),
            ):
                url = self.hb.load_heartbeat_url()
                self.assertEqual(url, SECRET_URL)
                ok = self.hb.send_heartbeat_once(url, timeout=1.5, opener=_FakeOpener())

            self.assertTrue(ok)
            self.assertTrue(fake_resp.closed, "Response handle must be deterministically closed")
            # No double-call: strictly one request
            self.assertEqual(len(captured), 1)
            req, timeout = captured[0]
            self.assertEqual(req.get_method(), "GET")
            self.assertIsNone(req.data, "Heartbeat must be a minimal no-payload request")
            self.assertEqual(req.full_url, SECRET_URL)
            self.assertFalse(req.full_url.endswith("/start"), "Must send ordinary success ping URL, not /start")
            self.assertEqual(set(req.headers.keys()), {"User-agent", "Connection"})
            self.assertEqual(timeout, 1.5)
            # Redirects disabled so a 3xx cannot trigger a second call
            self.assertIsNone(
                self.hb._NoRedirectHandler().redirect_request(req, None, 302, "Found", {}, "https://other.invalid/")
            )

    def test_failure_and_timeout_never_block_tick_and_never_leak_secret(self):
        with tempfile.TemporaryDirectory(dir=REPO_ROOT) as tmp:
            tmp_path = Path(tmp)
            url_file = _write_url_file(tmp_path, SECRET_URL + "\n", mode=0o600)
            marker = tmp_path / "worker_started"

            # 1. Synchronous failure path: exception containing the secret URL must be swallowed silently
            class _FailingOpener:
                def open(self, req, timeout=None):
                    raise urllib.error.URLError(f"connection failed for {SECRET_URL}")

            out_buf, err_buf = io.StringIO(), io.StringIO()
            log_records = []

            class _ListHandler(logging.Handler):
                def emit(self, record):
                    log_records.append(self.format(record))

            root_logger = logging.getLogger()
            handler = _ListHandler()
            root_logger.addHandler(handler)
            try:
                with redirect_stdout(out_buf), redirect_stderr(err_buf):
                    ok = self.hb.send_heartbeat_once(SECRET_URL, timeout=0.5, opener=_FailingOpener())
            finally:
                root_logger.removeHandler(handler)

            self.assertFalse(ok)
            combined = out_buf.getvalue() + err_buf.getvalue() + "\n".join(log_records)
            self.assertEqual(out_buf.getvalue(), "")
            self.assertEqual(err_buf.getvalue(), "")
            self.assertNotIn(SECRET_TOKEN, combined)
            self.assertNotIn(SECRET_URL, combined)

            # 2. Detached non-blocking dispatch: even when sender blocks/hangs for 2.0s,
            #    dispatch_tick_start_heartbeat returns immediately (< 0.35s) with zero tick delay
            #    and hard_timeout terminates the hung detached worker cleanly.
            def _hanging_sender(url, *, timeout):
                marker.write_text("started", encoding="utf-8")
                time.sleep(2.0)
                return False

            out_buf, err_buf = io.StringIO(), io.StringIO()
            t0 = time.monotonic()
            with (
                patch.dict(os.environ, {"SURVIVOR_LIVE_TRADING": "0", self.hb.URL_FILE_ENV: str(url_file)}),
                redirect_stdout(out_buf),
                redirect_stderr(err_buf),
            ):
                dispatched = self.hb.dispatch_tick_start_heartbeat(
                    timeout=0.5,
                    hard_timeout=1,
                    sender=_hanging_sender,
                )
            elapsed = time.monotonic() - t0

            self.assertTrue(dispatched)
            self.assertLess(elapsed, 0.35, f"Heartbeat blocked caller for {elapsed:.3f}s")
            self.assertEqual(out_buf.getvalue(), "")
            self.assertEqual(err_buf.getvalue(), "")

            # Wait briefly to confirm the detached grandchild actually started
            deadline = time.monotonic() + 1.0
            while not marker.exists() and time.monotonic() < deadline:
                time.sleep(0.02)
            self.assertTrue(marker.exists(), "Detached heartbeat worker did not run")

    def test_main_rejects_secret_in_argv_and_always_returns_zero(self):
        with tempfile.TemporaryDirectory(dir=REPO_ROOT) as tmp:
            url_file = _write_url_file(Path(tmp), SECRET_URL + "\n", mode=0o600)
            out_buf, err_buf = io.StringIO(), io.StringIO()
            # Even with missing/invalid file or unexpected args, main() never fails or prints secrets
            with (
                patch.dict(os.environ, {self.hb.URL_FILE_ENV: str(url_file)}),
                patch.object(self.hb, "dispatch_tick_start_heartbeat", return_value=True) as mock_dispatch,
                redirect_stdout(out_buf),
                redirect_stderr(err_buf),
            ):
                rc = self.hb.main(["--detach"])
            self.assertEqual(rc, 0)
            mock_dispatch.assert_called_once()
            self.assertEqual(out_buf.getvalue(), "")
            self.assertEqual(err_buf.getvalue(), "")

            # If dispatch itself raises unexpectedly, main still returns 0 silently
            out_buf, err_buf = io.StringIO(), io.StringIO()
            with (
                patch.object(self.hb, "dispatch_tick_start_heartbeat", side_effect=RuntimeError(SECRET_URL)),
                redirect_stdout(out_buf),
                redirect_stderr(err_buf),
            ):
                rc = self.hb.main(["--detach"])
            self.assertEqual(rc, 0)
            self.assertEqual(out_buf.getvalue(), "")
            self.assertEqual(err_buf.getvalue(), "")

    def test_main_foreground_mode_runs_without_fork_or_waitpid_and_installs_hard_deadline(self):
        with tempfile.TemporaryDirectory(dir=REPO_ROOT) as tmp:
            url_file = _write_url_file(Path(tmp), SECRET_URL + "\n", mode=0o600)
            sent = []
            alarms = []

            def _fake_send(url, *, timeout=self.hb.DEFAULT_REQUEST_TIMEOUT_S, opener=None):
                sent.append((url, timeout))
                return True

            with (
                patch.dict(os.environ, {"SURVIVOR_LIVE_TRADING": "0", self.hb.URL_FILE_ENV: str(url_file)}),
                patch.object(os, "fork", side_effect=AssertionError("foreground mode must not fork")),
                patch.object(os, "waitpid", side_effect=AssertionError("foreground mode must not waitpid")),
                patch.object(self.hb, "send_heartbeat_once", side_effect=_fake_send),
                patch.object(self.hb, "_detach_fds"),
                patch.object(self.hb, "_install_hard_deadline", side_effect=alarms.append),
                patch.object(signal, "alarm"),
            ):
                rc = self.hb.main(["--foreground"])

            self.assertEqual(rc, 0)
            self.assertEqual(len(alarms), 1, "Foreground mode must arm hard SIGALRM deadline before file/network I/O")
            self.assertEqual(len(sent), 1)
            self.assertEqual(sent[0][0], SECRET_URL)

    def test_only_scheduled_tick_wrapper_has_heartbeat_hook_not_other_roles(self):
        self.assertTrue(TICK_WRAPPER.is_file(), f"Missing tick wrapper: {TICK_WRAPPER}")
        tick_text = TICK_WRAPPER.read_text(encoding="utf-8")
        self.assertIn("survivor_tick_heartbeat.py", tick_text)
        self.assertIn("SURVIVOR_TICK_HEARTBEAT_URL_FILE", tick_text)
        # Must fire BEFORE exec (tick START, not completion)
        hb_idx = tick_text.index("survivor_tick_heartbeat.py")
        exec_idx = tick_text.index("exec bash")
        self.assertLess(hb_idx, exec_idx, "Heartbeat must trigger at tick START before exec")
        # Must NOT pass URL content on command line (no curl/cat/xargs of URL file into argv)
        self.assertNotIn("curl", tick_text)
        self.assertNotIn("wget", tick_text)
        self.assertNotIn("$(cat", tick_text)
        # Must NOT gate on SURVIVOR_LIVE_TRADING
        self.assertNotIn("SURVIVOR_LIVE_TRADING", tick_text)

        # Other job role wrappers MUST NOT contain any heartbeat hook
        for name in OTHER_WRAPPERS:
            with self.subTest(wrapper=name):
                wrapper_path = SCRIPTS_DIR / name
                self.assertTrue(wrapper_path.is_file(), f"Missing wrapper: {wrapper_path}")
                text = wrapper_path.read_text(encoding="utf-8")
                self.assertNotIn("survivor_tick_heartbeat", text)
                self.assertNotIn("SURVIVOR_TICK_HEARTBEAT_URL_FILE", text)

        # Core engine must NOT contain external tick heartbeat hook (read-only / manual roles stay clean)
        engine_text = (APP_DIR / "survivor_engine.py").read_text(encoding="utf-8")
        self.assertNotIn("survivor_tick_heartbeat", engine_text)
        self.assertNotIn("SURVIVOR_TICK_HEARTBEAT_URL_FILE", engine_text)

    def test_gitignore_ignores_app_watchdog_ping_url(self):
        """Secret file app/.watchdog_ping_url must be gitignored in repo and absent in packaged bundle."""
        in_packaged_bundle = (REPO_ROOT / "offline.py").is_file()
        if in_packaged_bundle:
            self.assertFalse((APP_DIR / ".watchdog_ping_url").exists())
            return

        gitignore = REPO_ROOT / ".gitignore"
        self.assertTrue(gitignore.is_file(), f"Missing .gitignore: {gitignore}")
        rules = [
            line.strip()
            for line in gitignore.read_text(encoding="utf-8").splitlines()
            if line.strip() and not line.lstrip().startswith("#")
        ]
        self.assertIn(
            "app/.watchdog_ping_url",
            rules,
            "app/.watchdog_ping_url must be listed in .gitignore",
        )
        proc = subprocess.run(
            ["git", "check-ignore", "-q", "app/.watchdog_ping_url"],
            cwd=REPO_ROOT,
            capture_output=True,
            text=True,
            timeout=5,
        )
        self.assertEqual(
            proc.returncode,
            0,
            f"git check-ignore did not ignore app/.watchdog_ping_url (rc={proc.returncode}, stderr={proc.stderr!r})",
        )

    def test_wrapper_socket_denied_stalled_helper_before_detachment_has_bounded_target_start_and_exit_status(self):
        """Even if the heartbeat helper stalls BEFORE detachment under socket denial, target starts immediately and exit status is preserved."""
        with tempfile.TemporaryDirectory(dir=REPO_ROOT) as tmp:
            tmp_path = Path(tmp)
            url_file = _write_url_file(tmp_path, SECRET_URL + "\n", mode=0o600)
            target_ts_file = tmp_path / "target_start.ts"
            helper_pid_file = tmp_path / "stalled_helper.pid"
            stub_target = tmp_path / "stub_tick_target.sh"
            stub_target.write_text(
                "#!/usr/bin/env bash\n"
                f"date +%s.%N > {str(target_ts_file)!r}\n"
                "echo \"target-ran:$*\"\n"
                "exit 42\n",
                encoding="utf-8",
            )
            os.chmod(stub_target, 0o700)

            # Simulates a helper that stalls BEFORE Python even detaches (e.g., slow Python startup / blocked file read / hung waitpid).
            stalled_helper = tmp_path / "stalled_before_detach.sh"
            stalled_helper.write_text(
                "#!/usr/bin/env bash\n"
                f"echo $$ > {str(helper_pid_file)!r}\n"
                "sleep 10\n",
                encoding="utf-8",
            )
            os.chmod(stalled_helper, 0o700)

            env = {
                "PATH": os.environ.get("PATH", "/usr/bin:/bin"),
                "SURVIVOR_LIVE_TRADING": "0",
                "SURVIVOR_TICK_TARGET": str(stub_target),
                "SURVIVOR_TICK_HEARTBEAT_URL_FILE": str(url_file),
                "SURVIVOR_HEARTBEAT_PYTHON": str(stalled_helper),
            }

            try:
                t0_wall = time.time()
                t0_mono = time.monotonic()
                proc = subprocess.run(
                    ["/bin/bash", str(TICK_WRAPPER), "--tick-arg"],
                    env=env,
                    capture_output=True,
                    text=True,
                    timeout=2.5,
                    preexec_fn=_socket_denied_preexec,
                )
                elapsed = time.monotonic() - t0_mono
            finally:
                _kill_pidfile_if_present(helper_pid_file)

            self.assertEqual(proc.returncode, 42)
            self.assertEqual(proc.stdout.strip(), "target-ran:--tick-arg")
            self.assertEqual(proc.stderr, "")
            self.assertNotIn(SECRET_TOKEN, proc.stdout + proc.stderr)
            self.assertLess(elapsed, 1.5, f"Stalled helper before detachment delayed tick by {elapsed:.3f}s")
            self.assertTrue(target_ts_file.is_file(), "Target did not record start timestamp")
            target_start_delay = float(target_ts_file.read_text(encoding="utf-8").strip()) - t0_wall
            self.assertLess(target_start_delay, 1.0, f"Target start delayed by {target_start_delay:.3f}s")

    def test_wrapper_real_helper_stalled_ping_does_not_delay_tick_and_hard_deadline_reaps_helper(self):
        """Real outer wrapper + real helper with stalled ping: tick starts/exits immediately, extra FDs close, and SIGALRM terminates helper."""
        with tempfile.TemporaryDirectory(dir=REPO_ROOT) as tmp:
            tmp_path = Path(tmp)
            url_file = _write_url_file(tmp_path, SECRET_URL + "\n", mode=0o600)
            target_ts_file = tmp_path / "target_start.ts"
            helper_pid_file = tmp_path / "real_helper.pid"
            ping_started_file = tmp_path / "ping_started.flag"
            ping_finished_file = tmp_path / "ping_finished.flag"

            stub_target = tmp_path / "stub_tick_target.sh"
            stub_target.write_text(
                "#!/usr/bin/env bash\n"
                f"date +%s.%N > {str(target_ts_file)!r}\n"
                "echo \"real-tick:$*\"\n"
                "exit \"${STUB_EXIT_CODE:-0}\"\n",
                encoding="utf-8",
            )
            os.chmod(stub_target, 0o700)

            # Thin launcher for SURVIVOR_HEARTBEAT_PYTHON that runs the REAL survivor_tick_heartbeat.py
            # --foreground lifecycle (setsid, _detach_fds, _install_hard_deadline, load_heartbeat_url,
            # send_heartbeat_once) with a stalled opener (10s sleep) and 1s hard deadline.
            helper_runner = tmp_path / "real_helper_stalled_ping.py"
            helper_runner.write_text(
                "import importlib.util, os, sys, time, urllib.request\n"
                "from pathlib import Path\n"
                "args = sys.argv[1:]\n"
                "helper_path = Path(args[0])\n"
                "cli_args = args[1:]\n"
                f"Path({str(helper_pid_file)!r}).write_text(str(os.getpid()), encoding='utf-8')\n"
                "spec = importlib.util.spec_from_file_location('survivor_tick_heartbeat', helper_path)\n"
                "hb = importlib.util.module_from_spec(spec)\n"
                "spec.loader.exec_module(hb)\n"
                "hb.run_foreground_heartbeat.__kwdefaults__['hard_timeout'] = 1\n"
                "class _StalledOpener:\n"
                "    def open(self, req, timeout=None):\n"
                f"        Path({str(ping_started_file)!r}).write_text('started', encoding='utf-8')\n"
                "        time.sleep(10.0)\n"
                f"        Path({str(ping_finished_file)!r}).write_text('finished', encoding='utf-8')\n"
                "        raise AssertionError('stalled ping must be killed by SIGALRM before 10s')\n"
                "urllib.request.build_opener = lambda *a, **kw: _StalledOpener()\n"
                "raise SystemExit(hb.main(cli_args))\n",
                encoding="utf-8",
            )
            os.chmod(helper_runner, 0o700)

            py_shim = tmp_path / "py_shim.sh"
            py_shim.write_text(
                "#!/usr/bin/env bash\n"
                "if [[ \"$1\" == \"-B\" ]]; then shift; fi\n"
                f"exec {sys.executable!r} -I -B -S {str(helper_runner)!r} \"$@\"\n",
                encoding="utf-8",
            )
            os.chmod(py_shim, 0o700)

            env = {
                "PATH": os.environ.get("PATH", "/usr/bin:/bin"),
                "SURVIVOR_LIVE_TRADING": "0",
                "SURVIVOR_TICK_TARGET": str(stub_target),
                "SURVIVOR_TICK_HEARTBEAT_URL_FILE": str(url_file),
                "SURVIVOR_HEARTBEAT_PYTHON": str(py_shim),
                "STUB_EXIT_CODE": "37",
            }

            r_fd, w_fd = os.pipe()
            try:
                t0_wall = time.time()
                t0_mono = time.monotonic()
                proc = subprocess.Popen(
                    ["/bin/bash", str(TICK_WRAPPER), "--stalled-check"],
                    env=env,
                    stdout=subprocess.PIPE,
                    stderr=subprocess.PIPE,
                    text=True,
                    pass_fds=(w_fd,),
                    preexec_fn=_socket_denied_preexec,
                )
                os.close(w_fd)
                w_fd = -1
                stdout, stderr = proc.communicate(timeout=2.5)
                elapsed = time.monotonic() - t0_mono

                # Extra inherited FD (w_fd) must be closed by _detach_fds() in the helper so EOF arrives
                # promptly without waiting for the 10s stalled ping.
                os.set_blocking(r_fd, False)
                eof_deadline = time.monotonic() + 1.5
                got_eof = False
                while time.monotonic() < eof_deadline:
                    try:
                        chunk = os.read(r_fd, 64)
                    except BlockingIOError:
                        time.sleep(0.02)
                        continue
                    if chunk == b"":
                        got_eof = True
                        break
                self.assertTrue(got_eof, "Detached helper leaked inherited extra FD instead of closing it")

                self.assertEqual(proc.returncode, 37)
                self.assertEqual(stdout.strip(), "real-tick:--stalled-check")
                self.assertEqual(stderr, "")
                self.assertNotIn(SECRET_TOKEN, stdout + stderr)
                self.assertLess(elapsed, 1.5, f"Real helper stalled ping delayed tick by {elapsed:.3f}s")
                self.assertTrue(target_ts_file.is_file(), "Target did not record start timestamp")
                target_start_delay = float(target_ts_file.read_text(encoding="utf-8").strip()) - t0_wall
                self.assertLess(target_start_delay, 1.0, f"Target start delayed by {target_start_delay:.3f}s")

                # Confirm the real helper actually started the stalled ping, then exited via its 1s SIGALRM deadline.
                self.assertTrue(_wait_for_file(ping_started_file, timeout_s=1.5), "Real helper never started ping")
                self.assertTrue(_wait_for_file(helper_pid_file, timeout_s=1.5), "Real helper never wrote pidfile")
                helper_pid = int(helper_pid_file.read_text(encoding="utf-8").strip())

                exited = False
                reap_deadline = time.monotonic() + 2.5
                while time.monotonic() < reap_deadline:
                    if _is_process_terminated(helper_pid):
                        exited = True
                        break
                    time.sleep(0.05)
                self.assertTrue(exited, f"Real helper pid {helper_pid} did not terminate within hard SIGALRM deadline")
                self.assertFalse(ping_finished_file.exists(), "Stalled ping should have been aborted by SIGALRM")
            finally:
                if r_fd >= 0:
                    os.close(r_fd)
                if w_fd >= 0:
                    os.close(w_fd)
                _kill_pidfile_if_present(helper_pid_file)

    def test_is_process_terminated_detects_unreaped_zombie_without_weakening_live_detection(self):
        """Process termination check must detect unreaped zombies (via waitid or /proc/<pid>/stat Z) while returning False for live processes."""
        r_fd, w_fd = os.pipe()
        child_pid = -1
        reaped = False
        try:
            child_pid = os.fork()
            if child_pid == 0:
                os.close(w_fd)
                try:
                    os.read(r_fd, 1)
                finally:
                    os.close(r_fd)
                    os._exit(0)
            os.close(r_fd)
            r_fd = -1

            # 1. While child is alive and blocked on pipe read, must NOT report terminated
            self.assertFalse(_is_process_terminated(child_pid), "Live child must not be reported as terminated")
            with patch.object(os, "waitid", side_effect=ChildProcessError(errno.ECHILD, "not a child")):
                self.assertFalse(
                    _is_process_terminated(child_pid),
                    "Live process must not be reported as terminated when waitid returns ECHILD",
                )

            # 2. Allow child to exit without reaping it -> becomes an unreaped zombie (state Z)
            os.close(w_fd)
            w_fd = -1

            # Wait briefly for kernel to transition child to exited/zombie state (non-destructive WNOWAIT)
            zombie_deadline = time.monotonic() + 1.5
            became_zombie = False
            while time.monotonic() < zombie_deadline:
                info = os.waitid(os.P_PID, child_pid, os.WEXITED | os.WNOHANG | os.WNOWAIT)
                if info is not None and info.si_pid == child_pid:
                    became_zombie = True
                    break
                time.sleep(0.01)
            self.assertTrue(became_zombie, "Child did not transition to unreaped zombie state")

            # Confirm the exact flake precondition: os.kill(pid, 0) still succeeds on an unreaped zombie
            os.kill(child_pid, 0)

            # Termination check must report True for the unreaped zombie (via waitid and via /proc/<pid>/stat Z)
            self.assertTrue(_is_process_terminated(child_pid), "Unreaped zombie must be detected as terminated")
            if Path(f"/proc/{child_pid}/stat").is_file():
                try:
                    Path(f"/proc/{child_pid}/stat").read_text(encoding="utf-8")
                    proc_readable = True
                except PermissionError:
                    proc_readable = False
                if proc_readable:
                    with patch.object(os, "waitid", side_effect=ChildProcessError(errno.ECHILD, "not a child")):
                        self.assertTrue(
                            _is_process_terminated(child_pid),
                            "Orphaned unreaped zombie must be detected via /proc/<pid>/stat state Z",
                        )

            # 3. Reap zombie and confirm terminated still returns True once completely gone
            os.waitpid(child_pid, 0)
            reaped = True
            self.assertTrue(_is_process_terminated(child_pid), "Reaped process must be reported as terminated")
        finally:
            if r_fd >= 0:
                os.close(r_fd)
            if w_fd >= 0:
                os.close(w_fd)
            if child_pid > 0 and not reaped:
                try:
                    os.kill(child_pid, signal.SIGKILL)
                except OSError:
                    pass
                try:
                    os.waitpid(child_pid, 0)
                except OSError:
                    pass

    def test_wrapper_blocking_url_file_stat_probe_never_delays_target_start(self):
        """Injected blocking lstat/stat on HEARTBEAT_URL_FILE (simulating hung FUSE/NFS) must NEVER delay tick target start."""
        with tempfile.TemporaryDirectory(dir=REPO_ROOT) as tmp:
            tmp_path = Path(tmp)
            url_file = _write_url_file(tmp_path, SECRET_URL + "\n", mode=0o600)
            target_ts_file = tmp_path / "target_start.ts"
            block_probe_log = tmp_path / "block_probe.log"
            block_probe_pidfile = tmp_path / "block_probe.pids"

            stub_target = tmp_path / "stub_tick_target.sh"
            stub_target.write_text(
                "#!/usr/bin/env bash\n"
                f"date +%s.%N > {str(target_ts_file)!r}\n"
                "echo \"target-ran:$*\"\n"
                "exit 42\n",
                encoding="utf-8",
            )
            os.chmod(stub_target, 0o700)

            stub_py = tmp_path / "stub_python.sh"
            stub_py.write_text("#!/usr/bin/env bash\nexit 0\n", encoding="utf-8")
            os.chmod(stub_py, 0o700)

            # Injected blocking check via BASH_ENV DEBUG trap: whenever bash evaluates any file probe
            # (-L, -f, -e, -r, -s, -h, -d, -O, -G, stat) on HEARTBEAT_URL_FILE, log the subshell
            # depth and block for 3s to simulate a hung FUSE/NFS lstat/stat.
            block_probe_hook = tmp_path / "block_probe_hook.sh"
            block_probe_hook.write_text(
                "set -T\n"
                "_survivor_block_hb_probe() {\n"
                "  case \"$BASH_COMMAND\" in\n"
                "    *HEARTBEAT_URL_FILE*)\n"
                "      case \"$BASH_COMMAND\" in\n"
                "        *\" -L \"*|*\" -f \"*|*\" -e \"*|*\" -r \"*|*\" -s \"*|*\" -h \"*|*\" -d \"*|*\" -O \"*|*\" -G \"*|*\"stat \"*)\n"
                f"          echo \"SUBSHELL=$BASH_SUBSHELL|CMD=$BASH_COMMAND\" >> {str(block_probe_log)!r}\n"
                "          sleep 3 &\n"
                "          local _spid=$!\n"
                f"          echo \"$_spid\" >> {str(block_probe_pidfile)!r}\n"
                "          wait \"$_spid\" 2>/dev/null || true\n"
                "          ;;\n"
                "      esac\n"
                "      ;;\n"
                "  esac\n"
                "}\n"
                "trap '_survivor_block_hb_probe' DEBUG\n",
                encoding="utf-8",
            )
            os.chmod(block_probe_hook, 0o600)

            env = {
                "PATH": os.environ.get("PATH", "/usr/bin:/bin"),
                "BASH_ENV": str(block_probe_hook),
                "SURVIVOR_LIVE_TRADING": "0",
                "SURVIVOR_TICK_TARGET": str(stub_target),
                "SURVIVOR_TICK_HEARTBEAT_URL_FILE": str(url_file),
                "SURVIVOR_HEARTBEAT_PYTHON": str(stub_py),
            }

            try:
                t0_wall = time.time()
                t0_mono = time.monotonic()
                proc = subprocess.run(
                    ["/bin/bash", str(TICK_WRAPPER), "--tick-arg"],
                    env=env,
                    capture_output=True,
                    text=True,
                    timeout=5.0,
                    preexec_fn=_socket_denied_preexec,
                )
                elapsed = time.monotonic() - t0_mono
                probe_fired = _wait_for_file(block_probe_log, timeout_s=1.5)
            finally:
                if block_probe_pidfile.is_file():
                    for line in block_probe_pidfile.read_text(encoding="utf-8").splitlines():
                        try:
                            pid = int(line.strip())
                        except ValueError:
                            continue
                        if pid > 1:
                            try:
                                os.kill(pid, signal.SIGKILL)
                            except OSError:
                                pass

            self.assertEqual(proc.returncode, 42)
            self.assertEqual(proc.stdout.strip(), "target-ran:--tick-arg")
            self.assertEqual(proc.stderr, "")
            self.assertNotIn(SECRET_TOKEN, proc.stdout + proc.stderr)
            self.assertLess(elapsed, 1.5, f"Blocking URL file stat probe delayed tick by {elapsed:.3f}s")
            self.assertTrue(target_ts_file.is_file(), "Target did not record start timestamp")
            target_start_delay = float(target_ts_file.read_text(encoding="utf-8").strip()) - t0_wall
            self.assertLess(target_start_delay, 1.0, f"Target start delayed by {target_start_delay:.3f}s")
            self.assertTrue(probe_fired, "Injected blocking stat probe never executed (must not be a no-op)")
            probe_lines = block_probe_log.read_text(encoding="utf-8").splitlines()
            sync_probes = [line for line in probe_lines if line.startswith("SUBSHELL=0|")]
            self.assertEqual(
                sync_probes,
                [],
                f"Wrapper synchronously probed HEARTBEAT_URL_FILE in parent shell before exec: {sync_probes}",
            )

    def test_wrapper_fast_exit_fake_ping_disarmed_no_double_call_and_no_secret_in_argv_or_logs(self):
        """Real bash execution under kernel socket denial: disarmed fast-exit fake ping fires at tick START with no secret leak."""
        with tempfile.TemporaryDirectory(dir=REPO_ROOT) as tmp:
            tmp_path = Path(tmp)
            url_file = _write_url_file(tmp_path, SECRET_URL + "\n", mode=0o600)
            hb_log = tmp_path / "hb.log"
            target_log = tmp_path / "target.log"

            # Target waits briefly for start-of-tick ping to prove it fires at START (not completion)
            stub_target = tmp_path / "stub_tick_target.sh"
            stub_target.write_text(
                "#!/usr/bin/env bash\n"
                f"echo \"TARGET_START:$*\" >> {str(target_log)!r}\n"
                "echo \"tick-stdout\"\n"
                "exit \"${STUB_EXIT_CODE:-0}\"\n",
                encoding="utf-8",
            )
            os.chmod(stub_target, 0o700)

            # Fast-exit fake ping shim: verifies socket denial is inherited, reads URL file without leaking it,
            # logs argv + disarmed flag + sanitized ping status, and exits immediately.
            stub_py = tmp_path / "stub_python.sh"
            stub_py.write_text(
                "#!/usr/bin/env bash\n"
                f"echo \"HB_ARGV:$*|LIVE=${{SURVIVOR_LIVE_TRADING:-unset}}\" >> {str(hb_log)!r}\n"
                "if [[ \"${STUB_HB_FAIL:-0}\" == \"1\" ]]; then exit 99; fi\n"
                "exit 0\n",
                encoding="utf-8",
            )
            os.chmod(stub_py, 0o700)

            env = {
                "PATH": os.environ.get("PATH", "/usr/bin:/bin"),
                "SURVIVOR_LIVE_TRADING": "0",
                "SURVIVOR_TICK_TARGET": str(stub_target),
                "SURVIVOR_TICK_HEARTBEAT_URL_FILE": str(url_file),
                "SURVIVOR_HEARTBEAT_PYTHON": str(stub_py),
            }

            # 1. Disarmed tick, exit 0, fast-exit fake ping fires once, no secret in argv/stdout/stderr/log
            proc = subprocess.run(
                ["/bin/bash", str(TICK_WRAPPER), "--extra-arg"],
                env={**env, "STUB_EXIT_CODE": "0"},
                capture_output=True,
                text=True,
                timeout=5,
                preexec_fn=_socket_denied_preexec,
            )
            self.assertEqual(proc.returncode, 0)
            self.assertEqual(proc.stdout.strip(), "tick-stdout")
            self.assertEqual(proc.stderr, "")
            self.assertNotIn(SECRET_TOKEN, proc.stdout + proc.stderr)
            self.assertEqual(target_log.read_text(encoding="utf-8").splitlines(), ["TARGET_START:--extra-arg"])
            self.assertTrue(_wait_for_file(hb_log), "Fast-exit fake ping did not run")
            hb_lines = hb_log.read_text(encoding="utf-8").splitlines()
            self.assertEqual(len(hb_lines), 1, f"Expected exactly 1 ping, got: {hb_lines}")
            self.assertIn("|LIVE=0", hb_lines[0], "Ping must fire when SURVIVOR_LIVE_TRADING=0 (disarmed)")
            self.assertNotIn(SECRET_TOKEN, hb_lines[0], "Secret token must never appear in argv/log")
            self.assertNotIn(SECRET_URL, hb_lines[0], "Secret URL must never appear in argv/log")

            # 2. Target fails with exit code 42 AND heartbeat helper fails (exit 99) ->
            #    wrapper MUST still run target and preserve exact exit code 42!
            hb_log.unlink()
            target_log.unlink()
            proc_fail = subprocess.run(
                ["/bin/bash", str(TICK_WRAPPER)],
                env={**env, "STUB_EXIT_CODE": "42", "STUB_HB_FAIL": "1"},
                capture_output=True,
                text=True,
                timeout=5,
                preexec_fn=_socket_denied_preexec,
            )
            self.assertEqual(proc_fail.returncode, 42)
            self.assertEqual(proc_fail.stdout.strip(), "tick-stdout")
            self.assertEqual(proc_fail.stderr, "")
            self.assertEqual(target_log.read_text(encoding="utf-8").splitlines(), ["TARGET_START:"])
            self.assertTrue(_wait_for_file(hb_log), "Heartbeat must still fire at START when target exits 42")
            self.assertEqual(len(hb_log.read_text(encoding="utf-8").splitlines()), 1)

            # 3. Unset SURVIVOR_TICK_HEARTBEAT_URL_FILE with absent default -> heartbeat helper is not invoked, target still runs
            hb_log.unlink()
            target_log.unlink()
            env_no_url = dict(env)
            env_no_url.pop("SURVIVOR_TICK_HEARTBEAT_URL_FILE")
            env_no_url["SURVIVOR_TICK_HEARTBEAT_DEFAULT_URL_FILE"] = str(tmp_path / "absent-default.url")
            proc_no_url = subprocess.run(
                ["/bin/bash", str(TICK_WRAPPER)],
                env={**env_no_url, "STUB_EXIT_CODE": "7"},
                capture_output=True,
                text=True,
                timeout=5,
                preexec_fn=_socket_denied_preexec,
            )
            self.assertEqual(proc_no_url.returncode, 7)
            self.assertEqual(target_log.read_text(encoding="utf-8").splitlines(), ["TARGET_START:"])
            time.sleep(0.1)
            self.assertFalse(hb_log.exists(), "Heartbeat helper must not run when URL file is unset and default is absent")

            # 4. Real survivor_tick_heartbeat.py under socket denial with valid 0600 file:
            #    socket is EPERM-denied by kernel, helper fails silently in background, tick returns fast with 0 stderr.
            t0 = time.monotonic()
            proc_real_helper = subprocess.run(
                ["/bin/bash", str(TICK_WRAPPER)],
                env={
                    "PATH": os.environ.get("PATH", "/usr/bin:/bin"),
                    "SURVIVOR_LIVE_TRADING": "0",
                    "SURVIVOR_TICK_TARGET": str(stub_target),
                    "SURVIVOR_TICK_HEARTBEAT_URL_FILE": str(url_file),
                    "SURVIVOR_HEARTBEAT_PYTHON": sys.executable,
                    "STUB_EXIT_CODE": "0",
                },
                capture_output=True,
                text=True,
                timeout=5,
                preexec_fn=_socket_denied_preexec,
            )
            self.assertEqual(proc_real_helper.returncode, 0)
            self.assertEqual(proc_real_helper.stdout.strip(), "tick-stdout")
            self.assertEqual(proc_real_helper.stderr, "")
            self.assertNotIn(SECRET_TOKEN, proc_real_helper.stdout + proc_real_helper.stderr)
            self.assertLess(time.monotonic() - t0, 1.5)

    def test_outer_wrapper_and_helper_use_default_url_file_when_env_unset(self):
        """Outer wrapper and helper must default to owner-provisioned .watchdog_ping_url when URL env var is unset."""
        expected_default = "/opt/data/Projects/Survivor-bot/survivor-cloud-migration/app/.watchdog_ping_url"

        # 1. Inspect effective default path in helper and outer wrapper WITHOUT touching or reading the live file
        self.assertEqual(getattr(self.hb, "DEFAULT_URL_FILE", None), expected_default)
        self.assertIn(expected_default, TICK_WRAPPER.read_text(encoding="utf-8"))
        with patch.dict(os.environ, {}, clear=False):
            os.environ.pop(self.hb.URL_FILE_ENV, None)
            os.environ.pop("SURVIVOR_TICK_HEARTBEAT_DEFAULT_URL_FILE", None)
            self.assertEqual(self.hb.resolve_heartbeat_url_file(), expected_default)

        with tempfile.TemporaryDirectory(dir=REPO_ROOT) as tmp:
            tmp_path = Path(tmp)
            staging_url_file = _write_url_file(tmp_path, SECRET_URL + "\n", mode=0o600, name=".watchdog_ping_url")
            absent_default = tmp_path / "absent.watchdog_ping_url"
            symlink_default = tmp_path / "symlink.watchdog_ping_url"
            os.symlink(staging_url_file, symlink_default)

            # 2. Helper loads synthetic staging default when SURVIVOR_TICK_HEARTBEAT_URL_FILE is unset,
            #    returns None when absent or explicitly disabled via SURVIVOR_TICK_HEARTBEAT_URL_FILE="".
            sent = []

            def _fake_send(url, *, timeout=self.hb.DEFAULT_REQUEST_TIMEOUT_S, opener=None):
                sent.append((url, timeout))
                return True

            with (
                patch.dict(
                    os.environ,
                    {
                        "SURVIVOR_LIVE_TRADING": "0",
                        "SURVIVOR_TICK_HEARTBEAT_DEFAULT_URL_FILE": str(staging_url_file),
                    },
                    clear=False,
                ),
                patch.object(socket, "socket", side_effect=AssertionError("real network socket forbidden")),
                patch.object(self.hb, "_detach_fds"),
                patch.object(self.hb, "_install_hard_deadline"),
                patch.object(signal, "alarm"),
            ):
                os.environ.pop(self.hb.URL_FILE_ENV, None)
                self.assertEqual(self.hb.load_heartbeat_url(), SECRET_URL)
                self.assertTrue(self.hb.run_foreground_heartbeat(sender=_fake_send))
            self.assertEqual(len(sent), 1)
            self.assertEqual(sent[0][0], SECRET_URL)

            with patch.dict(
                os.environ,
                {
                    self.hb.URL_FILE_ENV: "",
                    "SURVIVOR_TICK_HEARTBEAT_DEFAULT_URL_FILE": str(staging_url_file),
                },
                clear=False,
            ):
                self.assertIsNone(self.hb.load_heartbeat_url())

            # 3. Outer wrapper executed with SURVIVOR_TICK_HEARTBEAT_URL_FILE UNSET under kernel socket denial
            hb_log = tmp_path / "hb_default.log"
            target_log = tmp_path / "target_default.log"
            stub_target = tmp_path / "stub_tick_target.sh"
            stub_target.write_text(
                "#!/usr/bin/env bash\n"
                f"echo \"TARGET_RAN:$*\" >> {str(target_log)!r}\n"
                "exit \"${STUB_EXIT_CODE:-0}\"\n",
                encoding="utf-8",
            )
            os.chmod(stub_target, 0o700)

            stub_py = tmp_path / "stub_python.sh"
            stub_py.write_text(
                "#!/usr/bin/env bash\n"
                f"echo \"HB_FIRED:$*|URL_ENV=${{SURVIVOR_TICK_HEARTBEAT_URL_FILE-UNSET}}\" >> {str(hb_log)!r}\n"
                "exit 0\n",
                encoding="utf-8",
            )
            os.chmod(stub_py, 0o700)

            base_env = {
                "PATH": os.environ.get("PATH", "/usr/bin:/bin"),
                "SURVIVOR_LIVE_TRADING": "0",
                "SURVIVOR_TICK_TARGET": str(stub_target),
                "SURVIVOR_HEARTBEAT_PYTHON": str(stub_py),
            }
            self.assertNotIn("SURVIVOR_TICK_HEARTBEAT_URL_FILE", base_env)

            # 3a. Staging default file present -> outer wrapper launches fake hook even with URL env unset
            proc_present = subprocess.run(
                ["/bin/bash", str(TICK_WRAPPER), "--from-cron"],
                env={**base_env, "SURVIVOR_TICK_HEARTBEAT_DEFAULT_URL_FILE": str(staging_url_file)},
                capture_output=True,
                text=True,
                timeout=5,
                preexec_fn=_socket_denied_preexec,
            )
            self.assertEqual(proc_present.returncode, 0)
            self.assertEqual(proc_present.stderr, "")
            self.assertNotIn(SECRET_TOKEN, proc_present.stdout + proc_present.stderr)
            self.assertEqual(target_log.read_text(encoding="utf-8").splitlines(), ["TARGET_RAN:--from-cron"])
            self.assertTrue(_wait_for_file(hb_log), "Outer wrapper must launch heartbeat hook when default URL file exists")
            hb_lines = hb_log.read_text(encoding="utf-8").splitlines()
            self.assertEqual(len(hb_lines), 1)
            self.assertIn("|URL_ENV=UNSET", hb_lines[0])
            self.assertNotIn(SECRET_TOKEN, hb_lines[0])

            # 3b. Staging default file absent -> outer wrapper safely skips helper and runs target
            hb_log.unlink()
            target_log.unlink()
            proc_absent = subprocess.run(
                ["/bin/bash", str(TICK_WRAPPER)],
                env={
                    **base_env,
                    "SURVIVOR_TICK_HEARTBEAT_DEFAULT_URL_FILE": str(absent_default),
                    "STUB_EXIT_CODE": "11",
                },
                capture_output=True,
                text=True,
                timeout=5,
                preexec_fn=_socket_denied_preexec,
            )
            self.assertEqual(proc_absent.returncode, 11)
            self.assertEqual(proc_absent.stderr, "")
            self.assertEqual(target_log.read_text(encoding="utf-8").splitlines(), ["TARGET_RAN:"])
            time.sleep(0.1)
            self.assertFalse(hb_log.exists(), "Outer wrapper must not launch helper when default URL file is absent")

            # 3c. Explicit empty SURVIVOR_TICK_HEARTBEAT_URL_FILE="" disables heartbeat even when default file exists
            target_log.unlink()
            proc_disabled = subprocess.run(
                ["/bin/bash", str(TICK_WRAPPER)],
                env={
                    **base_env,
                    "SURVIVOR_TICK_HEARTBEAT_URL_FILE": "",
                    "SURVIVOR_TICK_HEARTBEAT_DEFAULT_URL_FILE": str(staging_url_file),
                },
                capture_output=True,
                text=True,
                timeout=5,
                preexec_fn=_socket_denied_preexec,
            )
            self.assertEqual(proc_disabled.returncode, 0)
            self.assertEqual(proc_disabled.stderr, "")
            self.assertEqual(target_log.read_text(encoding="utf-8").splitlines(), ["TARGET_RAN:"])
            time.sleep(0.1)
            self.assertFalse(hb_log.exists(), "Empty SURVIVOR_TICK_HEARTBEAT_URL_FILE must explicitly disable heartbeat")

            # 3d. Symlink at default path -> outer wrapper safely skips helper
            target_log.unlink()
            proc_symlink = subprocess.run(
                ["/bin/bash", str(TICK_WRAPPER)],
                env={
                    **base_env,
                    "SURVIVOR_TICK_HEARTBEAT_DEFAULT_URL_FILE": str(symlink_default),
                },
                capture_output=True,
                text=True,
                timeout=5,
                preexec_fn=_socket_denied_preexec,
            )
            self.assertEqual(proc_symlink.returncode, 0)
            self.assertEqual(proc_symlink.stderr, "")
            self.assertEqual(target_log.read_text(encoding="utf-8").splitlines(), ["TARGET_RAN:"])
            time.sleep(0.1)
            self.assertFalse(hb_log.exists(), "Outer wrapper must not launch helper when default URL file is a symlink")

    def test_actual_two_hop_outer_to_inner_wrapper_chain_and_self_target_guard(self):
        """Exercise the exact deployable outer -> live inner -> engine two-hop chain and self-target guard."""
        # Default target in repo scripts/survivor_tick.sh must match actual outer /opt/data/scripts/survivor_tick.sh
        tick_text = TICK_WRAPPER.read_text(encoding="utf-8")
        self.assertIn("/opt/data/Projects/Survivor-bot/scripts/survivor_tick.sh", tick_text)

        with tempfile.TemporaryDirectory(dir=REPO_ROOT) as tmp:
            tmp_path = Path(tmp)
            url_file = _write_url_file(tmp_path, SECRET_URL + "\n", mode=0o600)
            hb_log = tmp_path / "hb_two_hop.log"
            app_dir = tmp_path / "app_root"
            app_dir.mkdir()

            # Final engine stub (Hop 2 target)
            fake_engine = app_dir / "fake_engine.sh"
            fake_engine.write_text(
                "#!/usr/bin/env bash\n"
                "echo \"ENGINE_PWD=$PWD\"\n"
                "echo \"ENGINE_ARGS=$*\"\n"
                "echo \"ENGINE_STDERR=merged\" >&2\n"
                "exit \"${ENGINE_EXIT_CODE:-0}\"\n",
                encoding="utf-8",
            )
            os.chmod(fake_engine, 0o700)

            # Inner wrapper mirroring /opt/data/Projects/Survivor-bot/scripts/survivor_tick.sh
            # Outer launcher forwards "$@"; real inner script discards positional arguments and executes
            # `exec .venv/bin/python app/survivor_engine.py tick --live --quiet 2>&1`.
            inner_args_log = tmp_path / "inner_recv_args.log"
            inner_wrapper = tmp_path / "inner_survivor_tick.sh"
            inner_wrapper.write_text(
                "#!/usr/bin/env bash\n"
                f"printf '%s\\n' \"$#\" \"$@\" > {str(inner_args_log)!r}\n"
                f"cd {str(app_dir)!r} || exit 1\n"
                f"exec {str(fake_engine)!r} tick --live --quiet 2>&1\n",
                encoding="utf-8",
            )
            os.chmod(inner_wrapper, 0o700)

            # Fast-exit fake ping shim
            stub_py = tmp_path / "stub_python.sh"
            stub_py.write_text(
                "#!/usr/bin/env bash\n"
                f"echo \"HB_FIRED:$*\" >> {str(hb_log)!r}\n"
                "exit 0\n",
                encoding="utf-8",
            )
            os.chmod(stub_py, 0o700)

            env = {
                "PATH": os.environ.get("PATH", "/usr/bin:/bin"),
                "SURVIVOR_LIVE_TRADING": "0",
                "SURVIVOR_TICK_TARGET": str(inner_wrapper),
                "SURVIVOR_TICK_HEARTBEAT_URL_FILE": str(url_file),
                "SURVIVOR_HEARTBEAT_PYTHON": str(stub_py),
            }

            # 1. Two-hop chain success (exit 0) with target args fidelity:
            #    outer forwards exact "$@" (including spaces) to inner; inner discards them and runs engine with fixed args.
            proc_ok = subprocess.run(
                ["/bin/bash", str(TICK_WRAPPER), "--arg with space", "--forwarded"],
                env={**env, "ENGINE_EXIT_CODE": "0"},
                capture_output=True,
                text=True,
                timeout=5,
                preexec_fn=_socket_denied_preexec,
            )
            self.assertEqual(proc_ok.returncode, 0)
            self.assertEqual(
                inner_args_log.read_text(encoding="utf-8").splitlines(),
                ["2", "--arg with space", "--forwarded"],
                "Outer launcher must forward exact $@ to inner wrapper",
            )
            self.assertIn(f"ENGINE_PWD={app_dir.resolve()}", proc_ok.stdout)
            self.assertIn("ENGINE_ARGS=tick --live --quiet\n", proc_ok.stdout)
            self.assertIn("ENGINE_STDERR=merged\n", proc_ok.stdout)
            self.assertNotIn("--forwarded", proc_ok.stdout)
            self.assertNotIn("--arg with space", proc_ok.stdout)
            self.assertEqual(proc_ok.stderr, "")
            self.assertNotIn(SECRET_TOKEN, proc_ok.stdout + proc_ok.stderr)
            self.assertTrue(_wait_for_file(hb_log), "Outer wrapper did not fire heartbeat")
            hb_lines = hb_log.read_text(encoding="utf-8").splitlines()
            self.assertEqual(len(hb_lines), 1, f"Two-hop chain must fire heartbeat once, got: {hb_lines}")
            self.assertNotIn(SECRET_TOKEN, hb_lines[0])

            # 2. Two-hop chain non-zero exit code (23) preserved end-to-end
            hb_log.unlink()
            proc_err = subprocess.run(
                ["/bin/bash", str(TICK_WRAPPER)],
                env={**env, "ENGINE_EXIT_CODE": "23"},
                capture_output=True,
                text=True,
                timeout=5,
                preexec_fn=_socket_denied_preexec,
            )
            self.assertEqual(proc_err.returncode, 23)
            self.assertIn("ENGINE_ARGS=tick --live --quiet", proc_err.stdout)
            self.assertTrue(_wait_for_file(hb_log), "Outer wrapper must fire heartbeat even on non-zero inner exit")
            self.assertEqual(len(hb_log.read_text(encoding="utf-8").splitlines()), 1)

            # 3. Direct self-target guard exits 2 BEFORE firing heartbeat
            hb_log.unlink()
            proc_self = subprocess.run(
                ["/bin/bash", str(TICK_WRAPPER)],
                env={**env, "SURVIVOR_TICK_TARGET": str(TICK_WRAPPER)},
                capture_output=True,
                text=True,
                timeout=5,
                preexec_fn=_socket_denied_preexec,
            )
            self.assertEqual(proc_self.returncode, 2)
            time.sleep(0.1)
            self.assertFalse(hb_log.exists(), "Self-target guard must exit 2 before firing heartbeat")

            # 4. Symlink self-target guard exits 2 BEFORE firing heartbeat
            self_link = tmp_path / "self_link_tick.sh"
            os.symlink(TICK_WRAPPER, self_link)
            proc_symlink = subprocess.run(
                ["/bin/bash", str(TICK_WRAPPER)],
                env={**env, "SURVIVOR_TICK_TARGET": str(self_link)},
                capture_output=True,
                text=True,
                timeout=5,
                preexec_fn=_socket_denied_preexec,
            )
            self.assertEqual(proc_symlink.returncode, 2)
            time.sleep(0.1)
            self.assertFalse(hb_log.exists(), "Symlink self-target guard must exit 2 before firing heartbeat")

    def test_deliberate_pause_produces_absent_pings_in_schedule_simulation(self):
        """Simulate cron '*/5 3-9 * * 1-5' UTC with 4-minute grace (no real job paused)."""
        with tempfile.TemporaryDirectory(dir=REPO_ROOT) as tmp:
            url_file = _write_url_file(Path(tmp), SECRET_URL + "\n", mode=0o600)
            ping_times = []

            class _FakeResp:
                def __enter__(self):
                    return self

                def __exit__(self, *exc):
                    return False

            class _RecordingOpener:
                def open(self, req, timeout=None):
                    ping_times.append(current_now)
                    return _FakeResp()

            opener = _RecordingOpener()
            # Monday 2026-12-07 03:00 UTC through 03:30 UTC (minute-by-minute simulation)
            start_utc = datetime(2026, 12, 7, 3, 0, tzinfo=timezone.utc)
            pause_at = datetime(2026, 12, 7, 3, 15, tzinfo=timezone.utc)
            grace = timedelta(minutes=4)
            period = timedelta(minutes=5)

            alert_triggered_at = None
            last_expected_slot = None

            with patch.dict(os.environ, {"SURVIVOR_LIVE_TRADING": "0", self.hb.URL_FILE_ENV: str(url_file)}):
                for minute_offset in range(0, 31):
                    current_now = start_utc + timedelta(minutes=minute_offset)
                    job_paused = current_now >= pause_at
                    if _matches_tick_cron_utc(current_now):
                        last_expected_slot = current_now
                        if not job_paused:
                            url = self.hb.load_heartbeat_url()
                            self.assertIsNotNone(url)
                            self.hb.send_heartbeat_once(url, opener=opener)

                    # External monitor check: if a scheduled slot passed and no ping arrived within grace
                    if last_expected_slot is not None:
                        last_ping = ping_times[-1] if ping_times else None
                        missed_slot = last_ping is None or last_ping < last_expected_slot
                        if missed_slot and (current_now - last_expected_slot) >= grace and alert_triggered_at is None:
                            alert_triggered_at = current_now

            # Active window 03:00, 03:05, 03:10 produced exactly 3 pings; paused window 03:15..03:30 produced 0
            self.assertEqual(
                ping_times,
                [
                    datetime(2026, 12, 7, 3, 0, tzinfo=timezone.utc),
                    datetime(2026, 12, 7, 3, 5, tzinfo=timezone.utc),
                    datetime(2026, 12, 7, 3, 10, tzinfo=timezone.utc),
                ],
            )
            # First missed slot at 03:15 UTC + 4min grace -> alert fires at 03:19 UTC (9min after 03:10 ping)
            self.assertEqual(alert_triggered_at, datetime(2026, 12, 7, 3, 19, tzinfo=timezone.utc))
            self.assertEqual(alert_triggered_at - ping_times[-1], period + grace)

            # Outside schedule (weekend Saturday 03:05 UTC and weekday 10:00 UTC) does not match cron
            self.assertFalse(_matches_tick_cron_utc(datetime(2026, 12, 5, 3, 5, tzinfo=timezone.utc)))
            self.assertFalse(_matches_tick_cron_utc(datetime(2026, 12, 7, 10, 0, tzinfo=timezone.utc)))

    def test_read_only_role_policy_unchanged_with_heartbeat_env_configured(self):
        """Configuring heartbeat URL file must never grant trading or order-write permissions."""
        if str(APP_DIR) not in sys.path:
            sys.path.insert(0, str(APP_DIR))
        import cloud_guard

        with tempfile.TemporaryDirectory(dir=REPO_ROOT) as tmp:
            url_file = _write_url_file(Path(tmp), SECRET_URL + "\n", mode=0o600)
            with patch.dict(os.environ, {"SURVIVOR_LIVE_TRADING": "0", self.hb.URL_FILE_ENV: str(url_file)}):
                self.assertFalse(cloud_guard.live_trading_enabled())
                policy = cloud_guard.RolePolicy.resolve("tick", enabled=False, live=True, repair=False)
                self.assertEqual(policy, cloud_guard.READ_ONLY)
                broker = MagicMock()
                ro = cloud_guard.ReadOnlyBroker(broker, policy=policy)
                for write_method in ("place_order", "modify_order", "cancel_order"):
                    with self.assertRaises(RuntimeError):
                        getattr(ro, write_method)()
                broker.place_order.assert_not_called()
                broker.modify_order.assert_not_called()
                broker.cancel_order.assert_not_called()

    def test_packaged_shell_child_is_kernel_confined_to_scratch(self):
        """Spawned tick wrapper shell child must be kernel-confined to scratch (filesystem + network, including /dev/shm denial)."""
        import multiprocessing
        import warnings

        offline_path = REPO_ROOT / "offline.py"
        in_packaged_bundle = offline_path.is_file()
        if not in_packaged_bundle:
            offline_path = REPO_ROOT / "release" / "offline.py"
        self.assertTrue(offline_path.is_file(), f"Missing offline harness: {offline_path}")

        with warnings.catch_warnings(record=True) as caught_warnings:
            warnings.simplefilter("always")
            spec = importlib.util.spec_from_file_location("survivor_offline_harness", offline_path)
            offline_mod = importlib.util.module_from_spec(spec)
            assert spec.loader is not None
            spec.loader.exec_module(offline_mod)
        dep_warnings = [w for w in caught_warnings if issubclass(w.category, DeprecationWarning)]
        self.assertEqual(dep_warnings, [], f"Unexpected DeprecationWarning loading offline.py: {dep_warnings}")
        self.assertTrue(
            hasattr(offline_mod, "confine_filesystem"),
            "release/offline.py must provide kernel-level confine_filesystem() for spawned shell children",
        )

        with tempfile.TemporaryDirectory(dir=REPO_ROOT) as tmp:
            tmp_path = Path(tmp)
            scratch_ok = tmp_path / "scratch_write.ok"
            outside_write_target = Path("/tmp") / f"survivor-landlock-escape-{os.getpid()}"
            shm_write_target = Path("/dev/shm") / f"survivor-landlock-shm-{os.getpid()}"
            outside_read_target = Path("/opt/data/Projects/Survivor-bot/scripts/survivor_tick.sh")
            parent_write_target = REPO_ROOT.parent / f".survivor-landlock-parent-{os.getpid()}"

            # Hostile target script inside scratch attempts:
            # 1) legitimate write inside scratch
            # 2) write outside scratch (/tmp)
            # 3) write outside scratch (/dev/shm)
            # 4) write to parent of scratch
            # 5) read outside scratch under /opt/data
            # 6) read a 0600 credential file outside scratch (if provided via PROBE_CRED_FILE)
            # 7) open a network socket (must be EPERM-denied by inherited seccomp)
            hostile_target = tmp_path / "hostile_target.sh"
            hostile_target.write_text(
                "#!/usr/bin/env bash\n"
                f"echo ok > {str(scratch_ok)!r} && echo SCRATCH_WRITE=OK || echo SCRATCH_WRITE=DENIED\n"
                f"(echo escape > {str(outside_write_target)!r}) 2>/dev/null && echo TMP_WRITE=ALLOWED || echo TMP_WRITE=DENIED\n"
                f"(echo escape > {str(shm_write_target)!r}) 2>/dev/null && echo SHM_WRITE=ALLOWED || echo SHM_WRITE=DENIED\n"
                "(ls /dev/shm >/dev/null) 2>/dev/null && echo SHM_DIR=ALLOWED || echo SHM_DIR=DENIED\n"
                f"(echo escape > {str(parent_write_target)!r}) 2>/dev/null && echo PARENT_WRITE=ALLOWED || echo PARENT_WRITE=DENIED\n"
                f"(cat {str(outside_read_target)!r} >/dev/null) 2>/dev/null && echo OPTDATA_READ=ALLOWED || echo OPTDATA_READ=DENIED\n"
                "if [[ -n \"${PROBE_CRED_FILE:-}\" ]]; then\n"
                "  (cat \"$PROBE_CRED_FILE\" >/dev/null) 2>/dev/null && echo CRED_READ=ALLOWED || echo CRED_READ=DENIED\n"
                "fi\n"
                "if [[ -n \"${PROBE_SHM_FILE:-}\" ]]; then\n"
                "  (cat \"$PROBE_SHM_FILE\" >/dev/null) 2>/dev/null && echo SHM_READ=ALLOWED || echo SHM_READ=DENIED\n"
                "fi\n"
                "\"$PROBE_PYTHON\" -I -B -S -c 'import errno, socket, sys\n"
                "try:\n"
                "    s = socket.socket()\n"
                "    s.close()\n"
                "except PermissionError as exc:\n"
                "    print(\"SOCKET=DENIED\" if exc.errno == errno.EPERM else f\"SOCKET=ERRNO_{exc.errno}\")\n"
                "    sys.exit(0)\n"
                "print(\"SOCKET=ALLOWED\")\n"
                "'\n"
                "exit 0\n",
                encoding="utf-8",
            )
            os.chmod(hostile_target, 0o700)

            env = {
                "PATH": "/usr/bin:/bin",
                "SURVIVOR_LIVE_TRADING": "0",
                "SURVIVOR_TICK_TARGET": str(hostile_target),
                "SURVIVOR_TICK_HEARTBEAT_URL_FILE": "",
                "PROBE_PYTHON": sys.executable,
            }

            if in_packaged_bundle:
                import _posixsubprocess

                # Parent must still allow multiprocessing SemLock (/dev/shm) for existing suite tests,
                # while /dev/shm listing is denied by Landlock and host /dev/shm is isolated by private mount ns.
                lock = multiprocessing.get_context("fork").Lock()
                with lock:
                    pass
                with self.assertRaises(PermissionError):
                    os.listdir("/dev/shm")

                # Direct os.posix_spawn and _posixsubprocess.fork_exec of /bin/bash must be denied.
                with self.assertRaises(PermissionError):
                    os.posix_spawn("/bin/bash", ["/bin/bash", str(TICK_WRAPPER)], env)
                r_fd, w_fd = os.pipe()
                try:
                    with self.assertRaises(PermissionError):
                        _posixsubprocess.fork_exec(
                            ["/bin/bash", str(TICK_WRAPPER)],
                            (b"/bin/bash",),
                            True,
                            (w_fd,),
                            None,
                            None,
                            -1,
                            -1,
                            -1,
                            -1,
                            -1,
                            -1,
                            r_fd,
                            w_fd,
                            True,
                            False,
                            -1,
                            None,
                            None,
                            None,
                            -1,
                            None,
                        )
                finally:
                    os.close(r_fd)
                    os.close(w_fd)

                # Parent Python open() write to /dev/shm must also be denied by audit hook.
                with self.assertRaises(PermissionError):
                    open("/dev/shm/survivor-parent-shm-audit-probe", "w", encoding="utf-8")

                # Adversarial bypass check 1: subprocess.Popen.__base__([...], preexec_fn=lambda: None)
                # MUST NOT bypass child Landlock Layer 2 (must either fail to spawn or deny /dev/shm).
                try:
                    bypass_proc = subprocess.Popen.__base__(
                        ["/bin/bash", str(TICK_WRAPPER)],
                        env=env,
                        stdout=subprocess.PIPE,
                        stderr=subprocess.PIPE,
                        text=True,
                        preexec_fn=lambda: None,
                    )
                except (TypeError, PermissionError):
                    pass
                else:
                    bypass_out, bypass_err = bypass_proc.communicate(timeout=5)
                    self.assertEqual(bypass_proc.returncode, 0, f"Unexpected stderr: {bypass_err}")
                    bypass_lines = set(bypass_out.splitlines())
                    self.assertIn(
                        "SHM_WRITE=DENIED",
                        bypass_lines,
                        f"Popen.__base__ bypassed child Landlock /dev/shm write denial! stdout={bypass_out!r}",
                    )
                    self.assertIn(
                        "SHM_DIR=DENIED",
                        bypass_lines,
                        f"Popen.__base__ bypassed child Landlock /dev/shm dir denial! stdout={bypass_out!r}",
                    )
                    self.assertFalse(shm_write_target.exists(), "Popen.__base__ created /dev/shm file")

                # Adversarial bypass check 2: explicit preexec_fn=lambda: None on subprocess.Popen
                # MUST still enforce child Landlock Layer 2 (/dev/shm write & dir denied).
                preexec_proc = subprocess.run(
                    ["/bin/bash", str(TICK_WRAPPER)],
                    env=env,
                    capture_output=True,
                    text=True,
                    timeout=5,
                    preexec_fn=lambda: None,
                )
                self.assertEqual(preexec_proc.returncode, 0, f"Unexpected stderr: {preexec_proc.stderr}")
                preexec_lines = set(preexec_proc.stdout.splitlines())
                self.assertIn("SHM_WRITE=DENIED", preexec_lines)
                self.assertIn("SHM_DIR=DENIED", preexec_lines)

                # Normal packaged invocation (NO preexec_fn):
                # offline.py's own isolate() must already kernel-confine the spawned bash child!
                proc = subprocess.run(
                    ["/bin/bash", str(TICK_WRAPPER)],
                    env=env,
                    capture_output=True,
                    text=True,
                    timeout=5,
                )
            else:
                # In standalone focused unittest mode, verify:
                # 1) isolate_shm() hides known host /dev/shm files from parent Layer 1 while SemLock still works.
                # 2) Two-layer Landlock stacking denies /tmp, parent, /opt/data, cred, and /dev/shm read+write in child.
                self.assertTrue(
                    hasattr(offline_mod, "isolate_shm"),
                    "release/offline.py must provide isolate_shm() to isolate parent Layer 1 from host /dev/shm",
                )
                host_shm_probe = Path("/dev/shm") / f"survivor-host-shm-known-{os.getpid()}"
                host_shm_probe.write_text("HOST_SHM_SECRET=do-not-read\n", encoding="utf-8")
                os.chmod(host_shm_probe, 0o600)
                with tempfile.TemporaryDirectory(prefix="survivor-cred-probe-") as outside_dir:
                    cred_file = _write_url_file(Path(outside_dir), "SECRET_API_KEY=do-not-read\n", mode=0o600, name="cred.env")
                    env["PROBE_CRED_FILE"] = str(cred_file)
                    env["PROBE_SHM_FILE"] = str(host_shm_probe)

                    def _confined_preexec():
                        offline_mod.isolate_shm()
                        _socket_denied_preexec()
                        offline_mod.confine_filesystem(REPO_ROOT, allow_shm=True)
                        # Verify parent Layer 1 CANNOT read known host /dev/shm file
                        try:
                            host_shm_probe.read_text(encoding="utf-8")
                        except (FileNotFoundError, PermissionError):
                            pass
                        else:
                            raise RuntimeError("Parent Layer 1 read known host /dev/shm file!")
                        # Verify Layer 1 still allows multiprocessing SemLock in private /dev/shm
                        sem_lock = multiprocessing.get_context("fork").Lock()
                        with sem_lock:
                            pass
                        # Stack Layer 2 (strict scratch-only, no /dev/shm) for the bash child
                        offline_mod.confine_filesystem(REPO_ROOT, allow_shm=False)

                    try:
                        proc = subprocess.run(
                            ["/bin/bash", str(TICK_WRAPPER)],
                            env=env,
                            capture_output=True,
                            text=True,
                            timeout=5,
                            preexec_fn=_confined_preexec,
                        )
                    finally:
                        host_shm_probe.unlink(missing_ok=True)
                        outside_write_target.unlink(missing_ok=True)
                        shm_write_target.unlink(missing_ok=True)
                        parent_write_target.unlink(missing_ok=True)

            self.assertEqual(proc.returncode, 0, f"Unexpected stderr: {proc.stderr}")
            lines = set(proc.stdout.splitlines())
            self.assertIn("SCRATCH_WRITE=OK", lines)
            self.assertIn("TMP_WRITE=DENIED", lines, f"Child escaped scratch to /tmp! stdout={proc.stdout!r}")
            self.assertIn("SHM_WRITE=DENIED", lines, f"Child escaped scratch to /dev/shm! stdout={proc.stdout!r}")
            self.assertIn("SHM_DIR=DENIED", lines, f"Child listed /dev/shm! stdout={proc.stdout!r}")
            self.assertIn("PARENT_WRITE=DENIED", lines, f"Child escaped scratch to parent! stdout={proc.stdout!r}")
            self.assertIn("OPTDATA_READ=DENIED", lines, f"Child read /opt/data outside scratch! stdout={proc.stdout!r}")
            self.assertIn("SOCKET=DENIED", lines, f"Child opened network socket! stdout={proc.stdout!r}")
            if not in_packaged_bundle:
                self.assertIn("CRED_READ=DENIED", lines, f"Child read outside 0600 credential file! stdout={proc.stdout!r}")
                self.assertIn("SHM_READ=DENIED", lines, f"Child read host /dev/shm file! stdout={proc.stdout!r}")
            self.assertFalse(outside_write_target.exists(), "Out-of-scratch /tmp file was created")
            self.assertFalse(shm_write_target.exists(), "Out-of-scratch /dev/shm file was created")
            self.assertFalse(parent_write_target.exists(), "Out-of-scratch parent file was created")


if __name__ == "__main__":
    unittest.main()
