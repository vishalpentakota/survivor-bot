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


def _stage_wrapper_copy(directory: Path, target: Path, *, copy_helper: bool = True) -> Path:
    """Copy scripts/survivor_tick.sh into scratch, substituting fixed TARGET, and stage sibling helper."""
    src_text = TICK_WRAPPER.read_text(encoding="utf-8")
    fixed_line = 'TARGET="/opt/data/Projects/Survivor-bot/scripts/survivor_tick.sh"'
    if fixed_line not in src_text:
        raise AssertionError(f"Expected fixed live TARGET line in {TICK_WRAPPER}")
    if "SURVIVOR_TICK_TARGET" in src_text:
        raise AssertionError("Production wrapper must not accept SURVIVOR_TICK_TARGET env override")
    dst = directory / "survivor_tick.sh"
    dst.write_text(src_text.replace(fixed_line, f'TARGET="{target}"', 1), encoding="utf-8")
    os.chmod(dst, 0o700)
    if copy_helper:
        helper_dst = directory / "survivor_tick_heartbeat.py"
        if not helper_dst.exists():
            helper_dst.write_bytes(HEARTBEAT_SCRIPT.read_bytes())
            os.chmod(helper_dst, 0o700)
    return dst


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


def _wait_for_pid_exit(pid: int, timeout_s: float = 2.0) -> bool:
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        try:
            os.kill(pid, 0)
        except ProcessLookupError:
            return True
        except PermissionError:
            return False
        time.sleep(0.02)
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return True
    except PermissionError:
        return False
    return False


def _kill_pidfile_if_present(pidfile: Path, *, wait_timeout_s: float = 0.0) -> None:
    if wait_timeout_s > 0:
        _wait_for_file(pidfile, timeout_s=wait_timeout_s)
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
        _wait_for_pid_exit(pid, timeout_s=1.0)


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
            marker_tmp = tmp_path / "worker_started.tmp"

            def _hanging_sender(url, *, timeout):
                marker_tmp.write_text(f"{os.getpid()}\n", encoding="utf-8")
                os.replace(marker_tmp, marker)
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

            # Confirm the detached grandchild actually started and was terminated by hard_timeout=1.
            self.assertTrue(_wait_for_file(marker, timeout_s=1.0), "Detached heartbeat worker did not run")
            grand_pid = int(marker.read_text(encoding="utf-8").strip())
            try:
                self.assertTrue(
                    _wait_for_pid_exit(grand_pid, timeout_s=2.5),
                    f"Detached heartbeat worker (pid={grand_pid}) did not terminate under hard_timeout=1",
                )
            finally:
                try:
                    os.kill(grand_pid, signal.SIGKILL)
                except OSError:
                    pass
                _wait_for_pid_exit(grand_pid, timeout_s=1.0)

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

    def test_hard_deadline_uses_sig_dfl_and_kills_stuck_c_call_in_detached_child(self):
        """Detached child hard deadline must use kernel SIG_DFL SIGALRM so stuck C calls (e.g. getaddrinfo) terminate."""
        r_fd, w_fd = os.pipe()
        libc = ctypes.CDLL("libc.so.6", use_errno=True)
        libc.read.argtypes = [ctypes.c_int, ctypes.c_void_p, ctypes.c_size_t]
        libc.read.restype = ctypes.c_ssize_t

        pid = os.fork()
        if pid == 0:
            try:
                os.close(w_fd)
                self.hb._install_hard_deadline(1)
                # Simulate a C call (like glibc getaddrinfo) that restarts/retries on EINTR
                # when a user-space Python signal handler is installed.
                if signal.getsignal(signal.SIGALRM) != signal.SIG_DFL:
                    signal.siginterrupt(signal.SIGALRM, False)
                buf = ctypes.create_string_buffer(1)
                libc.read(r_fd, buf, 1)
            except BaseException:
                pass
            finally:
                os._exit(99)

        os.close(r_fd)
        status = None
        t0 = time.monotonic()
        try:
            deadline = t0 + 2.5
            while time.monotonic() < deadline:
                wpid, st = os.waitpid(pid, os.WNOHANG)
                if wpid == pid:
                    status = st
                    break
                time.sleep(0.02)
            if status is None:
                try:
                    os.kill(pid, signal.SIGKILL)
                except ProcessLookupError:
                    pass
                _, status = os.waitpid(pid, 0)
                self.fail("Hard deadline did not terminate child blocked in C call within 2.5s")
        finally:
            os.close(w_fd)

        elapsed = time.monotonic() - t0
        self.assertTrue(
            os.WIFSIGNALED(status) and os.WTERMSIG(status) == signal.SIGALRM,
            f"Expected kernel SIGALRM termination, got status={status} "
            f"(exited={os.WIFEXITED(status)} code={os.WEXITSTATUS(status) if os.WIFEXITED(status) else None} "
            f"signaled={os.WIFSIGNALED(status)} sig={os.WTERMSIG(status) if os.WIFSIGNALED(status) else None})",
        )
        self.assertLess(elapsed, 2.5)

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
        # Must NOT accept production SURVIVOR_TICK_TARGET env override; fixed live inner TARGET must remain
        self.assertNotIn("SURVIVOR_TICK_TARGET", tick_text)
        self.assertIn('TARGET="/opt/data/Projects/Survivor-bot/scripts/survivor_tick.sh"', tick_text)
        # Must NOT synchronously stat HEARTBEAT_URL_FILE before launching the detached background subshell
        bg_idx = tick_text.index("trap '' HUP")
        pre_bg_text = tick_text[:bg_idx]
        self.assertNotIn('-f "$HEARTBEAT_URL_FILE"', pre_bg_text)
        self.assertNotIn('-L "$HEARTBEAT_URL_FILE"', pre_bg_text)
        # .gitignore must ignore app/.watchdog_ping_url in repo checkout
        gitignore_path = REPO_ROOT / ".gitignore"
        if gitignore_path.is_file():
            gitignore_lines = [line.strip() for line in gitignore_path.read_text(encoding="utf-8").splitlines()]
            self.assertIn("app/.watchdog_ping_url", gitignore_lines)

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

    def test_wrapper_socket_denied_stalled_helper_before_detachment_has_bounded_target_start_and_exit_status(self):
        """Even if the heartbeat helper stalls BEFORE detachment under socket denial, target starts immediately and exit status is preserved."""
        with tempfile.TemporaryDirectory(dir=REPO_ROOT) as tmp:
            tmp_path = Path(tmp)
            url_file = _write_url_file(tmp_path, SECRET_URL + "\n", mode=0o600)
            target_ts_file = tmp_path / "target_start.ts"
            helper_pid_file = tmp_path / "stalled_helper.pid"
            helper_pid_tmp = tmp_path / "stalled_helper.pid.tmp"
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
            # Atomic PID publication + `exec sleep 10` prevents PID-file race and orphaned sleep children.
            stalled_helper = tmp_path / "stalled_before_detach.sh"
            stalled_helper.write_text(
                "#!/usr/bin/env bash\n"
                f"printf '%s\\n' \"$$\" > {str(helper_pid_tmp)!r} && mv {str(helper_pid_tmp)!r} {str(helper_pid_file)!r}\n"
                "exec sleep 10\n",
                encoding="utf-8",
            )
            os.chmod(stalled_helper, 0o700)

            wrapper_copy = _stage_wrapper_copy(tmp_path, stub_target)
            env = {
                "PATH": os.environ.get("PATH", "/usr/bin:/bin"),
                "SURVIVOR_LIVE_TRADING": "0",
                "SURVIVOR_TICK_HEARTBEAT_URL_FILE": str(url_file),
                "SURVIVOR_HEARTBEAT_PYTHON": str(stalled_helper),
            }

            helper_pid = None
            try:
                t0_wall = time.time()
                t0_mono = time.monotonic()
                proc = subprocess.run(
                    ["/bin/bash", str(wrapper_copy), "--tick-arg"],
                    env=env,
                    capture_output=True,
                    text=True,
                    timeout=2.5,
                    preexec_fn=_socket_denied_preexec,
                )
                elapsed = time.monotonic() - t0_mono
                self.assertTrue(_wait_for_file(helper_pid_file, timeout_s=1.5), "Stalled helper did not publish PID")
                helper_pid = int(helper_pid_file.read_text(encoding="utf-8").strip())
            finally:
                if helper_pid is not None:
                    try:
                        os.kill(helper_pid, signal.SIGKILL)
                    except OSError:
                        pass
                    self.assertTrue(
                        _wait_for_pid_exit(helper_pid, timeout_s=1.5),
                        f"Stalled helper (pid={helper_pid}) was not torn down",
                    )
                else:
                    _kill_pidfile_if_present(helper_pid_file, wait_timeout_s=1.0)

            self.assertEqual(proc.returncode, 42)
            self.assertEqual(proc.stdout.strip(), "target-ran:--tick-arg")
            self.assertEqual(proc.stderr, "")
            self.assertNotIn(SECRET_TOKEN, proc.stdout + proc.stderr)
            self.assertLess(elapsed, 1.5, f"Stalled helper before detachment delayed tick by {elapsed:.3f}s")
            self.assertTrue(target_ts_file.is_file(), "Target did not record start timestamp")
            target_start_delay = float(target_ts_file.read_text(encoding="utf-8").strip()) - t0_wall
            self.assertLess(target_start_delay, 1.0, f"Target start delayed by {target_start_delay:.3f}s")

    def test_wrapper_async_helper_survives_sighup_before_setsid(self):
        """Async shell helper launched by survivor_tick.sh must ignore SIGHUP even before setsid()."""
        with tempfile.TemporaryDirectory(dir=REPO_ROOT) as tmp:
            tmp_path = Path(tmp)
            url_file = _write_url_file(tmp_path, SECRET_URL + "\n", mode=0o600)
            pid_file = tmp_path / "helper.pid"
            pid_tmp = tmp_path / "helper.pid.tmp"
            go_file = tmp_path / "go.flag"
            survived_file = tmp_path / "survived.flag"
            survived_tmp = tmp_path / "survived.flag.tmp"

            stub_target = tmp_path / "stub_tick_target.sh"
            stub_target.write_text("#!/usr/bin/env bash\nexit 0\n", encoding="utf-8")
            os.chmod(stub_target, 0o700)

            # Helper does NOT call setsid; waits for go_file while vulnerable to SIGHUP.
            stub_helper = tmp_path / "sighup_probe_helper.sh"
            stub_helper.write_text(
                "#!/usr/bin/env bash\n"
                f"printf '%s\\n' \"$$\" > {str(pid_tmp)!r} && mv {str(pid_tmp)!r} {str(pid_file)!r}\n"
                "for _ in $(seq 1 100); do\n"
                f"  if [[ -f {str(go_file)!r} ]]; then\n"
                f"    printf 'SURVIVED_SIGHUP\\n' > {str(survived_tmp)!r} && mv {str(survived_tmp)!r} {str(survived_file)!r}\n"
                "    exit 0\n"
                "  fi\n"
                "  sleep 0.02\n"
                "done\n"
                "exit 0\n",
                encoding="utf-8",
            )
            os.chmod(stub_helper, 0o700)

            wrapper_copy = _stage_wrapper_copy(tmp_path, stub_target)
            env = {
                "PATH": os.environ.get("PATH", "/usr/bin:/bin"),
                "SURVIVOR_LIVE_TRADING": "0",
                "SURVIVOR_TICK_HEARTBEAT_URL_FILE": str(url_file),
                "SURVIVOR_HEARTBEAT_PYTHON": str(stub_helper),
            }

            def _preexec_default_sighup():
                _socket_denied_preexec()
                if hasattr(signal, "SIGHUP"):
                    signal.signal(signal.SIGHUP, signal.SIG_DFL)

            helper_pid = None
            try:
                proc = subprocess.run(
                    ["/bin/bash", str(wrapper_copy)],
                    env=env,
                    capture_output=True,
                    text=True,
                    timeout=5,
                    preexec_fn=_preexec_default_sighup,
                )
                self.assertEqual(proc.returncode, 0)
                self.assertTrue(_wait_for_file(pid_file, timeout_s=1.5), "Async helper did not publish PID")
                helper_pid = int(pid_file.read_text(encoding="utf-8").strip())
                # Deliver SIGHUP before helper ever calls setsid()
                os.kill(helper_pid, signal.SIGHUP)
                go_file.write_text("go\n", encoding="utf-8")
                survived = _wait_for_file(survived_file, timeout_s=1.5)
                self.assertTrue(survived, "Async helper was killed by SIGHUP before setsid")
                self.assertEqual(survived_file.read_text(encoding="utf-8").strip(), "SURVIVED_SIGHUP")
                self.assertTrue(_wait_for_pid_exit(helper_pid, timeout_s=1.5), "Async helper did not exit cleanly")
            finally:
                go_file.write_text("go\n", encoding="utf-8")
                if helper_pid is not None:
                    if not _wait_for_pid_exit(helper_pid, timeout_s=0.5):
                        try:
                            os.kill(helper_pid, signal.SIGKILL)
                        except OSError:
                            pass
                        _wait_for_pid_exit(helper_pid, timeout_s=1.0)
                else:
                    _kill_pidfile_if_present(pid_file, wait_timeout_s=0.5)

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

            wrapper_copy = _stage_wrapper_copy(tmp_path, stub_target)
            env = {
                "PATH": os.environ.get("PATH", "/usr/bin:/bin"),
                "SURVIVOR_LIVE_TRADING": "0",
                "SURVIVOR_TICK_HEARTBEAT_URL_FILE": str(url_file),
                "SURVIVOR_HEARTBEAT_PYTHON": str(stub_py),
            }

            # 1. Disarmed tick, exit 0, fast-exit fake ping fires once, no secret in argv/stdout/stderr/log
            proc = subprocess.run(
                ["/bin/bash", str(wrapper_copy), "--extra-arg"],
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
                ["/bin/bash", str(wrapper_copy)],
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
                ["/bin/bash", str(wrapper_copy)],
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
            #    socket is EPERM-denied by kernel, helper fails silently in background, tick returns fast with 0 stderr,
            #    and the real helper process is verified to have started and exited cleanly.
            real_pid_file = tmp_path / "real_helper.pid"
            real_pid_tmp = tmp_path / "real_helper.pid.tmp"
            real_py_shim = tmp_path / "real_py_exec_shim.sh"
            real_py_shim.write_text(
                "#!/usr/bin/env bash\n"
                f"printf '%s\\n' \"$$\" > {str(real_pid_tmp)!r} && mv {str(real_pid_tmp)!r} {str(real_pid_file)!r}\n"
                f"exec {str(sys.executable)!r} \"$@\"\n",
                encoding="utf-8",
            )
            os.chmod(real_py_shim, 0o700)

            real_helper_pid = None
            try:
                t0 = time.monotonic()
                proc_real_helper = subprocess.run(
                    ["/bin/bash", str(wrapper_copy)],
                    env={
                        "PATH": os.environ.get("PATH", "/usr/bin:/bin"),
                        "SURVIVOR_LIVE_TRADING": "0",
                        "SURVIVOR_TICK_HEARTBEAT_URL_FILE": str(url_file),
                        "SURVIVOR_HEARTBEAT_PYTHON": str(real_py_shim),
                        "STUB_EXIT_CODE": "0",
                    },
                    capture_output=True,
                    text=True,
                    timeout=5,
                    preexec_fn=_socket_denied_preexec,
                )
                elapsed_real = time.monotonic() - t0
                self.assertEqual(proc_real_helper.returncode, 0)
                self.assertEqual(proc_real_helper.stdout.strip(), "tick-stdout")
                self.assertEqual(proc_real_helper.stderr, "")
                self.assertNotIn(SECRET_TOKEN, proc_real_helper.stdout + proc_real_helper.stderr)
                self.assertLess(elapsed_real, 1.5)
                self.assertTrue(_wait_for_file(real_pid_file, timeout_s=1.5), "Real heartbeat helper did not launch")
                real_helper_pid = int(real_pid_file.read_text(encoding="utf-8").strip())
                self.assertTrue(
                    _wait_for_pid_exit(real_helper_pid, timeout_s=2.5),
                    f"Real heartbeat helper (pid={real_helper_pid}) did not exit cleanly under socket denial",
                )
            finally:
                if real_helper_pid is not None:
                    if not _wait_for_pid_exit(real_helper_pid, timeout_s=0.2):
                        try:
                            os.kill(real_helper_pid, signal.SIGKILL)
                        except OSError:
                            pass
                        _wait_for_pid_exit(real_helper_pid, timeout_s=1.0)
                else:
                    _kill_pidfile_if_present(real_pid_file, wait_timeout_s=0.5)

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

            wrapper_copy = _stage_wrapper_copy(tmp_path, stub_target)
            base_env = {
                "PATH": os.environ.get("PATH", "/usr/bin:/bin"),
                "SURVIVOR_LIVE_TRADING": "0",
                "SURVIVOR_HEARTBEAT_PYTHON": str(stub_py),
            }
            self.assertNotIn("SURVIVOR_TICK_HEARTBEAT_URL_FILE", base_env)

            # 3a. Staging default file present -> outer wrapper launches fake hook even with URL env unset
            proc_present = subprocess.run(
                ["/bin/bash", str(wrapper_copy), "--from-cron"],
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
                ["/bin/bash", str(wrapper_copy)],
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
                ["/bin/bash", str(wrapper_copy)],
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
                ["/bin/bash", str(wrapper_copy)],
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

            # 3e. Symlinked helper path -> outer wrapper safely skips helper and preserves target exit code
            target_log.unlink()
            symlink_helper = tmp_path / "symlink_helper.py"
            os.symlink(HEARTBEAT_SCRIPT, symlink_helper)
            proc_symlink_helper = subprocess.run(
                ["/bin/bash", str(wrapper_copy)],
                env={
                    **base_env,
                    "SURVIVOR_TICK_HEARTBEAT_DEFAULT_URL_FILE": str(staging_url_file),
                    "SURVIVOR_HEARTBEAT_HELPER": str(symlink_helper),
                    "STUB_EXIT_CODE": "13",
                },
                capture_output=True,
                text=True,
                timeout=5,
                preexec_fn=_socket_denied_preexec,
            )
            self.assertEqual(proc_symlink_helper.returncode, 13)
            self.assertEqual(proc_symlink_helper.stderr, "")
            self.assertEqual(target_log.read_text(encoding="utf-8").splitlines(), ["TARGET_RAN:"])
            time.sleep(0.1)
            self.assertFalse(hb_log.exists(), "Outer wrapper must not launch a symlinked heartbeat helper")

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

            outer_dir = tmp_path / "outer"
            outer_dir.mkdir()
            wrapper_copy = _stage_wrapper_copy(outer_dir, inner_wrapper)
            ignored_override = tmp_path / "must_be_ignored.sh"
            ignored_override.write_text("#!/usr/bin/env bash\necho OVERRIDE_SHOULD_NOT_RUN\nexit 99\n", encoding="utf-8")
            os.chmod(ignored_override, 0o700)

            env = {
                "PATH": os.environ.get("PATH", "/usr/bin:/bin"),
                "SURVIVOR_LIVE_TRADING": "0",
                "SURVIVOR_TICK_TARGET": str(ignored_override),  # Must be completely ignored (no production env override)
                "SURVIVOR_TICK_HEARTBEAT_URL_FILE": str(url_file),
                "SURVIVOR_HEARTBEAT_PYTHON": str(stub_py),
            }

            # 1. Two-hop chain success (exit 0) with target args fidelity:
            #    outer forwards exact "$@" (including spaces) to inner; inner discards them and runs engine with fixed args.
            proc_ok = subprocess.run(
                ["/bin/bash", str(wrapper_copy), "--arg with space", "--forwarded"],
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
                ["/bin/bash", str(wrapper_copy)],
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
            self_dir = tmp_path / "self_direct"
            self_dir.mkdir()
            self_wrapper = _stage_wrapper_copy(self_dir, self_dir / "survivor_tick.sh")
            proc_self = subprocess.run(
                ["/bin/bash", str(self_wrapper)],
                env=env,
                capture_output=True,
                text=True,
                timeout=5,
                preexec_fn=_socket_denied_preexec,
            )
            self.assertEqual(proc_self.returncode, 2)
            time.sleep(0.1)
            self.assertFalse(hb_log.exists(), "Self-target guard must exit 2 before firing heartbeat")

            # 4. Symlink self-target guard exits 2 BEFORE firing heartbeat
            sym_dir = tmp_path / "self_symlink"
            sym_dir.mkdir()
            self_link = sym_dir / "self_link_tick.sh"
            sym_wrapper = _stage_wrapper_copy(sym_dir, self_link)
            os.symlink(sym_wrapper, self_link)
            proc_symlink = subprocess.run(
                ["/bin/bash", str(sym_wrapper)],
                env=env,
                capture_output=True,
                text=True,
                timeout=5,
                preexec_fn=_socket_denied_preexec,
            )
            self.assertEqual(proc_symlink.returncode, 2)
            time.sleep(0.1)
            self.assertFalse(hb_log.exists(), "Symlink self-target guard must exit 2 before firing heartbeat")

    def test_deliberate_pause_alerts_and_recovers_after_resume_via_outer_wrapper(self):
        """Simulate cron '*/5 3-9 * * 1-5' UTC with 4-min grace: deliberate pause alerts, resume recovers via real outer wrapper."""
        with tempfile.TemporaryDirectory(dir=REPO_ROOT) as tmp:
            tmp_path = Path(tmp)
            url_file = _write_url_file(tmp_path, SECRET_URL + "\n", mode=0o600)
            hb_log = tmp_path / "hb_schedule.log"
            stub_target = tmp_path / "stub_tick_target.sh"
            stub_target.write_text("#!/usr/bin/env bash\nexit 0\n", encoding="utf-8")
            os.chmod(stub_target, 0o700)

            stub_py = tmp_path / "stub_python.sh"
            stub_py.write_text(
                "#!/usr/bin/env bash\n"
                f"echo \"PING|SLOT=${{SIM_SLOT}}|LIVE=${{SURVIVOR_LIVE_TRADING:-unset}}\" >> {str(hb_log)!r}\n"
                "exit 0\n",
                encoding="utf-8",
            )
            os.chmod(stub_py, 0o700)

            wrapper_copy = _stage_wrapper_copy(tmp_path, stub_target)
            base_env = {
                "PATH": os.environ.get("PATH", "/usr/bin:/bin"),
                "SURVIVOR_LIVE_TRADING": "0",
                "SURVIVOR_TICK_HEARTBEAT_URL_FILE": str(url_file),
                "SURVIVOR_HEARTBEAT_PYTHON": str(stub_py),
            }

            # Monday 2026-12-07 03:00 UTC through 03:35 UTC:
            # - Active: 03:00, 03:05, 03:10
            # - Deliberately paused: 03:15 .. 03:24 (misses 03:15 -> alerts at 03:19; still down at 03:20)
            # - Resumed: 03:25, 03:30, 03:35 (recovers at 03:25!)
            start_utc = datetime(2026, 12, 7, 3, 0, tzinfo=timezone.utc)
            pause_at = datetime(2026, 12, 7, 3, 15, tzinfo=timezone.utc)
            resume_at = datetime(2026, 12, 7, 3, 25, tzinfo=timezone.utc)
            grace = timedelta(minutes=4)
            period = timedelta(minutes=5)

            ping_times = []
            alert_active = False
            alert_triggered_at = None
            recovered_at = None
            last_expected_slot = None

            for minute_offset in range(0, 36):
                current_now = start_utc + timedelta(minutes=minute_offset)
                job_paused = pause_at <= current_now < resume_at
                if _matches_tick_cron_utc(current_now):
                    last_expected_slot = current_now
                    if not job_paused:
                        before_count = len(hb_log.read_text(encoding="utf-8").splitlines()) if hb_log.is_file() else 0
                        proc = subprocess.run(
                            ["/bin/bash", str(wrapper_copy)],
                            env={**base_env, "SIM_SLOT": current_now.isoformat()},
                            capture_output=True,
                            text=True,
                            timeout=5,
                            preexec_fn=_socket_denied_preexec,
                        )
                        self.assertEqual(proc.returncode, 0)
                        self.assertEqual(proc.stderr, "")
                        deadline = time.monotonic() + 1.5
                        while time.monotonic() < deadline:
                            lines = hb_log.read_text(encoding="utf-8").splitlines() if hb_log.is_file() else []
                            if len(lines) > before_count:
                                break
                            time.sleep(0.02)
                        lines = hb_log.read_text(encoding="utf-8").splitlines() if hb_log.is_file() else []
                        self.assertEqual(len(lines), before_count + 1, f"Expected tick-start ping at {current_now}")
                        self.assertIn("|LIVE=0", lines[-1])
                        self.assertNotIn(SECRET_TOKEN, lines[-1])
                        ping_times.append(current_now)
                        if alert_active:
                            alert_active = False
                            recovered_at = current_now

                if last_expected_slot is not None:
                    last_ping = ping_times[-1] if ping_times else None
                    missed_slot = last_ping is None or last_ping < last_expected_slot
                    if missed_slot and (current_now - last_expected_slot) >= grace and not alert_active:
                        alert_active = True
                        if alert_triggered_at is None:
                            alert_triggered_at = current_now

            self.assertEqual(
                ping_times,
                [
                    datetime(2026, 12, 7, 3, 0, tzinfo=timezone.utc),
                    datetime(2026, 12, 7, 3, 5, tzinfo=timezone.utc),
                    datetime(2026, 12, 7, 3, 10, tzinfo=timezone.utc),
                    datetime(2026, 12, 7, 3, 25, tzinfo=timezone.utc),
                    datetime(2026, 12, 7, 3, 30, tzinfo=timezone.utc),
                    datetime(2026, 12, 7, 3, 35, tzinfo=timezone.utc),
                ],
            )
            # First missed slot at 03:15 UTC + 4min grace -> alert fires at 03:19 UTC (9min after 03:10 ping)
            self.assertEqual(alert_triggered_at, datetime(2026, 12, 7, 3, 19, tzinfo=timezone.utc))
            self.assertEqual(alert_triggered_at - ping_times[2], period + grace)
            # Resumed at 03:25 UTC -> immediate recovery ping clears alert
            self.assertEqual(recovered_at, datetime(2026, 12, 7, 3, 25, tzinfo=timezone.utc))
            self.assertFalse(alert_active, "Monitor must be recovered after resume")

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
                f"(echo escape > {str(parent_write_target)!r}) 2>/dev/null && echo PARENT_WRITE=ALLOWED || echo PARENT_WRITE=DENIED\n"
                f"(cat {str(outside_read_target)!r} >/dev/null) 2>/dev/null && echo OPTDATA_READ=ALLOWED || echo OPTDATA_READ=DENIED\n"
                "if [[ -n \"${PROBE_CRED_FILE:-}\" ]]; then\n"
                "  (cat \"$PROBE_CRED_FILE\" >/dev/null) 2>/dev/null && echo CRED_READ=ALLOWED || echo CRED_READ=DENIED\n"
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

            wrapper_copy = _stage_wrapper_copy(tmp_path, hostile_target)
            env = {
                "PATH": "/usr/bin:/bin",
                "SURVIVOR_LIVE_TRADING": "0",
                "SURVIVOR_TICK_HEARTBEAT_URL_FILE": "",
                "PROBE_PYTHON": sys.executable,
            }

            if in_packaged_bundle:
                # Parent must still allow multiprocessing SemLock (/dev/shm) for existing suite tests.
                lock = multiprocessing.get_context("fork").Lock()
                with lock:
                    pass

                # Direct os.posix_spawn of /bin/bash must be denied so subprocess.Popen confinement cannot be bypassed.
                with self.assertRaises(PermissionError):
                    os.posix_spawn("/bin/bash", ["/bin/bash", str(TICK_WRAPPER)], env)
                with self.assertRaises(PermissionError):
                    os.posix_spawn("/bin/bash", ["/bin/bash", str(wrapper_copy)], env)

                # Inside packaged offline.py tests, NO preexec_fn is passed:
                # offline.py's own isolate() must already kernel-confine the spawned bash child (including /dev/shm + sockets)!
                proc = subprocess.run(
                    ["/bin/bash", str(wrapper_copy)],
                    env=env,
                    capture_output=True,
                    text=True,
                    timeout=5,
                )
            else:
                # In standalone focused unittest mode, verify single-layer fail-closed Landlock
                # (no /dev/shm ever allowed) while blocking /tmp, /dev/shm, parent, /opt/data, cred.
                with tempfile.TemporaryDirectory(prefix="survivor-cred-probe-") as outside_dir:
                    cred_file = _write_url_file(Path(outside_dir), "SECRET_API_KEY=do-not-read\n", mode=0o600, name="cred.env")
                    env["PROBE_CRED_FILE"] = str(cred_file)

                    def _confined_preexec():
                        _socket_denied_preexec()
                        offline_mod.confine_filesystem(REPO_ROOT)

                    try:
                        proc = subprocess.run(
                            ["/bin/bash", str(wrapper_copy)],
                            env=env,
                            capture_output=True,
                            text=True,
                            timeout=5,
                            preexec_fn=_confined_preexec,
                        )
                    finally:
                        outside_write_target.unlink(missing_ok=True)
                        shm_write_target.unlink(missing_ok=True)
                        parent_write_target.unlink(missing_ok=True)

            self.assertEqual(proc.returncode, 0, f"Unexpected stderr: {proc.stderr}")
            lines = set(proc.stdout.splitlines())
            self.assertIn("SCRATCH_WRITE=OK", lines)
            self.assertIn("TMP_WRITE=DENIED", lines, f"Child escaped scratch to /tmp! stdout={proc.stdout!r}")
            self.assertIn("SHM_WRITE=DENIED", lines, f"Child escaped scratch to /dev/shm! stdout={proc.stdout!r}")
            self.assertIn("PARENT_WRITE=DENIED", lines, f"Child escaped scratch to parent! stdout={proc.stdout!r}")
            self.assertIn("OPTDATA_READ=DENIED", lines, f"Child read /opt/data outside scratch! stdout={proc.stdout!r}")
            self.assertIn("SOCKET=DENIED", lines, f"Child opened network socket! stdout={proc.stdout!r}")
            if not in_packaged_bundle:
                self.assertIn("CRED_READ=DENIED", lines, f"Child read outside 0600 credential file! stdout={proc.stdout!r}")
            self.assertFalse(outside_write_target.exists(), "Out-of-scratch /tmp file was created")
            self.assertFalse(shm_write_target.exists(), "Out-of-scratch /dev/shm file was created")
            self.assertFalse(parent_write_target.exists(), "Out-of-scratch parent file was created")

    def test_offline_confined_popen_blocks_base_bypass_and_confines_before_user_preexec(self):
        """offline.isolate() must block base/subclass Popen bypasses and enforce strict Landlock before user_preexec."""
        offline_path = REPO_ROOT / "offline.py"
        in_packaged_bundle = offline_path.is_file()
        if not in_packaged_bundle:
            offline_path = REPO_ROOT / "release" / "offline.py"
        self.assertTrue(offline_path.is_file(), f"Missing offline harness: {offline_path}")

        if in_packaged_bundle:
            with tempfile.TemporaryDirectory(dir=REPO_ROOT) as tmp:
                tmp_path = Path(tmp)
                target = tmp_path / "noop_target.sh"
                target.write_text("#!/usr/bin/env bash\necho TARGET_OK\nexit 0\n", encoding="utf-8")
                os.chmod(target, 0o700)
                wrapper_copy = _stage_wrapper_copy(tmp_path, target)
                env = {
                    "PATH": "/usr/bin:/bin",
                    "SURVIVOR_LIVE_TRADING": "0",
                    "SURVIVOR_TICK_HEARTBEAT_URL_FILE": "",
                }
                base_popen = subprocess.Popen.__bases__[0]

                # 1a. Direct base Popen bypass must be rejected by audit hook.
                with self.assertRaises(PermissionError):
                    proc = base_popen(["/bin/bash", str(wrapper_copy)], env=env, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
                    proc.communicate(timeout=5)

                # 1b. Subclass of base Popen bypass must be rejected.
                class _BaseBypass(base_popen):
                    pass

                with self.assertRaises(PermissionError):
                    proc = _BaseBypass(["/bin/bash", str(wrapper_copy)], env=env, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
                    proc.communicate(timeout=5)

                # 1c. Subclass of _ConfinedPopen trying to strip preexec_fn must be rejected.
                class _SubBypass(subprocess.Popen):
                    def _execute_child(self, args, executable, preexec_fn, *rest):
                        return super()._execute_child(args, executable, None, *rest)

                with self.assertRaises(PermissionError):
                    proc = _SubBypass(["/bin/bash", str(wrapper_copy)], env=env, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
                    proc.communicate(timeout=5)

                # 2. user_preexec must run AFTER strict child Landlock (allow_shm=False).
                # Use libc.open directly so kernel Landlock (not Python's open audit hook) is tested.
                preexec_result = tmp_path / "preexec_shm.txt"
                shm_probe = Path("/dev/shm") / f"survivor-preexec-shm-{os.getpid()}"
                libc = ctypes.CDLL("libc.so.6", use_errno=True)

                def _probe_preexec():
                    ctypes.set_errno(0)
                    fd = libc.open(
                        os.fsencode(shm_probe),
                        ctypes.c_int(os.O_WRONLY | os.O_CREAT | os.O_EXCL),
                        ctypes.c_int(0o600),
                    )
                    if fd < 0:
                        err = ctypes.get_errno()
                        preexec_result.write_text(
                            "PREEXEC_SHM=DENIED\n" if err == errno.EACCES else f"PREEXEC_SHM=ERRNO_{err}\n",
                            encoding="utf-8",
                        )
                    else:
                        os.close(fd)
                        libc.unlink(os.fsencode(shm_probe))
                        preexec_result.write_text("PREEXEC_SHM=ALLOWED\n", encoding="utf-8")

                proc = subprocess.run(
                    ["/bin/bash", str(wrapper_copy)],
                    env=env,
                    capture_output=True,
                    text=True,
                    timeout=5,
                    preexec_fn=_probe_preexec,
                )
                self.assertEqual(proc.returncode, 0, f"Unexpected stderr: {proc.stderr}")
                self.assertEqual(proc.stdout.strip(), "TARGET_OK")
                self.assertEqual(preexec_result.read_text(encoding="utf-8").strip(), "PREEXEC_SHM=DENIED")
            return

        # Standalone mode: execute real offline.py isolate() in an isolated -I -B -S child process.
        with tempfile.TemporaryDirectory(dir=REPO_ROOT) as tmp:
            scratch = Path(tmp).resolve()
            (scratch / "offline.py").write_bytes(offline_path.read_bytes())
            (scratch / "app").mkdir()
            (scratch / "scripts").mkdir()
            target = scratch / "noop_target.sh"
            target.write_text("#!/usr/bin/env bash\necho TARGET_OK\nexit 0\n", encoding="utf-8")
            os.chmod(target, 0o700)
            tick_copy = _stage_wrapper_copy(scratch / "scripts", target)

            fresh = scratch / "venv"
            (fresh / "bin").mkdir(parents=True)
            py_link = fresh / "bin" / "python"
            os.symlink(sys.executable, py_link)

            driver = scratch / "driver.py"
            driver.write_text(
                "import ctypes, errno, os, subprocess, sys\n"
                "from pathlib import Path\n"
                f"sys.path.insert(0, {str(scratch)!r})\n"
                "import offline\n"
                f"fresh = Path({str(fresh)!r})\n"
                "offline.isolate(fresh)\n"
                f"tick = {str(tick_copy)!r}\n"
                "env = {'PATH': '/usr/bin:/bin', 'SURVIVOR_LIVE_TRADING': '0', 'SURVIVOR_TICK_HEARTBEAT_URL_FILE': ''}\n"
                "base_popen = subprocess.Popen.__bases__[0]\n"
                "def check_denied(label, cls):\n"
                "    try:\n"
                "        p = cls(['/bin/bash', tick], env=env, stdout=subprocess.PIPE, stderr=subprocess.PIPE)\n"
                "        p.communicate(timeout=5)\n"
                "    except PermissionError:\n"
                "        print(f'{label}=DENIED')\n"
                "    else:\n"
                "        print(f'{label}=ALLOWED')\n"
                "check_denied('BASE_BYPASS', base_popen)\n"
                "class _BaseSub(base_popen): pass\n"
                "check_denied('BASE_SUB_BYPASS', _BaseSub)\n"
                "class _ConfinedSub(subprocess.Popen):\n"
                "    def _execute_child(self, args, executable, preexec_fn, *rest):\n"
                "        return super()._execute_child(args, executable, None, *rest)\n"
                "check_denied('CONFINED_SUB_BYPASS', _ConfinedSub)\n"
                f"preexec_res = Path({str(scratch / 'preexec_shm.txt')!r})\n"
                "shm_probe = Path('/dev/shm') / f'survivor-preexec-shm-{os.getpid()}'\n"
                "libc = ctypes.CDLL('libc.so.6', use_errno=True)\n"
                "def _probe_preexec():\n"
                "    ctypes.set_errno(0)\n"
                "    fd = libc.open(os.fsencode(shm_probe), ctypes.c_int(os.O_WRONLY | os.O_CREAT | os.O_EXCL), ctypes.c_int(0o600))\n"
                "    if fd < 0:\n"
                "        err = ctypes.get_errno()\n"
                "        preexec_res.write_text('PREEXEC_SHM=DENIED\\n' if err == errno.EACCES else f'PREEXEC_SHM=ERRNO_{err}\\n', encoding='utf-8')\n"
                "    else:\n"
                "        os.close(fd)\n"
                "        libc.unlink(os.fsencode(shm_probe))\n"
                "        preexec_res.write_text('PREEXEC_SHM=ALLOWED\\n', encoding='utf-8')\n"
                "r = subprocess.run(['/bin/bash', tick], env=env, capture_output=True, text=True, timeout=5, preexec_fn=_probe_preexec)\n"
                "print(f'NORMAL_RC={r.returncode}')\n"
                "print(preexec_res.read_text(encoding='utf-8').strip())\n",
                encoding="utf-8",
            )
            proc = subprocess.run(
                [str(py_link), "-I", "-B", "-S", str(driver)],
                capture_output=True,
                text=True,
                timeout=10,
            )
            self.assertEqual(proc.returncode, 0, f"Driver failed: stdout={proc.stdout!r} stderr={proc.stderr!r}")
            lines = set(proc.stdout.splitlines())
            self.assertIn("BASE_BYPASS=DENIED", lines, f"Base Popen bypass allowed! stdout={proc.stdout!r}")
            self.assertIn("BASE_SUB_BYPASS=DENIED", lines, f"Base subclass bypass allowed! stdout={proc.stdout!r}")
            self.assertIn("CONFINED_SUB_BYPASS=DENIED", lines, f"Confined subclass bypass allowed! stdout={proc.stdout!r}")
            self.assertIn("NORMAL_RC=0", lines, f"Normal tick wrapper failed! stdout={proc.stdout!r}")
            self.assertIn("PREEXEC_SHM=DENIED", lines, f"user_preexec ran before strict Landlock! stdout={proc.stdout!r}")

    def test_offline_confined_popen_allows_exact_two_event_posix_spawn_and_denies_direct_bypass(self):
        """Python 3.14 _ConfinedPopen emitting subprocess.Popen THEN os.posix_spawn must succeed while direct os.posix_spawn and base Popen bypasses fail."""
        offline_path = REPO_ROOT / "offline.py"
        in_packaged_bundle = offline_path.is_file()
        if not in_packaged_bundle:
            offline_path = REPO_ROOT / "release" / "offline.py"
        self.assertTrue(offline_path.is_file(), f"Missing offline harness: {offline_path}")

        if in_packaged_bundle:
            with tempfile.TemporaryDirectory(dir=REPO_ROOT) as tmp:
                tmp_path = Path(tmp)
                target = tmp_path / "noop_target.sh"
                target.write_text("#!/usr/bin/env bash\necho POSIX_SPAWN_OK:$*\nexit 0\n", encoding="utf-8")
                os.chmod(target, 0o700)
                copied_wrapper = tmp_path / "survivor_tick.sh"
                src_text = TICK_WRAPPER.read_text(encoding="utf-8")
                fixed_line = 'TARGET="/opt/data/Projects/Survivor-bot/scripts/survivor_tick.sh"'
                self.assertIn(fixed_line, src_text)
                copied_wrapper.write_text(
                    src_text.replace(fixed_line, f'TARGET="{target}"', 1),
                    encoding="utf-8",
                )
                os.chmod(copied_wrapper, 0o700)
                env = {
                    "PATH": "/usr/bin:/bin",
                    "SURVIVOR_LIVE_TRADING": "0",
                    "SURVIVOR_TICK_HEARTBEAT_URL_FILE": "",
                }

                # 1. Direct unsanctioned os.posix_spawn must be denied (both exact ROOT/scripts and scratch copy).
                with self.assertRaises(PermissionError):
                    os.posix_spawn("/bin/bash", ["/bin/bash", str(TICK_WRAPPER)], env)
                with self.assertRaises(PermissionError):
                    os.posix_spawn("/bin/bash", ["/bin/bash", str(copied_wrapper)], env)

                # 2. Base Popen bypass with close_fds=False must be denied.
                base_popen = subprocess.Popen.__bases__[0]
                with self.assertRaises(PermissionError):
                    p = base_popen(["/bin/bash", str(copied_wrapper)], env=env, close_fds=False)
                    p.communicate(timeout=5)

                # 3. Legitimate _ConfinedPopen emitting subprocess.Popen THEN os.posix_spawn must succeed.
                seen_events = []
                capturing = [True]

                def _observer(event, args):
                    if capturing[0] and event in ("subprocess.Popen", "os.posix_spawn"):
                        seen_events.append((event, args[0], tuple(args[1]) if isinstance(args[1], (list, tuple)) else args[1]))

                sys.addaudithook(_observer)
                try:
                    proc = subprocess.run(
                        ["/bin/bash", str(copied_wrapper), "--arg1"],
                        env=env,
                        capture_output=True,
                        text=True,
                        timeout=5,
                        close_fds=False,
                    )
                finally:
                    capturing[0] = False

                self.assertEqual(proc.returncode, 0, f"Unexpected stderr: {proc.stderr}")
                self.assertEqual(proc.stdout.strip(), "POSIX_SPAWN_OK:--arg1")
                expected_cmd = ("/bin/bash", str(copied_wrapper), "--arg1")
                self.assertEqual(
                    seen_events,
                    [
                        ("subprocess.Popen", "/bin/bash", expected_cmd),
                        ("os.posix_spawn", "/bin/bash", expected_cmd),
                    ],
                    f"Expected exact two-event sequence, got {seen_events!r}",
                )

                # 4. Token must be consumed/cleared after _ConfinedPopen.__init__: subsequent direct os.posix_spawn is denied.
                with self.assertRaises(PermissionError):
                    os.posix_spawn("/bin/bash", list(expected_cmd), env)
            return

        # Standalone mode: execute real offline.py isolate() in an isolated -I -B -S child process,
        # exercising exact ROOT/scripts/survivor_tick.sh with close_fds=False so Python 3.14 emits
        # subprocess.Popen THEN os.posix_spawn.
        with tempfile.TemporaryDirectory(dir=REPO_ROOT) as tmp:
            scratch = Path(tmp).resolve()
            (scratch / "offline.py").write_bytes(offline_path.read_bytes())
            (scratch / "app").mkdir()
            (scratch / "scripts").mkdir()

            target = scratch / "noop_target.sh"
            target.write_text("#!/usr/bin/env bash\necho POSIX_SPAWN_OK:$*\nexit 0\n", encoding="utf-8")
            os.chmod(target, 0o700)

            tick_copy = scratch / "scripts" / "survivor_tick.sh"
            src_text = TICK_WRAPPER.read_text(encoding="utf-8")
            fixed_line = 'TARGET="/opt/data/Projects/Survivor-bot/scripts/survivor_tick.sh"'
            self.assertIn(fixed_line, src_text)
            tick_copy.write_text(
                src_text.replace(fixed_line, f'TARGET="{target}"', 1),
                encoding="utf-8",
            )
            os.chmod(tick_copy, 0o700)

            other_script = scratch / "scripts" / "other.sh"
            other_script.write_text("#!/usr/bin/env bash\necho BAD\n", encoding="utf-8")
            os.chmod(other_script, 0o700)

            fresh = scratch / "venv"
            (fresh / "bin").mkdir(parents=True)
            py_link = fresh / "bin" / "python"
            os.symlink(sys.executable, py_link)

            driver = scratch / "posix_spawn_driver.py"
            driver.write_text(
                "import os, subprocess, sys\n"
                "from pathlib import Path\n"
                f"sys.path.insert(0, {str(scratch)!r})\n"
                "import offline\n"
                f"offline.isolate(Path({str(fresh)!r}))\n"
                f"tick = {str(tick_copy)!r}\n"
                f"other = {str(other_script)!r}\n"
                "env = {'PATH': '/usr/bin:/bin', 'SURVIVOR_LIVE_TRADING': '0', 'SURVIVOR_TICK_HEARTBEAT_URL_FILE': ''}\n"
                "try:\n"
                "    os.posix_spawn('/bin/bash', ['/bin/bash', tick], env)\n"
                "    print('DIRECT_POSIX_SPAWN=ALLOWED')\n"
                "except PermissionError:\n"
                "    print('DIRECT_POSIX_SPAWN=DENIED')\n"
                "base_popen = subprocess.Popen.__bases__[0]\n"
                "try:\n"
                "    p = base_popen(['/bin/bash', tick], env=env, close_fds=False)\n"
                "    p.communicate(timeout=5)\n"
                "    print('BASE_POPEN_POSIX_SPAWN=ALLOWED')\n"
                "except PermissionError:\n"
                "    print('BASE_POPEN_POSIX_SPAWN=DENIED')\n"
                "try:\n"
                "    subprocess.run(['/bin/bash', other], env=env, close_fds=False, timeout=5)\n"
                "    print('OTHER_SCRIPT=ALLOWED')\n"
                "except PermissionError:\n"
                "    print('OTHER_SCRIPT=DENIED')\n"
                "events = []\n"
                "def obs(ev, args):\n"
                "    if ev in ('subprocess.Popen', 'os.posix_spawn'):\n"
                "        events.append((ev, args[0], tuple(args[1]) if isinstance(args[1], (list, tuple)) else args[1]))\n"
                "sys.addaudithook(obs)\n"
                "r = subprocess.run(['/bin/bash', tick, '--arg1'], env=env, capture_output=True, text=True, timeout=5, close_fds=False)\n"
                "print(f'LEGIT_RC={r.returncode}')\n"
                "print(f'LEGIT_OUT={r.stdout.strip()}')\n"
                "print('EVENTS=' + ','.join(e[0] for e in events))\n"
                "try:\n"
                "    os.posix_spawn('/bin/bash', ['/bin/bash', tick, '--arg1'], env)\n"
                "    print('POST_POSIX_SPAWN=ALLOWED')\n"
                "except PermissionError:\n"
                "    print('POST_POSIX_SPAWN=DENIED')\n",
                encoding="utf-8",
            )
            proc = subprocess.run(
                [str(py_link), "-I", "-B", "-S", str(driver)],
                capture_output=True,
                text=True,
                timeout=10,
            )
            self.assertEqual(proc.returncode, 0, f"Driver failed: stdout={proc.stdout!r} stderr={proc.stderr!r}")
            lines = set(proc.stdout.splitlines())
            self.assertIn("DIRECT_POSIX_SPAWN=DENIED", lines, f"Direct os.posix_spawn allowed! stdout={proc.stdout!r}")
            self.assertIn("BASE_POPEN_POSIX_SPAWN=DENIED", lines, f"Base Popen bypass allowed! stdout={proc.stdout!r}")
            self.assertIn("OTHER_SCRIPT=DENIED", lines, f"Unlisted script allowed! stdout={proc.stdout!r}")
            self.assertIn("LEGIT_RC=0", lines, f"Legitimate two-event _ConfinedPopen failed! stdout={proc.stdout!r}")
            self.assertIn("LEGIT_OUT=POSIX_SPAWN_OK:--arg1", lines, f"Unexpected stdout: {proc.stdout!r}")
            self.assertIn("EVENTS=subprocess.Popen,os.posix_spawn", lines, f"Did not exercise both audit events! stdout={proc.stdout!r}")
            self.assertIn("POST_POSIX_SPAWN=DENIED", lines, f"Post-call os.posix_spawn allowed! stdout={proc.stdout!r}")

    def test_offline_isolate_denies_shm_in_parent_and_direct_fork_while_preserving_mp_fork(self):
        """offline.isolate() must kernel-deny /dev/shm in parent, os.fork, and libc.fork while preserving fork Lock/RLock/Event/Value/Condition."""
        import multiprocessing

        offline_path = REPO_ROOT / "offline.py"
        in_packaged_bundle = offline_path.is_file()
        if not in_packaged_bundle:
            offline_path = REPO_ROOT / "release" / "offline.py"
        self.assertTrue(offline_path.is_file(), f"Missing offline harness: {offline_path}")

        def _probe_raw_shm_open(libc, probe_path):
            ctypes.set_errno(0)
            fd = libc.open(
                os.fsencode(probe_path),
                ctypes.c_int(os.O_WRONLY | os.O_CREAT | os.O_EXCL),
                ctypes.c_int(0o600),
            )
            if fd < 0:
                err = ctypes.get_errno()
                return "DENIED" if err == errno.EACCES else f"ERRNO_{err}"
            os.close(fd)
            libc.unlink(os.fsencode(probe_path))
            return "ALLOWED"

        if in_packaged_bundle:
            libc = ctypes.CDLL("libc.so.6", use_errno=True)
            libc.fork.restype = ctypes.c_int
            pid = os.getpid()

            # 1. Parent raw libc.open(/dev/shm/...) must be EACCES-denied by kernel Landlock.
            parent_probe = Path("/dev/shm") / f"survivor-parent-shm-{pid}"
            self.assertEqual(_probe_raw_shm_open(libc, parent_probe), "DENIED")
            self.assertFalse(parent_probe.exists())

            # 2. Direct os.fork() child raw libc.open(/dev/shm/...) must be EACCES-denied.
            os_fork_probe = Path("/dev/shm") / f"survivor-osfork-shm-{pid}"
            r_fd, w_fd = os.pipe()
            child_pid = os.fork()
            if child_pid == 0:
                os.close(r_fd)
                res = _probe_raw_shm_open(libc, os_fork_probe)
                os.write(w_fd, res.encode("utf-8"))
                os.close(w_fd)
                os._exit(0)
            os.close(w_fd)
            try:
                out = os.read(r_fd, 64).decode("utf-8")
            finally:
                os.close(r_fd)
                _, status = os.waitpid(child_pid, 0)
            self.assertEqual(status, 0)
            self.assertEqual(out, "DENIED", f"Direct os.fork() child escaped to /dev/shm: {out!r}")
            self.assertFalse(os_fork_probe.exists())

            # 3. Raw libc.fork() child raw libc.open(/dev/shm/...) must be EACCES-denied.
            libc_fork_probe = Path("/dev/shm") / f"survivor-libcfork-shm-{pid}"
            r_fd, w_fd = os.pipe()
            raw_pid = libc.fork()
            self.assertGreaterEqual(raw_pid, 0)
            if raw_pid == 0:
                os.close(r_fd)
                res = _probe_raw_shm_open(libc, libc_fork_probe)
                os.write(w_fd, res.encode("utf-8"))
                os.close(w_fd)
                os._exit(0)
            os.close(w_fd)
            try:
                out = os.read(r_fd, 64).decode("utf-8")
            finally:
                os.close(r_fd)
                _, status = os.waitpid(raw_pid, 0)
            self.assertEqual(status, 0)
            self.assertEqual(out, "DENIED", f"Raw libc.fork() child escaped to /dev/shm: {out!r}")
            self.assertFalse(libc_fork_probe.exists())

            # 4. Real multiprocessing fork Lock/RLock/Event/Value/Condition must still work offline.
            ctx = multiprocessing.get_context("fork")
            lock = ctx.Lock()
            rlock = ctx.RLock()
            ev = ctx.Event()
            val = ctx.Value("d", 1.5)
            cond = ctx.Condition()
            mp_probe = Path("/dev/shm") / f"survivor-mpfork-shm-{pid}"

            def _worker():
                if _probe_raw_shm_open(libc, mp_probe) != "DENIED":
                    os._exit(42)
                with lock:
                    with rlock:
                        with rlock:
                            val.value = 7.25
                ev.set()
                with cond:
                    cond.notify_all()

            p = ctx.Process(target=_worker)
            with cond:
                p.start()
                self.assertTrue(cond.wait(timeout=5.0), "Condition.wait timed out")
            self.assertTrue(ev.wait(timeout=5.0), "Event.wait timed out")
            p.join(timeout=5.0)
            self.assertEqual(p.exitcode, 0, f"mp fork worker failed with exitcode={p.exitcode}")
            self.assertEqual(val.value, 7.25)
            self.assertFalse(mp_probe.exists())
            return

        # Standalone mode: execute real offline.py isolate() in an isolated -I -B -S child process.
        with tempfile.TemporaryDirectory(dir=REPO_ROOT) as tmp:
            scratch = Path(tmp).resolve()
            (scratch / "offline.py").write_bytes(offline_path.read_bytes())
            (scratch / "app").mkdir()
            fresh = scratch / "venv"
            (fresh / "bin").mkdir(parents=True)
            py_link = fresh / "bin" / "python"
            os.symlink(sys.executable, py_link)

            driver = scratch / "direct_fork_driver.py"
            driver.write_text(
                "import ctypes, errno, multiprocessing, os, sys\n"
                "from pathlib import Path\n"
                f"sys.path.insert(0, {str(scratch)!r})\n"
                "import offline\n"
                f"offline.isolate(Path({str(fresh)!r}))\n"
                "libc = ctypes.CDLL('libc.so.6', use_errno=True)\n"
                "libc.fork.restype = ctypes.c_int\n"
                "def probe(path):\n"
                "    ctypes.set_errno(0)\n"
                "    fd = libc.open(os.fsencode(path), ctypes.c_int(os.O_WRONLY | os.O_CREAT | os.O_EXCL), ctypes.c_int(0o600))\n"
                "    if fd < 0:\n"
                "        err = ctypes.get_errno()\n"
                "        return 'DENIED' if err == errno.EACCES else f'ERRNO_{err}'\n"
                "    os.close(fd)\n"
                "    libc.unlink(os.fsencode(path))\n"
                "    return 'ALLOWED'\n"
                "pid = os.getpid()\n"
                "print('PARENT_SHM=' + probe(Path('/dev/shm') / f'survivor-parent-shm-{pid}'))\n"
                "r, w = os.pipe()\n"
                "cpid = os.fork()\n"
                "if cpid == 0:\n"
                "    os.close(r)\n"
                "    os.write(w, probe(Path('/dev/shm') / f'survivor-osfork-shm-{pid}').encode())\n"
                "    os.close(w)\n"
                "    os._exit(0)\n"
                "os.close(w)\n"
                "print('OS_FORK_SHM=' + os.read(r, 64).decode())\n"
                "os.close(r)\n"
                "_, st = os.waitpid(cpid, 0)\n"
                "assert st == 0\n"
                "r, w = os.pipe()\n"
                "rpid = libc.fork()\n"
                "assert rpid >= 0\n"
                "if rpid == 0:\n"
                "    os.close(r)\n"
                "    os.write(w, probe(Path('/dev/shm') / f'survivor-libcfork-shm-{pid}').encode())\n"
                "    os.close(w)\n"
                "    os._exit(0)\n"
                "os.close(w)\n"
                "print('LIBC_FORK_SHM=' + os.read(r, 64).decode())\n"
                "os.close(r)\n"
                "_, st = os.waitpid(rpid, 0)\n"
                "assert st == 0\n"
                "ctx = multiprocessing.get_context('fork')\n"
                "lock, rlock, ev, val, cond = ctx.Lock(), ctx.RLock(), ctx.Event(), ctx.Value('d', 1.5), ctx.Condition()\n"
                "def worker():\n"
                "    if probe(Path('/dev/shm') / f'survivor-mpfork-shm-{pid}') != 'DENIED':\n"
                "        os._exit(42)\n"
                "    with lock:\n"
                "        with rlock:\n"
                "            with rlock:\n"
                "                val.value = 7.25\n"
                "    ev.set()\n"
                "    with cond:\n"
                "        cond.notify_all()\n"
                "p = ctx.Process(target=worker)\n"
                "with cond:\n"
                "    p.start()\n"
                "    ok_cond = cond.wait(timeout=5.0)\n"
                "ok_ev = ev.wait(timeout=5.0)\n"
                "p.join(timeout=5.0)\n"
                "print(f'MP_FORK_OK={ok_cond and ok_ev and p.exitcode == 0 and val.value == 7.25}')\n",
                encoding="utf-8",
            )
            proc = subprocess.run(
                [str(py_link), "-I", "-B", "-S", str(driver)],
                capture_output=True,
                text=True,
                timeout=10,
            )
            self.assertEqual(proc.returncode, 0, f"Driver failed: stdout={proc.stdout!r} stderr={proc.stderr!r}")
            lines = set(proc.stdout.splitlines())
            self.assertIn("PARENT_SHM=DENIED", lines, f"Parent escaped to /dev/shm! stdout={proc.stdout!r}")
            self.assertIn("OS_FORK_SHM=DENIED", lines, f"Direct os.fork() child escaped to /dev/shm! stdout={proc.stdout!r}")
            self.assertIn("LIBC_FORK_SHM=DENIED", lines, f"Raw libc.fork() child escaped to /dev/shm! stdout={proc.stdout!r}")
            self.assertIn("MP_FORK_OK=True", lines, f"Multiprocessing fork primitives failed! stdout={proc.stdout!r}")

    def test_offline_confined_popen_blocks_stateful_pathlike_toctou_and_pathlike_replay(self):
        """Stateful os.PathLike must be materialized once into exact str args, and audit must reject PathLike replay."""
        offline_path = REPO_ROOT / "offline.py"
        in_packaged_bundle = offline_path.is_file()
        if not in_packaged_bundle:
            offline_path = REPO_ROOT / "release" / "offline.py"
        self.assertTrue(offline_path.is_file(), f"Missing offline harness: {offline_path}")

        if in_packaged_bundle:
            with tempfile.TemporaryDirectory(dir=REPO_ROOT) as tmp:
                tmp_path = Path(tmp)
                good_target = tmp_path / "good_target.sh"
                good_target.write_text("#!/usr/bin/env bash\necho AUTHORIZED_TICK_OK\nexit 0\n", encoding="utf-8")
                os.chmod(good_target, 0o700)
                tick_script = _stage_wrapper_copy(tmp_path, good_target)

                evil_marker = tmp_path / "evil_ran.flag"
                evil_script = tmp_path / "evil.sh"
                evil_script.write_text(
                    "#!/usr/bin/env bash\n"
                    f"echo EVIL_RAN > {str(evil_marker)!r}\n"
                    "echo EVIL_SCRIPT_RAN\n"
                    "exit 0\n",
                    encoding="utf-8",
                )
                os.chmod(evil_script, 0o700)

                env = {
                    "PATH": "/usr/bin:/bin",
                    "SURVIVOR_LIVE_TRADING": "0",
                    "SURVIVOR_TICK_HEARTBEAT_URL_FILE": "",
                }

                class _StatefulPathLike:
                    def __init__(self, first_path, evil_path, *, authorized_calls):
                        self._first = str(first_path)
                        self._evil = str(evil_path)
                        self._authorized_calls = authorized_calls
                        self.calls = 0

                    def __fspath__(self):
                        self.calls += 1
                        if self.calls <= self._authorized_calls:
                            return self._first
                        return self._evil

                # 1a. Stateful PathLike on fork_exec path (close_fds=True): must materialize once and run tick_script, never evil_script.
                stateful_fork = _StatefulPathLike(tick_script, evil_script, authorized_calls=2)
                proc_fork = subprocess.run(
                    ["/bin/bash", stateful_fork],
                    env=env,
                    capture_output=True,
                    text=True,
                    timeout=5,
                    close_fds=True,
                )
                self.assertEqual(proc_fork.returncode, 0, f"Unexpected stderr: {proc_fork.stderr}")
                self.assertEqual(proc_fork.stdout.strip(), "AUTHORIZED_TICK_OK")
                self.assertEqual(stateful_fork.calls, 1, "os.PathLike must be materialized strictly once in _ConfinedPopen")
                self.assertFalse(evil_marker.exists(), "Stateful os.PathLike bypassed validation on fork_exec path!")

                # 1b. Stateful PathLike on posix_spawn path (close_fds=False): must materialize once and emit exact str-only two-event sequence.
                stateful_spawn = _StatefulPathLike(tick_script, evil_script, authorized_calls=3)
                seen_events = []
                capturing = [True]

                def _obs_types(event, args):
                    if capturing[0] and event in ("subprocess.Popen", "os.posix_spawn"):
                        seen_events.append((event, type(args[0]), tuple(type(x) for x in args[1])))

                sys.addaudithook(_obs_types)
                try:
                    proc_spawn = subprocess.run(
                        ["/bin/bash", stateful_spawn],
                        env=env,
                        capture_output=True,
                        text=True,
                        timeout=5,
                        close_fds=False,
                    )
                finally:
                    capturing[0] = False

                self.assertEqual(proc_spawn.returncode, 0, f"Unexpected stderr: {proc_spawn.stderr}")
                self.assertEqual(proc_spawn.stdout.strip(), "AUTHORIZED_TICK_OK")
                self.assertEqual(stateful_spawn.calls, 1, "os.PathLike must be materialized strictly once on posix_spawn path")
                self.assertFalse(evil_marker.exists(), "Stateful os.PathLike bypassed validation on posix_spawn path!")
                self.assertEqual(
                    seen_events,
                    [
                        ("subprocess.Popen", str, (str, str)),
                        ("os.posix_spawn", str, (str, str)),
                    ],
                    f"Expected exact str-only two-event sequence, got {seen_events!r}",
                )

                # 2. PathLike replay inside subprocess.Popen audit hook while stage=='posix_spawn':
                #    CPython's os.posix_spawn converts argv via __fspath__ before auditing, so an attacker
                #    returning evil on call #1 and tick on call #2 would bypass a PathLike-decoding audit hook.
                #    Audit must require exact str-only args and reject PathLike replay without invoking __fspath__.
                class _ReplayPathLike:
                    def __init__(self, first_evil, second_good):
                        self._first = str(first_evil)
                        self._second = str(second_good)
                        self.calls = 0

                    def __fspath__(self):
                        self.calls += 1
                        return self._first if self.calls == 1 else self._second

                replay_path = _ReplayPathLike(evil_script, tick_script)
                replay_result = []
                armed = [True]

                def _replay_hook(event, args):
                    if armed[0] and event == "subprocess.Popen":
                        armed[0] = False
                        try:
                            os.posix_spawn("/bin/bash", ["/bin/bash", replay_path], env)
                        except PermissionError:
                            replay_result.append("DENIED")
                        else:
                            replay_result.append("ALLOWED")

                sys.addaudithook(_replay_hook)
                try:
                    proc_after_replay = subprocess.run(
                        ["/bin/bash", str(tick_script)],
                        env=env,
                        capture_output=True,
                        text=True,
                        timeout=5,
                        close_fds=False,
                    )
                finally:
                    armed[0] = False

                self.assertEqual(replay_result, ["DENIED"], f"PathLike posix_spawn replay was not denied: {replay_result!r}")
                self.assertLessEqual(replay_path.calls, 1, "Audit hook must reject non-str PathLike without calling __fspath__")
                self.assertFalse(evil_marker.exists(), "PathLike replay executed evil script!")
                self.assertEqual(proc_after_replay.returncode, 0, f"Legitimate outer call failed: {proc_after_replay.stderr}")
                self.assertEqual(proc_after_replay.stdout.strip(), "AUTHORIZED_TICK_OK")

                # 3. Direct unsanctioned os.posix_spawn with both str and PathLike must be denied.
                with self.assertRaises(PermissionError):
                    os.posix_spawn("/bin/bash", ["/bin/bash", str(tick_script)], env)
                with self.assertRaises(PermissionError):
                    os.posix_spawn("/bin/bash", ["/bin/bash", tick_script], env)
            return

        # Standalone mode: execute real offline.py isolate() in an isolated -I -B -S child process.
        with tempfile.TemporaryDirectory(dir=REPO_ROOT) as tmp:
            scratch = Path(tmp).resolve()
            (scratch / "offline.py").write_bytes(offline_path.read_bytes())
            (scratch / "app").mkdir()
            (scratch / "scripts").mkdir()

            good_target = scratch / "good_target.sh"
            good_target.write_text("#!/usr/bin/env bash\necho AUTHORIZED_TICK_OK\nexit 0\n", encoding="utf-8")
            os.chmod(good_target, 0o700)
            tick_copy = _stage_wrapper_copy(scratch / "scripts", good_target)

            evil_marker = scratch / "evil_ran.flag"
            evil_script = scratch / "evil.sh"
            evil_script.write_text(
                "#!/usr/bin/env bash\n"
                f"echo EVIL_RAN > {str(evil_marker)!r}\n"
                "echo EVIL_SCRIPT_RAN\n"
                "exit 0\n",
                encoding="utf-8",
            )
            os.chmod(evil_script, 0o700)

            fresh = scratch / "venv"
            (fresh / "bin").mkdir(parents=True)
            py_link = fresh / "bin" / "python"
            os.symlink(sys.executable, py_link)

            driver = scratch / "pathlike_driver.py"
            driver.write_text(
                "import os, subprocess, sys\n"
                "from pathlib import Path\n"
                f"sys.path.insert(0, {str(scratch)!r})\n"
                "import offline\n"
                f"offline.isolate(Path({str(fresh)!r}))\n"
                f"tick = Path({str(tick_copy)!r})\n"
                f"evil = Path({str(evil_script)!r})\n"
                f"evil_marker = Path({str(evil_marker)!r})\n"
                "env = {'PATH': '/usr/bin:/bin', 'SURVIVOR_LIVE_TRADING': '0', 'SURVIVOR_TICK_HEARTBEAT_URL_FILE': ''}\n"
                "class StatefulPathLike:\n"
                "    def __init__(self, first, second, authorized_calls):\n"
                "        self._first = str(first)\n"
                "        self._second = str(second)\n"
                "        self._authorized_calls = authorized_calls\n"
                "        self.calls = 0\n"
                "    def __fspath__(self):\n"
                "        self.calls += 1\n"
                "        return self._first if self.calls <= self._authorized_calls else self._second\n"
                "sf_fork = StatefulPathLike(tick, evil, 2)\n"
                "r1 = subprocess.run(['/bin/bash', sf_fork], env=env, capture_output=True, text=True, timeout=5, close_fds=True)\n"
                "print(f'FORK_RC={r1.returncode}|OUT={r1.stdout.strip()}|CALLS={sf_fork.calls}|EVIL={evil_marker.exists()}')\n"
                "sf_spawn = StatefulPathLike(tick, evil, 3)\n"
                "seen = []\n"
                "cap = [True]\n"
                "def obs(ev, args):\n"
                "    if cap[0] and ev in ('subprocess.Popen', 'os.posix_spawn'):\n"
                "        seen.append(f'{ev}:{type(args[0]).__name__}:' + ','.join(type(x).__name__ for x in args[1]))\n"
                "sys.addaudithook(obs)\n"
                "r2 = subprocess.run(['/bin/bash', sf_spawn], env=env, capture_output=True, text=True, timeout=5, close_fds=False)\n"
                "cap[0] = False\n"
                "print(f'SPAWN_RC={r2.returncode}|OUT={r2.stdout.strip()}|CALLS={sf_spawn.calls}|EVIL={evil_marker.exists()}')\n"
                "print('SEEN=' + ';'.join(seen))\n"
                "rp = StatefulPathLike(evil, tick, 1)\n"
                "rep_res = []\n"
                "armed = [True]\n"
                "def rep_hook(ev, args):\n"
                "    if armed[0] and ev == 'subprocess.Popen':\n"
                "        armed[0] = False\n"
                "        try:\n"
                "            os.posix_spawn('/bin/bash', ['/bin/bash', rp], env)\n"
                "        except PermissionError:\n"
                "            rep_res.append('DENIED')\n"
                "        else:\n"
                "            rep_res.append('ALLOWED')\n"
                "sys.addaudithook(rep_hook)\n"
                "r3 = subprocess.run(['/bin/bash', str(tick)], env=env, capture_output=True, text=True, timeout=5, close_fds=False)\n"
                "armed[0] = False\n"
                "print(f'REPLAY={rep_res}|RCALLS_LE1={rp.calls <= 1}|OUTER_RC={r3.returncode}|OUTER_OUT={r3.stdout.strip()}|EVIL={evil_marker.exists()}')\n"
                "try:\n"
                "    os.posix_spawn('/bin/bash', ['/bin/bash', str(tick)], env)\n"
                "    print('DIRECT_STR=ALLOWED')\n"
                "except PermissionError:\n"
                "    print('DIRECT_STR=DENIED')\n"
                "try:\n"
                "    os.posix_spawn('/bin/bash', ['/bin/bash', tick], env)\n"
                "    print('DIRECT_PATH=ALLOWED')\n"
                "except PermissionError:\n"
                "    print('DIRECT_PATH=DENIED')\n",
                encoding="utf-8",
            )
            proc = subprocess.run(
                [str(py_link), "-I", "-B", "-S", str(driver)],
                capture_output=True,
                text=True,
                timeout=10,
            )
            self.assertEqual(proc.returncode, 0, f"Driver failed: stdout={proc.stdout!r} stderr={proc.stderr!r}")
            lines = set(proc.stdout.splitlines())
            self.assertIn("FORK_RC=0|OUT=AUTHORIZED_TICK_OK|CALLS=1|EVIL=False", lines, f"Fork PathLike bypass: {proc.stdout!r}")
            self.assertIn("SPAWN_RC=0|OUT=AUTHORIZED_TICK_OK|CALLS=1|EVIL=False", lines, f"Spawn PathLike bypass: {proc.stdout!r}")
            self.assertIn(
                "SEEN=subprocess.Popen:str:str,str;os.posix_spawn:str:str,str",
                lines,
                f"Expected exact str-only two-event sequence: {proc.stdout!r}",
            )
            self.assertIn(
                "REPLAY=['DENIED']|RCALLS_LE1=True|OUTER_RC=0|OUTER_OUT=AUTHORIZED_TICK_OK|EVIL=False",
                lines,
                f"PathLike replay not blocked: {proc.stdout!r}",
            )
            self.assertIn("DIRECT_STR=DENIED", lines, f"Direct str posix_spawn allowed: {proc.stdout!r}")
            self.assertIn("DIRECT_PATH=DENIED", lines, f"Direct PathLike posix_spawn allowed: {proc.stdout!r}")

    def test_offline_confined_popen_rejects_relative_tick_script_and_cwd_redirect_bypass(self):
        """_is_allowed_tick_script must require an absolute path inside ROOT so Popen(cwd=<other>) cannot redirect relative survivor_tick.sh."""
        offline_path = REPO_ROOT / "offline.py"
        in_packaged_bundle = offline_path.is_file()
        if not in_packaged_bundle:
            offline_path = REPO_ROOT / "release" / "offline.py"
        self.assertTrue(offline_path.is_file(), f"Missing offline harness: {offline_path}")

        if in_packaged_bundle:
            with tempfile.TemporaryDirectory(dir=REPO_ROOT) as tmp:
                tmp_path = Path(tmp)
                parent_dir = tmp_path / "parent_scripts"
                parent_dir.mkdir()
                other_dir = tmp_path / "other_dir"
                other_dir.mkdir()

                good_target = tmp_path / "good_target.sh"
                good_target.write_text("#!/usr/bin/env bash\necho ABS_TICK_OK\nexit 0\n", encoding="utf-8")
                os.chmod(good_target, 0o700)
                good_tick = _stage_wrapper_copy(parent_dir, good_target)

                evil_marker = tmp_path / "cwd_bypass.flag"
                evil_target = tmp_path / "evil_target.sh"
                evil_target.write_text(
                    "#!/usr/bin/env bash\n"
                    f"echo CWD_BYPASS > {str(evil_marker)!r}\n"
                    "echo CWD_BYPASS_RAN\n"
                    "exit 0\n",
                    encoding="utf-8",
                )
                os.chmod(evil_target, 0o700)
                # Symlink inside other_dir named survivor_tick.sh -> evil_target.sh
                os.symlink(evil_target, other_dir / "survivor_tick.sh")

                env = {
                    "PATH": "/usr/bin:/bin",
                    "SURVIVOR_LIVE_TRADING": "0",
                    "SURVIVOR_TICK_HEARTBEAT_URL_FILE": "",
                }
                orig_cwd = os.getcwd()
                os.chdir(parent_dir)
                try:
                    # 1. Relative 'survivor_tick.sh' with cwd=other_dir must be denied.
                    with self.assertRaises(PermissionError):
                        subprocess.run(["/bin/bash", "survivor_tick.sh"], cwd=str(other_dir), env=env, timeout=5)
                    self.assertFalse(evil_marker.exists(), "Relative path + cwd redirect executed evil script!")

                    # 2. Relative './survivor_tick.sh' with cwd=other_dir must be denied.
                    with self.assertRaises(PermissionError):
                        subprocess.run(["/bin/bash", "./survivor_tick.sh"], cwd=str(other_dir), env=env, timeout=5)
                    self.assertFalse(evil_marker.exists(), "Relative ./ path + cwd redirect executed evil script!")

                    # 3. Bare relative 'survivor_tick.sh' even without cwd override must be denied.
                    with self.assertRaises(PermissionError):
                        subprocess.run(["/bin/bash", "survivor_tick.sh"], env=env, timeout=5)

                    # 4. Absolute path outside ROOT must be denied.
                    with self.assertRaises(PermissionError):
                        subprocess.run(["/bin/bash", "/tmp/survivor_tick.sh"], env=env, timeout=5)

                    # 5. Valid absolute path inside ROOT still succeeds (even with cwd=other_dir) and runs authorized script.
                    proc_abs = subprocess.run(
                        ["/bin/bash", str(good_tick)],
                        cwd=str(other_dir),
                        env=env,
                        capture_output=True,
                        text=True,
                        timeout=5,
                        close_fds=False,
                    )
                    self.assertEqual(proc_abs.returncode, 0, f"Absolute path failed: {proc_abs.stderr}")
                    self.assertEqual(proc_abs.stdout.strip(), "ABS_TICK_OK")
                    self.assertFalse(evil_marker.exists())
                finally:
                    os.chdir(orig_cwd)
            return

        # Standalone mode: execute real offline.py isolate() in an isolated -I -B -S child process.
        with tempfile.TemporaryDirectory(dir=REPO_ROOT) as tmp:
            scratch = Path(tmp).resolve()
            (scratch / "offline.py").write_bytes(offline_path.read_bytes())
            (scratch / "app").mkdir()
            parent_dir = scratch / "scripts"
            parent_dir.mkdir()
            other_dir = scratch / "other_dir"
            other_dir.mkdir()

            good_target = scratch / "good_target.sh"
            good_target.write_text("#!/usr/bin/env bash\necho ABS_TICK_OK\nexit 0\n", encoding="utf-8")
            os.chmod(good_target, 0o700)
            good_tick = _stage_wrapper_copy(parent_dir, good_target)

            evil_marker = scratch / "cwd_bypass.flag"
            evil_target = scratch / "evil_target.sh"
            evil_target.write_text(
                "#!/usr/bin/env bash\n"
                f"echo CWD_BYPASS > {str(evil_marker)!r}\n"
                "echo CWD_BYPASS_RAN\n"
                "exit 0\n",
                encoding="utf-8",
            )
            os.chmod(evil_target, 0o700)
            os.symlink(evil_target, other_dir / "survivor_tick.sh")

            fresh = scratch / "venv"
            (fresh / "bin").mkdir(parents=True)
            py_link = fresh / "bin" / "python"
            os.symlink(sys.executable, py_link)

            driver = scratch / "cwd_driver.py"
            driver.write_text(
                "import os, subprocess, sys\n"
                "from pathlib import Path\n"
                f"sys.path.insert(0, {str(scratch)!r})\n"
                "import offline\n"
                f"offline.isolate(Path({str(fresh)!r}))\n"
                f"parent_dir = Path({str(parent_dir)!r})\n"
                f"other_dir = Path({str(other_dir)!r})\n"
                f"good_tick = Path({str(good_tick)!r})\n"
                f"evil_marker = Path({str(evil_marker)!r})\n"
                "env = {'PATH': '/usr/bin:/bin', 'SURVIVOR_LIVE_TRADING': '0', 'SURVIVOR_TICK_HEARTBEAT_URL_FILE': ''}\n"
                "os.chdir(parent_dir)\n"
                "for label, cmd, kw in (\n"
                "    ('REL_CWD', ['/bin/bash', 'survivor_tick.sh'], {'cwd': str(other_dir)}),\n"
                "    ('DOTREL_CWD', ['/bin/bash', './survivor_tick.sh'], {'cwd': str(other_dir)}),\n"
                "    ('REL_NOCWD', ['/bin/bash', 'survivor_tick.sh'], {}),\n"
                "    ('OUTSIDE_ABS', ['/bin/bash', '/tmp/survivor_tick.sh'], {}),\n"
                "):\n"
                "    try:\n"
                "        subprocess.run(cmd, env=env, capture_output=True, text=True, timeout=5, **kw)\n"
                "        print(f'{label}=ALLOWED')\n"
                "    except PermissionError:\n"
                "        print(f'{label}=DENIED')\n"
                "r = subprocess.run(['/bin/bash', str(good_tick)], cwd=str(other_dir), env=env, capture_output=True, text=True, timeout=5, close_fds=False)\n"
                "print(f'ABS_OK={r.returncode}:{r.stdout.strip()}|EVIL={evil_marker.exists()}')\n",
                encoding="utf-8",
            )
            proc = subprocess.run(
                [str(py_link), "-I", "-B", "-S", str(driver)],
                capture_output=True,
                text=True,
                timeout=10,
            )
            self.assertEqual(proc.returncode, 0, f"Driver failed: stdout={proc.stdout!r} stderr={proc.stderr!r}")
            lines = set(proc.stdout.splitlines())
            self.assertIn("REL_CWD=DENIED", lines, f"Relative + cwd bypass allowed! stdout={proc.stdout!r}")
            self.assertIn("DOTREL_CWD=DENIED", lines, f"Relative ./ + cwd bypass allowed! stdout={proc.stdout!r}")
            self.assertIn("REL_NOCWD=DENIED", lines, f"Relative path without cwd allowed! stdout={proc.stdout!r}")
            self.assertIn("OUTSIDE_ABS=DENIED", lines, f"Outside-ROOT absolute path allowed! stdout={proc.stdout!r}")
            self.assertIn("ABS_OK=0:ABS_TICK_OK|EVIL=False", lines, f"Valid absolute path failed! stdout={proc.stdout!r}")


if __name__ == "__main__":
    unittest.main()
