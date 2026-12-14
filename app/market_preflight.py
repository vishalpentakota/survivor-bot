"""Market data evidence for Survivor.

exchange_calendar.json in the app directory is an operator-supplied NSE calendar
snapshot. Set "source" to the exchange publication reference and "sessions" to
a mapping of ISO dates to ["HH:MM", "HH:MM"] in IST or null for confirmed
closures. Include each date from the prior session through today, plus each
eligible contract expiry. Missing dates are unknown. Optional "min_expiry_days"
is the minimum calendar days to expiry (default 1, zero permits same-day).
"""
from datetime import date, datetime, time, timedelta, timezone
import json
import logging
import math
import os
from pathlib import Path
try:
    import pwd
except ImportError:  # pragma: no cover - non-POSIX fallback
    pwd = None
import stat
import sys
import threading
from threading import Lock
import time as _time
import weakref

from eod_ownership import IST
from verified_exit import STATUSES, WORKING, _flock_exclusive, _fsync_dir, fill, instrument, orders, response_data


logger = logging.getLogger("survivor.market_preflight")

_CALENDAR_CACHE_LOCK = Lock()
_CALENDAR_CACHE = {}


MAX_BAR_AGE = timedelta(minutes=3)
MAX_QUOTE_AGE = timedelta(seconds=30)
QUOTE_MIN_INTERVAL_S = 1.1
BAR_INTERVAL = timedelta(minutes=1)
BAR_FIELDS = ("open", "high", "low", "close", "volume")


class _QuoteRateLimiter:
    """In-process thread-safe minimum-interval limiter for broker quote_data calls."""

    def __init__(self, min_interval_s=None):
        self._lock = Lock()
        self._min_interval_s = min_interval_s
        self._next_allowed = None

    def reset(self):
        with self._lock:
            self._next_allowed = None

    def call(self, func, *args, **kwargs):
        interval = QUOTE_MIN_INTERVAL_S if self._min_interval_s is None else self._min_interval_s
        if interval <= 0:
            return func(*args, **kwargs)
        with self._lock:
            if self._next_allowed is not None:
                wait = self._next_allowed - _time.monotonic()
                if wait > 0:
                    _time.sleep(wait)
            try:
                return func(*args, **kwargs)
            finally:
                self._next_allowed = _time.monotonic() + interval


_QUOTE_RATE_LIMITER = _QuoteRateLimiter()

QUOTE_MIN_INTERVAL_SECONDS = 1.1
QUOTE_MAX_WAIT_SECONDS = 5.0
QUOTE_LOCK_POLL_SECONDS = 0.02
QUOTE_MAX_REQUEST_TIMEOUT_SECONDS = 60.0
QUOTE_RATE_LIMIT_FILE_ENV = "SURVIVOR_QUOTE_RATE_LIMIT_FILE"
QUOTE_RATE_LIMIT_DIR_ENV = "SURVIVOR_QUOTE_RATE_LIMIT_DIR"
_QUOTE_RATE_LIMIT_DIRNAME = "survivor-bot"
_QUOTE_RATE_LIMIT_FILENAME = ".dhan_quote_rate_limit.lock"
_QUOTE_STATE_VERSION = 2
_QUOTE_BOOT_ID_PATH = "/proc/sys/kernel/random/boot_id"

_LIMITERS_LOCK = Lock()
_LIMITERS = weakref.WeakSet()


class QuoteRateLimitError(RuntimeError):
    """Raised when the shared full-quote rate limiter cannot safely pace a request."""


def _canonical_uid_home() -> str:
    """Resolve the current OS UID's canonical home directory without consulting HOME/XDG env."""
    if pwd is not None and hasattr(os, "geteuid"):
        try:
            pw_dir = pwd.getpwuid(os.geteuid()).pw_dir
        except KeyError as exc:
            raise QuoteRateLimitError(
                "Cannot resolve host-shared quote rate-limit directory: UID passwd entry unavailable"
            ) from exc
        pw_dir = (pw_dir or "").strip()
        if not pw_dir or not os.path.isabs(pw_dir):
            raise QuoteRateLimitError(
                "Cannot resolve host-shared quote rate-limit directory: canonical UID home is unavailable"
            )
        return os.path.abspath(pw_dir)
    home = os.path.expanduser("~")
    if not home or home == "~" or not os.path.isabs(home):
        raise QuoteRateLimitError(
            "Cannot resolve host-shared quote rate-limit directory: HOME is unavailable"
        )
    return os.path.abspath(home)


def default_quote_rate_limit_file() -> str:
    """Return the default host-shared quote rate-limit lock path outside any checkout.

    Resolution order (pure path computation; performs no filesystem I/O):
    1. ``SURVIVOR_QUOTE_RATE_LIMIT_FILE`` (explicit file override)
    2. ``SURVIVOR_QUOTE_RATE_LIMIT_DIR`` (explicit directory override)
    3. ``<canonical OS UID home>/.local/state/survivor-bot/.dhan_quote_rate_limit.lock``
       resolved from ``pwd.getpwuid(os.geteuid()).pw_dir`` rather than ``XDG_STATE_HOME``
       or ``HOME``, so separate cron/systemd/shell processes under the same UID always
       share the same default lock regardless of environment differences.

    Scope and limitations:
    - Shared across all checkouts/worktrees and processes running under the same OS UID
      on this host.
    - Explicit overrides (``SURVIVOR_QUOTE_RATE_LIMIT_FILE`` or
      ``SURVIVOR_QUOTE_RATE_LIMIT_DIR``) are retained for tests and operator partitioning;
      setting conflicting explicit overrides across processes intentionally partitions
      the rate-limit lock.
    - Conservatively account-agnostic: processes for different Dhan accounts running under
      the same OS UID share this 1 req/s gate unless operators explicitly partition them via
      ``SURVIVOR_QUOTE_RATE_LIMIT_FILE`` or ``SURVIVOR_QUOTE_RATE_LIMIT_DIR``.
    - Does not coordinate across different hosts or different OS UIDs on the same host.
    """
    env_file = os.environ.get(QUOTE_RATE_LIMIT_FILE_ENV, "").strip()
    if env_file:
        return os.path.abspath(os.path.expanduser(env_file))
    env_dir = os.environ.get(QUOTE_RATE_LIMIT_DIR_ENV, "").strip()
    if env_dir:
        return os.path.join(os.path.abspath(os.path.expanduser(env_dir)), _QUOTE_RATE_LIMIT_FILENAME)
    canonical_home = _canonical_uid_home()
    return os.path.join(canonical_home, ".local", "state", _QUOTE_RATE_LIMIT_DIRNAME, _QUOTE_RATE_LIMIT_FILENAME)


QUOTE_RATE_LIMIT_FILE = default_quote_rate_limit_file()


def _current_boot_id():
    try:
        value = Path(_QUOTE_BOOT_ID_PATH).read_text(encoding="utf-8").strip()
        return value or None
    except OSError:
        return None


def _finite_number(value):
    if type(value) not in (int, float) or not math.isfinite(value):
        return None
    return float(value)


def _verify_secure_regular_stat(st, label):
    if not stat.S_ISREG(st.st_mode):
        raise QuoteRateLimitError(f"Quote rate-limit {label} is not a regular file")
    if hasattr(os, "geteuid") and st.st_uid != os.geteuid():
        raise QuoteRateLimitError(f"Quote rate-limit {label} has unexpected owner")
    if stat.S_IMODE(st.st_mode) & ~0o600:
        raise QuoteRateLimitError(f"Quote rate-limit {label} has unsafe permissions")


def _ensure_secure_lock_dir(lock_path_str):
    parent_dir = os.path.dirname(os.path.abspath(lock_path_str))
    try:
        st = os.lstat(parent_dir)
    except FileNotFoundError:
        try:
            os.makedirs(parent_dir, mode=0o700, exist_ok=True)
            st = os.lstat(parent_dir)
        except OSError as exc:
            raise QuoteRateLimitError(f"Quote rate-limit directory unavailable: {exc}") from exc
    except OSError as exc:
        raise QuoteRateLimitError(f"Quote rate-limit directory unavailable: {exc}") from exc

    if stat.S_ISLNK(st.st_mode) or not stat.S_ISDIR(st.st_mode):
        raise QuoteRateLimitError("Quote rate-limit directory is not a real directory")
    if hasattr(os, "geteuid") and st.st_uid != os.geteuid():
        raise QuoteRateLimitError("Quote rate-limit directory has unexpected owner")
    if stat.S_IMODE(st.st_mode) & 0o022:
        raise QuoteRateLimitError("Quote rate-limit directory has unsafe group/world write permissions")


def _open_verified_lock(lock_path_str):
    _ensure_secure_lock_dir(lock_path_str)
    flags_base = os.O_RDWR | getattr(os, "O_NOFOLLOW", 0) | getattr(os, "O_NONBLOCK", 0)
    created = False
    try:
        fd = os.open(lock_path_str, os.O_CREAT | os.O_EXCL | flags_base, 0o600)
        created = True
    except FileExistsError:
        try:
            fd = os.open(lock_path_str, flags_base)
        except OSError as exc:
            raise QuoteRateLimitError(f"Quote rate-limit lock unavailable: {exc}") from exc
    except OSError as exc:
        raise QuoteRateLimitError(f"Quote rate-limit lock unavailable: {exc}") from exc

    try:
        fd_stat = os.fstat(fd)
        _verify_secure_regular_stat(fd_stat, "lock file")
    except BaseException:
        os.close(fd)
        raise
    return fd, fd_stat, created


def _verify_lock_inode(lock_path_str, fd_stat):
    try:
        path_stat = os.lstat(lock_path_str)
    except OSError as exc:
        raise QuoteRateLimitError(f"Quote rate-limit lock path unavailable: {exc}") from exc
    if stat.S_ISLNK(path_stat.st_mode):
        raise QuoteRateLimitError("Quote rate-limit lock path replaced by symlink")
    _verify_secure_regular_stat(path_stat, "lock file")
    if (path_stat.st_dev, path_stat.st_ino) != (fd_stat.st_dev, fd_stat.st_ino):
        raise QuoteRateLimitError("Quote rate-limit lock path replaced (inode split)")


def _state_path_for_lock(lock_path_str):
    return f"{lock_path_str}.state"


def _parse_quote_rate_state(raw_bytes):
    """Parse durable v2 quote rate-limit state; return None on empty/truncated/corrupt data."""
    if not raw_bytes or not raw_bytes.strip():
        return None
    try:
        data = json.loads(raw_bytes.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError):
        return None
    if not isinstance(data, dict) or data.get("version") != _QUOTE_STATE_VERSION:
        return None
    phase = data.get("phase")
    if phase not in ("in_flight", "completed", "recovery"):
        return None
    boot_id = data.get("boot_id")
    if boot_id is not None and (not isinstance(boot_id, str) or not boot_id.strip()):
        return None
    until_mono = _finite_number(data.get("until_mono"))
    until_wall = _finite_number(data.get("until_wall"))
    if until_mono is None or until_wall is None:
        return None
    if phase == "completed":
        ref_mono = _finite_number(data.get("completed_mono"))
        ref_wall = _finite_number(data.get("completed_wall"))
        if ref_mono is None or ref_wall is None or until_mono < ref_mono or until_wall < ref_wall:
            return None
        return {
            "phase": phase,
            "boot_id": boot_id,
            "completed_mono": ref_mono,
            "completed_wall": ref_wall,
            "until_mono": until_mono,
            "until_wall": until_wall,
        }
    ref_mono = _finite_number(data.get("started_mono"))
    ref_wall = _finite_number(data.get("started_wall"))
    if ref_mono is None or ref_wall is None or until_mono < ref_mono or until_wall < ref_wall:
        return None
    return {
        "phase": phase,
        "boot_id": boot_id,
        "started_mono": ref_mono,
        "started_wall": ref_wall,
        "until_mono": until_mono,
        "until_wall": until_wall,
    }


def _read_verified_state(state_path_str):
    """Return (exists, parsed_state_or_None). Rejects symlink/nonregular/owner/mode violations."""
    flags = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0) | getattr(os, "O_NONBLOCK", 0)
    try:
        sfd = os.open(state_path_str, flags)
    except FileNotFoundError:
        return False, None
    except OSError as exc:
        raise QuoteRateLimitError(f"Quote rate-limit state unavailable: {exc}") from exc
    try:
        st = os.fstat(sfd)
        _verify_secure_regular_stat(st, "state file")
        chunks = []
        total = 0
        while True:
            chunk = os.read(sfd, 4096)
            if not chunk:
                break
            chunks.append(chunk)
            total += len(chunk)
            if total > 16384:
                return True, None
        raw_bytes = b"".join(chunks)
    except QuoteRateLimitError:
        raise
    except OSError as exc:
        raise QuoteRateLimitError(f"Quote rate-limit state read failed: {exc}") from exc
    finally:
        os.close(sfd)
    return True, _parse_quote_rate_state(raw_bytes)


def _write_durable_state(state_path_str, payload_dict):
    """Atomically write + fsync + replace + dir-fsync the companion state file."""
    try:
        existing = os.lstat(state_path_str)
    except FileNotFoundError:
        existing = None
    except OSError as exc:
        raise QuoteRateLimitError(f"Quote rate-limit state stat failed: {exc}") from exc
    if existing is not None:
        if stat.S_ISLNK(existing.st_mode):
            raise QuoteRateLimitError("Quote rate-limit state file is a symlink")
        _verify_secure_regular_stat(existing, "state file")

    encoded = json.dumps(payload_dict, allow_nan=False).encode("utf-8")
    parent_dir = os.path.dirname(os.path.abspath(state_path_str))
    base_name = os.path.basename(state_path_str)
    flags = os.O_CREAT | os.O_EXCL | os.O_WRONLY | getattr(os, "O_NOFOLLOW", 0)
    tmp_path = None
    tmp_fd = None
    try:
        pid = os.getpid()
        tid = threading.get_ident()
        for attempt in range(16):
            candidate = os.path.join(parent_dir, f".{base_name}.{pid}.{tid}.{attempt}.tmp")
            try:
                tmp_fd = os.open(candidate, flags, 0o600)
                tmp_path = candidate
                break
            except FileExistsError:
                continue
        if tmp_fd is None or tmp_path is None:
            raise OSError("Unable to allocate temporary quote rate-limit state file")

        written = 0
        while written < len(encoded):
            n = os.write(tmp_fd, encoded[written:])
            if n <= 0:
                raise OSError("Short write updating quote rate-limit state")
            written += n
        os.fsync(tmp_fd)
        os.close(tmp_fd)
        tmp_fd = None
        os.replace(tmp_path, state_path_str)
        tmp_path = None
        _fsync_dir(parent_dir)
    except QuoteRateLimitError:
        raise
    except OSError as exc:
        raise QuoteRateLimitError(f"Quote rate-limit state write failed: {exc}") from exc
    finally:
        if tmp_fd is not None:
            try:
                os.close(tmp_fd)
            except OSError:
                pass
        if tmp_path is not None:
            try:
                os.unlink(tmp_path)
            except OSError:
                pass


def _required_quote_wait(state, now_mono, now_wall, acquired_mono, acquired_wall, current_boot_id, min_interval):
    if state is None:
        return 0.0
    phase = state["phase"]
    if phase == "completed":
        if min_interval <= 0:
            return 0.0
        ref_mono = state["completed_mono"]
        ref_wall = state["completed_wall"]
        until_mono = max(state["until_mono"], ref_mono + min_interval)
        until_wall = max(state["until_wall"], ref_wall + min_interval)
        required_duration = max(min_interval, until_mono - ref_mono, until_wall - ref_wall)
    else:
        ref_mono = state["started_mono"]
        ref_wall = state["started_wall"]
        until_mono = state["until_mono"]
        until_wall = state["until_wall"]
        required_duration = max(0.0, until_mono - ref_mono, until_wall - ref_wall)

    state_boot_id = state["boot_id"]
    local_elapsed = max(0.0, now_mono - acquired_mono)

    if current_boot_id is not None and state_boot_id == current_boot_id:
        if now_mono >= ref_mono:
            wait = until_mono - now_mono
        else:
            wait = required_duration - local_elapsed
    else:
        wall_elapsed_at_acquire = acquired_wall - ref_wall
        if wall_elapsed_at_acquire < 0:
            wall_wait = required_duration - local_elapsed
        else:
            initial_wall_wait = max(0.0, until_wall - acquired_wall)
            wall_wait = initial_wall_wait - local_elapsed
        if current_boot_id is None or state_boot_id is None:
            mono_wait = (until_mono - now_mono) if now_mono >= ref_mono else 0.0
            wait = max(wall_wait, mono_wait)
        else:
            wait = wall_wait

    return 0.0 if wait <= 1e-6 else wait


class QuoteRateLimiter:
    """Shared inter-process and in-process 1 req/s gate for Dhan Full Quote (`quote_data`).

    By default, coordinates across all checkouts/worktrees and processes running under the
    same OS user on this host via ``default_quote_rate_limit_file()`` (conservatively
    account-agnostic; does not coordinate across separate hosts or different OS users).

    Holds a verified stable-inode flock (never unlinked, rejecting symlinks, non-regular
    files, foreign owners, permissive modes, and path-replacement inode splits) across the
    actual SDK call. Persists a durable fsync'd pre-call lease covering
    `max_request_timeout + min_interval` before calling the SDK, then atomically replaces
    it with a durable post-call completion timestamp before releasing the lock.
    """

    def __init__(
        self,
        lock_path=None,
        *,
        min_interval=None,
        max_wait=None,
        poll_interval=None,
        max_request_timeout=None,
        monotonic=None,
        wall_time=None,
        sleep=None,
        boot_id=None,
    ):
        self._lock_path = lock_path
        self._min_interval = min_interval
        self._max_wait = max_wait
        self._poll_interval = poll_interval
        self._max_request_timeout = max_request_timeout
        self._monotonic = monotonic
        self._wall_time = wall_time
        self._sleep = sleep
        self._boot_id = boot_id
        self._thread_lock = Lock()
        self._active_fd = None
        with _LIMITERS_LOCK:
            _LIMITERS.add(self)

    def _reset_after_fork(self):
        fd = self._active_fd
        self._active_fd = None
        if fd is not None:
            try:
                os.close(fd)
            except OSError:
                pass
        self._thread_lock = Lock()

    def call(self, fn, *args, **kwargs):
        lock_path = self._lock_path if self._lock_path is not None else QUOTE_RATE_LIMIT_FILE
        if self._min_interval is not None:
            min_interval = self._min_interval
        elif QUOTE_MIN_INTERVAL_SECONDS != 1.1:
            min_interval = QUOTE_MIN_INTERVAL_SECONDS
        else:
            min_interval = QUOTE_MIN_INTERVAL_S
        max_wait = QUOTE_MAX_WAIT_SECONDS if self._max_wait is None else self._max_wait
        poll_interval = QUOTE_LOCK_POLL_SECONDS if self._poll_interval is None else self._poll_interval
        max_request_timeout = (
            QUOTE_MAX_REQUEST_TIMEOUT_SECONDS
            if self._max_request_timeout is None
            else self._max_request_timeout
        )
        monotonic = self._monotonic or _time.monotonic
        wall_time = self._wall_time or _time.time
        sleep = self._sleep or _time.sleep
        boot_id_fn = self._boot_id or _current_boot_id

        if (not math.isfinite(min_interval) or min_interval < 0
                or not math.isfinite(max_wait) or max_wait < 0
                or not math.isfinite(poll_interval) or poll_interval <= 0
                or not math.isfinite(max_request_timeout) or max_request_timeout < 0):
            raise QuoteRateLimitError("Invalid quote rate-limit configuration")

        lock_path_str = str(lock_path)
        state_path_str = _state_path_for_lock(lock_path_str)

        deadline = monotonic() + max_wait
        thread_lock = self._thread_lock
        acquired = thread_lock.acquire(blocking=False)
        if not acquired:
            remaining = deadline - monotonic()
            if remaining <= 0 or not thread_lock.acquire(timeout=remaining):
                raise QuoteRateLimitError("Quote rate-limit lock wait budget exceeded")
        try:
            fd, fd_stat, created_lock = _open_verified_lock(lock_path_str)
            self._active_fd = fd
            try:
                while True:
                    try:
                        _flock_exclusive(fd, nonblocking=True)
                        break
                    except BlockingIOError:
                        remaining = deadline - monotonic()
                        if remaining <= 0:
                            raise QuoteRateLimitError("Quote rate-limit lock wait budget exceeded") from None
                        sleep(min(poll_interval, remaining))
                    except OSError as exc:
                        raise QuoteRateLimitError(f"Quote rate-limit lock failed: {exc}") from exc

                _verify_lock_inode(lock_path_str, fd_stat)

                state_exists, state = _read_verified_state(state_path_str)
                cur_boot = boot_id_fn()
                if (state_exists and state is None) or (not state_exists and not created_lock):
                    # Never fail open on empty, truncated, corrupt, or missing state.
                    # Arm a durable conservative recovery lease so there is no permanent wedge.
                    now_mono = monotonic()
                    now_wall = wall_time()
                    lease_s = max_request_timeout + min_interval
                    _write_durable_state(state_path_str, {
                        "version": _QUOTE_STATE_VERSION,
                        "phase": "recovery",
                        "boot_id": cur_boot,
                        "pid": os.getpid(),
                        "started_mono": now_mono,
                        "started_wall": now_wall,
                        "until_mono": now_mono + lease_s,
                        "until_wall": now_wall + lease_s,
                    })
                    raise QuoteRateLimitError(
                        "Corrupt or missing quote rate-limit state; conservative recovery lease armed"
                    )

                acquired_mono = monotonic()
                acquired_wall = wall_time()
                while True:
                    now_mono = monotonic()
                    now_wall = wall_time()
                    wait = _required_quote_wait(
                        state, now_mono, now_wall, acquired_mono, acquired_wall, cur_boot, min_interval
                    )
                    if wait <= 0:
                        break
                    remaining = deadline - now_mono
                    if wait > remaining or remaining <= 0:
                        raise QuoteRateLimitError(
                            f"Quote rate-limit wait ({wait:.2f}s) exceeds budget ({max(0.0, remaining):.2f}s)"
                        )
                    sleep(wait)

                _verify_lock_inode(lock_path_str, fd_stat)

                start_mono = monotonic()
                start_wall = wall_time()
                lease_s = max_request_timeout + min_interval
                _write_durable_state(state_path_str, {
                    "version": _QUOTE_STATE_VERSION,
                    "phase": "in_flight",
                    "boot_id": cur_boot,
                    "pid": os.getpid(),
                    "started_mono": start_mono,
                    "started_wall": start_wall,
                    "until_mono": start_mono + lease_s,
                    "until_wall": start_wall + lease_s,
                })

                call_exc = None
                result = None
                try:
                    result = fn(*args, **kwargs)
                except BaseException as exc:
                    call_exc = exc
                finally:
                    end_mono = monotonic()
                    end_wall = wall_time()
                    try:
                        _write_durable_state(state_path_str, {
                            "version": _QUOTE_STATE_VERSION,
                            "phase": "completed",
                            "boot_id": cur_boot,
                            "pid": os.getpid(),
                            "completed_mono": end_mono,
                            "completed_wall": end_wall,
                            "until_mono": end_mono + min_interval,
                            "until_wall": end_wall + min_interval,
                        })
                    except QuoteRateLimitError:
                        if call_exc is None:
                            raise
                        logger.warning(
                            "Post-call quote rate-limit state update failed after SDK error; "
                            "pre-call lease remains active"
                        )
                if call_exc is not None:
                    raise call_exc
                return result
            finally:
                self._active_fd = None
                os.close(fd)
        finally:
            thread_lock.release()


def _acquire_limiters_lock_before_fork():
    _LIMITERS_LOCK.acquire()


def _release_limiters_lock_in_parent():
    _LIMITERS_LOCK.release()


def _reset_limiters_in_child():
    global _LIMITERS_LOCK
    _LIMITERS_LOCK = Lock()
    for limiter in list(_LIMITERS):
        limiter._reset_after_fork()


if hasattr(os, "register_at_fork"):
    os.register_at_fork(
        before=_acquire_limiters_lock_before_fork,
        after_in_parent=_release_limiters_lock_in_parent,
        after_in_child=_reset_limiters_in_child,
    )


_DEFAULT_QUOTE_LIMITER = QuoteRateLimiter()


def paced_quote_data(fn, *args, **kwargs):
    """Gate a single Dhan `quote_data` call through the shared 1 req/s rate limiter."""
    return _DEFAULT_QUOTE_LIMITER.call(fn, *args, **kwargs)


_MOCK_PROXY_SET_ATTRS = frozenset({"side_effect", "return_value"})
_MOCK_PROXY_ATTRS = frozenset({
    "side_effect", "return_value",
    "call_count", "called", "call_args", "call_args_list", "mock_calls", "method_calls",
    "assert_called", "assert_called_once", "assert_called_with", "assert_called_once_with",
    "assert_any_call", "assert_has_calls", "assert_not_called", "reset_mock",
})


class _PacedQuoteCallable:
    """Fail-closed SDK-boundary wrapper routing `quote_data` through the shared limiter.

    Avoids exposing convenience unpaced callable attributes (no ``__wrapped__`` or
    ``__func__``) to prevent accidental bypasses during normal SDK usage. This is not
    a Python security sandbox: deliberate introspection (e.g. ``_invoke.__closure__``)
    or unbound class access (``type(raw_sdk).quote_data(raw_sdk, ...)``) can still
    reach the underlying unpaced callable.
    """

    __slots__ = ("_invoke", "_mock_target", "__name__", "__weakref__")

    def __init__(self, raw_fn):
        if not callable(raw_fn):
            raise QuoteRateLimitError("SDK quote_data attribute is not callable")
        mock_mod = sys.modules.get("unittest.mock")
        non_callable_mock = getattr(mock_mod, "NonCallableMock", None) if mock_mod is not None else None

        def _invoke(*args, **kwargs):
            return paced_quote_data(raw_fn, *args, **kwargs)

        object.__setattr__(self, "_invoke", _invoke)
        object.__setattr__(
            self,
            "_mock_target",
            raw_fn if (non_callable_mock is not None and isinstance(raw_fn, non_callable_mock)) else None,
        )
        name = getattr(raw_fn, "__name__", "quote_data")
        object.__setattr__(self, "__name__", name if isinstance(name, str) else "quote_data")

    def __call__(self, *args, **kwargs):
        return object.__getattribute__(self, "_invoke")(*args, **kwargs)

    def __getattr__(self, name):
        mock_target = object.__getattribute__(self, "_mock_target")
        if mock_target is not None and name in _MOCK_PROXY_ATTRS:
            return getattr(mock_target, name)
        raise AttributeError(f"{type(self).__name__!r} object has no attribute {name!r}")

    def __setattr__(self, name, value):
        mock_target = object.__getattribute__(self, "_mock_target")
        if mock_target is not None and name in _MOCK_PROXY_SET_ATTRS:
            setattr(mock_target, name, value)
            return
        raise AttributeError(f"{type(self).__name__!r} object attribute {name!r} is read-only")


_SDK_PATCH_LOCK = Lock()


class _PacedQuoteDescriptor:
    """Read-only data descriptor patching an SDK class's `quote_data` to use the shared limiter.

    Enforces pacing for all instances constructed from the patched class (including
    separately constructed `dhanhq(...)` objects and unbound class-method calls like
    `dhanhq.quote_data(sdk, ...)`). Being a data descriptor, it prevents accidental
    instance-attribute shadowing (`sdk.quote_data = ...`) and avoids double-pacing
    even if an instance was previously bound by `bind_quote_rate_limit`.

    Limitation: Patches the SDK class in-memory within the current Python process only
    (without modifying installed site-packages or other running processes). A standalone
    script that imports only third-party `dhanhq` and never imports Survivor cannot be
    controlled by application code.
    """

    __slots__ = ("_get_bound", "_get_unbound", "__name__")

    def __init_subclass__(cls, **kwargs):
        raise TypeError("_PacedQuoteDescriptor cannot be subclassed")

    def __init__(self, raw_attr):
        has_get = callable(getattr(raw_attr, "__get__", None))
        if not callable(raw_attr) and not has_get:
            raise QuoteRateLimitError("SDK class quote_data attribute is not callable or a descriptor")

        raw_callable_unbound = None
        if has_get:
            try:
                probe = raw_attr.__get__(None, None)
            except TypeError:
                probe = None
            if callable(probe) and probe is raw_attr:
                raw_callable_unbound = _PacedQuoteCallable(probe)
        elif callable(raw_attr):
            raw_callable_unbound = _PacedQuoteCallable(raw_attr)

        def _get_unbound(owner):
            if raw_callable_unbound is not None:
                return raw_callable_unbound
            target = raw_attr.__get__(None, owner) if has_get else raw_attr
            if not callable(target):
                raise QuoteRateLimitError("SDK class quote_data is not callable")
            return _PacedQuoteCallable(target)

        def _get_bound(instance, owner):
            target = raw_attr.__get__(instance, owner) if has_get else raw_attr
            if not callable(target):
                raise QuoteRateLimitError("SDK instance quote_data is not callable")
            return _PacedQuoteCallable(target)

        object.__setattr__(self, "_get_bound", _get_bound)
        object.__setattr__(self, "_get_unbound", _get_unbound)
        name = getattr(raw_attr, "__name__", "quote_data")
        object.__setattr__(self, "__name__", name if isinstance(name, str) else "quote_data")

    def __get__(self, instance, owner=None):
        if instance is None:
            return object.__getattribute__(self, "_get_unbound")(owner)
        return object.__getattribute__(self, "_get_bound")(instance, owner)

    def __set__(self, instance, value):
        raise AttributeError("SDK quote_data attribute is read-only and rate-limited")

    def __delete__(self, instance):
        raise AttributeError("SDK quote_data attribute is read-only and rate-limited")

    def __setattr__(self, name, value):
        raise AttributeError(f"{type(self).__name__!r} object attribute {name!r} is read-only")

    def __delattr__(self, name):
        raise AttributeError(f"{type(self).__name__!r} object attribute {name!r} is read-only")


def is_quote_rate_limited(obj) -> bool:
    """Return True only when `obj` (or its `quote_data` binding) is a verified paced wrapper."""
    if type(obj) is _PacedQuoteCallable or type(obj) is _PacedQuoteDescriptor:
        return True
    return type(getattr(obj, "quote_data", None)) is _PacedQuoteCallable


def install_dhanhq_quote_rate_limit(sdk_cls=None, *, allow_missing: bool = False):
    """Install the class-level `_PacedQuoteDescriptor` on `dhanhq`'s `quote_data` (idempotent, fail-closed).

    Patches the defining class(es) in `sdk_cls.__mro__` (e.g., `dhanhq._market_feed.MarketFeed`
    for `dhanhq.dhanhq`) in-memory within the current application process so separately
    constructed `dhanhq(...)` objects and direct `sdk.quote_data(...)` / `dhanhq.quote_data(sdk, ...)`
    calls share the durable cross-process limiter without modifying installed site-packages
    or other running processes.

    Limitation: A standalone script that imports only third-party `dhanhq` and never imports
    any Survivor module cannot be controlled by application code.
    """
    with _SDK_PATCH_LOCK:
        if sdk_cls is None:
            if "dhanhq" in sys.modules:
                dhanhq_pkg = sys.modules["dhanhq"]
                if allow_missing:
                    mock_mod = sys.modules.get("unittest.mock")
                    non_callable_mock = getattr(mock_mod, "NonCallableMock", None) if mock_mod is not None else None
                    if non_callable_mock is not None and isinstance(dhanhq_pkg, non_callable_mock):
                        return None
            else:
                try:
                    import dhanhq as dhanhq_pkg
                except ImportError as exc:
                    if allow_missing and isinstance(exc, ModuleNotFoundError) and exc.name == "dhanhq":
                        return None
                    raise QuoteRateLimitError(f"dhanhq SDK package is unavailable: {exc}") from exc
            sdk_cls = getattr(dhanhq_pkg, "dhanhq", None)
            if sdk_cls is None:
                raise QuoteRateLimitError("dhanhq package does not expose dhanhq class")
            if not isinstance(sdk_cls, type):
                raise QuoteRateLimitError("Unsupported dhanhq.dhanhq attribute (expected class)")
        elif not isinstance(sdk_cls, type):
            raise QuoteRateLimitError("Unsupported SDK class for quote rate limit patch")

        defining_classes = [
            cls for cls in sdk_cls.__mro__
            if cls is not object and "quote_data" in cls.__dict__
        ]
        if not defining_classes:
            raise QuoteRateLimitError(f"SDK class {sdk_cls.__name__} has no quote_data method to patch")

        for owner_cls in defining_classes:
            raw_attr = owner_cls.__dict__["quote_data"]
            if type(raw_attr) is _PacedQuoteDescriptor:
                continue
            descriptor = _PacedQuoteDescriptor(raw_attr)
            try:
                setattr(owner_cls, "quote_data", descriptor)
            except (TypeError, AttributeError) as exc:
                raise QuoteRateLimitError(
                    f"Unable to patch {owner_cls.__name__}.quote_data: {exc}"
                ) from exc
            if owner_cls.__dict__.get("quote_data") is not descriptor:
                raise QuoteRateLimitError(
                    f"SDK class {owner_cls.__name__}.quote_data patch verification failed"
                )

        if type(getattr(sdk_cls, "quote_data", None)) is not _PacedQuoteCallable:
            raise QuoteRateLimitError(
                f"SDK class {sdk_cls.__name__}.quote_data did not resolve to verified paced callable"
            )
        return sdk_cls


def bind_quote_rate_limit(sdk, *, require_quote_data: bool = True):
    """Bind `sdk.quote_data` in-place to the shared rate limiter (fail-closed, idempotent).

    Preserves direct raw SDK access while ensuring normal `sdk.quote_data(...)` calls
    on this instance go through the shared cross-process limiter without double-pacing
    via `ReadOnlyBroker`, `latest_quote`, or a class-level `_PacedQuoteDescriptor`.
    """
    if sdk is None:
        if require_quote_data:
            raise QuoteRateLimitError("Cannot bind quote rate limiter to None SDK")
        return sdk
    quote_fn = getattr(sdk, "quote_data", None)
    if quote_fn is None:
        if require_quote_data:
            raise QuoteRateLimitError("SDK object has no quote_data method to bind")
        return sdk
    if type(quote_fn) is _PacedQuoteCallable:
        return sdk
    if not callable(quote_fn):
        raise QuoteRateLimitError("SDK quote_data attribute is not callable")
    wrapped = _PacedQuoteCallable(quote_fn)
    try:
        setattr(sdk, "quote_data", wrapped)
    except (AttributeError, TypeError) as exc:
        raise QuoteRateLimitError(
            f"Unable to bind quote rate limiter to SDK quote_data: {exc}"
        ) from exc
    if getattr(sdk, "quote_data", None) is not wrapped:
        raise QuoteRateLimitError("SDK quote_data binding verification failed")
    return sdk


# Application bootstrap: patch installed `dhanhq` SDK class in-process before any bot-created
# or separately constructed `dhanhq(...)` instances call `quote_data`.
install_dhanhq_quote_rate_limit(allow_missing=True)


def number(value, *, allow_zero=False):
    if type(value) not in (int, float, str):
        raise ValueError("Invalid market number")
    value = float(value)
    if not math.isfinite(value) or value < 0 or (value == 0 and not allow_zero):
        raise ValueError("Invalid market number")
    return value


def instant(value):
    if type(value) in (int, float):
        return datetime.fromtimestamp(value, tz=IST)
    elif isinstance(value, str):
        if not value.strip():
            raise ValueError("Missing market timestamp (no trade data)")
        try:
            parsed = datetime.fromisoformat(value)
        except ValueError:
            try:
                parsed = datetime.strptime(value, "%d/%m/%Y %H:%M:%S")
            except ValueError as exc:
                raise ValueError(f"Unrecognized market timestamp: {value!r}") from exc
            if parsed.strftime("%d/%m/%Y %H:%M:%S") != value:
                raise ValueError(f"Unrecognized market timestamp: {value!r}")
            return parsed.replace(tzinfo=IST)
    else:
        raise ValueError("Invalid market timestamp")
    if parsed.utcoffset() is None:
        raise ValueError("Market timestamp has no offset")
    return parsed.astimezone(IST)


def iso_date(value):
    parsed = date.fromisoformat(value)
    if parsed.isoformat() != value:
        raise ValueError("Expected ISO calendar date")
    return parsed


class ExchangeCalendar:
    def __init__(self, app_dir):
        raw = json.loads(Path(app_dir, "exchange_calendar.json").read_text(encoding="utf-8"))
        if (not isinstance(raw["source"], str) or not raw["source"].strip()
                or not isinstance(raw["sessions"], dict)):
            raise ValueError("Missing exchange calendar evidence")
        self.min_expiry_days = raw.get("min_expiry_days", 1)
        if type(self.min_expiry_days) is not int or self.min_expiry_days < 0:
            raise ValueError("Invalid minimum expiry days")
        self.sessions = {}
        for key, hours in raw["sessions"].items():
            day = iso_date(key)
            if hours is None:
                self.sessions[day] = None
                continue
            if not isinstance(hours, list) or len(hours) != 2:
                raise ValueError("Invalid exchange session")
            opening, closing = (time.fromisoformat(hour) for hour in hours)
            if any(hour.strftime("%H:%M") != given for hour, given in zip((opening, closing), hours)):
                raise ValueError("Expected IST session hours in HH:MM")
            if opening >= closing:
                raise ValueError("Invalid exchange session hours")
            self.sessions[day] = (datetime.combine(day, opening, IST), datetime.combine(day, closing, IST))

    def expected_bars(self, now, *, allow_prior=False):
        day = now.date()
        session = self.sessions[day]
        if session is None or now >= session[1]:
            raise ValueError("Calendar has no open or upcoming session today")
        if now >= session[0]:
            return session[0], now
        if not allow_prior:
            raise ValueError("Exchange session has not opened")
        while True:
            day -= timedelta(days=1)
            session = self.sessions[day]
            if session is not None:
                return session

    def expiry(self, values, today):
        if not isinstance(values, list) or not values:
            raise ValueError("Missing expiry list")
        expiries = sorted(iso_date(value) for value in values)
        for expiry in expiries:
            if (expiry - today).days >= self.min_expiry_days and self.sessions.get(expiry) is not None:
                return expiry.isoformat()
        raise ValueError("No expiry satisfies policy and exchange calendar")


def cached_exchange_calendar(app_dir):
    """Return a cached ExchangeCalendar keyed by (abspath, dev, ino, mtime_ns, size)."""
    path = os.path.join(os.path.abspath(str(app_dir)), "exchange_calendar.json")
    st = os.stat(path)
    key = (path, st.st_dev, st.st_ino, st.st_mtime_ns, st.st_size)
    with _CALENDAR_CACHE_LOCK:
        cached = _CALENDAR_CACHE.get(key)
    if cached is not None:
        return cached
    cal = ExchangeCalendar(app_dir)
    with _CALENDAR_CACHE_LOCK:
        if len(_CALENDAR_CACHE) > 16:
            _CALENDAR_CACHE.clear()
        _CALENDAR_CACHE[key] = cal
    return cal


def broker_expiry(broker, security_id, calendar, today):
    data = response_data(broker.expiry_list(
        under_security_id=int(security_id), under_exchange_segment="IDX_I"))
    return calendar.expiry(data["data"], today)


def checked_bars(response, now, expected=None):
    data = response_data(response)
    stamps = data["timestamp"]
    if not isinstance(stamps, list) or not stamps:
        raise ValueError("Missing bar timestamps")
    columns = {}
    for field in BAR_FIELDS:
        values = data[field]
        if not isinstance(values, list) or len(values) != len(stamps):
            raise ValueError("Missing bar values")
        columns[field] = [number(value, allow_zero=field == "volume") for value in values]
    times = [instant(stamp) for stamp in stamps if type(stamp) in (int, float)]
    if (len(times) != len(stamps) or any(stamp > now or stamp.second or stamp.microsecond for stamp in times)
            or any(first >= second for first, second in zip(times, times[1:]))):
        raise ValueError("Invalid bar timestamps")
    for opening, high, low, close in zip(*(columns[name] for name in BAR_FIELDS[:4])):
        if not low <= min(opening, close) <= max(opening, close) <= high:
            raise ValueError("Invalid OHLC")
    if expected is not None:
        opening, reference = expected
        session_times = [stamp for stamp in times if stamp >= opening]
        prior = reference.date() != now.date()
        if (not session_times or (prior and session_times[-1] != reference - BAR_INTERVAL)
                or (not prior and not timedelta() <= reference - session_times[-1] <= MAX_BAR_AGE)
                or any(second - first != BAR_INTERVAL for first, second in zip(session_times, session_times[1:]))):
            raise ValueError("Stale or missing session bars")
    return times, columns


def latest_quote(broker, security_id, exchange_segment, calendar, clock):
    tag = f"{exchange_segment}:{security_id}"
    try:
        quote_fn = broker.quote_data
        if type(quote_fn) is _PacedQuoteCallable:
            raw = quote_fn(securities={exchange_segment: [int(security_id)]})
        else:
            raw = paced_quote_data(quote_fn, securities={exchange_segment: [int(security_id)]})
    except Exception as exc:
        logger.warning("Quote failed for %s [cause=broker-unavailable]: %s: %s", tag, type(exc).__name__, exc)
        raise
    if not isinstance(raw, dict) or raw.get("status") != "success":
        status = raw.get("status") if isinstance(raw, dict) else type(raw).__name__
        remarks = raw.get("remarks") if isinstance(raw, dict) else None
        cause = "rejected" if isinstance(raw, dict) and status not in (None, "") else "broker-unavailable"
        logger.warning("Quote failed for %s [cause=%s]: status=%r remarks=%r", tag, cause, status, remarks)
        raise ValueError(f"Quote {cause} (status={status!r}, remarks={remarks!r})")
    payload = response_data(raw)
    if not isinstance(payload, dict):
        logger.warning("Quote failed for %s [cause=rejected]: non-dict payload %s", tag, type(payload).__name__)
        raise ValueError("Quote payload rejected")
    if "status" in payload and payload["status"] != "success":
        logger.warning("Quote failed for %s [cause=rejected]: payload status=%r remarks=%r",
                       tag, payload.get("status"), payload.get("remarks"))
        raise ValueError("Quote payload rejected")
    try:
        quote = payload["data"][exchange_segment][str(security_id)]
    except (KeyError, TypeError) as exc:
        logger.warning("Quote failed for %s [cause=no-trade-data]: instrument absent from quote payload", tag)
        raise ValueError("Quote has no trade data (instrument absent)") from exc
    if not isinstance(quote, dict) or ("status" in quote and quote["status"] != "success"):
        status = quote.get("status") if isinstance(quote, dict) else type(quote).__name__
        logger.warning("Quote failed for %s [cause=rejected]: quote status=%r", tag, status)
        raise ValueError("Quote rejected")
    raw_stamp = quote.get("last_trade_time")
    if raw_stamp is None or (isinstance(raw_stamp, str) and not raw_stamp.strip()):
        logger.warning("Quote failed for %s [cause=no-trade-data]: empty last_trade_time", tag)
        raise ValueError("Quote has no trade data (empty last_trade_time)")
    now = clock()
    opening, _ = calendar.expected_bars(now)
    try:
        stamp = instant(raw_stamp)
    except ValueError as exc:
        logger.warning("Quote failed for %s [cause=parse-failure]: last_trade_time=%r (%s)", tag, raw_stamp, exc)
        raise
    age = now - stamp
    if stamp < opening or age > MAX_QUOTE_AGE:
        logger.warning("Quote failed for %s [cause=stale-timestamp]: stamp=%s now=%s age=%.1fs",
                       tag, stamp.isoformat(), now.isoformat(), age.total_seconds())
        raise ValueError("Stale or future quote timestamp")
    if age < timedelta():
        logger.warning("Quote failed for %s [cause=future-timestamp]: stamp=%s now=%s age=%.1fs",
                       tag, stamp.isoformat(), now.isoformat(), age.total_seconds())
        raise ValueError("Stale or future quote timestamp")
    try:
        return number(quote["last_price"])
    except (KeyError, ValueError) as exc:
        logger.warning("Quote failed for %s [cause=invalid-price]: last_price=%r (%s)",
                       tag, quote.get("last_price"), exc)
        raise


def pending_orders(broker, positions):
    pending = {"protective": 0, "entry-capable": 0}
    for row in orders(broker).values():
        status = row["orderStatus"]
        if status not in STATUSES:
            raise ValueError("Unknown order status")
        key = instrument(row)
        filled = fill(row)
        side = row["transactionType"]
        if side not in ("BUY", "SELL"):
            raise ValueError("Invalid order side")
        if status not in WORKING:
            continue
        order_type = row["orderType"]
        remaining = int(row["quantity"]) - filled
        if order_type not in ("MARKET", "LIMIT", "STOP_LOSS", "STOP_LOSS_MARKET") or remaining <= 0:
            raise ValueError("Invalid pending order")
        net = positions.get(key, 0)
        stop = order_type in ("STOP_LOSS", "STOP_LOSS_MARKET")
        if stop:
            number(row["triggerPrice"])
        reduces = (side == "SELL" and net > 0) or (side == "BUY" and net < 0)
        pending["protective" if stop and reduces and remaining <= abs(net) else "entry-capable"] += 1
    return pending
