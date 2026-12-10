#!/usr/bin/env python3
"""Best-effort, non-blocking external tick-start heartbeat helper.

Invoked ONLY by the scheduled tick wrapper (`scripts/survivor_tick.sh`) at tick START,
even when `SURVIVOR_LIVE_TRADING=0` (disarmed). Reads an optional HTTPS endpoint URL
from a private 0600 file configured via `SURVIVOR_TICK_HEARTBEAT_URL_FILE`
(defaulting to `/opt/data/Projects/Survivor-bot/survivor-cloud-migration/app/.watchdog_ping_url`
when unset; setting `SURVIVOR_TICK_HEARTBEAT_URL_FILE=""` explicitly disables it).

Design guarantees:
- Pure Python standard library (no broker, state, or third-party imports).
- Never requires or provisions a URL; missing, symlinked, wrong-owner, or non-0600
  files are silently ignored.
- Never prints or logs the URL, never passes the URL in process argv/arg-list, and
  never propagates exceptions or non-zero exit codes to the tick wrapper.
- Non-blocking double-fork detachment with immediate intermediate child reaping,
  stdio detachment, extra-FD cleanup, single no-payload GET (no redirects/retries),
  bounded socket timeout, and hard SIGALRM wall-clock termination.
"""

from __future__ import annotations

import os
import signal
import stat
import sys
from typing import Callable, Optional
from urllib.parse import urlsplit
import urllib.request


URL_FILE_ENV = "SURVIVOR_TICK_HEARTBEAT_URL_FILE"
DEFAULT_URL_FILE_ENV = "SURVIVOR_TICK_HEARTBEAT_DEFAULT_URL_FILE"
DEFAULT_URL_FILE = "/opt/data/Projects/Survivor-bot/survivor-cloud-migration/app/.watchdog_ping_url"
DEFAULT_REQUEST_TIMEOUT_S = 2.0
DEFAULT_HARD_TIMEOUT_S = 4
MAX_URL_BYTES = 2048
_USER_AGENT = "survivor-tick-heartbeat"


class _NoRedirectHandler(urllib.request.HTTPRedirectHandler):
    """Disable redirects so at most one HTTP request is ever issued."""

    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


def _is_valid_https_url(raw: str) -> bool:
    if not raw or len(raw) > MAX_URL_BYTES:
        return False
    if any(ch.isspace() or ord(ch) < 0x20 or ord(ch) == 0x7F for ch in raw):
        return False
    try:
        parsed = urlsplit(raw)
    except ValueError:
        return False
    return parsed.scheme == "https" and bool(parsed.netloc) and bool(parsed.hostname)


def resolve_heartbeat_url_file(url_file: Optional[str] = None) -> str:
    """Resolve the effective heartbeat URL file path without touching the filesystem."""
    if url_file is not None:
        return url_file
    if URL_FILE_ENV in os.environ:
        return os.environ[URL_FILE_ENV]
    if DEFAULT_URL_FILE_ENV in os.environ:
        return os.environ[DEFAULT_URL_FILE_ENV]
    return DEFAULT_URL_FILE


def load_heartbeat_url(url_file: Optional[str] = None) -> Optional[str]:
    """Safely read and validate the optional heartbeat URL from a private 0600 file."""
    path = resolve_heartbeat_url_file(url_file)
    if not path or not isinstance(path, str):
        return None

    flags = os.O_RDONLY
    if hasattr(os, "O_NOFOLLOW"):
        flags |= os.O_NOFOLLOW
    if hasattr(os, "O_NONBLOCK"):
        flags |= os.O_NONBLOCK

    fd = -1
    try:
        fd = os.open(path, flags)
        st = os.fstat(fd)
        if not stat.S_ISREG(st.st_mode):
            return None
        if stat.S_IMODE(st.st_mode) != 0o600:
            return None
        if hasattr(os, "geteuid") and st.st_uid != os.geteuid():
            return None
        if st.st_size <= 0 or st.st_size > MAX_URL_BYTES:
            return None

        chunks = []
        total = 0
        while True:
            chunk = os.read(fd, MAX_URL_BYTES + 1 - total)
            if not chunk:
                break
            total += len(chunk)
            if total > MAX_URL_BYTES:
                return None
            chunks.append(chunk)
        raw = b"".join(chunks).decode("utf-8").strip()
    except BaseException:
        return None
    finally:
        if fd >= 0:
            try:
                os.close(fd)
            except OSError:
                pass

    if not _is_valid_https_url(raw):
        return None
    return raw


def send_heartbeat_once(
    url: str,
    *,
    timeout: float = DEFAULT_REQUEST_TIMEOUT_S,
    opener=None,
) -> bool:
    """Send a single minimal no-payload HTTP GET request. Never raises or logs."""
    if not _is_valid_https_url(url):
        return False
    try:
        req = urllib.request.Request(
            url,
            data=None,
            headers={"User-Agent": _USER_AGENT, "Connection": "close"},
            method="GET",
        )
        http_opener = opener if opener is not None else urllib.request.build_opener(_NoRedirectHandler())
        with http_opener.open(req, timeout=timeout):
            pass
        return True
    except BaseException:
        return False


def _detach_fds() -> None:
    """Redirect stdio to /dev/null and close extra descriptors to avoid pipe hangs."""
    try:
        devnull_fd = os.open(os.devnull, os.O_RDWR)
        try:
            for target_fd in (0, 1, 2):
                os.dup2(devnull_fd, target_fd)
        finally:
            if devnull_fd > 2:
                os.close(devnull_fd)
    except OSError:
        pass

    try:
        max_fd = os.sysconf("SC_OPEN_MAX")
        if max_fd <= 0 or max_fd > 65536:
            max_fd = 4096
    except (AttributeError, ValueError, OSError):
        max_fd = 4096
    try:
        os.closerange(3, max_fd)
    except OSError:
        pass


def _install_hard_deadline(hard_timeout: int) -> None:
    """Ensure even a stuck DNS lookup or socket call terminates within bounded time."""
    seconds = max(1, int(hard_timeout))
    if hasattr(signal, "SIGALRM") and hasattr(signal, "alarm"):
        def _on_alarm(_signum, _frame):
            os._exit(0)

        signal.signal(signal.SIGALRM, _on_alarm)
        signal.alarm(seconds)


def dispatch_tick_start_heartbeat(
    *,
    url_file: Optional[str] = None,
    timeout: float = DEFAULT_REQUEST_TIMEOUT_S,
    hard_timeout: int = DEFAULT_HARD_TIMEOUT_S,
    sender: Optional[Callable[..., bool]] = None,
    fork_fn: Optional[Callable[[], int]] = None,
) -> bool:
    """Validate optional URL file and fire a detached, non-blocking tick-start ping."""
    url = load_heartbeat_url(url_file)
    if url is None:
        return False

    do_send = sender if sender is not None else send_heartbeat_once
    do_fork = fork_fn if fork_fn is not None else os.fork

    try:
        pid = do_fork()
    except BaseException:
        return False

    if pid > 0:
        # Reap intermediate child immediately so no zombie is left behind.
        try:
            os.waitpid(pid, 0)
        except OSError:
            pass
        return True

    # Intermediate child: detach into a new session and fork grandchild, then exit immediately.
    try:
        try:
            os.setsid()
        except OSError:
            pass
        grand_pid = do_fork()
        if grand_pid > 0:
            os._exit(0)
        # Grandchild: reparented to init/subreaper, detached from parent pipes, hard-bounded lifetime.
        _detach_fds()
        _install_hard_deadline(hard_timeout)
        try:
            do_send(url, timeout=timeout)
        finally:
            if hasattr(signal, "alarm"):
                signal.alarm(0)
    except BaseException:
        pass
    finally:
        os._exit(0)


def run_foreground_heartbeat(
    *,
    url_file: Optional[str] = None,
    timeout: float = DEFAULT_REQUEST_TIMEOUT_S,
    hard_timeout: int = DEFAULT_HARD_TIMEOUT_S,
    sender: Optional[Callable[..., bool]] = None,
) -> bool:
    """Run a single hard-bounded heartbeat in the current already-detached process."""
    try:
        try:
            os.setsid()
        except OSError:
            pass
        _detach_fds()
        _install_hard_deadline(hard_timeout)
        url = load_heartbeat_url(url_file)
        if url is None:
            return False
        do_send = sender if sender is not None else send_heartbeat_once
        return bool(do_send(url, timeout=timeout))
    except BaseException:
        return False
    finally:
        if hasattr(signal, "alarm"):
            signal.alarm(0)


def main(argv: Optional[list[str]] = None) -> int:
    """CLI entrypoint for `scripts/survivor_tick.sh`. Always exits 0 silently."""
    args = list(argv) if argv is not None else sys.argv[1:]
    try:
        if "--foreground" in args:
            run_foreground_heartbeat()
        else:
            dispatch_tick_start_heartbeat()
    except BaseException:
        pass
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
