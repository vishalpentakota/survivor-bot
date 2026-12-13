"""Build and exercise a scratch release using verified local dependencies and synthetic data."""

import argparse
from base64 import urlsafe_b64encode
from contextlib import redirect_stdout
import ctypes
from datetime import datetime, timedelta, timezone
import errno
from hashlib import sha256
from importlib.metadata import distributions
import io
import json
import mmap
import os
from pathlib import Path
import shutil
import socket
import stat
import subprocess
import sys
import threading
import time
from types import SimpleNamespace


ROOT = Path(__file__).resolve().parent
APP = ROOT / "app"
SUCCESS = ("status", "tick", "premarket", "flatten", "reconcile")
DAY = "2026-11-23"


def require(condition, message):
    if not condition:
        raise RuntimeError(message)


def isolated_env(root):
    return {"HOME": str(root), "TMPDIR": str(root), "PATH": "/usr/bin:/bin", "TZ": "UTC"}


def verify_payload():
    manifest = json.loads((ROOT / "manifest.json").read_text())
    file_hashes = {}
    for name, expected in manifest["files_sha256"].items():
        path = ROOT / name
        require(path.resolve() == path and path.is_relative_to(ROOT) and ".." not in Path(name).parts,
                f"Unsafe payload path: {name}")
        digest = sha256(path.read_bytes()).hexdigest()
        require(digest == expected, f"Payload hash mismatch: {name}")
        file_hashes[name] = digest
    require(sha256(json.dumps(file_hashes, sort_keys=True).encode()).hexdigest() ==
            manifest["payload_sha256"], "Aggregate payload hash mismatch")
    actual = {path.relative_to(ROOT).as_posix() for path in ROOT.rglob("*") if path.is_file()}
    require(actual == set(file_hashes) | {"manifest.json"}, "Build requires a fresh archive extraction")


def build(local_python, fresh):
    """Stage only hashed RECORD entries under site-packages into a pip-free venv."""
    require(Path(sys.executable).resolve() == local_python.resolve(),
            "Start build with the local venv interpreter")
    require(sys.prefix != sys.base_prefix, "Dependency interpreter must be a venv")
    verify_payload()
    site = Path(sys.prefix) / "lib" / f"python{sys.version_info.major}.{sys.version_info.minor}" / "site-packages"
    pins = dict(line.split("==") for line in (ROOT / "requirements-offline.txt").read_text().splitlines())
    installed = {}
    for dist in distributions(path=[str(site)]):
        name = dist.metadata["Name"].lower()
        if name in pins:
            require(name not in installed, f"Duplicate installed distribution {name}")
            installed[name] = dist
    require({name: dist.version for name, dist in installed.items()} == pins,
            "Installed versions differ from the reviewed offline pins")
    require(not fresh.exists() and fresh.is_relative_to(ROOT),
            "Use a fresh venv path inside the extracted bundle")
    subprocess.run([sys.executable, "-I", "-B", "-m", "venv", "--without-pip", str(fresh)],
                   check=True, env=isolated_env(ROOT), cwd=ROOT)
    target = fresh / site.relative_to(sys.prefix)
    dependencies = {}
    for name, dist in sorted(installed.items()):
        copied = {}
        for entry in dist.files:
            relative = Path(entry)
            if ".." in relative.parts or relative.suffix in {".pyc", ".pth"} or entry.hash is None:
                continue
            src = site / relative
            require(not relative.is_absolute() and src.resolve() == src,
                    f"Unsafe dependency path {relative}")
            raw = src.read_bytes()
            digest = sha256(raw)
            require(entry.hash.mode == "sha256" and entry.hash.value ==
                    urlsafe_b64encode(digest.digest()).decode().rstrip("="),
                    f"Installed file differs from RECORD: {name}/{relative}")
            dest = target / relative
            dest.parent.mkdir(parents=True, exist_ok=True)
            with dest.open("xb") as output:
                output.write(raw)
            copied[relative.as_posix()] = digest.hexdigest()
        require(copied, f"No RECORD entries copied for {name}")
        dependencies[name] = {"version": dist.version, "files": len(copied),
                              "sha256": sha256(json.dumps(copied, sort_keys=True).encode()).hexdigest()}
    print(json.dumps({"venv": sys.prefix, "interpreter": str(local_python),
                      "python": sys.version.split()[0], "installed_distributions": dependencies}))


_LANDLOCK_CREATE_RULESET_VERSION = 1 << 0
_LANDLOCK_RULE_PATH_BENEATH = 1
_PR_SET_NO_NEW_PRIVS = 38

_LL_FS_EXECUTE = 1 << 0
_LL_FS_WRITE_FILE = 1 << 1
_LL_FS_READ_FILE = 1 << 2
_LL_FS_READ_DIR = 1 << 3
_LL_FS_REMOVE_DIR = 1 << 4
_LL_FS_REMOVE_FILE = 1 << 5
_LL_FS_MAKE_CHAR = 1 << 6
_LL_FS_MAKE_DIR = 1 << 7
_LL_FS_MAKE_REG = 1 << 8
_LL_FS_MAKE_SOCK = 1 << 9
_LL_FS_MAKE_FIFO = 1 << 10
_LL_FS_MAKE_BLOCK = 1 << 11
_LL_FS_MAKE_SYM = 1 << 12
_LL_FS_REFER = 1 << 13
_LL_FS_TRUNCATE = 1 << 14


class _LandlockRulesetAttr(ctypes.Structure):
    _fields_ = [("handled_access_fs", ctypes.c_uint64)]


class _LandlockPathBeneathAttr(ctypes.Structure):
    _layout_ = "ms"
    _pack_ = 1
    _fields_ = [("allowed_access", ctypes.c_uint64), ("parent_fd", ctypes.c_int32)]


def confine_filesystem(scratch_root, *, libseccomp=None):
    """Confine this process and all child processes to scratch_root via Linux Landlock (never allowing /dev/shm)."""
    scratch = Path(scratch_root).resolve()
    require(scratch.is_dir(), f"Scratch root does not exist: {scratch}")

    seccomp = libseccomp if libseccomp is not None else ctypes.CDLL("libseccomp.so.2")
    seccomp.seccomp_syscall_resolve_name.argtypes = [ctypes.c_char_p]
    sys_create = seccomp.seccomp_syscall_resolve_name(b"landlock_create_ruleset")
    sys_add = seccomp.seccomp_syscall_resolve_name(b"landlock_add_rule")
    sys_restrict = seccomp.seccomp_syscall_resolve_name(b"landlock_restrict_self")
    require(min(sys_create, sys_add, sys_restrict) >= 0, "Landlock syscalls unavailable")

    libc = ctypes.CDLL("libc.so.6", use_errno=True)
    libc.syscall.restype = ctypes.c_long
    libc.prctl.argtypes = [ctypes.c_int, ctypes.c_ulong, ctypes.c_ulong, ctypes.c_ulong, ctypes.c_ulong]
    libc.prctl.restype = ctypes.c_int

    abi = libc.syscall(ctypes.c_long(sys_create), ctypes.c_void_p(0), ctypes.c_size_t(0),
                       ctypes.c_uint32(_LANDLOCK_CREATE_RULESET_VERSION))
    require(abi >= 1, f"Landlock unavailable (errno={ctypes.get_errno()})")

    handled = (
        _LL_FS_EXECUTE | _LL_FS_WRITE_FILE | _LL_FS_READ_FILE | _LL_FS_READ_DIR
        | _LL_FS_REMOVE_DIR | _LL_FS_REMOVE_FILE | _LL_FS_MAKE_CHAR | _LL_FS_MAKE_DIR
        | _LL_FS_MAKE_REG | _LL_FS_MAKE_SOCK | _LL_FS_MAKE_FIFO | _LL_FS_MAKE_BLOCK
        | _LL_FS_MAKE_SYM
    )
    if abi >= 2:
        handled |= _LL_FS_REFER
    if abi >= 3:
        handled |= _LL_FS_TRUNCATE

    file_mask = _LL_FS_EXECUTE | _LL_FS_WRITE_FILE | _LL_FS_READ_FILE | (_LL_FS_TRUNCATE if abi >= 3 else 0)
    ro_exec_dir = _LL_FS_EXECUTE | _LL_FS_READ_FILE | _LL_FS_READ_DIR
    ro_dir = _LL_FS_READ_FILE | _LL_FS_READ_DIR
    dev_null_access = _LL_FS_READ_FILE | _LL_FS_WRITE_FILE | (_LL_FS_TRUNCATE if abi >= 3 else 0)

    attr = _LandlockRulesetAttr(handled_access_fs=handled)
    ruleset_fd = libc.syscall(
        ctypes.c_long(sys_create),
        ctypes.byref(attr),
        ctypes.c_size_t(ctypes.sizeof(attr)),
        ctypes.c_uint32(0),
    )
    require(ruleset_fd >= 0, f"Cannot create Landlock ruleset (errno={ctypes.get_errno()})")

    def allow(path, access, *, required=False):
        target = Path(path)
        if not target.exists():
            require(not required, f"Missing required Landlock path: {target}")
            return
        fd = os.open(str(target), os.O_PATH | os.O_CLOEXEC)
        try:
            st = os.fstat(fd)
            effective = access if stat.S_ISDIR(st.st_mode) else (access & file_mask)
            rule = _LandlockPathBeneathAttr(allowed_access=effective, parent_fd=fd)
            rc = libc.syscall(
                ctypes.c_long(sys_add),
                ctypes.c_int(ruleset_fd),
                ctypes.c_int(_LANDLOCK_RULE_PATH_BENEATH),
                ctypes.byref(rule),
                ctypes.c_uint32(0),
            )
            require(rc == 0, f"Cannot add Landlock rule for {target} (errno={ctypes.get_errno()})")
        finally:
            os.close(fd)

    try:
        # Full read/write/exec/create/remove/refer/truncate strictly inside scratch_root.
        allow(scratch, handled, required=True)
        # Read+exec only for system binaries/libraries and the base Python installation.
        for ro_exec_path in (Path("/usr"), Path(sys.base_prefix).resolve()):
            allow(ro_exec_path, ro_exec_dir, required=True)
        for legacy_dir in (Path("/bin"), Path("/lib"), Path("/lib64")):
            if legacy_dir.exists() and not legacy_dir.is_symlink():
                allow(legacy_dir, ro_exec_dir)
        # Minimal read-only runtime metadata in /etc (never /etc/shadow, /etc/ssh, /opt/data, /home, /root, /tmp).
        for etc_path in (
            "/etc/ld.so.cache",
            "/etc/ld.so.conf",
            "/etc/ld.so.conf.d",
            "/etc/localtime",
            "/etc/nsswitch.conf",
            "/etc/passwd",
            "/etc/group",
        ):
            allow(etc_path, ro_dir)
        # Minimal /dev and /proc/self entries needed by Python, bash redirection, and fd readlink.
        allow("/dev/null", dev_null_access, required=True)
        allow("/dev/urandom", _LL_FS_READ_FILE)
        allow("/dev/zero", _LL_FS_READ_FILE)
        allow("/proc/self", ro_dir, required=True)

        require(libc.prctl(_PR_SET_NO_NEW_PRIVS, 1, 0, 0, 0) == 0,
                f"Cannot set PR_SET_NO_NEW_PRIVS (errno={ctypes.get_errno()})")
        require(libc.syscall(ctypes.c_long(sys_restrict), ctypes.c_int(ruleset_fd), ctypes.c_uint32(0)) == 0,
                f"Cannot enforce Landlock ruleset (errno={ctypes.get_errno()})")
    finally:
        os.close(ruleset_fd)
    return int(abi)


class _Timespec(ctypes.Structure):
    _fields_ = [("tv_sec", ctypes.c_long), ("tv_nsec", ctypes.c_long)]


def _install_anon_semlock(scratch_root):
    """Back fork-context multiprocessing SemLocks with anonymous shared-memory POSIX semaphores (no /dev/shm)."""
    import multiprocessing.heap as mp_heap
    import multiprocessing.synchronize as mp_sync

    mp_heap.Arena._dir_candidates = [str(scratch_root)]

    libc = ctypes.CDLL("libc.so.6", use_errno=True)
    libc.sem_init.argtypes = [ctypes.c_void_p, ctypes.c_int, ctypes.c_uint]
    libc.sem_init.restype = ctypes.c_int
    libc.sem_wait.argtypes = [ctypes.c_void_p]
    libc.sem_wait.restype = ctypes.c_int
    libc.sem_trywait.argtypes = [ctypes.c_void_p]
    libc.sem_trywait.restype = ctypes.c_int
    libc.sem_post.argtypes = [ctypes.c_void_p]
    libc.sem_post.restype = ctypes.c_int
    libc.sem_getvalue.argtypes = [ctypes.c_void_p, ctypes.POINTER(ctypes.c_int)]
    libc.sem_getvalue.restype = ctypes.c_int
    use_clockwait = hasattr(libc, "sem_clockwait") and hasattr(time, "CLOCK_MONOTONIC")
    if use_clockwait:
        libc.sem_clockwait.argtypes = [ctypes.c_void_p, ctypes.c_int, ctypes.POINTER(_Timespec)]
        libc.sem_clockwait.restype = ctypes.c_int
    else:
        libc.sem_timedwait.argtypes = [ctypes.c_void_p, ctypes.POINTER(_Timespec)]
        libc.sem_timedwait.restype = ctypes.c_int

    recursive_mutex = mp_sync.RECURSIVE_MUTEX

    class _AnonSemLock:
        __slots__ = ("_mm", "_addr", "handle", "kind", "maxvalue", "name", "_count_val", "_last_tid")

        def __init__(self, kind, value, maxvalue):
            if value < 0 or value > maxvalue:
                raise ValueError("semaphore initial value out of range")
            mm = mmap.mmap(
                -1,
                64,
                flags=mmap.MAP_SHARED | mmap.MAP_ANONYMOUS,
                prot=mmap.PROT_READ | mmap.PROT_WRITE,
            )
            buf = ctypes.c_char.from_buffer(mm)
            addr = ctypes.addressof(buf)
            del buf
            ctypes.set_errno(0)
            if libc.sem_init(addr, 1, value) != 0:
                err = ctypes.get_errno()
                mm.close()
                raise OSError(err, os.strerror(err))
            self._mm = mm
            self._addr = addr
            self.handle = addr
            self.kind = kind
            self.maxvalue = maxvalue
            self.name = None
            self._count_val = 0
            self._last_tid = 0

        def _after_fork(self):
            self._count_val = 0
            self._last_tid = 0

        def _is_mine(self):
            return self._count_val > 0 and self._last_tid == threading.get_ident()

        def _count(self):
            return self._count_val

        def _get_value(self):
            sval = ctypes.c_int()
            ctypes.set_errno(0)
            if libc.sem_getvalue(self._addr, ctypes.byref(sval)) != 0:
                err = ctypes.get_errno()
                raise OSError(err, os.strerror(err))
            return sval.value

        def _is_zero(self):
            return self._get_value() == 0

        def acquire(self, block=True, timeout=None):
            tid = threading.get_ident()
            if self.kind == recursive_mutex and self._count_val > 0 and self._last_tid == tid:
                self._count_val += 1
                return True
            if not block or (timeout is not None and timeout <= 0):
                while True:
                    ctypes.set_errno(0)
                    if libc.sem_trywait(self._addr) == 0:
                        break
                    err = ctypes.get_errno()
                    if err == errno.EINTR:
                        continue
                    if err == errno.EAGAIN:
                        return False
                    raise OSError(err, os.strerror(err))
            elif timeout is None:
                while True:
                    ctypes.set_errno(0)
                    if libc.sem_wait(self._addr) == 0:
                        break
                    err = ctypes.get_errno()
                    if err == errno.EINTR:
                        continue
                    raise OSError(err, os.strerror(err))
            else:
                if use_clockwait:
                    deadline = time.clock_gettime(time.CLOCK_MONOTONIC) + timeout
                else:
                    deadline = time.time() + timeout
                sec = int(deadline)
                nsec = int((deadline - sec) * 1_000_000_000)
                if nsec < 0:
                    nsec = 0
                elif nsec >= 1_000_000_000:
                    sec += 1
                    nsec -= 1_000_000_000
                ts = _Timespec(sec, nsec)
                while True:
                    ctypes.set_errno(0)
                    if use_clockwait:
                        rc = libc.sem_clockwait(self._addr, time.CLOCK_MONOTONIC, ctypes.byref(ts))
                    else:
                        rc = libc.sem_timedwait(self._addr, ctypes.byref(ts))
                    if rc == 0:
                        break
                    err = ctypes.get_errno()
                    if err == errno.EINTR:
                        continue
                    if err == errno.ETIMEDOUT:
                        return False
                    raise OSError(err, os.strerror(err))
            self._last_tid = tid
            self._count_val += 1
            return True

        def release(self):
            if self.kind == recursive_mutex:
                if not self._is_mine():
                    raise AssertionError("attempt to release recursive lock not owned by thread")
                if self._count_val > 1:
                    self._count_val -= 1
                    return
                prev_tid = self._last_tid
                self._count_val = 0
                self._last_tid = 0
                ctypes.set_errno(0)
                if libc.sem_post(self._addr) != 0:
                    err = ctypes.get_errno()
                    self._count_val = 1
                    self._last_tid = prev_tid
                    raise OSError(err, os.strerror(err))
                return
            if self._get_value() >= self.maxvalue:
                raise ValueError("semaphore or lock released too many times")
            self._count_val -= 1
            if self._count_val <= 0:
                self._last_tid = 0
            ctypes.set_errno(0)
            if libc.sem_post(self._addr) != 0:
                err = ctypes.get_errno()
                self._count_val += 1
                raise OSError(err, os.strerror(err))

        def __enter__(self):
            return self.acquire()

        def __exit__(self, *args):
            self.release()

    orig_mp = mp_sync._multiprocessing
    orig_semlock = orig_mp.SemLock

    class _SemLockFactory:
        SEM_VALUE_MAX = orig_semlock.SEM_VALUE_MAX
        _rebuild = orig_semlock._rebuild

        def __new__(cls, kind, value, maxvalue, name, unlink_now):
            if unlink_now:
                return _AnonSemLock(kind, value, maxvalue)
            return orig_semlock(kind, value, maxvalue, name, unlink_now)

    class _MPProxy:
        SemLock = _SemLockFactory

        def __getattr__(self, item):
            return getattr(orig_mp, item)

    mp_sync._multiprocessing = _MPProxy()


def isolate(fresh):
    """Deny sockets and confine filesystem to scratch in native code as well as Python before importing app code."""
    require(sys.flags.isolated and sys.flags.no_site and sys.dont_write_bytecode,
            "Run with -I -B -S")
    require(Path(sys.executable).parent.parent == fresh and fresh.is_relative_to(ROOT),
            "Use the fresh bundle venv")
    lib = ctypes.CDLL("libseccomp.so.2")
    lib.seccomp_init.argtypes = [ctypes.c_uint32]
    lib.seccomp_init.restype = ctypes.c_void_p
    lib.seccomp_rule_add.argtypes = [ctypes.c_void_p, ctypes.c_uint32, ctypes.c_int, ctypes.c_uint]
    lib.seccomp_syscall_resolve_name.argtypes = [ctypes.c_char_p]
    lib.seccomp_load.argtypes = [ctypes.c_void_p]
    lib.seccomp_release.argtypes = [ctypes.c_void_p]
    ctx = lib.seccomp_init(0x7fff0000)
    require(ctx, "seccomp unavailable")
    try:
        for call in (b"socket", b"socketpair", b"connect", b"sendto", b"sendmsg", b"sendmmsg", b"io_uring_setup"):
            number = lib.seccomp_syscall_resolve_name(call)
            require(number >= 0 and lib.seccomp_rule_add(ctx, 0x00050000 | errno.EPERM, number, 0) == 0,
                    f"Cannot deny syscall {call!r}")
        require(lib.seccomp_load(ctx) == 0, "Cannot load seccomp filter")
    finally:
        lib.seccomp_release(ctx)
    try:
        socket.socket()
    except PermissionError:
        print("Kernel socket denial verified")
    else:
        raise RuntimeError("Kernel socket denial failed")

    abi = confine_filesystem(ROOT, libseccomp=lib)
    for probe in (
        ROOT.parent / f".landlock-probe-{os.getpid()}",
        Path(f"/tmp/.landlock-probe-{os.getpid()}"),
        Path(f"/dev/shm/.landlock-probe-{os.getpid()}"),
    ):
        try:
            fd = os.open(str(probe), os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
        except PermissionError:
            pass
        else:
            os.close(fd)
            probe.unlink(missing_ok=True)
            raise RuntimeError(f"Kernel filesystem write denial failed for {probe}")
    for ro_probe in (ROOT.parent, Path("/dev/shm")):
        try:
            fd = os.open(str(ro_probe), os.O_RDONLY)
        except PermissionError:
            pass
        else:
            os.close(fd)
            raise RuntimeError(f"Kernel filesystem read denial failed for {ro_probe}")
    print(f"Kernel filesystem confinement verified (Landlock ABI v{abi})")

    # No caller credentials, user site, installed .pth execution or external launchers.
    os.environ.clear()
    os.environ.update(isolated_env(ROOT))
    os.chdir(ROOT)
    site = fresh / "lib" / f"python{sys.version_info.major}.{sys.version_info.minor}" / "site-packages"
    sys.path.extend([str(APP), str(site)])
    _install_anon_semlock(ROOT)

    # Gate allowed tick wrapper subprocesses through _ConfinedPopen so base subprocess.Popen
    # (or subclasses) cannot reach the audit allowlist directly. Strict Landlock (including
    # /dev/shm denial) is already kernel-enforced in the parent and inherited by all children.
    base_popen = subprocess.Popen
    _confined_popen_state = threading.local()

    def _is_allowed_tick_script(raw_path):
        if type(raw_path) is not str:
            return False
        try:
            path = Path(raw_path)
            if not path.is_absolute() or path.name != "survivor_tick.sh" or path.is_symlink() or not path.is_file():
                return False
            resolved = path.resolve()
            return resolved.is_relative_to(ROOT) and resolved.name == "survivor_tick.sh"
        except (OSError, ValueError):
            return False

    def _decode_cmd(raw_args):
        if not isinstance(raw_args, (list, tuple)) or len(raw_args) < 2:
            return None
        try:
            parts = []
            for part in raw_args:
                decoded = os.fsdecode(part)
                parts.append(decoded if type(decoded) is str else str.__str__(decoded))
            return tuple(parts)
        except TypeError:
            return None

    def _exact_str_cmd(raw_args):
        if type(raw_args) not in (list, tuple) or len(raw_args) < 2:
            return None
        if not all(type(part) is str for part in raw_args):
            return None
        return tuple(raw_args)

    class _ConfinedPopen(base_popen):
        def __init__(self, args, *pargs, **kwargs):
            cmd = _decode_cmd(args)
            allowed_tick = (
                type(self) is _ConfinedPopen
                and cmd is not None
                and cmd[0] == "/bin/bash"
                and _is_allowed_tick_script(cmd[1])
            )
            if allowed_tick:
                _confined_popen_state.allowed_cmd = cmd
                _confined_popen_state.stage = "popen"
                try:
                    base_popen.__init__(self, list(cmd), *pargs, **kwargs)
                finally:
                    _confined_popen_state.allowed_cmd = None
                    _confined_popen_state.stage = None
            else:
                base_popen.__init__(self, args, *pargs, **kwargs)

    subprocess.Popen = _ConfinedPopen

    def audit(event, args):
        if event == "open" and not isinstance(args[0], int):
            path = Path(os.fsdecode(args[0])).resolve()
            writing = args[2] & (os.O_WRONLY | os.O_RDWR | os.O_CREAT | os.O_TRUNC | os.O_APPEND)
            if not path.is_relative_to(ROOT) and (writing or path.is_relative_to("/opt/data")):
                raise PermissionError(f"Read/write outside scratch denied: {path.name}")
        if event in {"os.remove", "os.rmdir", "os.mkdir", "os.rename", "os.link", "os.symlink", "os.chmod", "os.utime", "os.truncate"}:
            paths = args[:2] if event in {"os.rename", "os.link", "os.symlink"} else args[:1]
            for path in paths:
                # multiprocessing truncates its unlinked scratch arena by descriptor.
                name = os.readlink(f"/proc/self/fd/{path}") if isinstance(path, int) else os.fsdecode(path)
                if not Path(name).resolve().is_relative_to(ROOT):
                    raise PermissionError("Mutation outside scratch denied")
        if event in {"subprocess.Popen", "os.posix_spawn"} and args[:2] == ("/bin/sleep", ["/bin/sleep", "0.05"]):
            return  # Existing dead-owner test; seccomp and Landlock are kernel-inherited.
        if event in {"subprocess.Popen", "os.posix_spawn"} and type(args[0]) is str and args[0] == "/bin/bash":
            cmd = _exact_str_cmd(args[1])
            token = getattr(_confined_popen_state, "allowed_cmd", None)
            stage = getattr(_confined_popen_state, "stage", None)
            if cmd is not None and token is not None and cmd == token and _is_allowed_tick_script(cmd[1]):
                if event == "subprocess.Popen" and stage == "popen":
                    _confined_popen_state.stage = "posix_spawn"
                    return  # Advance state to optional Python 3.14 os.posix_spawn within same _ConfinedPopen.__init__.
                if event == "os.posix_spawn" and stage == "posix_spawn":
                    _confined_popen_state.allowed_cmd = None
                    _confined_popen_state.stage = None
                    return  # Exact authorized second event within same _ConfinedPopen.__init__; seccomp & Landlock are kernel-inherited.
        if event in {"subprocess.Popen", "os.system", "os.exec", "os.posix_spawn"}:
            raise PermissionError("External process denied")
    sys.addaudithook(audit)


class Clock(datetime):
    @classmethod
    def now(cls, tz=None):
        return cls.fromisoformat(DAY + "T10:00:00+05:30").astimezone(tz).replace(tzinfo=tz)


def success(data):
    return {"status": "success", "data": data}


def _broker_order_row(execution):
    sec_id, segment, product = execution["instrument"]
    return {
        "orderId": execution["id"],
        "orderStatus": execution["status"],
        "securityId": sec_id,
        "exchangeSegment": segment,
        "productType": product,
        "transactionType": execution["side"],
        "quantity": execution["quantity"],
        "filledQty": execution["quantity"],
        "averageTradedPrice": execution["price"],
        "brokerageAndStatutoryCharges": execution["broker_charge"],
        "createTime": execution["created"],
    }


class Broker:
    def __init__(self, orders=()):
        self._orders = [row.copy() for row in orders]
        self._by_id = {str(row["orderId"]): row.copy() for row in self._orders}

    def get_positions(self):
        return success([])

    def get_order_list(self):
        return success([row.copy() for row in self._orders])

    def get_order_by_id(self, oid):
        row = self._by_id.get(str(oid))
        if row is None:
            return {"status": "failure", "remarks": f"Unknown order {oid}"}
        return success(row.copy())

    def get_fund_limits(self):
        return success({"availabelBalance": 30000, "utilizedAmount": 0})

    def expiry_list(self, **kwargs):
        return success({"data": ["2026-11-24"]})


def stub(engine, *, broker_orders=()):
    class Client(engine.SurvivorDhanClient):
        def __init__(self, *, policy=None):
            self._policy = policy
            self.dhan = Broker(broker_orders)
            self.tm = SimpleNamespace(access_token="synthetic", token_expiry=Clock.now() + timedelta(days=1))

        def get_live_equity_and_positions(self):
            return 30000, 30000, 0, []

        def fetch_candles(self, *args, **kwargs):
            return engine.pd.DataFrame()

        def ensure_ip_whitelisted(self, *, allow_update):
            require(not allow_update, "Unexpected IP mutation")
            return {"ordersAllowed": True}

        def _candle_response(self, *args):
            stamp = Clock.now(engine.IST).timestamp()
            return success({"timestamp": [stamp], "open": [100], "high": [101],
                            "low": [99], "close": [100], "volume": [10]})

    engine.SurvivorDhanClient = Client
    engine.datetime = Clock
    engine.load_env_file = lambda *args, **kwargs: {}
    def unexpected(*args, **kwargs):
        raise RuntimeError("Unexpected token management or notification path")
    engine.DhanTokenManager = unexpected
    if hasattr(engine, "send_alert"):
        engine.send_alert = unexpected
    if hasattr(engine, "send_telegram"):
        engine.send_telegram = unexpected


def write(path, data):
    path.write_text(json.dumps(data), encoding="utf-8")


def smoke(engine, action):
    state_path = APP / "survivor_state.json"
    if action == "tick":
        state = dict(engine.load_state(read_only=True))
        state.update(status="ALIVE", mortality_armed=True, daily_date=DAY, daily_start_equity=30000)
        write(state_path, state)
        original = state_path.read_bytes()
    if action == "premarket":
        write(APP / "exchange_calendar.json", {"source": "synthetic fixture",
              "sessions": {date: ["09:15", "15:30"] for date in (DAY, "2026-11-24")}})
    # The manual flatten CLI role is necessary to enter the actual flatten code.
    # The client has no order methods and cannot instantiate the real SDK.
    if action == "flatten":
        os.environ["SURVIVOR_LIVE_TRADING"] = "1"
    sys.argv = ["survivor_engine.py", action] + (["--live"] if action == "flatten" else [])
    result = engine.main()
    require(not result, f"{action} returned {result}")
    if action == "tick":
        require(state_path.read_bytes() == original, "Dry tick changed on-disk state")
        print("Dry tick preserved on-disk state")
    if action == "flatten":
        require(engine.load_state(read_only=True)["emergency_recovery"]["status"] == "verified",
                "Flatten did not complete its recovery state transition")


def fixture(engine):
    state = dict(engine.load_state(read_only=True))
    state.update(status="ALIVE", mortality_armed=True, current_equity=30000, available_cash=30000,
                 daily_start_equity=30200, daily_date=DAY, daily_trades_count=1, daily_consecutive_losses=1,
                 daily_halted=True, daily_halt_reason="Synthetic loss limit", total_trades=1,
                 wins=0, losses=1, realized_pnl_total=-140, last_sl_direction="LONG",
                 last_sl_time=DAY + "T09:55:00+05:30")
    row = dict(trade_no=1, order_id="entry-fixture", security_id="99001", exchange_segment="NSE_FNO",
               entry_time=DAY + "T09:40:00+05:30", weapon="OPTIONS", direction="LONG",
               symbol="SYNTHETIC", exit_reason="STOP", exit_time=state["last_sl_time"],
               sl_order_id="exit-fixture", execution_source="EXCHANGE_STOP")
    instrument = [row["security_id"], row["exchange_segment"], "INTRADAY"]
    entry = dict(id=row["order_id"], status="TRADED", side="BUY", quantity=65, price=100.0,
                 instrument=instrument, broker_charge=5.0, created=row["entry_time"])
    exit_fill = dict(entry, id="exit-fixture", side="SELL", price=98.0, created=row["exit_time"])
    proof = dict(trade=engine._trade_identity(row), epoch="synthetic-epoch", instrument=instrument,
                 entry=entry, exits=[exit_fill])
    row.update(engine._closure_fields(proof))
    state["applied_exit_proofs"] = [proof["trade"]]
    ledger = dict(cycle=None, alerts={}, fills={}, flat_book={"entry-fixture": 65, "exit-fixture": 65},
                  replay_epoch=proof["epoch"], replay_executions=engine._proof_executions(proof),
                  replay_check="verification_required")
    write(APP / "survivor_state.json", state)
    write(APP / "survivor_trades.json", [row])
    write(APP / "survivor_exits.json", ledger)
    require(dict(engine.load_state(read_only=True)) == state, "Candidate lost state data")
    require(engine._journal_proof(engine._read_exit_journal()[0]) == proof, "Candidate rejected proof")
    with engine.exit_lock(engine.EXIT_LEDGER) as observed:
        require(observed == ledger, "Candidate rejected ledger")
    result = engine.SurvivorDhanClient(policy=engine.RolePolicy(flatten=True)).emergency_flatten_all()
    require(not result.flat and "replay evidence requires verification" in str(result),
            "Candidate accepted flatten with a pending replay verification")
    print("Candidate flatten refused to claim flat while the replay fence required verification")
    print(f"Candidate parsed halted risk state, verified journal proof and replay-fenced exit ledger; net {row['net_pnl']:.2f}")


def rollback(engine, state, journal):
    require(engine.load_state() == state, "Rollback loader lost risk state")
    require(engine.load_journal() == journal, "Rollback loader lost journal rows")
    print("Deployed loaders preserved halted risk state and journal fields on read")
    opened = []
    def trace(event, args):
        if event == "open" and not isinstance(args[0], int):
            opened.append(Path(os.fsdecode(args[0])).name)
    sys.addaudithook(trace)
    output = io.StringIO()
    with redirect_stdout(output):
        engine.cmd_reconcile()
    print(output.getvalue(), end="")
    require("100% Cash Overnight: True" in output.getvalue(), "Deployed flat report not reproduced")
    require(json.loads(Path(engine.JOURNAL_FILE).read_text()) == journal,
            "Deployed reconcile altered the fixture journal")
    if not (APP / "verified_exit.py").exists():
        require("survivor_exits.json" not in opened, "Deployed reconcile unexpectedly consumes exit ledger")
    print("Scratch rollback reconcile completed after external preflight")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=(*SUCCESS, "build", "fixture", "rollback", "tests", "safety-tests"))
    parser.add_argument("fresh", type=Path)
    parser.add_argument("--local-python", type=Path)
    args = parser.parse_args()
    fresh = args.fresh.resolve()
    if args.action == "build":
        require(args.local_python is not None, "Supply the reviewed local venv interpreter")
        build(args.local_python.absolute(), fresh)
        return
    isolate(fresh)
    kind = json.loads((ROOT / "manifest.json").read_text())["artifact"]
    require(kind in {"candidate", "rollback"}, "Unknown artifact type")
    require((kind == "rollback") == (args.action == "rollback"),
            "Rollback artifacts require the gated rollback action")
    if args.action in {"tests", "safety-tests"}:
        import multiprocessing.heap
        import unittest
        multiprocessing.heap.Arena._dir_candidates = [str(ROOT)]
        pattern = "test_safe_behavior.py" if args.action == "safety-tests" else "test_*.py"
        suite = unittest.defaultTestLoader.discover(str(ROOT / "tests"), pattern=pattern)
        result = unittest.TextTestRunner(verbosity=1).run(suite)
        require(result.testsRun > 0 and result.wasSuccessful() and not result.skipped,
                "Exported tests failed or skipped")
        return
    broker_orders = ()
    if args.action == "rollback":
        sys.path.insert(0, str(ROOT))
        from rollback_preflight import preflight
        try:
            state, journal = preflight(APP, now=Clock.now(timezone.utc))
        except RuntimeError as exc:
            print(exc, file=sys.stderr)
            return 2
        print("Rollback preflight accepted verified synthetic flat evidence", flush=True)
        broker_orders = tuple(
            _broker_order_row(item)
            for row in journal
            for item in (row["exit_proof"]["entry"], *row["exit_proof"]["exits"])
        )
    import survivor_engine as engine
    require(Path(engine.__file__).resolve().parent == APP, "Engine was not loaded from artifact")
    stub(engine, broker_orders=broker_orders)
    if args.action == "fixture":
        fixture(engine)
    elif args.action == "rollback":
        rollback(engine, state, journal)
    else:
        smoke(engine, args.action)


if __name__ == "__main__":
    raise SystemExit(main())
