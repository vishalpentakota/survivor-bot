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
import os
from pathlib import Path
import shutil
import socket
import stat
import subprocess
import sys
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
_CLONE_NEWNS = 0x00020000
_CLONE_NEWUSER = 0x10000000
_MS_NOSUID = 2
_MS_NODEV = 4
_MS_NOEXEC = 8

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


def isolate_shm():
    """Mount a private empty tmpfs over /dev/shm in an unprivileged user+mount namespace."""
    libc = ctypes.CDLL("libc.so.6", use_errno=True)
    libc.unshare.argtypes = [ctypes.c_int]
    libc.unshare.restype = ctypes.c_int
    libc.mount.argtypes = [ctypes.c_char_p, ctypes.c_char_p, ctypes.c_char_p, ctypes.c_ulong, ctypes.c_char_p]
    libc.mount.restype = ctypes.c_int

    uid, gid = os.getuid(), os.getgid()
    require(
        libc.unshare(_CLONE_NEWUSER | _CLONE_NEWNS) == 0,
        f"Cannot isolate /dev/shm via user+mount namespace (errno={ctypes.get_errno()})",
    )
    Path("/proc/self/setgroups").write_bytes(b"deny")
    Path("/proc/self/uid_map").write_bytes(f"{uid} {uid} 1\n".encode())
    Path("/proc/self/gid_map").write_bytes(f"{gid} {gid} 1\n".encode())
    require(
        libc.mount(
            b"tmpfs",
            b"/dev/shm",
            b"tmpfs",
            ctypes.c_ulong(_MS_NOSUID | _MS_NODEV | _MS_NOEXEC),
            b"size=16m,mode=1777",
        ) == 0,
        f"Cannot mount private tmpfs on /dev/shm (errno={ctypes.get_errno()})",
    )
    require(os.listdir("/dev/shm") == [], "Private /dev/shm mount is not empty")


def confine_filesystem(scratch_root, *, libseccomp=None, allow_shm=False):
    """Confine this process and all child processes to scratch_root via Linux Landlock."""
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
        if allow_shm:
            # Parent Python runner only: allow POSIX sem_open (/dev/shm) for multiprocessing.SemLock.
            # Spawned /bin/bash children stack a second Landlock layer with allow_shm=False.
            shm_access = _LL_FS_READ_FILE | _LL_FS_WRITE_FILE | _LL_FS_MAKE_REG | _LL_FS_REMOVE_FILE
            if abi >= 3:
                shm_access |= _LL_FS_TRUNCATE
            allow("/dev/shm", shm_access)

        require(libc.prctl(_PR_SET_NO_NEW_PRIVS, 1, 0, 0, 0) == 0,
                f"Cannot set PR_SET_NO_NEW_PRIVS (errno={ctypes.get_errno()})")
        require(libc.syscall(ctypes.c_long(sys_restrict), ctypes.c_int(ruleset_fd), ctypes.c_uint32(0)) == 0,
                f"Cannot enforce Landlock ruleset (errno={ctypes.get_errno()})")
    finally:
        os.close(ruleset_fd)
    return int(abi)


def isolate(fresh):
    """Deny sockets and confine filesystem to scratch in native code as well as Python before importing app code."""
    require(sys.flags.isolated and sys.flags.no_site and sys.dont_write_bytecode,
            "Run with -I -B -S")
    require(Path(sys.executable).parent.parent == fresh and fresh.is_relative_to(ROOT),
            "Use the fresh bundle venv")
    isolate_shm()
    print("Kernel private /dev/shm namespace verified")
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
        for call in (
            b"socket", b"socketpair", b"connect", b"sendto", b"sendmsg", b"sendmmsg", b"io_uring_setup",
            b"unshare", b"setns", b"mount", b"umount2", b"pivot_root", b"chroot",
        ):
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

    abi = confine_filesystem(ROOT, libseccomp=lib, allow_shm=True)
    for probe in (ROOT.parent / f".landlock-probe-{os.getpid()}", Path(f"/tmp/.landlock-probe-{os.getpid()}")):
        try:
            fd = os.open(str(probe), os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
        except PermissionError:
            pass
        else:
            os.close(fd)
            probe.unlink(missing_ok=True)
            raise RuntimeError(f"Kernel filesystem write denial failed for {probe}")
    try:
        fd = os.open(str(ROOT.parent), os.O_RDONLY)
    except PermissionError:
        pass
    else:
        os.close(fd)
        raise RuntimeError("Kernel filesystem read denial failed for parent directory")
    print(f"Kernel filesystem confinement verified (Landlock ABI v{abi})")

    # No caller credentials, user site, installed .pth execution or external launchers.
    os.environ.clear()
    os.environ.update(isolated_env(ROOT))
    os.chdir(ROOT)
    site = fresh / "lib" / f"python{sys.version_info.major}.{sys.version_info.minor}" / "site-packages"
    sys.path.extend([str(APP), str(site)])

    # Enforce strict child-side Landlock (no /dev/shm) on every allowed tick wrapper subprocess.
    # Patch Popen._execute_child directly on subprocess.Popen (no unconfined __base__) and gate
    # both subprocess.Popen and _posixsubprocess.fork_exec audit events on closure-private state.
    orig_execute_child = subprocess.Popen._execute_child
    confined_spawn_depth = 0
    tick_wrapper_path = str(ROOT / "scripts/survivor_tick.sh")

    def _confined_execute_child(self, args, executable, preexec_fn, *rest, **kwargs):
        nonlocal confined_spawn_depth
        cmd = [args] if isinstance(args, (str, bytes, os.PathLike)) else list(args)
        eff_exec = cmd[0] if executable is None and cmd else executable
        if eff_exec == "/bin/bash" and len(cmd) >= 2 and cmd[:2] == ["/bin/bash", tick_wrapper_path]:
            user_preexec = preexec_fn

            def _confine_child():
                if user_preexec is not None:
                    user_preexec()
                confine_filesystem(ROOT, allow_shm=False)

            preexec_fn = _confine_child
            confined_spawn_depth += 1
            try:
                return orig_execute_child(self, args, executable, preexec_fn, *rest, **kwargs)
            finally:
                confined_spawn_depth -= 1
        return orig_execute_child(self, args, executable, preexec_fn, *rest, **kwargs)

    subprocess.Popen._execute_child = _confined_execute_child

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
        if event == "_posixsubprocess.fork_exec" and args[:2] == ((b"/bin/sleep",), ["/bin/sleep", "0.05"]):
            return  # Existing dead-owner test; seccomp and Landlock are kernel-inherited.
        if (
            confined_spawn_depth > 0
            and event == "subprocess.Popen"
            and args[0] == "/bin/bash"
            and isinstance(args[1], (list, tuple))
            and list(args[1][:2]) == ["/bin/bash", tick_wrapper_path]
        ):
            return  # Packaged tick wrapper tests; seccomp and strict Landlock (no /dev/shm) are kernel-enforced in child.
        if (
            confined_spawn_depth > 0
            and event == "_posixsubprocess.fork_exec"
            and args[0] == (b"/bin/bash",)
            and isinstance(args[1], (list, tuple))
            and list(args[1][:2]) == ["/bin/bash", tick_wrapper_path]
        ):
            return  # Confined fork_exec inside _confined_execute_child.
        if event in {"subprocess.Popen", "_posixsubprocess.fork_exec", "os.system", "os.exec", "os.posix_spawn"}:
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
