#!/usr/bin/env python3
"""One-shot Dhan authentication renewal; never enables trading or orders.

Run with --expiry-floor <ISO8601> (timezone-aware required, explicit offset or Z,
e.g. 2026-12-08T18:00:00+05:30 or 2026-12-08T12:30:00Z) for offline-only preflight
(default, zero network). Renewal happens only when both --expiry-floor and
--execute-qa-approved are passed at runtime, so reviewed bytes and executed
bytes are always identical.

Target release source pin: app/dhan_broker.py SHA256
d7983a45492ba55ffe0bac85e696642ecdbde86f2aa4ff889ea2512cbcc1a078 (from
origin/fix/token-hardening commit d62cdf87d9fcfe8fc8944cf943da10e324ff176b,
using .flock locking), plus pinned cloud_guard.py and verified_exit.py.

IMPORTANT OPERATIONAL LIMITS:
- For --execute-qa-approved, the operator MUST explicitly set TZ=UTC (or
  TZ=Etc/UTC) in the process environment (e.g.
  `TZ=UTC python3 staging-handoffs/renew_dhan_token_only.py --expiry-floor <ISO8601> --execute-qa-approved`).
  Unset TZ (even on UTC hosts) and any non-fixed or DST-transitioning timezone
  are refused before auth. Offline preflight (without --execute-qa-approved)
  works under any process timezone with an explicit timezone-aware --expiry-floor.
- One invocation of --execute-qa-approved calls DhanTokenManager.renew_token()
  once, which can make up to three auth HTTP POSTs internally to
  https://auth.dhan.co/app/generateAccessToken (with 15s internal waits).
- NEVER auto-rerun this script on failure (no cron retries, loops, or
  automated retry wrappers). Investigate state/logs manually before any
  subsequent operator action.
- Never print credentials, access token, response payload, or their hashes.
"""
from datetime import datetime, timedelta, timezone
import hashlib
import hmac
import json
import logging
import os
from pathlib import Path
import re
import sys
import time
import types

LIVE = Path('/opt/data/Projects/Survivor-bot/survivor-cloud-migration')
APP = LIVE / 'app'
JOBS = Path('/opt/data/cron/jobs.json')
PINNED = {
    'dhan_broker.py': 'd7983a45492ba55ffe0bac85e696642ecdbde86f2aa4ff889ea2512cbcc1a078',
    'cloud_guard.py': '504f9aa5c78f9bb829644a1c477994c1b6d17bc312d1613e66264dbd2e15540b',
    'verified_exit.py': '2a3d9ca45da5edaf84678acadac20a4a6d643dfd30ecca424fb986ef52717f40',
}
_ISO_DATETIME_RE = re.compile(r'^\d{4}-\d{2}-\d{2}[T ]\d{2}:\d{2}')
_FIXED_UTC_TZ_VALUES = frozenset({'UTC', 'Etc/UTC'})


def require(condition, message):
    if not condition:
        raise RuntimeError(message)


def _now_utc():
    return datetime.now(timezone.utc)


def _is_utc_local_tz(reference_utc=None):
    if os.environ.get('TZ') not in _FIXED_UTC_TZ_VALUES:
        return False
    if time.timezone != 0 or time.altzone != 0 or time.daylight != 0:
        return False
    ref = _now_utc() if reference_utc is None else reference_utc
    probes = (
        ref,
        ref + timedelta(hours=23),
        datetime(ref.year, 1, 15, 12, 0, tzinfo=timezone.utc),
        datetime(ref.year, 7, 15, 12, 0, tzinfo=timezone.utc),
    )
    for probe in probes:
        local = probe.astimezone()
        if local.utcoffset() != timedelta(0):
            return False
        if local.dst() not in (None, timedelta(0)):
            return False
    return True


def _to_utc(dt, *, allow_naive_utc=False):
    if dt.tzinfo is not None and dt.utcoffset() is not None:
        return dt.astimezone(timezone.utc)
    if allow_naive_utc and _is_utc_local_tz():
        return dt.replace(tzinfo=timezone.utc)
    raise RuntimeError(
        'Ambiguous naive expiry timestamp under non-fixed-UTC process timezone; '
        'provide an explicit offset/Z or run with explicit TZ=UTC'
    )


def parse_expiry_floor(raw):
    require(isinstance(raw, str) and bool(raw.strip()), 'Missing expiry floor')
    text = raw.strip()
    require(bool(_ISO_DATETIME_RE.match(text)), 'Expiry floor must include date and time')
    try:
        parsed = datetime.fromisoformat(text)
    except ValueError:
        raise RuntimeError('Invalid expiry floor timestamp') from None
    require(parsed.tzinfo is not None and parsed.utcoffset() is not None,
            'Expiry floor must include an explicit timezone offset or Z')
    return _to_utc(parsed)


def parse_args(argv):
    floor_raw = None
    execute = False
    i = 0
    while i < len(argv):
        arg = argv[i]
        if arg == '--execute-qa-approved':
            require(not execute, 'Duplicate --execute-qa-approved flag')
            execute = True
            i += 1
        elif arg == '--expiry-floor':
            require(floor_raw is None, 'Duplicate --expiry-floor flag')
            require(i + 1 < len(argv), 'Missing value for --expiry-floor')
            floor_raw = argv[i + 1]
            i += 2
        elif arg.startswith('--expiry-floor='):
            require(floor_raw is None, 'Duplicate --expiry-floor flag')
            floor_raw = arg.split('=', 1)[1]
            i += 1
        else:
            raise RuntimeError('Unsupported argument')
    require(floor_raw is not None, 'Explicit --expiry-floor timestamp is required')
    return parse_expiry_floor(floor_raw), execute


def read_cached_token_state(state_path):
    if not state_path.exists():
        return None, None
    try:
        state = json.loads(state_path.read_text(encoding='utf-8'))
        if not isinstance(state, dict):
            return None, None
        raw_token = state.get('access_token')
        if not isinstance(raw_token, str) or not raw_token.strip():
            raw_token = None
        raw_expiry = state.get('expiry')
        if not isinstance(raw_expiry, str) or not raw_expiry.strip():
            expiry_utc = None
        else:
            expiry_utc = _to_utc(datetime.fromisoformat(raw_expiry.strip()), allow_naive_utc=True)
        return raw_token, expiry_utc
    except (OSError, UnicodeDecodeError, json.JSONDecodeError, ValueError, TypeError, OverflowError):
        return None, None


def read_cached_expiry(state_path):
    _token, expiry_utc = read_cached_token_state(state_path)
    return expiry_utc


_PINNED_LOAD_ORDER = ('cloud_guard.py', 'verified_exit.py', 'dhan_broker.py')


def _load_verified_pinned_modules():
    app_resolved = APP.resolve()
    require(app_resolved == LIVE.resolve() / 'app', 'Unexpected live app path')
    verified_sources = {}
    for name in _PINNED_LOAD_ORDER:
        expected = PINNED[name]
        target = APP / name
        require(target.is_file(), 'Missing pinned source: ' + name)
        resolved = target.resolve()
        require(resolved.parent == app_resolved and resolved.name == name,
                'Unexpected pinned source path: ' + name)
        source_bytes = target.read_bytes()
        require(hashlib.sha256(source_bytes).hexdigest() == expected,
                'Reviewed source changed: ' + name)
        verified_sources[name] = (resolved, source_bytes)

    # Execute only the hash-verified source bytes directly (never __pycache__ or preloaded sys.modules).
    loaded = {}
    for name in _PINNED_LOAD_ORDER:
        mod_name = name[:-3]
        resolved, source_bytes = verified_sources[name]
        code = compile(source_bytes, str(resolved), 'exec', dont_inherit=True)
        module = types.ModuleType(mod_name)
        module.__file__ = str(resolved)
        module.__package__ = ''
        module.__spec__ = None
        sys.modules[mod_name] = module
        try:
            exec(code, module.__dict__)
        except Exception:
            sys.modules.pop(mod_name, None)
            raise
        loaded[mod_name] = module

    cloud_guard = loaded['cloud_guard']
    verified_exit = loaded['verified_exit']
    dhan_broker = loaded['dhan_broker']
    for name, mod in (
        ('cloud_guard.py', cloud_guard),
        ('verified_exit.py', verified_exit),
        ('dhan_broker.py', dhan_broker),
    ):
        mod_name = name[:-3]
        require(sys.modules.get(mod_name) is mod, 'Module registry mismatch: ' + name)
        require(Path(mod.__file__).resolve() == (APP / name).resolve(),
                'Imported module path mismatch: ' + name)
    require(dhan_broker.RolePolicy is cloud_guard.RolePolicy,
            'Transitive RolePolicy binding mismatch')
    require(dhan_broker.READ_ONLY is cloud_guard.READ_ONLY,
            'Transitive READ_ONLY binding mismatch')
    require(dhan_broker._flock_exclusive is verified_exit._flock_exclusive,
            'Transitive _flock_exclusive binding mismatch')
    require(dhan_broker._fsync_dir is verified_exit._fsync_dir,
            'Transitive _fsync_dir binding mismatch')
    return cloud_guard, verified_exit, dhan_broker


def preflight():
    require(APP.resolve() == LIVE.resolve() / 'app', 'Unexpected live app path')
    jobs = [j for j in json.loads(JOBS.read_text(encoding='utf-8'))['jobs']
            if j['name'].startswith('survivor-')]
    require(len(jobs) >= 5 and all(j['enabled'] is False for j in jobs),
            'Survivor cron is not wholly paused')
    require(os.environ.get('SURVIVOR_LIVE_TRADING') != '1',
            'Effective shell trading switch is enabled')
    cloud_guard, _verified_exit, dhan_broker = _load_verified_pinned_modules()
    RolePolicy = cloud_guard.RolePolicy
    ReadOnlyBroker = cloud_guard.ReadOnlyBroker
    DhanTokenManager = dhan_broker.DhanTokenManager
    load_env_file = dhan_broker.load_env_file
    values = load_env_file(str(APP / '.env'), exclude=('SURVIVOR_LIVE_TRADING', 'TZ'))
    require(values.get('SURVIVOR_LIVE_TRADING') != '1',
            'File trading switch is enabled')
    require(os.environ.get('SURVIVOR_LIVE_TRADING') != '1',
            'Effective shell trading switch is enabled after env load')
    require(all(values.get(key) for key in ('DHAN_CLIENT_ID', 'DHAN_PIN', 'DHAN_TOTP')),
            'Live-tree Dhan authentication fields missing')
    policy = RolePolicy(renew_token=True, trade=False, flatten=False, repair_ip=False)
    require(policy.renew_token and not any((policy.trade, policy.flatten, policy.repair_ip)),
            'Renewal role is not auth-only')

    class DenialProbe:
        def place_order(self):
            pass

        def modify_order(self):
            pass

        def cancel_order(self):
            pass

        def get_positions(self):
            return []

    guarded = ReadOnlyBroker(DenialProbe(), policy=policy)
    for action in ('place_order', 'modify_order', 'cancel_order', '_place_exit_order'):
        try:
            getattr(guarded, action)()
        except RuntimeError as exc:
            require('safety lock' in str(exc), 'Order-write denial is not policy-enforced')
        else:
            raise RuntimeError('Order-write policy unexpectedly allowed ' + action)
    require(guarded.get_positions() == [], 'Read-only method denied')
    require(Path(dhan_broker.TOKEN_STATE_FILE).resolve() == (APP / '.dhan_token_state.json').resolve(),
            'Token destination is not the deployed live tree')
    return DhanTokenManager, policy


def _assert_flock_uncontended(state_path, flock_exclusive):
    lock_file = str(state_path) + '.flock'
    fd = os.open(lock_file, os.O_CREAT | os.O_RDWR, 0o600)
    try:
        try:
            flock_exclusive(fd, nonblocking=True)
        except BlockingIOError:
            raise RuntimeError('Token renewal lock is held by another process') from None
    finally:
        os.close(fd)


def _make_observed_manager(manager_type, *, policy):
    class _ObservedTokenManager(manager_type):
        def __init__(self, *args, **kwargs):
            self._in_renew = False
            self._auth_attempted = False
            self._contention_fallback = False
            super().__init__(*args, **kwargs)

        def _load_state(self):
            if self._in_renew:
                self._contention_fallback = True
                raise RuntimeError('Lock contention during renewal; refusing cached fallback')
            return super()._load_state()

        def _renew_token(self):
            self._auth_attempted = True
            return super()._renew_token()

    return _ObservedTokenManager(policy=policy)


def main(argv=None):
    args = sys.argv[1:] if argv is None else list(argv)
    floor_utc, execute = parse_args(args)
    incoming_tz_present = 'TZ' in os.environ
    incoming_tz = os.environ.get('TZ')
    incoming_tz_is_fixed_utc = _is_utc_local_tz()
    manager_type, policy = preflight()
    if not execute:
        print('OFFLINE PREFLIGHT PASS; token was not renewed; trading remains disabled')
        return
    # Suppress SDK/auth response logging; never expose credentials or token.
    logging.disable(logging.CRITICAL)
    try:
        require(
            incoming_tz_present
            and incoming_tz in _FIXED_UTC_TZ_VALUES
            and incoming_tz_is_fixed_utc,
            'Pinned broker uses local naive datetime.now(); token renewal requires explicit fixed UTC process timezone (TZ=UTC)',
        )
        require(
            'TZ' in os.environ
            and os.environ.get('TZ') == incoming_tz
            and _is_utc_local_tz(),
            'Process timezone mutated before token renewal; refusing auth',
        )
        state_path = (APP / '.dhan_token_state.json').resolve()
        flock_exclusive = sys.modules['verified_exit']._flock_exclusive
        disk_old_expiry = read_cached_expiry(state_path)
        manager = _make_observed_manager(manager_type, policy=policy)
        mem_old_expiry = (
            _to_utc(manager.token_expiry, allow_naive_utc=True)
            if manager.token_expiry is not None
            else None
        )
        prior_candidates = [e for e in (disk_old_expiry, mem_old_expiry) if e is not None]
        old_expiry = max(prior_candidates) if prior_candidates else None

        # Fail fast if another process already holds .flock (never sleep/reuse its cache).
        _assert_flock_uncontended(state_path, flock_exclusive)

        # Up to 3 auth.dhan.co POSTs internally and atomic token-cache replacement under .flock.
        # _ObservedTokenManager guarantees fail-closed rejection if a racing process grabs .flock
        # between the pre-check and DhanTokenManager's internal _flock_exclusive.
        manager._in_renew = True
        try:
            returned_token = manager.renew_token()
        finally:
            manager._in_renew = False

        require(manager._auth_attempted and not manager._contention_fallback,
                'Renewal did not initiate an authentication request')

        # Recheck controls after the single renewal invocation. Never print token or its digest.
        preflight()
        require(
            'TZ' in os.environ
            and os.environ.get('TZ') == incoming_tz
            and _is_utc_local_tz(),
            'Process timezone mutated after token renewal',
        )
        require(isinstance(returned_token, str) and bool(returned_token.strip()),
                'Renewal did not return a nonempty access token')
        require(isinstance(manager.access_token, str) and bool(manager.access_token.strip()),
                'Renewal did not record a nonempty access token')
        require(hmac.compare_digest(returned_token, manager.access_token),
                'Returned access token does not match manager access token')
        require(manager.token_expiry is not None, 'Renewal did not record an expiry')
        new_expiry = _to_utc(manager.token_expiry, allow_naive_utc=True)
        disk_new_token, disk_new_expiry = read_cached_token_state(state_path)
        require(isinstance(disk_new_token, str) and bool(disk_new_token.strip()),
                'Persisted access token is missing or empty')
        require(hmac.compare_digest(disk_new_token, manager.access_token),
                'Persisted access token does not match renewed access token')
        require(disk_new_expiry is not None and disk_new_expiry == new_expiry,
                'Persisted token expiry does not match renewed expiry')
        now_utc = _now_utc()
        require(new_expiry > floor_utc, 'New expiry is not strictly greater than floor')
        require(new_expiry > now_utc, 'New expiry is not strictly in the future')
        if old_expiry is not None:
            require(new_expiry > old_expiry, 'New expiry did not strictly advance beyond prior expiry')
    except Exception:
        print('TOKEN RENEWAL FAILED (details withheld; trading remains disabled)', file=sys.stderr)
        raise SystemExit(1) from None
    print('TOKEN RENEWED: future expiry; trading flag absent; Survivor cron paused')


def run(argv=None):
    try:
        main(argv)
    except SystemExit:
        raise
    except Exception:
        print('PREFLIGHT REFUSED (details withheld; no network attempted)', file=sys.stderr)
        raise SystemExit(1) from None


if __name__ == '__main__':
    run()
