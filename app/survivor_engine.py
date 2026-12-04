#!/usr/bin/env python3
"""
Dhan Survivor Engine ("Do or Die" Autonomous Trading Organism)
==============================================================
Premise:
- Seed Capital: ₹30,000.00
- Max Drawdown Allowed: 89% (Death Floor = ₹3,300.00)
- Weapons:
    1) Nifty 50 Index Options Buying (NSE_FNO, OPTIDX) — when capital >= ₹8,000
    2) Liquid NSE Intraday 5x Equities (NSE_EQ, INTRADAY) — works at any capital above ₹3,300
- EOD Rule: Strictly Intraday. All positions squared off before 3:10 PM (Equities) / 3:20 PM (Options).
- Mortality Rule (Option 2 - Permanent Coma):
    If Net Liquidation Value <= ₹3,300.00 AFTER funding is armed:
    1. Immediately cancel all pending orders & flatten all open positions at MARKET.
    2. Write `survivor_obituary.md` with full post-mortem & trade history.
    3. Permanently lock `survivor_state.json` to `status = "DEAD_COMA"`.
    4. Output `[SURVIVOR_SEPUKU_TRIGGERED]` so the parent Hermes agent removes all survivor cronjobs.
"""

from __future__ import annotations

import os
import sys
import json
import time
import math
import errno
import socket
import argparse
import logging
import logging.handlers
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from decimal import Decimal
from hashlib import sha256
from pathlib import Path
from tempfile import NamedTemporaryFile
from threading import Lock, local
from time import monotonic
from datetime import datetime, timedelta
from typing import Dict, List, Optional, Tuple
from uuid import uuid4

import urllib3.util.connection as urllib3_cn
# Force IPv4 (`182.70.190.15` SECONDARY_MATCH on Dhan) because Windows temporary IPv6 privacy addresses rotate daily
urllib3_cn.allowed_gai_family = lambda: socket.AF_INET


def _pd():
    mod = globals().get("pd")
    if mod is None:
        import pandas as mod
        globals()["pd"] = mod
    return mod


def _np():
    mod = globals().get("np")
    if mod is None:
        import numpy as mod
        globals()["np"] = mod
    return mod


def __getattr__(name: str):
    if name == "pd":
        return _pd()
    if name == "np":
        return _np()
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")


sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from cloud_guard import LIVE_SWITCH, READ_ONLY, ReadOnlyBroker, RolePolicy, live_trading_enabled
from dhan_broker import CachedTokenUnavailable, DhanTokenManager, load_env_file
from market_preflight import (
    ExchangeCalendar, broker_expiry, cached_exchange_calendar, checked_bars, latest_quote, number, pending_orders,
)

_DEFAULT_EXCHANGE_CALENDAR = ExchangeCalendar


def _exchange_calendar():
    if ExchangeCalendar is not _DEFAULT_EXCHANGE_CALENDAR:
        return ExchangeCalendar(BASE_DIR)
    return cached_exchange_calendar(BASE_DIR)
from entry_protection import alert as protection_alert, monitor_stop, recover as recover_entry, round_tick, stop_prices
from eod_ownership import (
    EodStore, IST, LOCK_POLL_SECONDS, WINDOW_SECONDS, owner_record, publish_owner, scheduled_slot,
)
from verified_exit import (
    ExitCoordinator, FlattenResult, MutationBlocked, TERMINAL, _flock_exclusive, _fsync_dir, execution_evidence, fill as order_fill, instrument,
    integer as broker_integer, locked as exit_lock, order_detail, persist as persist_exit_data, positions as verified_positions, response_data, same_execution,
)

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
EXIT_LEDGER = os.path.join(BASE_DIR, "survivor_exits.json")
STATE_FILE = os.path.join(BASE_DIR, "survivor_state.json")
JOURNAL_FILE = os.path.join(BASE_DIR, "survivor_trades.json")
OBITUARY_FILE = os.path.join(BASE_DIR, "survivor_obituary.md")
LOG_FILE = os.path.join(BASE_DIR, "survivor_engine.log")
logger = logging.getLogger("survivor")


def _configure_logging() -> None:
    """Configure rotating file logging at CLI startup rather than module import time."""
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s [%(levelname)s] %(message)s",
        handlers=[
            logging.handlers.RotatingFileHandler(
                LOG_FILE, maxBytes=5 * 1024 * 1024, backupCount=5, encoding="utf-8"
            ),
        ],
    )

# ─── Core Survival Constants ───────────────────────────────────────────────
# P9 RECOVERY-MODE PROTECTIONS (drafted 2026-11-16, vnext reference tree):
GREEN_FLOOR_INR = 500.0        # banked-profit floor: keep trading while green, never give ₹500+ back
MAX_ENTRIES_PER_SETUP = 2      # max entries per setup+security per day (no 3rd chase of the same breakout)
ORB_WINDOW_START = "09:30"   # aligned with global time-of-day gate (was 09:20 -> ORB could never fire)
ORB_WINDOW_END = "10:35"
MIN_OPT_SESSION_BARS = 5       # current-session 3m option bars required (replaces 15 bars spanning yesterday)
EMA21_SLOPE_ATR_MIN = 0.12     # 3-bar EMA21 slope as fraction of 3m ATR (~2.5pts on Nifty); index-agnostic
ENTRY_RSI_CEILING_LONG = 72.0  # no exhaustion chasing on LONG entries (day-3 audit: RSI 78-83 re-buys)
ENTRY_RSI_FLOOR_SHORT = 28.0   # symmetric exhaustion floor for Setup 1 & Setup 2 SHORT entries
SETUP3_RSI_FLOOR_SHORT = 30.0  # Setup 3 (FAST_STRIKE_TREND) oversold SHORT floor (day-3 audit)
EQUITY_STALE_MINS = 20.0       # flat equity position exited after 20 min going nowhere (was 30/unbounded)
SEED_CAPITAL = 30000.0
RECONCILE_REFERENCE_EQUITY = 30000.18  # Actual funded opening reference balance for EOD equity drift report
MAX_LOSS_PCT = 0.89
DEATH_FLOOR = round(SEED_CAPITAL * (1.0 - MAX_LOSS_PCT), 2)  # ₹3,300.00
ARMING_THRESHOLD = 15000.0  # Auto-arms mortality check once account is topped up (>= ₹15,000)

OPTION_LOT_SIZE = 65        # Nifty 50 current lot size (verified via Dhan option_chain)
MIN_CAPITAL_FOR_OPTIONS = 8000.0
EQUITY_LEVERAGE = 5.0       # MIS 5x intraday boost
ESTIMATED_ROUNDTRIP_CHARGES = 55.0  # ₹40 brokerage + ~₹15 STT/SEBI/GST

# ─── Multi-Index Scouting Universe (Fast-Strike v5) ────────────────────────
# Scout Nifty 50 + 4 satellite indices in parallel every tick and trade the
# strongest setup (highest confidence / option score) across all of them.
# Lot sizes & Dhan index security IDs verified 2026-10-26 from security master + option_chain.
INDEX_UNIVERSE = {
    "Nifty 50":          {"security_id": "13",  "lot_size": 65,  "symbol_prefix": "NIFTY"},
    "Nifty Bank":        {"security_id": "25",  "lot_size": 30,  "symbol_prefix": "BANKNIFTY"},
    "FinNifty":          {"security_id": "27",  "lot_size": 60,  "symbol_prefix": "FINNIFTY"},
    "Nifty Next 50":     {"security_id": "38",  "lot_size": 25,  "symbol_prefix": "NIFTYNXT50"},
    "Nifty Midcap Select":{"security_id": "442", "lot_size": 120, "symbol_prefix": "MIDCPNIFTY"},
}

# ─── Live-Entry Pruning (2026-11-22 replay verdict; user-approved option 2) ──
# Entries-only kill list from the 60-day signal replay (2026-08-26..2026-11-20,
# gross of costs): SUPERTREND_FLIP -0.33R over 37 first-per-day trades; the
# "Nifty 50" index -0.33R over 91. BankNifty, Midcap Select, FinNifty,
# Nifty Next 50 and every other setup stay live. Scope: the live entry scan in
# _cmd_tick_inner only — open positions, monitoring, the 15:10 flatten and
# EOD reconcile are unaffected. Re-enable an entry = remove it from the set.
DISABLED_SETUPS = {"SUPERTREND_FLIP"}
DISABLED_INDICES = {"Nifty 50"}

# Curated high-liquidity NSE Equities with verified Dhan numeric security IDs
LIQUID_EQUITY_UNIVERSE = {
    "RELIANCE":   "2885",
    "HDFCBANK":   "1333",
    "ICICIBANK":  "4963",
    "INFY":       "1594",
    "TCS":        "11536",
    "SBIN":       "3045",
    "AXISBANK":   "5900",
    "LT":         "11483",
    "BHARTIARTL": "10604",
    "IRFC":       "2029",
    "BEL":        "383",
    "HAL":        "2303",
    "TRENT":      "1964",
    "BAJFINANCE": "317",
    "M&M":        "2031",
    "SUNPHARMA":  "3351",
    "NTPC":       "11630",
    "TATASTEEL":  "3499",
}


# ─── State & Journal Persistence (with File Locking) ──────────────────────

_STATE_LOCK_FILE = os.path.join(BASE_DIR, ".survivor_state.flock")
_STATE_OWNER = local()


class StateUnavailable(OSError):
    """State authority could not be acquired or persisted."""


class CorruptState(StateUnavailable):
    """State authority requires restoration from trusted evidence."""


class StateSnapshot(dict):
    def __init__(self, values, raw):
        super().__init__(values)
        self.raw = raw

    def copy(self):
        return StateSnapshot(self, self.raw)


def _acquire_state_lock(timeout: float = 5.0) -> Optional[int]:
    """Keep a stable inode. Process death releases ownership, regardless of age."""
    fd = os.open(_STATE_LOCK_FILE, os.O_CREAT | os.O_RDWR, 0o600)
    owned = False
    deadline = monotonic() + timeout
    try:
        while True:
            try:
                _flock_exclusive(fd, nonblocking=True)
            except BlockingIOError:
                remaining = deadline - monotonic()
                if remaining <= 0:
                    return None
                time.sleep(min(0.1, remaining))
            else:
                # The legacy O_EXCL file contains no owner identity. Its age
                # cannot establish whether the old process is still writing.
                if os.path.exists(os.path.join(BASE_DIR, ".survivor_state.lock")):
                    return None
                owned = True
                return fd
    finally:
        if not owned:
            os.close(fd)


def _release_state_lock(fd: int) -> None:
    os.close(fd)


@contextmanager
def _state_transaction():
    if getattr(_STATE_OWNER, "pid", None) == os.getpid():
        yield
        return
    fd = _acquire_state_lock()
    if fd is None:
        raise StateUnavailable("State ownership unavailable")
    _STATE_OWNER.pid = os.getpid()
    try:
        yield
    finally:
        del _STATE_OWNER.pid
        _release_state_lock(fd)


def _quarantine_state(path, raw):
    evidence = path.with_name(path.name + ".corrupt." + sha256(raw).hexdigest())
    with NamedTemporaryFile(dir=path.parent, prefix=".state-evidence-", delete=False) as copy:
        temporary = Path(copy.name)
        try:
            copy.write(raw)
            copy.flush()
            os.fsync(copy.fileno())
            copy.close()
            try:
                os.link(temporary, evidence)
            except FileExistsError:
                if evidence.read_bytes() != raw:
                    raise StateUnavailable("State quarantine evidence conflicts")
            except PermissionError:
                if os.name != "nt":
                    raise
                try:
                    fd = os.open(evidence, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
                except FileExistsError:
                    if evidence.read_bytes() != raw:
                        raise StateUnavailable("State quarantine evidence conflicts")
                else:
                    try:
                        os.write(fd, raw)
                        os.fsync(fd)
                    finally:
                        os.close(fd)
            _fsync_dir(path.parent)
        finally:
            if not copy.closed:
                copy.close()
            if temporary.exists():
                temporary.unlink()


def _read_state_storage(*, quarantine=False):
    path = Path(STATE_FILE)
    try:
        raw = path.read_bytes()
    except FileNotFoundError:
        if any(path.parent.glob(path.name + ".corrupt.*")):
            raise CorruptState("State missing after quarantine")
        return {}, None
    try:
        saved = json.loads(raw.decode("utf-8"))
        if (not isinstance(saved, dict)
                or saved.get("status") not in {"AWAITING_FUNDING", "ALIVE", "DEAD_COMA"}
                or saved.get("active_trade") is not None and not isinstance(saved["active_trade"], dict)
                or "emergency_recovery" in saved and (
                    not isinstance(saved["emergency_recovery"], dict)
                    or saved["emergency_recovery"].get("status") not in ("pending", "verified")
                    or any(not isinstance(saved["emergency_recovery"].get(key), str)
                           for key in ("reason", "id", "started_at")))):
            raise ValueError("Invalid state shape")
    except (ValueError, RecursionError) as exc:
        if quarantine:
            _quarantine_state(path, raw)
        raise CorruptState("State is corrupt; restore trusted state before resuming trading") from exc
    return saved, raw


# ─── Patched-engine timing constants (patchable so tests run fast) ─────────
ENTRY_SETTLE_POLL_S = 0.8    # wait between entry-fill confirmation checks
ENTRY_SETTLE_TRIES = 8       # number of entry-fill checks (~6.4s window)
MAX_ENTRY_CHASE_PCT = 0.015  # one-shot entry re-price cap: never pay >1.5% above the original limit
FLATTEN_POLL_S = 0.5         # wait between flatten-order status polls
EXIT_ESCALATION_SECONDS = 30
FLATTEN_POLL_N = 10          # status polls per flatten order before unresolved
MONITOR_POLL_S = 5            # wait between live-monitor iterations
HEARTBEAT_SAVE_INTERVAL_S = 60.0  # persist last_heartbeat at least every 60s while a trade is open
CANDLE_FETCH_MIN_INTERVAL_S = 0.25  # 4 req/s cap (Dhan v2 Data APIs limit is 5 req/s; leaves headroom)


class _CandleRateLimiter:
    """Thread-safe minimum-interval pacer for concurrent broker candle fetches."""

    def __init__(self, min_interval_s: Optional[float] = None):
        self._lock = Lock()
        self._min_interval_s = min_interval_s
        self._next_allowed = 0.0

    def acquire(self) -> None:
        interval = CANDLE_FETCH_MIN_INTERVAL_S if self._min_interval_s is None else self._min_interval_s
        if interval <= 0:
            return
        with self._lock:
            now = monotonic()
            wait = self._next_allowed - now
            if wait > 0:
                self._next_allowed += interval
            else:
                self._next_allowed = now + interval
                wait = 0.0
        if wait > 0:
            time.sleep(wait)


_PARALLEL_FETCH_LIMITER = _CandleRateLimiter()


def _safe_get_positions(client) -> Optional[List[Dict]]:
    """
    P1 fail-closed position read. Returns the position list ONLY on a verified
    success response; returns None (= UNKNOWN) on any exception or non-success
    response. Callers must treat None as 'cannot verify' — never as 'flat'.
    """
    try:
        resp = client.dhan.get_positions()
    except Exception:
        return None
    if (not isinstance(resp, dict) or resp.get("status") != "success"
            or not isinstance(resp.get("data"), list)):
        return None
    try:
        seen = set()
        for row in resp["data"]:
            key = instrument(row)
            broker_integer(row["netQty"])
            if key in seen:
                return None
            seen.add(key)
    except (TypeError, ValueError, KeyError):
        return None
    return resp["data"]


def send_telegram(message: str) -> bool:
    """Emit an operator alert through stdout + rotating log and acknowledge once emitted."""
    try:
        print(f"🚨 {message}", flush=True)
        logger.critical(message)
        return True
    except OSError:
        return False


def _parse_ist_timestamp(raw: str) -> datetime:
    """Parse an ISO timestamp, treating naive timestamps as IST."""
    parsed = datetime.fromisoformat(raw)
    if parsed.utcoffset() is None:
        return parsed.replace(tzinfo=IST)
    return parsed.astimezone(IST)


def _entry_window_open(hhmm=None):
    if hhmm is None:
        hhmm = datetime.now(IST).strftime("%H:%M")
    return ("09:30" <= hhmm <= "11:30") or ("13:30" <= hhmm <= "14:15")


def _exit_coordinator(client, *, budget=None):
    return ExitCoordinator(client.dhan if client else None, EXIT_LEDGER, send_telegram, polls=FLATTEN_POLL_N,
                           interval=FLATTEN_POLL_S, deadline=EXIT_ESCALATION_SECONDS,
                           entry_allowed=_entry_window_open, budget=budget)


def _recovery_pending(client, active=None) -> bool:
    try:
        with exit_lock(EXIT_LEDGER) as ledger:
            _exit_coordinator(client).deliver(ledger)
            cycle = ledger["cycle"]
            if ((active and "replay_check" in ledger)
                    or (cycle and (cycle["flatten"] or not active))):
                return True
            identity = _trade_identity(active) if active else None
            return identity is not None and any(
                _trade_identity(row) == identity for row in _read_exit_journal())
    except Exception:
        return True


def _pid_alive(pid: int) -> bool:
    if os.name == "nt":
        if pid <= 0:
            return False
        import ctypes
        from ctypes import wintypes
        kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
        handle = kernel32.OpenProcess(0x1000, False, pid)  # PROCESS_QUERY_LIMITED_INFORMATION
        if not handle:
            return ctypes.get_last_error() == 5  # ERROR_ACCESS_DENIED => alive
        try:
            code = wintypes.DWORD()
            if not kernel32.GetExitCodeProcess(handle, ctypes.byref(code)):
                return False
            return code.value == 259  # STILL_ACTIVE
        finally:
            kernel32.CloseHandle(handle)
    try:
        os.kill(pid, 0)
    except OSError as e:
        return e.errno == errno.EPERM
    return True


_TICK_CACHE_LOCK = Lock()
_TICK_CACHE = (None, None)  # ((resolved_path, ino, mtime_ns, size), parsed_dict)
_JOURNAL_CACHE_LOCK = Lock()
_JOURNAL_CACHE = (None, None)  # ((resolved_path, ino, mtime_ns, size), list_of_dicts)


def _instrument_metadata(security_id, exchange_segment):
    # The original cache also accepts a bare tick value keyed by security ID.
    global _TICK_CACHE
    cache_file = os.path.join(BASE_DIR, ".tick_size_cache.json")
    try:
        st = os.stat(cache_file)
        cache_key = (os.path.abspath(cache_file), st.st_ino, st.st_mtime_ns, st.st_size)
        with _TICK_CACHE_LOCK:
            cached_key, cache = _TICK_CACHE
        if cached_key != cache_key or not isinstance(cache, dict):
            with open(cache_file, encoding="utf-8") as storage:
                cache = json.load(storage)
            if isinstance(cache, dict):
                with _TICK_CACHE_LOCK:
                    _TICK_CACHE = (cache_key, cache)
        raw = cache.get(f"{exchange_segment}:{security_id}", cache.get(str(security_id), {}))
        return raw if isinstance(raw, dict) else {"tick_size": raw}
    except (OSError, ValueError, AttributeError):
        return {}


def _get_tick_size(security_id: str, exchange_segment: str = "") -> float:
    try:
        tick = float(_instrument_metadata(security_id, exchange_segment).get("tick_size", 0.05))
        if math.isfinite(tick) and tick > 0:
            return tick
    except (TypeError, ValueError):
        pass
    return 0.05


def _get_latest_tick_ltp(client: "SurvivorDhanClient", security_id: str,
                         exchange_segment: str, instrument_type: str) -> Optional[float]:
    """Use the broker's last traded price and trade timestamp for this instrument."""
    try:
        return latest_quote(client.dhan, security_id, exchange_segment, _exchange_calendar(),
                            lambda: datetime.now(IST))
    except Exception as exc:
        logger.warning(
            "Quote unavailable for %s:%s (%s): %s: %s",
            exchange_segment, security_id, instrument_type, type(exc).__name__, exc,
        )
        return None


def _entry_market_open(trade):
    now = datetime.now(IST)
    try:
        if trade["exchange_segment"] == "NSE_EQ" and trade.get("regime") == "CHOPPY":
            return False
        calendar = _exchange_calendar()
        calendar.expected_bars(now)
        if trade["exchange_segment"] == "NSE_FNO":
            calendar.expiry([trade.get("expiry")], now.date())
        return _entry_window_open(now.strftime("%H:%M"))
    except (OSError, TypeError, ValueError, KeyError):
        return False


def _engine_lock_path():
    return os.path.join(BASE_DIR, ".survivor_engine.lock")


def acquire_engine_lock(purpose: str = "routine") -> Optional[int]:
    """Claim the stable inode for the entire broker transaction."""
    fd = os.open(_engine_lock_path(), os.O_CREAT | os.O_RDWR, 0o600)
    owned = False
    try:
        try:
            _flock_exclusive(fd, nonblocking=True)
        except BlockingIOError:
            return None

        # Respect a live owner from the previous O_EXCL implementation.
        if hasattr(os, "pread"):
            legacy = os.pread(fd, 128, 0).decode()
        else:
            os.lseek(fd, 0, os.SEEK_SET)
            legacy = os.read(fd, 128).decode()
        if legacy and not legacy.startswith("{"):
            try:
                pid = int(legacy.split(":", 1)[0])
            except ValueError:
                return None
            if pid > 0 and _pid_alive(pid):
                return None

        publish_owner(fd, {"pid": os.getpid(), "purpose": purpose,
                           "started": datetime.now(IST).timestamp()})
        owned = True
        return fd
    finally:
        if not owned:
            os.close(fd)


def release_engine_lock(fd: Optional[int]) -> None:
    if fd is not None:
        os.close(fd)


def _eod_store():
    return EodStore(os.path.join(BASE_DIR, "survivor_eod.sqlite3"))


def _scheduled_flatten(policy: RolePolicy) -> int:
    now = datetime.now(IST)
    slot = scheduled_slot(now)
    if slot is None:
        print("Scheduled flatten requires an IST dispatch slot.")
        return 1
    day = slot.date().isoformat()
    store = _eod_store()
    attempt = store.begin(day, slot.strftime("%H:%M"))
    if attempt is None:
        print("Scheduled flatten ownership already claimed for this slot.")
        return 1
    closing = slot + timedelta(seconds=WINDOW_SECONDS)
    remaining = (closing - now).total_seconds()
    deadline = time.monotonic() + remaining

    def budget():
        return min(deadline - time.monotonic(), (closing - datetime.now(IST)).total_seconds())

    def finish(status, details):
        message = store.finish(attempt, day, status, details)
        if message:
            print(message, flush=True)
        return int(status != "flat")

    last_owner = {}
    while budget() > 0:
        fd = acquire_engine_lock("scheduled")
        if fd is not None:
            try:
                store.interrupted(day, attempt, _pid_alive)
                if budget() <= 0:
                    break
                try:
                    client = SurvivorDhanClient(policy=policy)
                    result = _exit_coordinator(client, budget=budget).flatten(3)
                except Exception as exc:
                    result = None
                    details = f"Exposure UNKNOWN ({type(exc).__name__})"
                if budget() <= 0:
                    break
                if result is None:
                    return finish("unknown", details)
                if not result.flat:
                    status = "unknown" if result.unknown else "incomplete"
                    return finish(status, f"Exposure UNKNOWN. {result[0]}")
                print(result[0])
                return finish("flat", "")
            finally:
                release_engine_lock(fd)

        last_owner = owner_record(_engine_lock_path())
        cutoff = slot.replace(hour=15, minute=10).timestamp()
        if last_owner and (last_owner.get("purpose") != "routine"
                           or last_owner.get("started", cutoff) >= cutoff):
            return finish("contention", "Engine ownership held by another invocation; exposure UNKNOWN")
        delay = min(LOCK_POLL_SECONDS, budget())
        if delay > 0:
            time.sleep(delay)

    evidence = last_owner.get("exposure", "UNKNOWN")
    return finish("deadline_breach", f"Scheduled flatten deadline breached; last verified exposure {json.dumps(evidence)}")


def cmd_flatten(policy: RolePolicy, *, scheduled: bool = False) -> int:
    if not policy.flatten:
        print("Emergency flatten requires an authorized flatten role.")
        return 1
    if scheduled:
        return _scheduled_flatten(policy)
    fd = acquire_engine_lock()
    if fd is None:
        print("Emergency flatten unavailable: engine ownership held by another invocation.")
        return 1
    try:
        with _state_transaction():
            try:
                state = load_state()
            except CorruptState:
                return _flatten_corrupt_state(policy)
            _begin_emergency(state, "MANUAL_EMERGENCY_EXIT")
            client = SurvivorDhanClient(policy=policy)
            return _run_emergency(client, state)
    except (CachedTokenUnavailable, OSError) as exc:
        print(f"Emergency flatten unavailable: {exc}")
        return 1
    finally:
        release_engine_lock(fd)


def _flatten_corrupt_state(policy):
    # Keep the account exit independently recoverable while local accounting
    # remains fenced. The coordinator derives every order from broker evidence.
    path = str(STATE_FILE) + ".recovery"
    incident = {"reason": "STATE_CORRUPTION", "status": "pending"}
    persist_exit_data(path, incident)
    client = SurvivorDhanClient(policy=policy)
    result = client.emergency_flatten_all()
    if result.flat:
        persist_exit_data(path, dict(incident, status="broker_verified_flat"))
    print("Emergency Flatten:", result, "| State accounting unavailable")
    return 1


def _begin_emergency(state, reason):
    incident = state.get("emergency_recovery", {})
    if incident.get("status") != "pending":
        state["emergency_recovery"] = {
            "id": uuid4().hex, "reason": reason, "status": "pending",
            "started_at": datetime.now(IST).isoformat(),
        }
    active = state.get("active_trade")
    if active:
        active.update(flatten_pending=True, flatten_reason=state["emergency_recovery"]["reason"])
    save_state(state)


def _run_emergency(client, state):
    incident = state["emergency_recovery"]
    active = state.get("active_trade")
    reason = incident["reason"]
    if active and any(_trade_identity(row) == _trade_identity(active) and _journal_proof(row)
                      for row in _read_exit_journal()):
        # A crash after the journal write must recheck the registered fills
        # before either committing risk or allowing another order cycle.
        if _finalize_closed_trade(client, state, active, reason, emergency=True):
            return 0
        _flatten_around_disputed_trade(client, active)
        print("Flatten INCOMPLETE: persisted closure requires broker verification")
        return 1

    result = client.emergency_flatten_all()
    print("Emergency Flatten:", result)
    if not result.flat:
        return 1
    if active:
        return int(not _finalize_closed_trade(client, state, active, reason, emergency=True))
    state["emergency_recovery"] = dict(incident, status="verified")
    save_state(state)
    return 0


def load_state(*, read_only: bool = False) -> Dict:
    default_state = {
        "status": "AWAITING_FUNDING",  # AWAITING_FUNDING -> ALIVE -> DEAD_COMA
        "mortality_armed": False,
        "seed_capital": SEED_CAPITAL,
        "death_floor": DEATH_FLOOR,
        "peak_equity": SEED_CAPITAL,
        "current_equity": 0.0,
        "available_cash": 0.0,
        "unrealized_pnl": 0.0,
        "realized_pnl_total": 0.0,
        "daily_start_equity": 0.0,
        "daily_date": "",
        "daily_trades_count": 0,
        "daily_consecutive_losses": 0,
        "daily_halted": False,
        "daily_halt_reason": "",
        "last_sl_direction": None,
        "last_sl_time": None,
        "active_trade": None,  # Dict tracking current open trade + SL/TP
        "total_trades": 0,
        "wins": 0,
        "losses": 0,
        "created_at": datetime.now(IST).isoformat(),
        "last_heartbeat": None,
        "death_timestamp": None,
        "death_reason": None,
    }
    if read_only:
        saved, raw = _read_state_storage()
    else:
        with _state_transaction():
            saved, raw = _read_state_storage(quarantine=True)
    default_state.update(saved)
    return StateSnapshot(default_state, raw)


def save_state(state: Dict) -> None:
    owned = getattr(_STATE_OWNER, "pid", None) == os.getpid()
    with _state_transaction():
        if not owned:
            _, raw = _read_state_storage(quarantine=True)
            if isinstance(state, StateSnapshot) and state.raw != raw:
                raise StateUnavailable("State changed since it was loaded")
        heartbeat = datetime.now(IST).isoformat()
        written = persist_exit_data(STATE_FILE, dict(state, last_heartbeat=heartbeat))
        state["last_heartbeat"] = heartbeat
        if isinstance(state, StateSnapshot):
            state.raw = written if isinstance(written, bytes) else Path(STATE_FILE).read_bytes()


def _save_state_update(state, updated):
    save_state(updated)
    state.update(updated)
    if isinstance(state, StateSnapshot):
        state.raw = updated.raw


def load_journal() -> List[Dict]:
    if os.path.exists(JOURNAL_FILE):
        try:
            with open(JOURNAL_FILE, "r", encoding="utf-8") as f:
                return json.load(f)
        except Exception:
            return []
    return []


def _read_exit_journal() -> List[Dict]:
    global _JOURNAL_CACHE
    try:
        st = os.stat(JOURNAL_FILE)
    except FileNotFoundError:
        return []
    cache_key = (os.path.abspath(JOURNAL_FILE), st.st_ino, st.st_mtime_ns, st.st_size)
    with _JOURNAL_CACHE_LOCK:
        cached_key, cached = _JOURNAL_CACHE
    if cached_key == cache_key and cached is not None:
        return [row.copy() for row in cached]
    try:
        with open(JOURNAL_FILE, "r", encoding="utf-8") as storage:
            journal = json.load(storage)
    except FileNotFoundError:
        return []
    if not isinstance(journal, list) or any(not isinstance(row, dict) for row in journal):
        raise ValueError("Invalid trade journal")
    with _JOURNAL_CACHE_LOCK:
        _JOURNAL_CACHE = (cache_key, [row.copy() for row in journal])
    return journal


# ─── Dhan Pro Trader API Client ────────────────────────────────────────────

def _resolve_role(action: str, *, live: bool = False, repair: bool = False) -> RolePolicy:
    values = load_env_file(exclude=(LIVE_SWITCH,))
    return RolePolicy.resolve(
        action, enabled=live_trading_enabled(values.get(LIVE_SWITCH, "")), live=live, repair=repair
    )


class SurvivorDhanClient:
    def __init__(
        self, *, policy: Optional[RolePolicy] = None,
        allow_token_renewal: bool = False, allow_order_writes: Optional[bool] = None
    ):
        if policy is None:
            values = load_env_file(exclude=(LIVE_SWITCH,))
            enabled = live_trading_enabled(values.get(LIVE_SWITCH, ""))
            policy = RolePolicy(
                renew_token=enabled and allow_token_renewal,
                trade=enabled and allow_order_writes is True,
            )
        self._policy = policy
        self._connect(DhanTokenManager(policy=policy))

    def _connect(self, token_manager: DhanTokenManager):
        from dhanhq import dhanhq

        broker = ReadOnlyBroker(dhanhq(token_manager.get_dhan_context()), policy=self._policy)
        self.tm = token_manager
        self.dhan = broker

    def reconnect_with_fresh_token(self):
        """Reconnect using the original role policy."""
        manager = DhanTokenManager(policy=self._policy)
        if self._policy.renew_token:
            manager.renew_token()
        self._connect(manager)

    def ensure_ip_whitelisted(self, *, allow_update: bool = True) -> Dict:
        """
        Verify via `GET /v2/ip/getIP` that the current public IPv4 is matched and `ordersAllowed == True`.
        If the ISP rotated our public IPv4 overnight (`ipMatchStatus == NO_MATCH` or `ordersAllowed == False`),
        automatically attempt to update an eligible slot (`SECONDARY` or `PRIMARY` if >=7 days old) via
        `PUT /v2/ip/modifyIP` and regenerate the JWT token so `DH-905` never blocks morning trades!
        """
        import requests as _req
        tok = self.tm.get_token()
        headers = {
            "access-token": tok,
            "client-id": self.tm.client_id,
            "Content-Type": "application/json",
            "Accept": "application/json",
        }
        try:
            r = _req.get("https://api.dhan.co/v2/ip/getIP", headers=headers, timeout=10)
            ip_info = r.json() if r.status_code == 200 else {}
        except Exception as e:
            return {"ordersAllowed": False, "error": str(e)}

        if (ip_info.get("ordersAllowed") is True or not allow_update
                or not self._policy.repair_ip):
            return ip_info

        detected_ip = ip_info.get("detectedIP") or _req.get("https://api.ipify.org", timeout=5).text.strip()
        today_str = datetime.now(IST).strftime("%Y-%m-%d")

        # Try updating SECONDARY or PRIMARY slot if eligible (modifyDate <= today_str)
        for flag, mod_key in [("SECONDARY", "modifyDateSecondary"), ("PRIMARY", "modifyDatePrimary")]:
            mod_date = str(ip_info.get(mod_key, "9999-99-99"))
            if mod_date <= today_str:
                try:
                    put_r = _req.put(
                        "https://api.dhan.co/v2/ip/modifyIP",
                        headers=headers,
                        json={"dhanClientId": self.tm.client_id, "ip": detected_ip, "ipFlag": flag},
                        timeout=10,
                    )
                    logger.info(f"Auto-updated {flag} IP to {detected_ip}: {put_r.text}")
                except Exception as e:
                    logger.warning(f"Auto-modifyIP ({flag}) error: {e}")

        # Regenerate JWT token to bind updated IP and re-check
        self.reconnect_with_fresh_token()
        tok = self.tm.get_token()
        headers["access-token"] = tok
        try:
            r2 = _req.get("https://api.dhan.co/v2/ip/getIP", headers=headers, timeout=10)
            return r2.json() if r2.status_code == 200 else ip_info
        except Exception:
            return ip_info

    def get_live_equity_and_positions(self) -> Tuple[float, float, float, List[Dict]]:
        """
        Returns (net_liquidation_value, available_balance, utilized_amount, open_positions)
        Note: Dhan's availabelBalance decreases when margin is utilized, so:
        Total Account Cash = availabelBalance + utilizedAmount
        Net Liquidation Value = availabelBalance + utilizedAmount + unrealizedProfit
        """
        funds_resp = self.dhan.get_fund_limits()
        if funds_resp.get("status") != "success":
            raise RuntimeError(f"Failed to fetch Dhan fund limits: {funds_resp}")

        f_data = funds_resp.get("data", {})
        avail = float(f_data.get("availabelBalance", 0.0))
        utilized = float(f_data.get("utilizedAmount", 0.0))

        pos_resp = self.dhan.get_positions()
        if (not isinstance(pos_resp, dict) or pos_resp.get("status") != "success"
                or not isinstance(pos_resp.get("data"), list)):
            raise RuntimeError(f"Failed to fetch Dhan positions: {pos_resp}")
        positions = pos_resp["data"]

        unrealized = 0.0
        open_positions = []
        for p in positions:
            try:
                net_qty = broker_integer(p["netQty"])
            except (KeyError, TypeError, ValueError) as exc:
                raise RuntimeError(f"Invalid Dhan position payload: {p}") from exc
            if net_qty != 0:
                u_pnl = float(p.get("unrealizedProfit", 0.0))
                unrealized += u_pnl
                open_positions.append(p)

        net_liq = round(avail + utilized + unrealized, 2)
        return net_liq, round(avail, 2), round(utilized, 2), open_positions

    def _candle_response(self, security_id, exchange_segment, instrument_type, days_back, now):
        return self.dhan.intraday_minute_data(
            security_id=str(security_id),
            exchange_segment=exchange_segment,
            instrument_type=instrument_type,
            from_date=(now - timedelta(days=days_back)).date().isoformat(),
            to_date=now.date().isoformat(),
        )

    def fetch_candles(self, security_id: str, exchange_segment: str = "IDX_I",
                      instrument_type: str = "INDEX", days_back: int = 5,
                      resample_tf: str = "5min", *, require_current=False) -> pd.DataFrame:
        """Validate minute bars before aggregation, with session freshness for entry scans."""
        pd_mod = _pd()
        now = datetime.now(IST)
        try:
            response = self._candle_response(security_id, exchange_segment, instrument_type, days_back, now)
            now = datetime.now(IST)
            expected = _exchange_calendar().expected_bars(now) if require_current else None
            times, columns = checked_bars(response, now, expected)
        except Exception as exc:
            logger.warning(
                "Candle fetch failed for %s:%s (%s): %s: %s",
                exchange_segment, security_id, instrument_type, type(exc).__name__, exc,
            )
            return pd_mod.DataFrame()
        df = pd_mod.DataFrame(columns, index=pd_mod.DatetimeIndex(times, name="timestamp"))

        if resample_tf and resample_tf != "1min":
            df = df.resample(resample_tf).agg({
                "open": "first",
                "high": "max",
                "low": "min",
                "close": "last",
                "volume": "sum",
            }).dropna()

        return df

    def _fallback_option_from_security_master(self, direction: str, max_lot_cost: float,
                                              under_security_id: int, lot_size: int,
                                              index_name: str, today_str: str) -> Optional[Dict]:
        """
        Resilient Fallback when Dhan's `/v2/optionchain` REST microservice returns HTTP 502:
        1. Reads live index spot from `intraday_minute_data` (`IDX_I`).
        2. Filters Dhan's security master CSV (`fetch_security_list('compact')`) for `index_name` OPTIDX
           contracts on the nearest non-0DTE expiry (`SEM_EXPIRY_DATE > today_str`).
        3. Evaluates the 3 nearest strikes around ATM (`CE` for LONG, `PE` for SHORT) via `fetch_candles`
           (`intraday_minute_data` on `NSE_FNO`, which stays 100% online even when `/v2/optionchain` 502s!).
        """
        try:
            df_idx = self.fetch_candles(str(under_security_id), exchange_segment="IDX_I", instrument_type="INDEX", days_back=4, resample_tf="3min")
            if df_idx.empty:
                return None
            spot = float(df_idx.iloc[-1]["close"])

            if not hasattr(self, "_sec_master_cache") or self._sec_master_cache is None:
                self._sec_master_cache = self.dhan.fetch_security_list(mode="compact")
            sec_df = self._sec_master_cache

            opt_type = "CE" if direction == "LONG" else "PE"
            m = sec_df[
                (sec_df["SEM_INSTRUMENT_NAME"] == "OPTIDX")
                & (sec_df["SEM_TRADING_SYMBOL"].astype(str).str.startswith(index_name + "-"))
                & (sec_df["SEM_OPTION_TYPE"] == opt_type)
            ].copy()
            if m.empty:
                return None

            m["exp_date"] = m["SEM_EXPIRY_DATE"].astype(str).str[:10]
            valid_exps = sorted([e for e in m["exp_date"].unique() if e > today_str])
            if not valid_exps:
                # P6: hard 0DTE ban — no same-day-expiry fallback, ever.
                logger.warning("0DTE guard: no future expiry listed; refusing same-day expiry (no fallback).")
                return None
            target_expiry = valid_exps[0]

            m_exp = m[m["exp_date"] == target_expiry].copy()
            m_exp["strike"] = m_exp["SEM_STRIKE_PRICE"].astype(float)
            m_exp["dist"] = (m_exp["strike"] - spot).abs()
            nearest_rows = m_exp.sort_values("dist").head(4)

            candidates = []
            for _, row in nearest_rows.iterrows():
                sec_id = str(row["SEM_SMST_SECURITY_ID"])
                strike = float(row["strike"])
                df_opt = self.fetch_candles(sec_id, exchange_segment="NSE_FNO", instrument_type="OPTIDX", days_back=4, resample_tf="3min")
                _sess = option_session_frame(df_opt)
                if _sess.empty:
                    continue
                ltp = round(float(df_opt.iloc[-1]["close"]), 2)
                vol = int(df_opt.iloc[-1]["volume"])
                lot_cost = round(ltp * lot_size, 2)
                if ltp <= 12.0 or lot_cost > max_lot_cost:
                    continue
                score = 100.0 - float(row["dist"]) * 0.1 + min(20.0, vol / 5000.0)
                candidates.append({
                    "symbol": f"{index_name} {target_expiry} {int(strike)} {opt_type}",
                    "security_id": sec_id,
                    "exchange_segment": "NSE_FNO",
                    "instrument_type": "OPTIDX",
                    "strike": strike,
                    "option_type": opt_type,
                    "expiry": target_expiry,
                    "ltp": ltp,
                    "bid": ltp,
                    "ask": ltp,
                    "lot_size": lot_size,
                    "lot_cost": lot_cost,
                    "delta": 0.50,
                    "theta": -5.0,
                    "iv": 15.0,
                    "oi": vol,
                    "score": round(score, 2),
                    # P7: this quote is MANUFACTURED from candles/constants — never tradable.
                    "synthetic": True,
                })

            if not candidates:
                return None
            candidates.sort(key=lambda x: x["score"], reverse=True)
            return candidates[0]
        except Exception as e:
            logger.warning(f"Fallback option selector error for {index_name}: {e}")
            return None

    def get_nearest_nifty_option(self, direction: str, max_lot_cost: float,
                                 under_security_id: int = 13, lot_size: int = OPTION_LOT_SIZE,
                                 index_name: str = "NIFTY", *, allow_fallback: bool = True) -> Optional[Dict]:
        """
        Select the highest-quality weekly option contract (CE for LONG, PE for SHORT)
        for a given index using live Greeks & Bid/Ask spread from Dhan's `option_chain` endpoint,
        with optional fallback to Security Master + Intraday Candles if `/v2/optionchain` is 502/off-hours.
        """
        today = datetime.now(IST).date()
        today_str = today.isoformat()
        try:
            target_expiry = broker_expiry(self.dhan, under_security_id, _exchange_calendar(), today)
        except Exception:
            logger.warning("Unverified option expiry for %s", index_name)
            return None

        oc_resp = self.dhan.option_chain(
            under_security_id=under_security_id,
            under_exchange_segment="IDX_I",
            expiry=target_expiry,
        )
        if oc_resp.get("status") != "success":
            if not allow_fallback:
                return None
            return self._fallback_option_from_security_master(direction, max_lot_cost, under_security_id, lot_size, index_name, today_str)

        oc_data = oc_resp.get("data", {}).get("data", {})
        spot = float(oc_data.get("last_price", 0.0))
        oc_map = oc_data.get("oc", {})
        if not spot or not oc_map:
            return None

        opt_key = "ce" if direction == "LONG" else "pe"
        candidates = []

        for strike_str, sides in oc_map.items():
            try:
                strike = float(strike_str)
            except ValueError:
                continue
            leg = sides.get(opt_key)
            if not leg:
                continue

            ltp = float(leg.get("last_price", 0.0))
            bid = float(leg.get("top_bid_price", 0.0))
            ask = float(leg.get("top_ask_price", 0.0))
            sec_id = str(leg.get("security_id", ""))
            oi = int(leg.get("oi", 0))
            vol = int(leg.get("volume", 0))
            greeks = leg.get("greeks", {})
            delta = abs(float(greeks.get("delta", 0.0)))
            theta = float(greeks.get("theta", 0.0))
            iv = float(leg.get("implied_volatility", 0.0))

            if ltp <= 12.0 or not sec_id or vol < 10000:
                continue

            try:
                contract_lot = broker_integer(leg.get("lot_size", lot_size))
            except ValueError:
                continue
            lot_cost = ltp * contract_lot
            if contract_lot <= 0 or lot_cost > max_lot_cost:
                continue

            # Delta sweet spot: 0.35 to 0.60 (avoids rapid OTM theta bleed while staying affordable)
            if not (0.30 <= delta <= 0.65):
                continue

            spread_pct = ((ask - bid) / ltp * 100.0) if (ask > 0 and bid > 0 and ltp > 0) else 0.5
            if spread_pct > 2.0:  # Reject illiquid wide-spread strikes
                continue

            # Score highest delta-to-theta ratio + liquidity
            score = (delta * 100.0) - abs(theta) * 0.5 - spread_pct * 5.0
            candidates.append({
                "symbol": f"{index_name} {target_expiry} {int(strike)} {opt_key.upper()}",
                "security_id": sec_id,
                "exchange_segment": "NSE_FNO",
                "instrument_type": "OPTIDX",
                "strike": strike,
                "option_type": opt_key.upper(),
                "expiry": target_expiry,
                "ltp": ltp,
                "bid": bid,
                "ask": ask,
                "lot_size": contract_lot,
                "tick_size": leg.get("tick_size"),
                "lot_cost": round(lot_cost, 2),
                "delta": round(delta, 3),
                "theta": round(theta, 2),
                "iv": round(iv, 2),
                "oi": oi,
                "score": round(score, 2),
            })

        if not candidates:
            return None
        candidates.sort(key=lambda x: x["score"], reverse=True)
        return candidates[0]

    def emergency_flatten_all(self, max_retries: int = 3, *, record_unattributed=None) -> FlattenResult:
        if not (self._policy.trade or self._policy.flatten):
            raise RuntimeError("Emergency flatten requires an authorized trading or flatten role.")
        try:
            return _exit_coordinator(self).flatten(max_retries, record_unattributed=record_unattributed)
        except Exception:
            logger.exception("Exit ledger unavailable; recovery requires operator attention")
            return FlattenResult("Flatten INCOMPLETE: exit ledger unavailable")

    def place_protective_sl_order(self, security_id: str, exchange_segment: str,
                                  transaction_type: str, quantity: int,
                                  trigger_price: float, product_type: str = "INTRADAY") -> Dict:
        key = (str(security_id), exchange_segment, product_type)
        if not self._policy.trade:
            return {"placed": None, "rejected": False, "filled_qty": 0, "status": "UNKNOWN"}
        try:
            tick = _get_tick_size(security_id, exchange_segment)
            return _exit_coordinator(self).protect(
                key, transaction_type, quantity, stop_prices(trigger_price, tick, transaction_type))
        except Exception:
            logger.exception("Protective order could not be verified")
            return {"placed": None, "rejected": False, "filled_qty": 0, "status": "UNKNOWN"}


def compute_supertrend(df: pd.DataFrame, period: int = 10, multiplier: float = 2.0, *, tr=None) -> Tuple[pd.Series, pd.Series]:
    """
    Compute Supertrend (period=10, multiplier=2.0) for fast 3-minute scalping.
    Returns (supertrend_line, supertrend_dir) where dir is +1 (Bullish/Green) or -1 (Bearish/Red).
    """
    pd_mod = _pd()
    np_mod = _np()
    hl2 = (df["high"] + df["low"]) / 2.0
    if tr is None:
        prev_close = df["close"].shift(1)
        high_low = df["high"] - df["low"]
        high_close = (df["high"] - prev_close).abs()
        low_close = (df["low"] - prev_close).abs()
        tr = np_mod.maximum(high_low, np_mod.maximum(high_close.fillna(0.0), low_close.fillna(0.0)))
    atr = tr.ewm(alpha=1.0 / period, adjust=False).mean().bfill()

    upperband = (hl2 + multiplier * atr).values.copy()
    lowerband = (hl2 - multiplier * atr).values.copy()
    close = df["close"].values
    n = len(df)
    st_dir = np_mod.ones(n, dtype=int)
    st_line = np_mod.zeros(n, dtype=float)
    st_line[0] = lowerband[0]

    for i in range(1, n):
        if close[i - 1] > lowerband[i - 1]:
            lowerband[i] = max(lowerband[i], lowerband[i - 1])
        if close[i - 1] < upperband[i - 1]:
            upperband[i] = min(upperband[i], upperband[i - 1])

        if close[i] > upperband[i - 1]:
            st_dir[i] = 1
        elif close[i] < lowerband[i - 1]:
            st_dir[i] = -1
        else:
            st_dir[i] = st_dir[i - 1]
            if st_dir[i] == 1 and lowerband[i] < lowerband[i - 1]:
                lowerband[i] = lowerband[i - 1]
            if st_dir[i] == -1 and upperband[i] > upperband[i - 1]:
                upperband[i] = upperband[i - 1]

        st_line[i] = lowerband[i] if st_dir[i] == 1 else upperband[i]

    return pd_mod.Series(st_line, index=df.index), pd_mod.Series(st_dir, index=df.index)


def compute_indicators(df: pd.DataFrame) -> pd.DataFrame:
    if df.empty or len(df) < 25:
        return df
    pd_mod = _pd()
    np_mod = _np()
    df = df.copy()
    df["ema9"] = df["close"].ewm(span=9, adjust=False).mean()
    df["ema21"] = df["close"].ewm(span=21, adjust=False).mean()

    # MACD (12, 26, 9) + Histogram
    ema12 = df["close"].ewm(span=12, adjust=False).mean()
    ema26 = df["close"].ewm(span=26, adjust=False).mean()
    df["macd"] = ema12 - ema26
    df["macd_sig"] = df["macd"].ewm(span=9, adjust=False).mean()
    df["macd_hist"] = df["macd"] - df["macd_sig"]

    # Intraday VWAP (reset per day)
    df["date"] = df.index.date
    df["typ_vol"] = ((df["high"] + df["low"] + df["close"]) / 3.0) * df["volume"]
    df["cum_vol"] = df.groupby("date")["volume"].cumsum().replace(0, np_mod.nan)
    df["cum_typ_vol"] = df.groupby("date")["typ_vol"].cumsum()
    df["vwap"] = df["cum_typ_vol"] / df["cum_vol"]
    df["vwap"] = df["vwap"].fillna(df["close"])

    # RSI (14)
    delta = df["close"].diff()
    gain = delta.clip(lower=0).ewm(alpha=1/14, adjust=False).mean()
    loss = (-delta.clip(upper=0)).ewm(alpha=1/14, adjust=False).mean()
    rs = gain / loss.replace(0, np_mod.nan)
    df["rsi"] = 100.0 - (100.0 / (1.0 + rs))
    df["rsi"] = df["rsi"].fillna(50.0)

    # ATR (14) — single True Range computation shared with ADX and Supertrend
    prev_close = df["close"].shift(1)
    high_low = df["high"] - df["low"]
    high_close = (df["high"] - prev_close).abs()
    low_close = (df["low"] - prev_close).abs()
    tr = np_mod.maximum(high_low, np_mod.maximum(high_close.fillna(0.0), low_close.fillna(0.0)))
    df["atr"] = tr.rolling(14).mean().bfill()

    # ── Phase 1 (1.2): ADX(14) — market regime filter ──
    # +DM / -DM
    up_move = df["high"].diff()
    down_move = -df["low"].diff()
    plus_dm = np_mod.where((up_move > down_move) & (up_move > 0), up_move, 0.0)
    minus_dm = np_mod.where((down_move > up_move) & (down_move > 0), down_move, 0.0)
    # Smooth with Wilder's EMA (alpha = 1/14)
    atr14 = tr.ewm(alpha=1/14, adjust=False).mean()
    plus_di = 100.0 * pd_mod.Series(plus_dm, index=df.index).ewm(alpha=1/14, adjust=False).mean() / atr14.replace(0, np_mod.nan)
    minus_di = 100.0 * pd_mod.Series(minus_dm, index=df.index).ewm(alpha=1/14, adjust=False).mean() / atr14.replace(0, np_mod.nan)
    dx = (100.0 * (plus_di - minus_di).abs() / (plus_di + minus_di).replace(0, np_mod.nan)).fillna(0.0)
    df["adx"] = dx.ewm(alpha=1/14, adjust=False).mean().fillna(0.0)
    df["regime"] = np_mod.where(df["adx"] >= 20.0, "TRENDING", "CHOPPY")

    # Supertrend (10, 2.0)
    st_line, st_dir = compute_supertrend(df, period=10, multiplier=2.0, tr=tr)
    df["supertrend"] = st_line
    df["st_dir"] = st_dir

    # Volume Spike ratio vs 20-bar average
    vol_ma = df["volume"].rolling(20).mean().replace(0, np_mod.nan)
    df["rel_vol"] = (df["volume"] / vol_ma).fillna(1.0)

    return df


def evaluate_index_signal(df: pd.DataFrame) -> Dict:
    """
    Fast-Strike 3-Minute Multi-Indicator Scalping Engine on Nifty 50:
    1) Setup 1 (ORB_IGNITE, 09:20-10:35 IST): Breakout of first 6-min Opening Range High/Low
       confirmed by Supertrend(10,2) + VWAP + RSI(>54 or <46).
    2) Setup 2 (ST_FLIP_CONTINUATION): Supertrend(10,2) flip or pullback continuation where
       Supertrend is aligned, EMA9 > EMA21 (or <), Close > VWAP (or <), and MACD Hist is rising/falling.
    3) Setup 3 (EMA_MOMENTUM_BURST): Strong 3-min momentum candle breaking prev high/low with
       EMA9 + VWAP + Supertrend alignment and RSI in power zone (55-76 for LONG, 24-45 for SHORT).
    """
    if df.empty or len(df) < 25:
        return {"signal": "NONE", "reason": "Insufficient candles"}

    df = compute_indicators(df)
    curr = df.iloc[-1]
    prev = df.iloc[-2]

    close = float(curr["close"])
    ema9 = float(curr["ema9"])
    ema21 = float(curr["ema21"])
    vwap = float(curr["vwap"])
    rsi = float(curr["rsi"])
    atr = float(curr["atr"])
    st_dir = int(curr["st_dir"])
    prev_st_dir = int(prev["st_dir"])
    st_val = float(curr["supertrend"])
    macd_hist = float(curr["macd_hist"])
    prev_macd_hist = float(prev["macd_hist"])
    adx = float(curr.get("adx", 0.0))
    regime = str(curr.get("regime", "TRENDING"))

    # ── Phase 1 (1.2): Regime filter — skip entries in choppy markets ──
    # ADX < 20 means no clear trend → EMA crossover signals whipsaw.
    # Log the regime so Telegram probe can track how often we sit out.
    if regime == "CHOPPY":
        return {
            "signal": "NONE",
            "reason": f"[REGIME_FILTER] ADX={adx:.1f} < 20 → CHOPPY, no entry",
            "adx": round(adx, 1),
            "regime": regime,
        }

    # Compute today's Opening Range (first 2 bars of 3-min = 09:15 to 09:21 IST)
    today_date = df.index[-1].date()
    today_mask = (df["date"] == today_date) if "date" in df.columns else (df.index.date == today_date)
    today_bars = df[today_mask]
    orb_high, orb_low = None, None
    today_open = float(today_bars.iloc[0]["open"]) if not today_bars.empty else close
    if len(today_bars) >= 3:
        orb_slice = today_bars.iloc[:2]
        orb_high = float(orb_slice["high"].max())
        orb_low = float(orb_slice["low"].min())

    hhmm = df.index[-1].strftime("%H:%M")
    st_label = "GREEN" if st_dir == 1 else "RED"

    # GAP-DISTORTION SHIELD:
    # Before 10:15 IST, EMA9/EMA21/Supertrend are heavily distorted by yesterday's closing bars if the market gaps.
    # Rule: Never trigger a LONG unless Spot > Today's ORB High (or > Today's Open + 2 consecutive higher closes).
    # Rule: Never trigger a SHORT unless Spot < Today's ORB Low AND current 3m bar makes a lower low & lower high than prev bar.
    intraday_bull_ok = True
    intraday_bear_ok = True
    if orb_high and orb_low and hhmm <= "10:30":
        intraday_bull_ok = (close > orb_high) and (close > today_open) and (close > prev["close"])
        intraday_bear_ok = (close < orb_low) and (close < today_open) and (close < prev["low"]) and (curr["high"] <= prev["high"])

    # --- Setup 1: Morning Opening Range Breakout (09:20 - 10:35 IST) ---
    if orb_high and orb_low and (ORB_WINDOW_START <= hhmm <= ORB_WINDOW_END):
        if st_dir == 1 and intraday_bull_ok and prev["close"] <= orb_high * 1.0008 and close > ema9 and 54.0 <= rsi <= ENTRY_RSI_CEILING_LONG:
            return {
                "signal": "LONG",
                "setup": "ORB_IGNITE",
                "confidence": 88.0,
                "spot": round(close, 2),
                "ema9": round(ema9, 2),
                "ema21": round(ema21, 2),
                "vwap": round(vwap, 2),
                "supertrend": round(st_val, 2),
                "st_dir": st_label,
                "rsi": round(rsi, 1),
                "atr": round(atr, 2),
                "reason": f"[ORB_IGNITE LONG] 3m Close {close:.1f} broke ORB High {orb_high:.1f} | ST(10,2)={st_label} ({st_val:.1f}) | RSI={rsi:.1f}",
            }
        if st_dir == -1 and intraday_bear_ok and prev["close"] >= orb_low * 0.9992 and close < ema9 and ENTRY_RSI_FLOOR_SHORT <= rsi <= 46.0:
            return {
                "signal": "SHORT",
                "setup": "ORB_IGNITE",
                "confidence": 88.0,
                "spot": round(close, 2),
                "ema9": round(ema9, 2),
                "ema21": round(ema21, 2),
                "vwap": round(vwap, 2),
                "supertrend": round(st_val, 2),
                "st_dir": st_label,
                "rsi": round(rsi, 1),
                "atr": round(atr, 2),
                "reason": f"[ORB_IGNITE SHORT] 3m Close {close:.1f} broke ORB Low {orb_low:.1f} | ST(10,2)={st_label} ({st_val:.1f}) | RSI={rsi:.1f}",
            }

    # --- Setup 2: Supertrend (10,2) Fresh Flip + EMA9/VWAP Confirmation ---
    if st_dir == 1 and prev_st_dir == -1 and intraday_bull_ok and close > ema9 and close >= vwap and 53.0 <= rsi <= ENTRY_RSI_CEILING_LONG:
        return {
            "signal": "LONG",
            "setup": "SUPERTREND_FLIP",
            "confidence": 85.0,
            "spot": round(close, 2),
            "ema9": round(ema9, 2),
            "ema21": round(ema21, 2),
            "vwap": round(vwap, 2),
            "supertrend": round(st_val, 2),
            "st_dir": st_label,
            "rsi": round(rsi, 1),
            "atr": round(atr, 2),
            "reason": f"[SUPERTREND_FLIP LONG] 3m ST(10,2) flipped GREEN @ {close:.1f} (> EMA9 {ema9:.1f}, RSI {rsi:.1f})",
        }
    if st_dir == -1 and prev_st_dir == 1 and intraday_bear_ok and close < ema9 and close <= vwap and ENTRY_RSI_FLOOR_SHORT <= rsi <= 47.0:
        return {
            "signal": "SHORT",
            "setup": "SUPERTREND_FLIP",
            "confidence": 85.0,
            "spot": round(close, 2),
            "ema9": round(ema9, 2),
            "ema21": round(ema21, 2),
            "vwap": round(vwap, 2),
            "supertrend": round(st_val, 2),
            "st_dir": st_label,
            "rsi": round(rsi, 1),
            "atr": round(atr, 2),
            "reason": f"[SUPERTREND_FLIP SHORT] 3m ST(10,2) flipped RED @ {close:.1f} (< EMA9 {ema9:.1f}, RSI {rsi:.1f})",
        }

    # --- Setup 3: Triple-Lock Momentum Scalp (Supertrend + EMA9/21 + VWAP + MACD/Breakout + Gap & Exhaustion Shield) ---
    # Anti-Exhaustion & Anti-Chop Rules (Day 3 Audit):
    # - Do NOT enter LONG if 3m RSI > ENTRY_RSI_CEILING_LONG or MACD_Hist <= 0 or EMA21 is flat/falling.
    # - Do NOT enter SHORT if 3m RSI < ENTRY_RSI_FLOOR_SHORT or MACD_Hist >= 0 or EMA21 is flat/rising.
    ema21_slope_pts = float(curr["ema21"]) - float(df.iloc[-4]["ema21"]) if len(df) >= 4 else 0.0
    # ATR-normalised so the threshold means the same on NIFTY / BANKNIFTY / MIDCPNIFTY
    ema21_slope = ema21_slope_pts / atr if atr > 0 else 0.0

    bull_align = (
        (st_dir == 1)
        and intraday_bull_ok
        and (close > ema9 > ema21)
        and (close > vwap)
        and (55.0 <= rsi <= ENTRY_RSI_CEILING_LONG)
        and (macd_hist > 0.0)
        and (ema21_slope >= EMA21_SLOPE_ATR_MIN)
    )
    bull_spark = (close > prev["high"]) and (macd_hist > prev_macd_hist)

    bear_align = (
        (st_dir == -1)
        and intraday_bear_ok
        and (close < ema9 < ema21)
        and (close < vwap)
        and (SETUP3_RSI_FLOOR_SHORT <= rsi <= 44.0)
        and (macd_hist < 0.0)
        and (ema21_slope <= -EMA21_SLOPE_ATR_MIN)
    )
    bear_spark = (close < prev["low"]) and (macd_hist < prev_macd_hist)

    if bull_align and bull_spark:
        return {
            "signal": "LONG",
            "setup": "FAST_STRIKE_TREND",
            "confidence": round(min(92.0, 68.0 + (rsi - 55.0)), 1),
            "spot": round(close, 2),
            "ema9": round(ema9, 2),
            "ema21": round(ema21, 2),
            "vwap": round(vwap, 2),
            "supertrend": round(st_val, 2),
            "st_dir": st_label,
            "rsi": round(rsi, 1),
            "atr": round(atr, 2),
            "reason": f"[FAST_STRIKE LONG] 3m Close {close:.1f} > EMA9 {ema9:.1f} > EMA21 {ema21:.1f} | ST={st_label} | RSI={rsi:.1f} | MACD_H={macd_hist:+.1f}",
        }
    elif bear_align and bear_spark:
        return {
            "signal": "SHORT",
            "setup": "FAST_STRIKE_TREND",
            "confidence": round(min(92.0, 68.0 + (45.0 - rsi)), 1),
            "spot": round(close, 2),
            "ema9": round(ema9, 2),
            "ema21": round(ema21, 2),
            "vwap": round(vwap, 2),
            "supertrend": round(st_val, 2),
            "st_dir": st_label,
            "rsi": round(rsi, 1),
            "atr": round(atr, 2),
            "reason": f"[FAST_STRIKE SHORT] 3m Close {close:.1f} < EMA9 {ema9:.1f} < EMA21 {ema21:.1f} | ST={st_label} | RSI={rsi:.1f} | MACD_H={macd_hist:+.1f}",
        }

    return {
        "signal": "NONE",
        "setup": "NONE",
        "confidence": 0.0,
        "spot": round(close, 2),
        "ema9": round(ema9, 2),
        "ema21": round(ema21, 2),
        "vwap": round(vwap, 2),
        "supertrend": round(st_val, 2),
        "st_dir": st_label,
        "rsi": round(rsi, 1),
        "atr": round(atr, 2),
        "reason": f"No 3m setup (Spot {close:.1f}, ST={st_label}@{st_val:.1f}, EMA9={ema9:.1f}, EMA21={ema21:.1f}, RSI={rsi:.1f}, MACD_H={macd_hist:+.1f})",
    }


def option_session_frame(df_opt: pd.DataFrame) -> pd.DataFrame:
    """Current-session bars only, with EMA9/VWAP/Supertrend computed on those bars alone
    (no overnight-gap contamination). Returns empty frame if too few session bars."""
    pd_mod = _pd()
    np_mod = _np()
    if df_opt is None or df_opt.empty:
        return pd_mod.DataFrame()
    last_day = df_opt.index[-1].date()
    sess = df_opt[df_opt.index.date == last_day].copy()
    if len(sess) < MIN_OPT_SESSION_BARS:
        return sess.iloc[0:0]
    sess["ema9"] = sess["close"].ewm(span=9, adjust=False).mean()
    typ_vol = ((sess["high"] + sess["low"] + sess["close"]) / 3.0) * sess["volume"]
    cum_vol = sess["volume"].cumsum().replace(0, np_mod.nan)
    sess["vwap"] = (typ_vol.cumsum() / cum_vol).fillna(sess["close"])
    st_line, st_dir = compute_supertrend(sess, period=10, multiplier=2.0)
    sess["supertrend"] = st_line
    sess["st_dir"] = st_dir
    return sess


def verify_option_chart_momentum(client: SurvivorDhanClient, security_id: str) -> Tuple[bool, str]:
    """
    Verify on the Option Contract's OWN 3-minute chart that:
    1) The option chart actually has >= MIN_OPT_SESSION_BARS of today's session history (NEVER blindly allow insufficient bars!).
    2) The option itself has positive momentum (`LTP >= EMA9` and `LTP >= VWAP` or `Supertrend == GREEN`).
    3) Anti-Spike Overextension Cap (Day 3 Audit): `LTP <= EMA9 * 1.15` (rejects buying an option stretched >15%
       above its 3m EMA9 at the climax of a 5-candle spike right before a 1-min pullback wick).
    """
    # 1-day lookback (days_back=1) avoids from_date==to_date edge cases on Dhan while still cutting
    # the prior 4-day payload; option_session_frame filters down to today's session bars.
    df_opt = client.fetch_candles(security_id, exchange_segment="NSE_FNO", instrument_type="OPTIDX", days_back=1, resample_tf="3min", require_current=True)
    df_opt = option_session_frame(df_opt)
    if df_opt.empty:
        return False, f"OptChart Insufficient Session Bars (< {MIN_OPT_SESSION_BARS} today) — refusing blind entry"
    curr = df_opt.iloc[-1]
    c = float(curr["close"])
    e9 = float(curr["ema9"])
    vwap = float(curr["vwap"])
    st_dir = int(curr["st_dir"])
    if e9 > 0 and c > e9 * 1.15:
        stretch_pct = (c / e9 - 1.0) * 100.0
        return False, f"OptChart Overextended +{stretch_pct:.1f}% above EMA9 ({c:.1f} vs EMA9 {e9:.1f}) — skipping spike top"
    if c >= e9 * 0.992 and (c >= vwap * 0.99 or st_dir == 1):
        return True, f"OptChart OK (LTP {c:.1f}, EMA9 {e9:.1f}, VWAP {vwap:.1f})"
    return False, f"OptChart Weak (LTP {c:.1f} < EMA9 {e9:.1f} & VWAP {vwap:.1f})"


def scan_equity_candidates(client: SurvivorDhanClient) -> Optional[Dict]:
    """
    Scan curated liquid NSE stocks using Dhan 3-min intraday candles for Supertrend(10,2) + EMA9/21 + VWAP + RVol spike.
    """
    items = list(LIQUID_EQUITY_UNIVERSE.items())
    if not items:
        return None

    def _scan_one(sym_sec):
        sym, sec_id = sym_sec
        try:
            _PARALLEL_FETCH_LIMITER.acquire()
            df = client.fetch_candles(sec_id, exchange_segment="NSE_EQ", instrument_type="EQUITY", days_back=4, resample_tf="3min", require_current=True)
            if df.empty or len(df) < 25:
                return None
            # Cheap price gate before running full indicator suite
            if float(df.iloc[-1]["close"]) <= 40:
                return None
            df = compute_indicators(df)
            curr = df.iloc[-1]
            prev = df.iloc[-2]

            close = float(curr["close"])
            ema9 = float(curr["ema9"])
            ema21 = float(curr["ema21"])
            vwap = float(curr["vwap"])
            rsi = float(curr["rsi"])
            atr = float(curr["atr"])
            rel_vol = float(curr["rel_vol"])
            st_dir = int(curr["st_dir"])

            if atr <= 0 or close <= 40:
                return None

            regime = str(curr.get("regime", "TRENDING"))
            if regime == "CHOPPY":
                return None

            # Long 3-min Supertrend + EMA + Volume Burst
            if st_dir == 1 and close > ema9 > ema21 and close > vwap and 57.0 <= rsi <= 76.0 and rel_vol >= 1.25 and close >= prev["high"]:
                score = (rel_vol * 20.0) + (rsi - 50.0)
                return {
                    "symbol": sym,
                    "security_id": sec_id,
                    "exchange_segment": "NSE_EQ",
                    "instrument_type": "EQUITY",
                    "regime": regime,
                    "direction": "LONG",
                    "ltp": round(close, 2),
                    "atr": round(atr, 2),
                    "rsi": round(rsi, 1),
                    "rel_vol": round(rel_vol, 2),
                    "score": round(score, 2),
                    "reason": f"{sym} 3m LONG (ST=GREEN, LTP {close:.2f} > VWAP {vwap:.2f}, RVol {rel_vol:.1f}x, RSI {rsi:.1f})",
                }

            # Short 3-min Supertrend + EMA + Volume Breakdown
            if st_dir == -1 and close < ema9 < ema21 and close < vwap and 24.0 <= rsi <= 43.0 and rel_vol >= 1.25 and close <= prev["low"]:
                score = (rel_vol * 20.0) + (50.0 - rsi)
                return {
                    "symbol": sym,
                    "security_id": sec_id,
                    "exchange_segment": "NSE_EQ",
                    "instrument_type": "EQUITY",
                    "regime": regime,
                    "direction": "SHORT",
                    "ltp": round(close, 2),
                    "atr": round(atr, 2),
                    "rsi": round(rsi, 1),
                    "rel_vol": round(rel_vol, 2),
                    "score": round(score, 2),
                    "reason": f"{sym} 3m SHORT (ST=RED, LTP {close:.2f} < VWAP {vwap:.2f}, RVol {rel_vol:.1f}x, RSI {rsi:.1f})",
                }
        except Exception as e:
            logger.warning("Equity scan failed for %s (%s): %s: %s", sym, sec_id, type(e).__name__, e)
        return None

    workers = min(4, len(items))
    if workers <= 1:
        results = [_scan_one(item) for item in items]
    else:
        with ThreadPoolExecutor(max_workers=workers) as pool:
            results = list(pool.map(_scan_one, items))

    best = None
    for cand in results:
        if cand is not None and (best is None or cand["score"] > best["score"]):
            best = cand
    return best


# ─── Risk Sizing & Survival Tiers ──────────────────────────────────────────

def get_survival_tier(net_equity: float) -> Dict:
    """
    Dynamic position sizing & weapon selection based on current life force (distance above ₹3,300 death floor).
    """
    life_remaining = max(0.0, net_equity - DEATH_FLOOR)
    life_pct = round((life_remaining / (SEED_CAPITAL - DEATH_FLOOR)) * 100.0, 1)

    if net_equity <= DEATH_FLOOR:
        return {
            "tier": "DEAD",
            "life_pct": 0.0,
            "risk_per_trade_inr": 0.0,
            "daily_max_loss_inr": 0.0,
            "allowed_weapons": [],
        }
    elif net_equity < 8000.0:
        # Critical Survival Mode: Options lots are too chunky/risky; use 5x Intraday Equities only
        risk_inr = max(120.0, round(life_remaining * 0.08, 2))
        return {
            "tier": "CRITICAL_SURVIVAL (Equities Only)",
            "life_pct": life_pct,
            "risk_per_trade_inr": risk_inr,
            "daily_max_loss_inr": round(risk_inr * 2.0, 2),
            "allowed_weapons": ["EQUITY_5X"],
        }
    elif net_equity < 18000.0:
        # Wounded Predator: Moderate Options (<=40% equity cost) + 5x Equities
        risk_inr = round(net_equity * 0.025, 2)
        return {
            "tier": "WOUNDED_PREDATOR (Options + 5x Equities)",
            "life_pct": life_pct,
            "risk_per_trade_inr": risk_inr,
            "daily_max_loss_inr": round(net_equity * 0.045, 2),
            "allowed_weapons": ["OPTIONS", "EQUITY_5X"],
        }
    else:
        # Apex Predator (>= ₹18,000): Full Smart Combo with Strict 2.5% per-trade / 4.5% daily loss cap
        risk_inr = round(net_equity * 0.025, 2)  # ~₹660 risk per trade at ₹26,440 (max ~10 pts on Nifty lot)
        return {
            "tier": "APEX_PREDATOR (Full Smart Combo)",
            "life_pct": life_pct,
            "risk_per_trade_inr": risk_inr,
            "daily_max_loss_inr": round(net_equity * 0.045, 2),  # ~₹1,190 max daily drawdown (2 consecutive losses = halt)
            "allowed_weapons": ["OPTIONS", "EQUITY_5X"],
        }


# ─── Seppuku / Permanent Coma Protocol (Option 2) ──────────────────────────

def trigger_permanent_coma(client: SurvivorDhanClient, state: Dict, net_equity: float, reason: str) -> tuple[str, int]:
    """
    Option 2 Mortality Protocol:
    1. Immediately flatten all open positions and cancel all pending orders.
    2. Permanently lock `survivor_state.json` to `status = "DEAD_COMA"`.
    3. Generate `survivor_obituary.md` post-mortem report.
    4. Emit `[SURVIVOR_SEPUKU_TRIGGERED]` so the parent Hermes agent deletes all scheduled cronjobs.
    """
    logger.critical(f"💀 DEATH FLOOR BREACHED! Net Equity ₹{net_equity:,.2f} <= ₹{DEATH_FLOOR:,.2f}. Executing Permanent Coma...")
    state["status"] = "DEAD_COMA"
    state["current_equity"] = net_equity
    state["death_timestamp"] = datetime.now(IST).isoformat()
    state["death_reason"] = reason
    _begin_emergency(state, "MORTALITY_EXIT")
    exit_status = _run_emergency(client, state)

    journal = load_journal()
    obituary_lines = [
        "# 🪦 SURVIVOR BOT — OFFICIAL DEATH CERTIFICATE & POST-MORTEM",
        "",
        f"- **Time of Death (IST):** `{state['death_timestamp']}`",
        f"- **Final Status:** `DEAD_COMA` (Option 2 — Permanent Coma Engaged)",
        f"- **Seed Capital:** ₹{SEED_CAPITAL:,.2f}",
        f"- **Death Floor (89% Drawdown):** ₹{DEATH_FLOOR:,.2f}",
        f"- **Final Net Liquidation Value:** ₹{net_equity:,.2f}",
        f"- **Peak Equity Achieved:** ₹{state.get('peak_equity', SEED_CAPITAL):,.2f}",
        f"- **Cause of Death:** {reason}",
        "",
        "## Emergency Liquidation Actions",
    ]
    obituary_lines.append("- Emergency liquidation remains pending."
                          if exit_status else "- Broker confirmed liquidation.")

    obituary_lines.extend([
        "",
        "## Lifetime Combat Record",
        f"- **Total Trades Executed:** {state.get('total_trades', 0)}",
        f"- **Wins / Losses:** {state.get('wins', 0)}W / {state.get('losses', 0)}L",
        f"- **Cumulative Realized P&L:** ₹{state.get('realized_pnl_total', 0.0):,.2f}",
        "",
        "## Last 10 Trades Before Death",
    ])
    if journal:
        for t in journal[-10:]:
            obituary_lines.append(
                f"- **#{t.get('trade_no')}** `{t.get('symbol')}` ({t.get('weapon')}) | "
                f"Entry: ₹{t.get('entry_price')} -> Exit: ₹{t.get('exit_price', 'OPEN')} | "
                f"Net P&L: ₹{t.get('net_pnl', 0.0):,.2f} ({t.get('exit_reason', 'N/A')})"
            )
    else:
        obituary_lines.append("- No trades recorded in journal.")

    obituary_lines.extend([
        "",
        "---",
        "**[SURVIVOR_SEPUKU_TRIGGERED]**",
        "All autonomous trading is permanently locked (`status: DEAD_COMA`).",
    ])

    obituary_text = "\n".join(obituary_lines)
    with open(OBITUARY_FILE, "w", encoding="utf-8") as f:
        f.write(obituary_text)

    return obituary_text, exit_status


# ─── Main Execution Modes ──────────────────────────────────────────────────

def cmd_status(live_Orders: bool = False, *, policy: Optional[RolePolicy] = None) -> None:
    state = load_state(read_only=True)
    if outage := state.get("quote_outage"):
        print(f"QUOTE_UNAVAILABLE: {outage['exchange_segment']}:{outage['security_id']} "
              f"pending since {outage['started_at']}")
    if state["status"] == "DEAD_COMA":
        print("🪦 SURVIVOR BOT IS IN PERMANENT COMA (DEAD_COMA).")
        print(f"Died at: {state.get('death_timestamp')} | Reason: {state.get('death_reason')}")
        return

    try:
        client = SurvivorDhanClient(policy=policy)
    except CachedTokenUnavailable as exc:
        print(f"🚨 STATUS UNAVAILABLE — {exc}")
        return
    net_liq, avail, utilized, open_pos = client.get_live_equity_and_positions()

    if state["mortality_armed"] and net_liq <= DEATH_FLOOR:
        print(f"⚠️ Death floor breached: equity ₹{net_liq:,.2f} (floor ₹{DEATH_FLOOR:,.2f}).")
        return

    tier_info = get_survival_tier(net_liq if state["mortality_armed"] else SEED_CAPITAL)

    # Also test live 3-min signal across ALL indices + nearest option candidate per index
    index_scan_lines = []
    best_sig = None
    best_sig_info = None
    for name, cfg in INDEX_UNIVERSE.items():
        try:
            sid = cfg["security_id"]
            df = client.fetch_candles(sid, exchange_segment="IDX_I", instrument_type="INDEX", days_back=5, resample_tf="3min", require_current=True)
            sig = evaluate_index_signal(df)
            if sig.get("signal") in ("LONG", "SHORT"):
                pruned = (name in DISABLED_INDICES) or (sig.get("setup") in DISABLED_SETUPS)
                tag = " [PRUNED]" if pruned else ""
                index_scan_lines.append(f"  • {name}: {sig['reason']}{tag}")
                if not pruned and (best_sig is None or sig.get("confidence", 0.0) > best_sig.get("confidence", 0.0)):
                    best_sig = sig
                    best_sig_info = (name, cfg)
            else:
                index_scan_lines.append(f"  • {name}: No setup (Spot {sig.get('spot', 0):.1f}, RSI {sig.get('rsi', 0):.1f})")
        except Exception as e:
            index_scan_lines.append(f"  • {name}: scan error ({str(e)[:40]})")

    opt_cand = None
    if best_sig and best_sig_info:
        name, cfg = best_sig_info
        opt_cand = client.get_nearest_nifty_option(
            direction=best_sig["signal"],
            max_lot_cost=max(12000.0, net_liq * 0.45),
            under_security_id=int(cfg["security_id"]),
            lot_size=int(cfg["lot_size"]),
            index_name=cfg["symbol_prefix"],
        )

    print("=" * 68)
    print("🧬 DHAN SURVIVOR ORGANISM — VITAL SIGNS (FAST-STRIKE v5 Multi-Index)")
    print("=" * 68)
    print(f"Status             : {state['status']} (Mortality Armed: {state['mortality_armed']})")
    print(f"Live Account Equity: ₹{net_liq:,.2f} (Available: ₹{avail:,.2f} | Utilized: ₹{utilized:,.2f})")
    print(f"Seed Capital Target: ₹{SEED_CAPITAL:,.2f}")
    print(f"Death Floor (-89%) : ₹{DEATH_FLOOR:,.2f} (Permanent Coma Trigger)")
    if state["mortality_armed"]:
        print(f"Life Remaining     : ₹{max(0.0, net_liq - DEATH_FLOOR):,.2f} ({tier_info['life_pct']}%)")
    else:
        print(f"Arming Condition   : Waiting for deposit (Current ₹{net_liq:,.2f} -> Auto-arms at >= ₹{ARMING_THRESHOLD:,.0f})")
    print(f"Combat Tier        : {tier_info['tier']}")
    print(f"Risk / Trade       : ₹{tier_info['risk_per_trade_inr']:,.2f} | Daily Max Loss: ₹{tier_info['daily_max_loss_inr']:,.2f}")
    print(f"Open Positions     : {len(open_pos)}")
    print("-" * 68)
    print("Index Scan (3m):")
    for line in index_scan_lines:
        print(line)
    if opt_cand:
        print(f"Top Option Weapon  : {opt_cand['symbol']} (ID: {opt_cand['security_id']}) @ ₹{opt_cand['ltp']} "
              f"[1 Lot = ₹{opt_cand['lot_cost']:,.2f} | Delta={opt_cand['delta']} | Theta={opt_cand['theta']}]")
    print("=" * 68)


def _start_entry(client, state, trade, side, order_type, price):
    if not client._policy.trade or state.get("active_trade"):
        return "pending"
    def market_verified():
        return _entry_market_open(trade) and _get_latest_tick_ltp(
            client, trade["security_id"], trade["exchange_segment"], trade["instrument_type"]
        ) is not None

    if not market_verified():
        print("Entry preflight denied: exchange session, expiry or broker quote unverified.")
        return "denied"
    trade = trade.copy()
    tick = float(trade["tick_size"])
    lot = int(trade["lot_size"])
    if not math.isfinite(tick) or tick <= 0 or lot <= 0:
        return "pending"
    quantity = trade["quantity"] // lot * lot
    if quantity <= 0 or not math.isfinite(price) or not math.isfinite(trade["stop_loss"]):
        return "idle"
    limit = round_tick(price, tick)
    if order_type == "LIMIT" and limit <= 0:
        return "idle"
    trigger = trade.pop("stop_loss")
    workflow = {"trade": trade, "trigger": trigger, "limit": limit}
    denied = False

    def check_before_send():
        nonlocal denied
        denied = not market_verified()
        return not denied

    try:
        coordinator = _exit_coordinator(client)
        coordinator.entry_allowed = check_before_send
        coordinator.enter({
            "security_id": trade["security_id"], "exchange_segment": trade["exchange_segment"],
            "transaction_type": side, "quantity": quantity, "order_type": order_type,
            "product_type": client.dhan.INTRA, "price": workflow["limit"],
        }, workflow=workflow)
    except Exception:
        logger.exception("Entry submission unresolved")
        return "pending"
    if denied:
        print("Entry preflight denied: market evidence changed before submission.")
        return "denied"
    return _resume_entry(client, state)


def _entry_chase(client, coordinator, work, pending, oid, book, exposure):
    trade = work["trade"]
    limit = work["limit"]
    if pending["requested_type"] != "LIMIT" or pending["side"] != "BUY" or not _entry_market_open(trade):
        return False
    security = str(trade["security_id"])
    exchange = trade["exchange_segment"]
    instrument_type = trade["instrument_type"]
    fresh = _get_latest_tick_ltp(client, security, exchange, instrument_type)
    tick = trade["tick_size"]
    cap = round_tick(Decimal(str(limit)) * (1 + Decimal(str(MAX_ENTRY_CHASE_PCT))), tick, floor=True)
    if coordinator.snapshot() != (book, exposure):
        # Reconcile the changed order or exposure before attempting an amendment or cancel.
        return True
    if not fresh or not limit < fresh <= cap:
        return False
    price = min(cap, round_tick(fresh * 1.005, tick))
    if price <= limit:
        return False
    try:
        coordinator.check_entry_allowed()
    except MutationBlocked:
        return False
    client.dhan.modify_order(order_id=oid, order_type=client.dhan.LIMIT, leg_name="NA",
                             quantity=pending["quantity"], price=price, trigger_price=0,
                             disclosed_quantity=0, validity="DAY")
    return True


def _resume_entry(client, state):
    coordinator = _exit_coordinator(client)

    def publish(trade):
        current = state.get("active_trade")
        if current:
            if current.get("entry_cycle") != trade["entry_cycle"]:
                raise ValueError("Entry recovery conflicts with active trade")
        updated = state.copy()
        updated["active_trade"] = {**(current or {}), **trade}
        if updated["active_trade"] == current:
            return
        day = datetime.now(IST).date().isoformat()
        if not current and trade["entry_time"][:10] == day:
            updated["daily_trades_count"] = updated.get("daily_trades_count", 0) + 1
        _save_state_update(state, updated)

    try:
        return recover_entry(
            coordinator, publish,
            lambda work, pending, oid, book, exposure: _entry_chase(
                client, coordinator, work, pending, oid, book, exposure),
            polls=ENTRY_SETTLE_TRIES, interval=ENTRY_SETTLE_POLL_S,
            allow_protection=lambda: (
                datetime.now(IST).strftime("%H:%M") < "15:10"
                and state["status"] != "DEAD_COMA" and not state.get("daily_halted")
            ),
        )
    except Exception:
        logger.exception("Entry/protection recovery could not be verified")
        return "pending"


def _entry_tick_result(client, state, outcome, quiet_scan):
    if datetime.now(IST).strftime("%H:%M") >= "15:10":
        return _flatten_trade(client, state, state.get("active_trade"), "EOD_SQUARE_OFF")
    if outcome == "close":
        return _flatten_trade(client, state, state["active_trade"], "UNPROTECTED_POSITION_EXIT")
    if outcome == "ready":
        active = state["active_trade"]
        print(f"Entered {active['quantity']}x {active['symbol']} @ ₹{active['entry_price']} | "
              f"Verified exchange SL ₹{active['stop_loss']} (Order {active['sl_order_id']})")
        return monitor_active_trade_loop(client, state, max_seconds=250, quiet_scan=quiet_scan)
    return int(outcome in ("pending", "denied"))


def _today_entries(journal: list, setup: str = None, direction: str = None, security_id=None) -> list:
    """P9: today's closed journal entries, optionally filtered by setup/direction/security.
    direction matches EITHER instrument direction OR underlying_direction (options carry both)."""
    today_str = datetime.now(IST).strftime("%Y-%m-%d")
    out = []
    for t in journal:
        if not str(t.get("entry_time", "")).startswith(today_str):
            continue
        if setup and t.get("setup") != setup:
            continue
        if security_id is not None and str(t.get("security_id")) != str(security_id):
            continue
        if direction and t.get("direction") != direction and t.get("underlying_direction") != direction:
            continue
        out.append(t)
    return out


def _day_peak_net(journal: list) -> float:
    """P9: peak running day-net after each completed trade (best banked point of the day)."""
    cum = 0.0
    peak = 0.0
    for t in _today_entries(journal):
        cum = round(cum + float(t.get("net_pnl", 0.0)), 2)
        peak = max(peak, cum)
    return peak


def _trade_identity(trade):
    fields = ("order_id", "security_id", "exchange_segment", "entry_time", "weapon", "direction")
    if all(trade.get(field) not in (None, "") for field in fields):
        return [str(trade[field]) for field in fields]
    return None


def _closure_amounts(proof):
    """Recover the amounts from the broker executions persisted with the journal row."""
    order_id, _, _, _, weapon, direction = proof["trade"]
    entry = proof["entry"]
    exits = proof["exits"]
    executions = [entry, *exits]
    ids = [item["id"] for item in executions]
    side = "BUY" if weapon == "OPTIONS" or direction == "LONG" else "SELL"
    opposite = "SELL" if side == "BUY" else "BUY"
    if (entry["side"] != side or any(item["side"] != opposite for item in exits)
            or any(item["instrument"] != proof["instrument"] for item in executions)
            or entry["id"] != order_id or len(ids) != len(set(ids)) or not all(ids)
            or any(item["status"] not in TERMINAL or item["status"] == "REJECTED"
                   or broker_integer(item["quantity"]) <= 0 or not math.isfinite(item["price"])
                   or item["price"] <= 0 for item in executions)):
        raise ValueError("Invalid closure executions")
    qty = entry["quantity"]
    if sum(item["quantity"] for item in exits) != qty:
        raise ValueError("Unbalanced closure executions")
    exit_px = sum(item["quantity"] * item["price"] for item in exits) / qty
    entry_px = entry["price"]
    gross = (exit_px - entry_px) * qty
    if weapon != "OPTIONS" and direction == "SHORT":
        gross = -gross
    charges = _actual_charges(proof)
    if charges is None:
        charges = ESTIMATED_ROUNDTRIP_CHARGES
    return qty, entry_px, round(exit_px, 2), round(gross, 2), round(gross - charges, 2)


def _actual_charges(proof):
    charges = [item.get("broker_charge") for item in (proof["entry"], *proof["exits"])]
    if any(charge is None for charge in charges):
        return None
    if any(type(charge) not in (int, float) or not math.isfinite(charge) or charge < 0
           for charge in charges):
        raise ValueError("Invalid broker charge evidence")
    return round(sum(charges), 2)


def _closure_fields(proof):
    qty, entry, exit_price, gross, net = _closure_amounts(proof)
    actual = _actual_charges(proof)
    return dict(quantity=qty, entry_price=entry, exit_price=exit_price, gross_pnl=gross,
                net_pnl=net, pnl_provenance="broker_actual" if actual is not None else "estimated_roundtrip",
                actual_broker_charges=actual, estimated_roundtrip_charges=ESTIMATED_ROUNDTRIP_CHARGES,
                fills_verified=True, reconciled_with_broker=actual is not None, exit_proof=proof)


def _journal_proof(row):
    proof = row.get("exit_proof")
    try:
        identity = _trade_identity(row)
        if (identity is not None and proof["trade"] == identity
                and proof["instrument"] == [identity[1], identity[2], "INTRADAY"]
                and isinstance(proof["epoch"], str) and proof["epoch"]
                and _closure_amounts(proof) == tuple(row[field] for field in
                    ("quantity", "entry_price", "exit_price", "gross_pnl", "net_pnl"))
                and row.get("actual_broker_charges") == _actual_charges(proof)):
            return proof
    except (KeyError, TypeError, ValueError, OverflowError):
        pass
    return None


def _verified_trade_fills(client, ledger, active, *, settle=True, claimed=(), closure=None,
                          known_entries=(), verify_snapshot=True):
    entry_id = str(active["order_id"])
    sec_id = str(active["security_id"])
    exchange = active["exchange_segment"]
    entry_side = active.get("entry_side") or (
        "BUY" if active["weapon"] == "OPTIONS" or active["direction"] == "LONG" else "SELL")
    exit_side = "SELL" if entry_side == "BUY" else "BUY"
    coordinator = _exit_coordinator(client)
    if closure is None:
        closure = coordinator.closure(ledger, settle=settle)
    if closure is None or entry_id in claimed:
        return None
    book, exits = closure
    if entry_id not in book:
        return None
    entry = book[entry_id]
    key = instrument(entry)
    if key != (sec_id, exchange, "INTRADAY") or entry["transactionType"] != entry_side:
        return None
    qty = order_fill(entry)
    entry_detail = order_detail(client.dhan, entry_id)
    if (entry["orderStatus"] not in TERMINAL or not same_execution(entry, entry_detail)
            or entry.get("createTime") != entry_detail.get("createTime")):
        return None
    if not qty:
        fresh_book, exposure = coordinator.snapshot()
        return (None, None) if fresh_book == book and not any(exposure.values()) else None
    entry_px = float(entry["averageTradedPrice"])
    entry_time = entry.get("createTime")
    if entry_time and entry_time[:10] != str(active["entry_time"])[:10]:
        return None
    other_entries = [
        row["createTime"] for oid, row in book.items()
        if oid != entry_id and row.get("createTime") and entry_time
        and (oid in known_entries or row.get("transactionType") == entry_side)
        and row["orderStatus"] in TERMINAL and instrument(row) == key and order_fill(row)
    ]
    next_entry = min((time for time in other_entries if time > entry_time), default=None)
    executions = []
    sources = set()
    stop_ids = {str(order_id) for order_id in (active.get("sl_order_id"), active.get("stop_execution_id"))
                if order_id is not None}
    for oid, row in book.items():
        if row.get("transactionType") != exit_side or row.get("orderStatus") not in TERMINAL:
            continue
        if instrument(row) != key:
            continue
        # A broker timestamp scopes ledger fills to this entry when an instrument
        # has been traded repeatedly. Legacy stops have an explicit order ID.
        exit_time = row.get("createTime")
        identified = oid in stop_ids
        if entry_time and exit_time:
            in_trade = exit_time >= entry_time and (next_entry is None or exit_time < next_entry)
            inferred = oid in exits and exit_time > entry_time and entry_time not in other_entries
            identified = in_trade and (identified or inferred)
        if not identified or oid in claimed:
            continue
        filled = order_fill(row)
        if filled:
            price = float(row["averageTradedPrice"])
            detail = order_detail(client.dhan, oid)
            if (not math.isfinite(price) or price <= 0 or not same_execution(row, detail)
                    or row.get("createTime") != detail.get("createTime")):
                return None
            executions.append(execution_evidence(oid, row, detail))
            recorded = exits.get(oid)
            source = recorded.get("source", "UNKNOWN") if isinstance(recorded, dict) else "UNKNOWN"
            if oid in stop_ids or row.get("orderType") in {"STOP_LOSS", "STOP_LOSS_MARKET"}:
                source = "EXCHANGE_STOP"
            elif source == "UNKNOWN" and row.get("orderType") == "MARKET":
                source = "MARKET"
            sources.add(source)
    if (sum(item["quantity"] for item in executions) != qty or not math.isfinite(entry_px)
            or entry_px <= 0):
        return None
    if verify_snapshot:
        final_book, exposure = coordinator.snapshot()
        if final_book != book or any(exposure.values()):
            return None
    execution_source = "UNKNOWN" if "UNKNOWN" in sources else sources.pop() if len(sources) == 1 else "MIXED"
    proof = {"trade": _trade_identity(active), "instrument": list(key),
             "entry": execution_evidence(entry_id, entry, entry_detail), "exits": executions,
             "epoch": ledger.get("replay_epoch")}
    return proof, execution_source


def _proof_executions(proof):
    return {item["id"]: item for item in [proof["entry"], *proof["exits"]]}


def _finalize_closed_trade(client: Optional[SurvivorDhanClient], state: Dict, active: Dict, reason: str,
                           *, replay_only: bool = False, emergency: bool = False) -> bool:
    try:
        with exit_lock(EXIT_LEDGER) as ledger:
            journal = _read_exit_journal()
            identity = _trade_identity(active)
            current = state.get("active_trade")
            if identity is None or current and _trade_identity(current) != identity:
                return False
            applied = state.get("applied_exit_proofs", [])
            if not current:
                return identity in applied

            matching = [index for index, row in enumerate(journal) if _trade_identity(row) == identity]
            closed = journal[matching[0]] if len(matching) == 1 else None
            proof = _journal_proof(closed) if closed else None
            replayable = (proof and not ledger["cycle"] and "replay_check" not in ledger
                          and proof["epoch"] == ledger.get("replay_epoch")
                          and _proof_executions(proof) == ledger.get("replay_executions"))
            if not replayable or emergency:
                if replay_only:
                    return False
                other_proofs = (_journal_proof(row) for row in journal if _trade_identity(row) != identity)
                claimed = {oid for other in other_proofs if other for oid in _proof_executions(other)}
                fills = _verified_trade_fills(
                    client, ledger, active, claimed=claimed,
                    known_entries={str(row.get("order_id")) for row in journal})
                if fills is None:
                    return False
                fresh, source = fills
                if emergency and not fresh:
                    return False
                if proof and (not fresh or _proof_executions(fresh) != _proof_executions(proof)):
                    return False
                if "replay_check" in ledger:
                    saved = ledger.get("replay_executions")
                    if not fresh or saved and _proof_executions(fresh) != saved:
                        return False
                    ledger.pop("replay_check")
                if fresh:
                    if not ledger.get("replay_epoch"):
                        ledger["replay_epoch"] = uuid4().hex
                    fresh["epoch"] = ledger["replay_epoch"]
                    ledger["replay_executions"] = _proof_executions(fresh)
                    persist_exit_data(EXIT_LEDGER, ledger)
                if proof:
                    if fresh != proof:
                        closed = dict(closed, **_closure_fields(fresh))
                        journal[matching[0]] = closed
                        persist_exit_data(JOURNAL_FILE, journal)
                elif fresh:
                    proof = fresh
                    closed = active.copy()
                    closed.pop("stop_amendment", None)
                    now = datetime.now(IST).isoformat()
                    trigger = "POSITION_ABSENT" if reason == "EXCHANGE_SL_FILLED" else reason
                    exit_reason = "EXCHANGE_SL_FILLED" if source == "EXCHANGE_STOP" else trigger
                    closed.update(_closure_fields(proof), exit_time=now, exit_reason=exit_reason,
                                  exit_trigger=trigger, execution_source=source, logged_at=now)
                    if matching:
                        index = matching[0]
                        closed["trade_no"] = journal[index].get("trade_no", index + 1)
                        journal[index] = closed
                        journal = [row for i, row in enumerate(journal) if i not in matching[1:]]
                    else:
                        closed["trade_no"] = len(journal) + 1
                        journal.append(closed)
                    persist_exit_data(JOURNAL_FILE, journal)
                elif matching or "HALT_FLATTENED" in (reason, active.get("flatten_reason")):
                    return False
                else:
                    closed = None
            updated = state.copy()
            apply_risk = closed is not None and identity not in applied
            if apply_risk:
                verified = [row for row in journal if _journal_proof(row)]
                _apply_exit_risk(updated, closed, verified)
                if closed.get("actual_broker_charges") is None:
                    updated["realized_pnl_total_provenance"] = "includes_estimated_roundtrip"
                else:
                    _save_actual_totals(updated, _actual_rows(verified))
                updated["applied_exit_proofs"] = [*applied, identity]
            updated["active_trade"] = None
            if emergency:
                updated["emergency_recovery"] = dict(state["emergency_recovery"], status="verified")
            _save_state_update(state, updated)
            if apply_risk:
                net_label = "Estimated net" if closed.get("actual_broker_charges") is None else "Actual net"
                print(f"Trade closed ({closed['exit_reason']}) | {closed['symbol']} | "
                      f"{net_label}: ₹{closed['net_pnl']:+,.2f}")
    except Exception:
        logger.exception("Trade closure persistence or verification failed")
        if replay_only:
            raise
        return False
    return True


def _apply_exit_risk(state, active, journal):
    net_pnl = float(active["net_pnl"])
    now_ist = datetime.now(IST)
    today_str = now_ist.strftime("%Y-%m-%d")
    closed_day = active["exit_time"][:10]
    state["total_trades"] = state.get("total_trades", 0) + 1
    state["realized_pnl_total"] = round(state.get("realized_pnl_total", 0) + net_pnl, 2)
    outcome = "wins" if net_pnl > 0 else "losses"
    state[outcome] = state.get(outcome, 0) + 1
    if closed_day != today_str:
        return
    if state.get("daily_date", today_str) != today_str:
        state.update(daily_date=today_str, daily_start_equity=state.get("current_equity", SEED_CAPITAL),
                     daily_trades_count=1, daily_consecutive_losses=0, daily_halted=False,
                     daily_halt_reason="", last_sl_direction=None, last_sl_time=None)

    # Calculate today's cumulative net P&L across all trades today
    today_net_pnl = round(sum(float(t.get("net_pnl", 0.0)) for t in journal if str(t.get("entry_time", "")).startswith(today_str)), 2)
    today_gross_pnl = round(sum(float(t.get("gross_pnl", 0.0)) for t in journal if str(t.get("entry_time", "")).startswith(today_str)), 2)

    if net_pnl > 0:
        state["daily_consecutive_losses"] = 0
        # DAILY GREEN TARGET LOCK (₹1,500+ Net / ₹1,600+ Gross):
        # Once we bank ₹1,500+ net profit for the day, immediately lock the day in GREEN and halt!
        if today_net_pnl >= 1500.0 or today_gross_pnl >= 1650.0:
            state["daily_halted"] = True
            state["daily_halt_reason"] = f"🎯 Daily ₹1,500+ Green Target Banked! (Gross: ₹{today_gross_pnl:+,.2f} | Net: ₹{today_net_pnl:+,.2f}) — Locking green day"
    else:
        state["daily_consecutive_losses"] = state.get("daily_consecutive_losses", 0) + 1
        # Record 30-minute Anti-Revenge Cooldown on the losing direction
        state["last_sl_direction"] = active.get("underlying_direction") or active.get("direction")
        state["last_sl_time"] = active["exit_time"]
        if state["daily_consecutive_losses"] >= 2:
            state["daily_halted"] = True
            state["daily_halt_reason"] = "2 consecutive losses — daily survival shield engaged"
        else:
            # P9 GREEN FLOOR: do NOT halt while green (maximize recovery), but once ₹500+ net was
            # banked today, a pullback that breaches the floor halts the day — banked profit is protected.
            _peak_net = _day_peak_net(journal)
            if _peak_net >= GREEN_FLOOR_INR and today_net_pnl < GREEN_FLOOR_INR:
                state["daily_halted"] = True
                state["daily_halt_reason"] = (
                    f"🛡️ Green floor ₹{GREEN_FLOOR_INR:.0f} breached (day peak ₹{_peak_net:+,.2f} -> ₹{today_net_pnl:+,.2f}) — protecting banked profit"
                )

def _flatten_around_disputed_trade(client, active):
    # An established contradiction fences the disputed trade while the
    # coordinator verifies other instruments independently.
    with exit_lock(EXIT_LEDGER) as ledger:
        identity = _trade_identity(active)
        matches = [row for row in _read_exit_journal() if _trade_identity(row) == identity]
        proof = _journal_proof(matches[0]) if len(matches) == 1 else None
        scoped = (ledger.get("replay_check") == "contradicted" and proof
                  and proof["epoch"] == ledger.get("replay_epoch")
                  and _proof_executions(proof) == ledger.get("replay_executions"))
    if scoped:
        client.emergency_flatten_all()


def _record_halt_exit_unknown(active, exit_ids):
    identity = _trade_identity(active) if active else None
    order = identity[0] if identity else ", ".join(exit_ids) or "unattributed"
    incident = sha256(json.dumps(identity or sorted(exit_ids)).encode()).hexdigest()[:16]
    message = f"HALT_FLATTENED: exit fills UNKNOWN for order(s) {order}"
    _eod_store().record(datetime.now(IST).date().isoformat(), f"halt-exit-{incident}", message)
    return message


def _halt_exit_unknown(active, exit_ids=()):
    try:
        print(_record_halt_exit_unknown(active, exit_ids))
    except Exception:
        logger.exception("Unable to persist halt exit incident")
        print("HALT_FLATTENED: exit fills UNKNOWN and incident storage unavailable")
    return 1


def _flatten_trade(client, state, active, reason):
    halt = reason == "HALT_FLATTENED" or bool(active and active.get("flatten_reason") == "HALT_FLATTENED")
    if active:
        try:
            if _finalize_closed_trade(client, state, active, reason, replay_only=True):
                return 0
            active["flatten_pending"] = True
            active.setdefault("flatten_reason", reason)
            state["active_trade"] = active
            save_state(state)
            with exit_lock(EXIT_LEDGER) as ledger:
                verification_required = "replay_check" in ledger
            if verification_required:
                if _finalize_closed_trade(client, state, active, reason):
                    return 0
                _flatten_around_disputed_trade(client, active)
                return _halt_exit_unknown(active) if halt else 1
        except Exception:
            logger.exception("Exit recovery could not persist state")
            return _halt_exit_unknown(active) if halt else 1
    if halt and not active:
        result = client.emergency_flatten_all(
            record_unattributed=lambda ids: _record_halt_exit_unknown(None, ids))
    else:
        result = client.emergency_flatten_all()
    if result.flat and active and not _finalize_closed_trade(client, state, active, active["flatten_reason"]):
        result = FlattenResult("Broker flat; trade closure remains unresolved", exit_ids=result.exit_ids)
    print("Exit recovery", result)
    if halt and not result.flat:
        return _halt_exit_unknown(active, result.exit_ids)
    if halt and result.exit_ids:
        if not active:
            print(f"HALT_FLATTENED: trade attribution UNKNOWN for orders {', '.join(result.exit_ids)}")
            return 1
        try:
            claimed = _execution_counts(_journal_proof(row) for row in _read_exit_journal())
        except Exception:
            logger.exception("Halt exit attribution could not be checked")
            claimed = {}
        unattributed = tuple(oid for oid in result.exit_ids if claimed.get(oid) != 1)
        if unattributed:
            return _halt_exit_unknown(None, unattributed)
    return 0 if result.flat else 1


def _inspect_active_stop(client, state, active, tick, *, trigger=None):
    def amend_allowed(side):
        price = _get_latest_tick_ltp(client, active["security_id"], active["exchange_segment"],
                                     active["instrument_type"])
        return price is not None and (trigger < price if side == "SELL" else trigger > price)

    try:
        return monitor_stop(_exit_coordinator(client), active, lambda: save_state(state),
                            tick=tick, trigger=trigger, amend_allowed=amend_allowed)
    except Exception:
        logger.exception("Active stop recovery could not be verified")
        return "UNKNOWN"


def _alert_quote_outage(outage):
    send_telegram(f"QUOTE_UNAVAILABLE: {outage['exchange_segment']}:{outage['security_id']} "
                  f"pending since {outage['started_at']}. New entries blocked pending a fresh broker quote.")


def _clear_quote_outage(state):
    updated = state.copy()
    del updated["quote_outage"]
    _save_state_update(state, updated)
    del state["quote_outage"]


def monitor_active_trade_loop(client: SurvivorDhanClient, state: Dict, live: bool = True, max_seconds: int = 260, quiet_scan: bool = False) -> Optional[int]:
    """
    In-Trade 5-Second Live Monitor Loop:
    Eliminates 5-minute cron blindness! While a trade is open, polls live LTP & Dhan position book
    every 5 seconds for up to `max_seconds` (4m20s, handing off seamlessly to the next 5m cron tick if still open).
    - Trails Stop-Loss to Breakeven (+₹1.50) the instant an Option gains +7 pts (+₹455).
    - Trails Stop-Loss to lock 60% of peak gain once an Option gains +12 pts (+₹780).
    - Fires immediate MARKET exit if Stop-Loss, Target, or 25m Theta Kill is hit.
    """
    start_ts = time.time()
    last_save_ts = start_ts
    prev_hb = state.get("last_heartbeat")
    if prev_hb:
        try:
            hb_age = (datetime.now(IST) - _parse_ist_timestamp(prev_hb)).total_seconds()
            if hb_age > 0:
                last_save_ts = start_ts - min(hb_age, HEARTBEAT_SAVE_INTERVAL_S)
        except Exception:
            pass
    outage_alerted = False
    saved_fingerprint = json.dumps(state, sort_keys=True, default=str)
    while (loop_now := time.time()) - start_ts < max_seconds:
        active = state.get("active_trade")
        if not active:
            return

        if not live:
            return
        if active.get("flatten_pending") or _recovery_pending(client, active):
            return _flatten_trade(client, state, active, active.get("flatten_reason", "PENDING_EXIT"))

        now_ist = datetime.now(IST)
        hhmm = now_ist.strftime("%H:%M")
        sec_id = str(active["security_id"])
        exch = active["exchange_segment"]
        inst = active["instrument_type"]
        qty = int(active["quantity"])
        entry_px = float(active["entry_price"])
        direction = active["direction"]

        # 1. Mandatory EOD check inside the 5s loop
        if hhmm >= "15:10":
            return _flatten_trade(client, state, active, "EOD_SQUARE_OFF")

        # 2. Check if Exchange SL order already closed the position on Dhan
        #    P1 fail-closed: only a VERIFIED success response may be interpreted;
        #    unknown position state never finalizes a trade.
        if live:
            positions = _safe_get_positions(client)
            if positions is None:
                fails = state.get("pos_check_failures", 0) + 1
                state["pos_check_failures"] = fails
                if fails >= 3:
                    state["entries_blocked_reason"] = "position API unreliable (3+ consecutive unverified reads)"
                save_state(state)
                return _flatten_trade(client, state, active, "POSITION_UNVERIFIED")
            else:
                if state.get("pos_check_failures"):
                    state["pos_check_failures"] = 0
                    if str(state.get("entries_blocked_reason", "")).startswith("position API unreliable"):
                        state.pop("entries_blocked_reason", None)
                open_sec_ids = {str(p.get("securityId")) for p in positions if int(p.get("netQty", 0)) != 0}
                if sec_id not in open_sec_ids:
                    return _flatten_trade(client, state, active, "POSITION_ABSENT")

        verified_stop = active.get("sl_order_id")
        _ts = active.get("tick_size") or _get_tick_size(sec_id, exch)
        if active.get("entry_cycle") and not verified_stop:
            return _flatten_trade(client, state, active, "UNPROTECTED_POSITION_EXIT")
        if verified_stop:
            status = _inspect_active_stop(client, state, active, _ts)
            if status == "UNKNOWN":
                return 1
            if status != "RESTING":
                return _flatten_trade(client, state, active,
                                      "EXCHANGE_SL_FILLED" if status == "TRADED" else "PROTECTION_EXIT")

        # Broker position/protection checks above still run during a quote outage.
        curr_ltp = _get_latest_tick_ltp(client, sec_id, exch, inst)
        outage = state.get("quote_outage")
        if curr_ltp is None:
            if outage is None:
                outage = dict(security_id=sec_id, exchange_segment=exch, instrument_type=inst,
                              started_at=datetime.now(IST).isoformat())
                updated = state.copy()
                updated["quote_outage"] = outage
                _save_state_update(state, updated)
                saved_fingerprint = json.dumps(state, sort_keys=True, default=str)
                last_save_ts = loop_now
            elif (loop_now - last_save_ts) >= HEARTBEAT_SAVE_INTERVAL_S:
                save_state(state)
                saved_fingerprint = json.dumps(state, sort_keys=True, default=str)
                last_save_ts = loop_now
            if not outage_alerted:
                _alert_quote_outage(outage)
                outage_alerted = True
            time.sleep(MONITOR_POLL_S)
            continue
        if outage and (outage["security_id"], outage["exchange_segment"]) == (sec_id, exch):
            _clear_quote_outage(state)
            saved_fingerprint = json.dumps(state, sort_keys=True, default=str)
            last_save_ts = loop_now
            outage_alerted = False

        try:
            entry_dt = _parse_ist_timestamp(active["entry_time"])
            held_mins = (now_ist - entry_dt).total_seconds() / 60.0
        except Exception:
            held_mins = 0.0

        new_sl = float(active["stop_loss"])

        if active.get("entry_side", "BUY" if active["weapon"] == "OPTIONS" or direction == "LONG" else "SELL") == "BUY":
            pts_gain = curr_ltp - entry_px
            peak_pts = max(float(active.get("peak_pts_gain", 0.0)), pts_gain)
            active["peak_pts_gain"] = round(peak_pts, 2)
            gross_pnl = pts_gain * qty
            hit_sl = curr_ltp <= float(active["stop_loss"])
            hit_tp = curr_ltp >= float(active["target_price"])

            # REVERSAL BAILOUT: a real peak gain drained into a loss -> exit NOW
            # instead of riding to the original stop (Nov 16-20 autopsy fix).
            bailout_floor = 2.0 if active["weapon"] == "OPTIONS" else max(2.0, entry_px * 0.005)
            if peak_pts >= bailout_floor and pts_gain <= -(peak_pts * 0.6):
                return _flatten_trade(client, state, active, "REVERSAL_BAILOUT")

            if active["weapon"] == "OPTIONS":
                stale_kill = (held_mins >= 25.0 and pts_gain < 4.0)
            else:
                # P9: equity LONG going nowhere exits after EQUITY_STALE_MINS
                stale_kill = (held_mins >= EQUITY_STALE_MINS and pts_gain <= 0)

            if active["weapon"] == "OPTIONS":
                if peak_pts >= 8.0:
                    new_sl = max(new_sl, round_tick(entry_px + peak_pts * 0.65, _ts))
                elif peak_pts >= 4.0:
                    new_sl = max(new_sl, round_tick(entry_px + 2.00, _ts))
                elif peak_pts >= 2.0:
                    new_sl = max(new_sl, round_tick(entry_px + 0.50, _ts))
            else:
                initial_sl = float(active.setdefault("initial_stop_loss", active["stop_loss"]))
                stop_dist = entry_px - initial_sl
                if stop_dist <= 0:
                    stop_dist = max(0.0, float(active["target_price"]) - entry_px) / 2.0 or (entry_px * 0.012)
                if peak_pts >= 1.5 * stop_dist:
                    new_sl = max(new_sl, round_tick(entry_px + 0.5 * peak_pts, _ts))
                elif peak_pts >= 1.0 * stop_dist:
                    new_sl = max(new_sl, round_tick(entry_px + 0.1 * stop_dist, _ts))
        else:
            pts_gain = entry_px - curr_ltp
            peak_pts = max(float(active.get("peak_pts_gain", 0.0)), pts_gain)
            active["peak_pts_gain"] = round(peak_pts, 2)
            gross_pnl = pts_gain * qty
            hit_sl = curr_ltp >= float(active["stop_loss"])
            hit_tp = curr_ltp <= float(active["target_price"])
            bailout_floor = 2.0 if active["weapon"] == "OPTIONS" else max(2.0, entry_px * 0.005)
            if peak_pts >= bailout_floor and pts_gain <= -(peak_pts * 0.6):
                return _flatten_trade(client, state, active, "REVERSAL_BAILOUT")
            # P9: equity SHORT going nowhere exits after EQUITY_STALE_MINS (options keep 30m theta rule)
            _stale_min = EQUITY_STALE_MINS if active.get("instrument_type") == "EQUITY" else 30.0
            stale_kill = (held_mins >= _stale_min and pts_gain <= 0)
            initial_sl = float(active.setdefault("initial_stop_loss", active["stop_loss"]))
            stop_dist = initial_sl - entry_px
            if stop_dist <= 0:
                stop_dist = max(0.0, entry_px - float(active["target_price"])) / 2.0 or (entry_px * 0.012)
            if peak_pts >= 1.5 * stop_dist:
                new_sl = min(new_sl, round_tick(entry_px - 0.5 * peak_pts, _ts))
            elif peak_pts >= 1.0 * stop_dist:
                new_sl = min(new_sl, round_tick(entry_px - 0.1 * stop_dist, _ts))

        if hit_sl or hit_tp or stale_kill:
            reason = "TARGET_HIT" if hit_tp else ("STOP_LOSS_HIT" if hit_sl else "STALE_THETA_EXIT")
            return _flatten_trade(client, state, active, reason)

        if verified_stop and new_sl != float(active["stop_loss"]):
            status = _inspect_active_stop(client, state, active, _ts, trigger=new_sl)
            if status == "SUBMITTED":
                status = _inspect_active_stop(client, state, active, _ts)
            if status == "UNKNOWN":
                return 1
            if status != "RESTING":
                return _flatten_trade(client, state, active, "PROTECTION_EXIT")
        current_fingerprint = json.dumps(state, sort_keys=True, default=str)
        if current_fingerprint != saved_fingerprint or (loop_now - last_save_ts) >= HEARTBEAT_SAVE_INTERVAL_S:
            save_state(state)
            saved_fingerprint = json.dumps(state, sort_keys=True, default=str)
            last_save_ts = loop_now

        time.sleep(MONITOR_POLL_S)

    # Hand off cleanly to next 5-minute cron tick if still open after 260s
    active = state.get("active_trade")
    if active:
        current_fingerprint = json.dumps(state, sort_keys=True, default=str)
        if current_fingerprint != saved_fingerprint or (loop_now - last_save_ts) >= HEARTBEAT_SAVE_INTERVAL_S:
            save_state(state)
        if not quiet_scan:
            print(f"🛡️ Holding {active['symbol']} | Entry: ₹{active['entry_price']} | SL: ₹{active['stop_loss']} | TP: ₹{active['target_price']} (5s monitor continuing on next tick)")


def cmd_tick(live: bool = False, quiet_scan: bool = False, *, policy: Optional[RolePolicy] = None) -> Optional[int]:
    """
    Single autonomous heartbeat tick (designed to run every 5 min during market hours).
    P5 single-owner engine lock: the WHOLE tick (scan -> entry -> monitor) runs under
    the engine lock for live trading. A concurrent live tick is skipped.
    """
    policy = policy if policy is not None else _resolve_role("tick", live=live)
    if not policy.trade:
        return _cmd_tick_inner(policy=policy, quiet_scan=quiet_scan)

    lock_fd = acquire_engine_lock()
    if lock_fd is None:
        print("Tick unavailable: engine ownership held by another invocation.")
        return 1
    try:
        slot = scheduled_slot(datetime.now(IST))
        if slot is not None and _eod_store().claimed(slot):
            print("Tick yielding to scheduled EOD ownership for this slot.")
            return 1
        return _cmd_tick_inner(policy=policy, quiet_scan=quiet_scan, owner_fd=lock_fd)
    finally:
        release_engine_lock(lock_fd)


def _publish_tick_exposure(fd, positions):
    exposure = [list(instrument(row)) + [broker_integer(row["netQty"])]
                for row in positions if broker_integer(row["netQty"])]
    record = owner_record(_engine_lock_path())
    if record.get("pid") == os.getpid():
        record["exposure"] = exposure
        publish_owner(fd, record)


def _cmd_tick_inner(*, policy: RolePolicy = READ_ONLY, quiet_scan: bool = False, owner_fd=None) -> Optional[int]:
    try:
        if policy.trade:
            with _state_transaction():
                return _tick_with_state(policy=policy, quiet_scan=quiet_scan, owner_fd=owner_fd)
        return _tick_with_state(policy=policy, quiet_scan=quiet_scan, owner_fd=owner_fd)
    except OSError as exc:
        print(f"Tick unavailable: {exc}")
        return 1


def _tick_with_state(*, policy: RolePolicy, quiet_scan: bool, owner_fd):
    """
    Tick body. cmd_tick holds the engine lock for authorized live trading.
    When `quiet_scan=True` (used by `no_agent=True` zero-token cron jobs), routine idle/scan/cooldown
    ticks produce EMPTY stdout so Telegram is only pinged on actual trade entries, trade exits,
    EOD square-offs, daily target locks, or mortality events!
    """
    live = policy.trade
    state = load_state(read_only=not live)
    if not live:
        state = state.copy()
    if state["status"] == "DEAD_COMA" and not live:
        if not quiet_scan:
            print("🪦 SURVIVOR BOT IS IN PERMANENT COMA (DEAD_COMA).")
        return

    active = state.get("active_trade")
    if live and state.get("emergency_recovery", {}).get("status") == "pending":
        try:
            client = SurvivorDhanClient(policy=policy)
        except CachedTokenUnavailable as exc:
            print(f"Emergency recovery unavailable: {exc}")
            return 1
        return _run_emergency(client, state)
    if live and active:
        try:
            if _finalize_closed_trade(None, state, active, "RESTART_EXIT_RECOVERY", replay_only=True):
                return 0
        except Exception:
            return 1
    try:
        client = SurvivorDhanClient(policy=policy)
    except CachedTokenUnavailable as exc:
        print(f"🚨 TICK UNAVAILABLE — {exc}")
        if live:
            try:
                with exit_lock(EXIT_LEDGER) as ledger:
                    cycle = ledger["cycle"]
                    if cycle and (cycle.get("entry_workflow") or active and active.get("entry_cycle")):
                        protection_alert(_exit_coordinator(None), ledger, cycle, cycle["id"] + ":broker",
                                         "Broker unavailable. Entry or protection could not be confirmed.")
                        return 1
                    if active and (active.get("flatten_pending") or "replay_check" in ledger):
                        return 1
            except Exception:
                return 1
        return None
    if live:
        outcome = _resume_entry(client, state)
        if outcome not in {"idle", "ready"}:
            return _entry_tick_result(client, state, outcome, quiet_scan)
        active = state.get("active_trade")
    if live and (_recovery_pending(client, active) or active and active.get("flatten_pending")):
        return _flatten_trade(client, state, active, "RESTART_EXIT_RECOVERY")
    if state["status"] == "DEAD_COMA":
        return
    if live:
        positions = _safe_get_positions(client)
        if positions is None:
            return _flatten_trade(client, state, active, "POSITION_UNVERIFIED")
        if owner_fd is not None:
            _publish_tick_exposure(owner_fd, positions)

    try:
        net_liq, avail, utilized, open_pos = client.get_live_equity_and_positions()
    except Exception:
        if live and datetime.now(IST).strftime("%H:%M") >= "15:10":
            return _flatten_trade(client, state, active, "EOD_SQUARE_OFF")
        raise

    now_ist = datetime.now(IST)
    today_str = now_ist.strftime("%Y-%m-%d")
    hhmm = now_ist.strftime("%H:%M")

    # Reset daily counters on new trading day
    if state.get("daily_date") != today_str:
        state["daily_date"] = today_str
        state["daily_start_equity"] = net_liq
        state["daily_trades_count"] = 0
        state["daily_consecutive_losses"] = 0
        state["daily_halted"] = False
        state["daily_halt_reason"] = ""
        state["last_sl_direction"] = None
        state["last_sl_time"] = None

    # Auto-arm once funded
    if live and not state["mortality_armed"] and net_liq >= ARMING_THRESHOLD:
        state["mortality_armed"] = True
        state["status"] = "ALIVE"
        state["peak_equity"] = max(state["peak_equity"], net_liq)
        logger.info(f"⚡ Funding detected (₹{net_liq:,.2f})! Survivor Bot is now ARMED and ALIVE.")

    state["current_equity"] = net_liq
    state["available_cash"] = avail

    # 1. HARD MORTALITY CHECK
    if state["mortality_armed"] and net_liq <= DEATH_FLOOR:
        if not live:
            print(f"⚠️ Death floor breached: equity ₹{net_liq:,.2f} (floor ₹{DEATH_FLOOR:,.2f}).")
            return
        obituary, exit_status = trigger_permanent_coma(
            client, state, net_liq,
            f"Account equity (₹{net_liq:,.2f}) breached the ₹{DEATH_FLOOR:,.2f} (-89%) Death Floor."
        )
        print(obituary)
        return exit_status

    if live and hhmm >= "15:10":
        return _flatten_trade(client, state, state.get("active_trade"), "EOD_SQUARE_OFF")

    # If still waiting for ₹30,000 top-up and not forced, report standby status cleanly
    if not state["mortality_armed"]:
        if live:
            save_state(state)
        print(f"⏸️ [STANDBY — AWAITING ₹30,000 TOP-UP] Current Dhan Balance: ₹{net_liq:,.2f}. "
              f"Bot will auto-arm as soon as balance reaches ₹{ARMING_THRESHOLD:,.0f}+.")
        return

    if live:
        # Reuse verified open_pos from get_live_equity_and_positions() above instead of a 3rd get_positions() call.
        active = state.get("active_trade")
        state.pop("entries_blocked_reason", None)
        open_ids = {str(row["securityId"]) for row in open_pos if broker_integer(row["netQty"])}
        if active and str(active["security_id"]) not in open_ids:
            return _flatten_trade(client, state, active, "RESTART_RECONCILED_CLOSED")
        if open_ids and not active:
            return _flatten_trade(client, state, None, "ORPHAN_EXIT")

    state["peak_equity"] = max(state["peak_equity"], net_liq)
    tier = get_survival_tier(net_liq)

    # 2. DAILY CIRCUIT BREAKER CHECK
    daily_pnl = net_liq - state.get("daily_start_equity", net_liq)
    if daily_pnl <= -tier["daily_max_loss_inr"]:
        already_halted = state.get("daily_halted", False)
        state["daily_halted"] = True
        state["daily_halt_reason"] = f"Daily loss limit hit (₹{daily_pnl:,.2f} <= -₹{tier['daily_max_loss_inr']:,.2f})"
        exit_status = None
        if live:
            exit_status = _flatten_trade(client, state, state.get("active_trade"), "HALT_FLATTENED")
            save_state(state)
        if not (quiet_scan and already_halted):
            print(f"🛑 Daily survival circuit breaker triggered: {state['daily_halt_reason']}. Resting until tomorrow.")
        return exit_status

    if hhmm >= "15:10":
        if not quiet_scan:
            print(f"Dry tick reached the EOD square-off window at {hhmm} IST.")
        return

    # 4. MANAGE EXISTING ACTIVE TRADE VIA 5-SECOND LIVE MONITOR LOOP
    if state.get("active_trade"):
        if live:
            return monitor_active_trade_loop(client, state, live=True, max_seconds=260, quiet_scan=quiet_scan)
        elif not quiet_scan:
            print("Dry tick observed an active trade.")
        return

    # 5. SCAN FOR NEW ENTRY (entry windows and max 4 trades/day)
    if live and (outage := state.get("quote_outage")):
        if _get_latest_tick_ltp(client, outage["security_id"], outage["exchange_segment"],
                                outage["instrument_type"]) is None:
            _alert_quote_outage(outage)
            return 1
        _clear_quote_outage(state)
    if state.get("daily_halted"):
        if not quiet_scan:
            print(f"⏸️ Daily halt active: {state.get('daily_halt_reason')}")
        return
    if state.get("entries_blocked_reason"):
        if not quiet_scan:
            print(f"⛔ Entries blocked: {state.get('entries_blocked_reason')}")
        return
    if not _entry_window_open(hhmm):
        if live:
            save_state(state)
        if not quiet_scan:
            print(f"⏳ Outside active entry window ({hhmm} IST — allowed 09:30–11:30 and 13:30–14:15 IST). Equity: ₹{net_liq:,.2f} | Tier: {tier['tier']}")
        return
    if state.get("daily_trades_count", 0) >= 4:
        if live:
            save_state(state)
        if not quiet_scan:
            print(f"✅ Max 4 Fast-Strike trades completed today. Protecting capital (₹{net_liq:,.2f}).")
        return

    # Check 30-Minute Anti-Revenge Cooldown
    cooldown_dir = None
    if state.get("last_sl_time") and state.get("last_sl_direction"):
        try:
            sl_dt = _parse_ist_timestamp(state["last_sl_time"])
            mins_since_sl = (now_ist - sl_dt).total_seconds() / 60.0
            if mins_since_sl < 30.0:
                cooldown_dir = state["last_sl_direction"]
        except Exception:
            pass

    if live and not _entry_market_open({"exchange_segment": "NSE_EQ"}):
        print("Entry preflight denied: exchange session unverified.")
        return 1

    # Weapon A: Scan ALL enabled indices in parallel (bounded), pick the strongest signal (highest confidence),
    # then find its best option contract.
    best_idx_sig = None
    best_idx_cfg = None
    best_idx_name = None
    active_indices = []
    for name, cfg in INDEX_UNIVERSE.items():
        if name in DISABLED_INDICES:
            # Live-entry prune (replay 2026-11-22): disabled index has no edge gross of costs.
            if not quiet_scan:
                print(f"⏭️ [ENTRY PRUNE] {name}: live entries disabled (replay: no edge); skipping index scan.")
            continue
        active_indices.append((name, cfg))

    def _scan_index(item):
        name, cfg = item
        try:
            _PARALLEL_FETCH_LIMITER.acquire()
            df = client.fetch_candles(
                cfg["security_id"], exchange_segment="IDX_I", instrument_type="INDEX",
                days_back=5, resample_tf="3min", require_current=True,
            )
            return name, cfg, evaluate_index_signal(df)
        except Exception as e:
            logger.warning("Index scan failed for %s (%s): %s: %s", name, cfg.get("security_id"), type(e).__name__, e)
            return name, cfg, None

    if len(active_indices) <= 1:
        index_results = [_scan_index(item) for item in active_indices]
    else:
        with ThreadPoolExecutor(max_workers=min(4, len(active_indices))) as pool:
            index_results = list(pool.map(_scan_index, active_indices))

    for name, cfg, sig in index_results:
        if not sig or sig.get("signal") not in ("LONG", "SHORT"):
            continue
        if sig.get("setup") in DISABLED_SETUPS:
            # Live-entry prune (replay 2026-11-22): disabled setup has no edge gross of costs.
            if not quiet_scan:
                print(f"⏭️ [ENTRY PRUNE] {name}: {sig.get('setup')} live entries disabled (replay: no edge); skipping signal.")
            continue
        if best_idx_sig is None or sig.get("confidence", 0.0) > best_idx_sig.get("confidence", 0.0):
            best_idx_sig = sig
            best_idx_cfg = cfg
            best_idx_name = name

    idx_sig = best_idx_sig or {"signal": "NONE", "reason": "No setup across any index"}

    if "OPTIONS" in tier["allowed_weapons"] and idx_sig["signal"] in ("LONG", "SHORT"):
        if cooldown_dir == idx_sig["signal"]:
            if not quiet_scan:
                print(f"🛡️ [ANTI-REVENGE COOLDOWN] Skipping {idx_sig['signal']} signal — 30m cooldown active after recent Stop-Loss in same direction.")
            return
        # P8: remaining-risk budget — never risk more than the daily halt allows
        remaining_budget = tier["daily_max_loss_inr"] + daily_pnl
        if tier["risk_per_trade_inr"] > max(0.0, remaining_budget):
            if not quiet_scan:
                print(f"🛡️ [RISK BUDGET] Per-trade risk ₹{tier['risk_per_trade_inr']:,.0f} exceeds remaining daily budget ₹{remaining_budget:,.0f}; no entry.")
            if live:
                save_state(state)
            return
        opt = client.get_nearest_nifty_option(
            idx_sig["signal"],
            max_lot_cost=avail * 0.45,
            under_security_id=int(best_idx_cfg["security_id"]),
            lot_size=int(best_idx_cfg["lot_size"]),
            index_name=best_idx_cfg["symbol_prefix"],
            allow_fallback=not live,
        )
        if opt and opt.get("synthetic"):
            # P7: fabricated fallback quotes are never tradable
            if not quiet_scan:
                print("🚫 [SYNTHETIC-QUOTE GUARD] Option-chain unavailable; refusing to trade fabricated fallback quotes.")
            opt = None
        if opt:
            opt_ok, opt_chart_msg = verify_option_chart_momentum(client, opt["security_id"])
            if opt_ok:
                market_price = _get_latest_tick_ltp(client, opt["security_id"], "NSE_FNO", "OPTIDX")
                if market_price is None:
                    print("Entry preflight denied: option broker quote unverified.")
                    return 1 if live else None
                opt = {**opt, "ltp": market_price}
                # P9: per-setup entry budget + never chase above the day's first fill
                _journal = load_journal()
                _setup = idx_sig.get("setup", "FAST_STRIKE")
                _same_setup = _today_entries(_journal, setup=_setup, direction=idx_sig["signal"])
                if len(_same_setup) >= MAX_ENTRIES_PER_SETUP:
                    if not quiet_scan:
                        print(f"🚫 [P9 SETUP BUDGET] {len(_same_setup)} entries already taken today on {_setup} {idx_sig['signal']} — no further chase (max {MAX_ENTRIES_PER_SETUP}).")
                    if live:
                        save_state(state)
                    return
                _prior_same_sec = _today_entries(_journal, security_id=opt["security_id"], direction=idx_sig["signal"])
                if _prior_same_sec and float(opt["ltp"]) > float(_prior_same_sec[0]["entry_price"]):
                    if not quiet_scan:
                        print(f"🚫 [P9 RE-ENTRY CAP] {opt['symbol']} LTP ₹{opt['ltp']} > day's first fill ₹{_prior_same_sec[0]['entry_price']} — refusing to pay up for the same signal.")
                    if live:
                        save_state(state)
                    return
                entry_px = opt["ltp"]
                meta = _instrument_metadata(opt["security_id"], "NSE_FNO")
                try:
                    qty = broker_integer(meta.get("lot_size", opt["lot_size"]))
                    opt_tick = float(meta.get("tick_size", opt.get("tick_size") or 0.05))
                    if qty <= 0 or not math.isfinite(opt_tick) or opt_tick <= 0:
                        raise ValueError("Invalid option contract metadata")
                except (TypeError, ValueError):
                    return 1 if live else None
                # Strict Guardrail Sizing: 8 to 10 pts max SL (~₹520-₹650 risk), 16 to 18 pts Quick Target (~+₹1,040 to +₹1,170)
                max_pts_loss = min(10.0, entry_px * 0.10, tier["risk_per_trade_inr"] / qty)
                max_pts_loss = max(7.5, max_pts_loss)
                target_pts = round(max(15.0, max_pts_loss * 1.75), 2)
                sl_px = round_tick(entry_px - max_pts_loss, opt_tick)
                tp_px = round_tick(entry_px + target_pts, opt_tick)

                trade_record = {
                    "weapon": "OPTIONS",
                    "setup": idx_sig.get("setup", "FAST_STRIKE"),
                    "symbol": opt["symbol"],
                    "security_id": opt["security_id"],
                    "exchange_segment": "NSE_FNO",
                    "instrument_type": "OPTIDX",
                    "expiry": opt.get("expiry"),
                    "direction": "LONG",
                    "underlying_direction": idx_sig["signal"],
                    "underlying_index": best_idx_name,
                    "quantity": qty,
                    "tick_size": opt_tick,
                    "lot_size": qty,
                    "entry_price": entry_px,
                    "stop_loss": sl_px,
                    "target_price": tp_px,
                    "entry_time": now_ist.isoformat(),
                    "reason": f"[{best_idx_name}] {idx_sig['reason']} | {opt_chart_msg}",
                    "live": live,
                }

                if not live:
                    print(f"Dry tick option candidate: {opt['symbol']} × {qty} @ ₹{entry_px}.")
                    return
                outcome = _start_entry(client, state, trade_record, client.dhan.BUY, client.dhan.LIMIT, entry_px)
                return _entry_tick_result(client, state, outcome, quiet_scan)

    # Weapon B: Scan 5x Intraday Liquid Equities (pre-check P8 daily risk budget before scanning 18 stocks)
    remaining_budget = tier["daily_max_loss_inr"] + daily_pnl
    if "EQUITY_5X" not in tier["allowed_weapons"] or tier["risk_per_trade_inr"] > max(0.0, remaining_budget):
        if "EQUITY_5X" in tier["allowed_weapons"] and not quiet_scan:
            print(f"🛡️ [RISK BUDGET] Per-trade risk ₹{tier['risk_per_trade_inr']:,.0f} exceeds remaining daily budget ₹{remaining_budget:,.0f}; skipping equity scan.")
        if live and tier["risk_per_trade_inr"] > max(0.0, remaining_budget):
            save_state(state)
        return
    eq_cand = scan_equity_candidates(client)
    if eq_cand:
        market_price = _get_latest_tick_ltp(client, eq_cand["security_id"], "NSE_EQ", "EQUITY")
        if market_price is None:
            print("Entry preflight denied: equity broker quote unverified.")
            return 1 if live else None
        eq_cand["ltp"] = market_price
        # P9: per-security entry budget + never chase worse than the day's first fill
        _journal = load_journal()
        _eq_prior = _today_entries(_journal, security_id=eq_cand["security_id"], direction=eq_cand["direction"])
        if len(_eq_prior) >= MAX_ENTRIES_PER_SETUP:
            if not quiet_scan:
                print(f"🚫 [P9 SETUP BUDGET] {len(_eq_prior)} entries already taken today on {eq_cand['symbol']} {eq_cand['direction']} — no further chase (max {MAX_ENTRIES_PER_SETUP}).")
            if live:
                save_state(state)
            return
        if _eq_prior:
            _prior_px = float(_eq_prior[0]["entry_price"])
            _worse_reentry = (
                float(eq_cand["ltp"]) > _prior_px
                if eq_cand["direction"] == "LONG"
                else float(eq_cand["ltp"]) < _prior_px
            )
            if _worse_reentry:
                _cmp = ">" if eq_cand["direction"] == "LONG" else "<"
                if not quiet_scan:
                    print(f"🚫 [P9 RE-ENTRY CAP] {eq_cand['symbol']} {eq_cand['direction']} LTP ₹{eq_cand['ltp']} {_cmp} day's first fill ₹{_prior_px} — refusing to chase worse price for the same signal.")
                if live:
                    save_state(state)
                return
        if cooldown_dir == eq_cand["direction"]:
            if not quiet_scan:
                print(f"🛡️ [ANTI-REVENGE COOLDOWN] Skipping Equity {eq_cand['direction']} — 30m cooldown active.")
            return
        # P8: remaining-risk budget — never risk more than the daily halt allows
        remaining_budget = tier["daily_max_loss_inr"] + daily_pnl
        if tier["risk_per_trade_inr"] > max(0.0, remaining_budget):
            if not quiet_scan:
                print(f"🛡️ [RISK BUDGET] Per-trade risk ₹{tier['risk_per_trade_inr']:,.0f} exceeds remaining daily budget ₹{remaining_budget:,.0f}; no equity entry.")
            if live:
                save_state(state)
            return
        entry_px = eq_cand["ltp"]
        atr = eq_cand["atr"]
        stop_dist = max(entry_px * 0.012, atr * 2.0)
        risk_budget = tier["risk_per_trade_inr"]
        max_buying_power = avail * EQUITY_LEVERAGE * 0.85

        qty_by_risk = int(risk_budget // stop_dist)
        qty_by_margin = int(max_buying_power // entry_px)
        qty = max(1, min(qty_by_risk, qty_by_margin))

        eq_tick = _get_tick_size(eq_cand["security_id"], "NSE_EQ")
        try:
            lot_size = broker_integer(_instrument_metadata(eq_cand["security_id"], "NSE_EQ").get(
                "lot_size", eq_cand.get("lot_size", 1)))
        except ValueError:
            return 1 if live else None
        if eq_cand["direction"] == "LONG":
            sl_px = round_tick(entry_px - stop_dist, eq_tick)
            tp_px = round_tick(entry_px + stop_dist * 2.0, eq_tick)
            txn = client.dhan.BUY
        else:
            sl_px = round_tick(entry_px + stop_dist, eq_tick)
            tp_px = round_tick(entry_px - stop_dist * 2.0, eq_tick)
            txn = client.dhan.SELL

        trade_record = {
            "weapon": "EQUITY_5X",
            "symbol": eq_cand["symbol"],
            "security_id": eq_cand["security_id"],
            "exchange_segment": "NSE_EQ",
            "instrument_type": "EQUITY",
            "regime": eq_cand.get("regime"),
            "direction": eq_cand["direction"],
            "quantity": qty,
            "tick_size": eq_tick,
            "lot_size": lot_size,
            "entry_price": entry_px,
            "stop_loss": sl_px,
            "initial_stop_loss": sl_px,
            "target_price": tp_px,
            "entry_time": now_ist.isoformat(),
            "reason": eq_cand["reason"],
            "live": live,
        }

        if not live:
            print(f"Dry tick equity candidate: {eq_cand['symbol']} × {qty} @ ₹{entry_px}.")
            return
        outcome = _start_entry(client, state, trade_record, txn, client.dhan.MARKET, 0)
        return _entry_tick_result(client, state, outcome, quiet_scan)

    if live:
        save_state(state)
    if not quiet_scan:
        print(f"👁️ [SCAN COMPLETE — NO A+ SETUP] Equity: ₹{net_liq:,.2f} | Life: {tier['life_pct']}% | {idx_sig['reason']}")


def _execution_counts(proofs):
    counts = {}
    for proof in proofs:
        if proof:
            for oid in _proof_executions(proof):
                counts[oid] = counts.get(oid, 0) + 1
    return counts


def _actual_rows(journal):
    """Accept each fee-backed order execution at most once."""
    proofs = [_journal_proof(row) for row in journal]
    counts = _execution_counts(proofs)
    return [row for row, proof in zip(journal, proofs) if proof and _actual_charges(proof) is not None
            and all(counts[oid] == 1 for oid in _proof_executions(proof))]


def _extends_proof(proof, fresh):
    previous = _proof_executions(proof)
    current = _proof_executions(fresh)
    return previous.keys() == current.keys() and all(
        all(current[oid].get(key) == value for key, value in item.items())
        for oid, item in previous.items()
    )


def _save_actual_totals(state, actual):
    state["actual_realized_pnl_total"] = round(sum(row["net_pnl"] for row in actual), 2)
    state["actual_broker_charges_total"] = round(sum(row["actual_broker_charges"] for row in actual), 2)


def _reconcile_incomplete(day, reason):
    message = f"EOD reconciliation INCOMPLETE: {reason}"
    print(f"{message}. Cash Overnight: UNKNOWN")
    try:
        _eod_store().record(day, "reconcile-incomplete", message)
    except Exception:
        logger.exception("Unable to persist reconciliation incident")
    return 1


def cmd_reconcile(*, policy: Optional[RolePolicy] = None) -> int:
    """Reconcile from verified position, order, and fee evidence."""
    day = datetime.now(IST).date().isoformat()
    lock_fd = acquire_engine_lock("reconcile")
    if lock_fd is None:
        return _reconcile_incomplete(day, "another Survivor engine run holds the lock")
    try:
        with _state_transaction():
            return _reconcile_with_state(policy, day)
    except Exception:
        logger.exception("Reconciliation could not verify broker data or local storage")
        return _reconcile_incomplete(day, "broker data or local storage unavailable")
    finally:
        release_engine_lock(lock_fd)


def _reconcile_with_state(policy, day):
    state = load_state()
    if state.get("emergency_recovery", {}).get("status") == "pending" or state.get("active_trade"):
        return _reconcile_incomplete(day, "trade recovery pending")

    client = SurvivorDhanClient(policy=policy)
    with exit_lock(EXIT_LEDGER) as ledger:
        coordinator = _exit_coordinator(client)
        closure = coordinator.closure(ledger, settle=False, retain_replay_fence=True)
        if closure is None or ledger.get("replay_check") == "contradicted":
            return _reconcile_incomplete(day, "flat exposure could not be verified")
        book, _ = closure
        funds = response_data(client.dhan.get_fund_limits())
        avail = number(funds["availabelBalance"], allow_zero=True)
        utilized = number(funds["utilizedAmount"], allow_zero=True)
        net_liq = round(avail + utilized, 2)
        journal = _read_exit_journal()
        updated = journal.copy()
        original_proofs = [_journal_proof(row) for row in journal]
        today = [i for i, row in enumerate(journal) if str(row.get("entry_time", "")).startswith(day)]
        unresolved = False
        known_entries = [str(journal[i].get("order_id")) for i in today]
        for i in today:
            row = journal[i]
            identity = _trade_identity(row)
            if identity is None or known_entries.count(identity[0]) != 1:
                unresolved = True
                continue
            proof = original_proofs[i]
            if row.get("exit_proof") is not None and proof is None:
                return _reconcile_incomplete(day, "stored trade evidence is inconsistent")
            claimed = {oid for j, p in enumerate(original_proofs) if j != i and p
                       for oid in _proof_executions(p)}
            fills = _verified_trade_fills(client, ledger, row, claimed=claimed, closure=closure,
                                          known_entries=known_entries, verify_snapshot=False)
            if not fills or not fills[0]:
                if proof:
                    return _reconcile_incomplete(day, "stored trade evidence could not be corroborated")
                unresolved = True
                continue
            fresh, source = fills
            fresh["epoch"] = proof["epoch"] if proof else uuid4().hex
            if proof and not _extends_proof(proof, fresh):
                return _reconcile_incomplete(day, "stored trade evidence contradicts broker order details")
            updated[i] = dict(row, **_closure_fields(fresh))
            updated[i].setdefault("execution_source", source)
            if _actual_charges(fresh) is None:
                unresolved = True
        proposed_proofs = [_journal_proof(row) for row in updated]
        counts = _execution_counts(proposed_proofs)
        if any(count > 1 for count in counts.values()):
            return _reconcile_incomplete(day, "order executions are claimed by multiple trades")
        unattributed = any(order_fill(row) for oid, row in book.items() if oid not in counts)
        unresolved = unresolved or unattributed
        final_book, exposure = coordinator.snapshot()
        if final_book != book or any(exposure.values()):
            return _reconcile_incomplete(day, "position and order evidence changed during reconciliation")
        actual = _actual_rows(updated)
        if updated != journal:
            persist_exit_data(JOURNAL_FILE, updated)
        _save_actual_totals(state, actual)
        if ledger.get("replay_check") == "verification_required":
            saved = ledger["replay_executions"]
            for previous, fresh in zip(original_proofs, proposed_proofs):
                if (previous and previous["epoch"] == ledger["replay_epoch"]
                        and _proof_executions(previous) == saved):
                    ledger["replay_executions"] = _proof_executions(fresh)
                    break
            del ledger["replay_check"]
            persist_exit_data(EXIT_LEDGER, ledger)
        state.update(current_equity=net_liq, available_cash=avail)
        save_state(state)

    print(f"EOD BROKER RECONCILIATION REPORT — {day}")
    print(f"Equity drift: ₹{net_liq - RECONCILE_REFERENCE_EQUITY:+,.2f} vs ₹{RECONCILE_REFERENCE_EQUITY:,.2f} reference")
    print(f"Live account equity: ₹{net_liq:,.2f}")
    if actual:
        print(f"Verified net P&L: ₹{state['actual_realized_pnl_total']:+,.2f}")
        print(f"Actual broker charges: ₹{state['actual_broker_charges_total']:,.2f}")
    if unresolved:
        print(f"Estimated roundtrip charges per trade: ₹{ESTIMATED_ROUNDTRIP_CHARGES:,.2f}")
        return _reconcile_incomplete(day, "trade fills or actual charges unverified")
    print("Open positions remaining: 0 (100% Cash Overnight: True)")
    return 0


def cmd_premarket(*, policy: Optional[RolePolicy] = None) -> int:
    """Check readiness, with token/IP repair restricted to the explicit repair role."""
    policy = policy if policy is not None else _resolve_role("premarket")
    if policy.repair_ip:
        with _state_transaction():
            return _premarket_with_state(policy)
    return _premarket_with_state(policy)


def _premarket_with_state(policy):
    allow_repair = policy.repair_ip
    state = load_state(read_only=not allow_repair)
    if state["status"] == "DEAD_COMA":
        print("PRE-MARKET ACTION REQUIRED — survivor is in permanent coma.")
        return 1

    now = datetime.now(IST)
    issues = []
    try:
        client = SurvivorDhanClient(policy=policy)
        if allow_repair and (
            not client.tm.token_expiry
            or client.tm.token_expiry - datetime.now() < timedelta(hours=8)
        ):
            client.reconnect_with_fresh_token()
        ip_info = client.ensure_ip_whitelisted(allow_update=allow_repair)
        if not client.tm.access_token or not client.tm.token_expiry:
            issues.append("cached token unverified")
        if not isinstance(ip_info, dict) or ip_info.get("ordersAllowed") is not True:
            issues.append("broker order permission unverified or denied")
    except Exception:
        print("PRE-MARKET ACTION REQUIRED — broker authentication or IP check unavailable.")
        return 1

    try:
        exposure = verified_positions(client.dhan)
        if any(exposure.values()):
            issues.append("open positions present")
    except Exception:
        exposure = {}
        issues.append("positions unverified")
    try:
        pending = pending_orders(client.dhan, exposure)
        if any(pending.values()):
            issues.append(f"pending orders ({pending['entry-capable']} entry-capable, "
                          f"{pending['protective']} protective)")
    except Exception:
        issues.append("orders unverified")
    try:
        funds = response_data(client.dhan.get_fund_limits())
        avail = number(funds["availabelBalance"], allow_zero=True)
        net_liq = avail + number(funds["utilizedAmount"], allow_zero=True)
        if not math.isfinite(net_liq):
            raise ValueError("Invalid account equity")
    except Exception:
        issues.append("funds unverified")

    idx_checks = []
    try:
        calendar = ExchangeCalendar(BASE_DIR)
        opening, _ = calendar.expected_bars(now, allow_prior=True)
    except (OSError, TypeError, ValueError, KeyError):
        issues.append("exchange calendar unverified or session unavailable")
    else:
        for name, cfg in INDEX_UNIVERSE.items():
            sid = cfg["security_id"]
            try:
                # Start no later than the expected session, including long closures.
                days_back = max(4, (now.date() - opening.date()).days)
                response = client._candle_response(sid, "IDX_I", "INDEX", days_back, now)
                checked_at = datetime.now(IST)
                expected = calendar.expected_bars(checked_at, allow_prior=True)
                if expected[0] != opening:
                    raise ValueError("Exchange session changed during checks")
                times, bars = checked_bars(response, checked_at, expected)
            except Exception:
                issues.append(f"{name} bars unverified")
                continue
            try:
                expiry = broker_expiry(client.dhan, sid, calendar, now.date())
            except Exception:
                issues.append(f"{name} expiry unverified or denied by policy")
                continue
            idx_checks.append(f"{name} | close {bars['close'][-1]:.1f} | "
                              f"bar {times[-1].isoformat()} | expiry {expiry}")

    if not issues and (
        opening.date() != now.date() and datetime.now(IST) >= calendar.sessions[now.date()][0]
    ):
        issues.append("exchange opened during premarket checks")
    if issues:
        print(f"PRE-MARKET ACTION REQUIRED — {now.isoformat()}")
        for issue in issues:
            print(f"  {issue}")
        return 1

    if allow_repair:
        today = now.date().isoformat()
        if state.get("daily_date") != today:
            state.update(daily_date=today, daily_start_equity=net_liq, daily_trades_count=0,
                         daily_consecutive_losses=0, daily_halted=False, daily_halt_reason="",
                         last_sl_direction=None, last_sl_time=None)
        state.update(current_equity=net_liq, available_cash=avail)
        save_state(state)
    print(f"PRE-MARKET SYSTEM CHECK PASSED — {now.isoformat()}")
    print(f"Account equity ₹{net_liq:,.2f} | no open positions or pending orders")
    for line in idx_checks:
        print(f"  {line}")
    return 0


def main():
    parser = argparse.ArgumentParser(description="Dhan Survivor Autonomous Trading Organism")
    parser.add_argument("action", choices=["status", "premarket", "tick", "reconcile", "flatten", "eod-alerts", "simulate-coma-test"], help="Action to run")
    parser.add_argument("--live", action="store_true", help="Enable the requested live action")
    parser.add_argument("--repair", action="store_true", help="Permit token and IP repair with premarket --live")
    parser.add_argument("--quiet", action="store_true", help="Silent on idle/no-op scans (for zero-token no_agent=True cron jobs)")
    parser.add_argument("--scheduled", action="store_true", help="Apply scheduled EOD dispatch policy")
    args = parser.parse_args()
    if args.scheduled and args.action != "flatten":
        parser.error("--scheduled is only valid for flatten")
    if args.repair and args.action != "premarket":
        parser.error("--repair is only valid for premarket")
    _configure_logging()
    policy = _resolve_role(args.action, live=args.live, repair=args.repair)

    if args.action == "status":
        cmd_status(policy=policy)
    elif args.action == "premarket":
        return cmd_premarket(policy=policy)
    elif args.action == "tick":
        if cmd_tick(quiet_scan=args.quiet, policy=policy):
            sys.exit(1)
    elif args.action == "reconcile":
        return cmd_reconcile(policy=policy)
    elif args.action == "flatten":
        if not policy.flatten:
            parser.error("flatten requires --live and SURVIVOR_LIVE_TRADING=1")
        if cmd_flatten(policy, scheduled=args.scheduled):
            sys.exit(1)
    elif args.action == "eod-alerts":
        _eod_store().drain(send_telegram)
    elif args.action == "simulate-coma-test":
        # Non-destructive self-test of the coma/obituary logic using a mock state copy
        print("Running non-destructive self-test of Option 2 Permanent Coma logic...")
        tier_test = get_survival_tier(3250.0)
        assert tier_test["tier"] == "DEAD", f"Expected DEAD tier, got {tier_test}"
        print("✅ Mortality threshold check verified: ₹3,250.00 <= ₹3,300.00 triggers DEAD_COMA.")


if __name__ == "__main__":
    try:
        if main():
            sys.exit(1)
    except StateUnavailable as exc:
        print(str(exc))
        sys.exit(1)
