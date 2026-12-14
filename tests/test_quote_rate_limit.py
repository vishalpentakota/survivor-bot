"""Deterministic tests for the hardened shared Dhan Full Quote (1 req/s) rate limiter."""

from datetime import datetime, timedelta
import gc
import json
import multiprocessing
import os
from pathlib import Path
import shutil
import signal
import stat
import sys
import tempfile
import threading
import time
import unittest
from unittest.mock import MagicMock, patch
import weakref

APP = Path(__file__).resolve().parents[1] / "app"
if str(APP) not in sys.path:
    sys.path.insert(0, str(APP))

import cloud_guard
from eod_ownership import IST
import market_preflight
from verified_exit import _flock_exclusive


class FakeClock:
    """Realistic paired monotonic + wall + IST datetime clock driven by fake sleep."""

    def __init__(self, start_mono=1000.0, start_wall=1795409400.0, start_dt=None, boot_id="boot-1"):
        self.mono = float(start_mono)
        self.wall = float(start_wall)
        self.dt = start_dt or datetime(2026, 11, 23, 10, 0, 0, tzinfo=IST)
        self.boot_id = boot_id
        self.sleeps = []

    def monotonic(self):
        return self.mono

    def time(self):
        return self.wall

    def now_ist(self):
        return self.dt

    def get_boot_id(self):
        return self.boot_id

    def advance(self, seconds):
        self.mono += seconds
        self.wall += seconds
        self.dt += timedelta(seconds=seconds)

    def sleep(self, seconds):
        self.sleeps.append(seconds)
        self.advance(seconds)


def _make_calendar(directory):
    Path(directory, "exchange_calendar.json").write_text(json.dumps({
        "source": "Quote rate-limit test calendar",
        "sessions": {"2026-11-23": ["09:15", "15:30"]},
    }), encoding="utf-8")
    return market_preflight.ExchangeCalendar(directory)


def _ok_quote(price, stamp_dt, segment="NSE_EQ", security_id="23"):
    return {
        "status": "success",
        "data": {"data": {segment: {str(security_id): {
            "last_price": price,
            "last_trade_time": stamp_dt.isoformat(),
        }}}},
    }


def _state_path_for(lock_path):
    return f"{lock_path}.state"


class QuoteRateLimitTests(unittest.TestCase):
    def setUp(self):
        self.tmp = self.enterContext(tempfile.TemporaryDirectory(prefix="survivor_qrl_"))
        self.lock_path = os.path.join(self.tmp, ".dhan_quote_rate_limit.lock")
        self.state_path = _state_path_for(self.lock_path)
        self.cal = _make_calendar(self.tmp)
        self.clock = FakeClock()

    def _make_limiter(
        self,
        *,
        lock_path=None,
        min_interval=1.1,
        max_wait=5.0,
        poll_interval=0.02,
        max_request_timeout=60.0,
        clock=None,
    ):
        clk = clock or self.clock
        return market_preflight.QuoteRateLimiter(
            lock_path=self.lock_path if lock_path is None else lock_path,
            min_interval=min_interval,
            max_wait=max_wait,
            poll_interval=poll_interval,
            max_request_timeout=max_request_timeout,
            monotonic=clk.monotonic,
            wall_time=clk.time,
            sleep=clk.sleep,
            boot_id=clk.get_boot_id,
        )

    def _patch_default_limiter(self, **kwargs):
        limiter = self._make_limiter(**kwargs)
        self.enterContext(patch.object(market_preflight, "_DEFAULT_QUOTE_LIMITER", limiter))
        return limiter

    def _waitpid_bounded(self, pid, *, timeout=5.0, label="forked child"):
        """Reap `pid` within `timeout` seconds; SIGKILL and fail test if it hangs."""
        deadline = time.monotonic() + timeout
        while True:
            done_pid, status = os.waitpid(pid, os.WNOHANG)
            if done_pid == pid:
                return status
            if time.monotonic() >= deadline:
                try:
                    os.kill(pid, signal.SIGKILL)
                except ProcessLookupError:
                    pass
                reap_deadline = time.monotonic() + 2.0
                while time.monotonic() < reap_deadline:
                    try:
                        reaped, _ = os.waitpid(pid, os.WNOHANG)
                    except ChildProcessError:
                        break
                    if reaped == pid:
                        break
                    time.sleep(0.01)
                self.fail(f"{label} (pid={pid}) exceeded bounded wait ({timeout:.2f}s) and was killed")
            time.sleep(0.01)

    # ------------------------------------------------------------------
    # Core pacing, freshness, SDK failure, and engine fail-closed tests
    # ------------------------------------------------------------------

    def test_in_process_burst_paced_across_latest_quote_and_readonly_broker_without_double_gating(self):
        self._patch_default_limiter(min_interval=1.1)
        send_times = []
        sdk = MagicMock()

        def quote_side_effect(*, securities):
            send_times.append(self.clock.monotonic())
            seg, ids = next(iter(securities.items()))
            return _ok_quote(100.5, self.clock.now_ist(), segment=seg, security_id=ids[0])

        sdk.quote_data.side_effect = quote_side_effect
        guarded = cloud_guard.ReadOnlyBroker(sdk, policy=cloud_guard.READ_ONLY)

        self.assertEqual(market_preflight.latest_quote(guarded, "23", "NSE_EQ", self.cal, self.clock.now_ist), 100.5)
        self.clock.advance(0.15)
        raw = guarded.quote_data(securities={"NSE_EQ": [23]})
        self.assertEqual(raw["status"], "success")
        self.clock.advance(0.20)
        self.assertEqual(market_preflight.latest_quote(sdk, "23", "NSE_EQ", self.cal, self.clock.now_ist), 100.5)
        self.clock.advance(0.10)
        self.assertEqual(market_preflight.latest_quote(guarded, "23", "NSE_EQ", self.cal, self.clock.now_ist), 100.5)

        self.assertEqual(sdk.quote_data.call_count, 4)
        gaps = [b - a for a, b in zip(send_times, send_times[1:])]
        for gap in gaps:
            self.assertGreaterEqual(gap, 1.1 - 1e-9, f"Quote burst violated 1 req/s gate: {gaps}")
        self.assertEqual(len(self.clock.sleeps), 3)
        for write_method in ("place_order", "modify_order", "cancel_order"):
            getattr(sdk, write_method).assert_not_called()

    def test_final_freshness_gate_rejects_quote_that_becomes_stale_after_rate_limit_wait(self):
        self._patch_default_limiter(min_interval=1.1)
        sdk = MagicMock()
        sdk.quote_data.return_value = _ok_quote(100.0, self.clock.now_ist())
        self.assertEqual(market_preflight.latest_quote(sdk, "23", "NSE_EQ", self.cal, self.clock.now_ist), 100.0)

        stale_stamp = self.clock.now_ist() - timedelta(seconds=29.5)
        sdk.quote_data.return_value = _ok_quote(101.0, stale_stamp)
        with self.assertRaisesRegex(ValueError, "Stale or future quote timestamp"):
            market_preflight.latest_quote(sdk, "23", "NSE_EQ", self.cal, self.clock.now_ist)
        self.assertEqual(sdk.quote_data.call_count, 2)

    def test_mock_sdk_failure_and_null_remarks_no_duplicate_retry_and_next_call_still_paced(self):
        self._patch_default_limiter(min_interval=1.1)
        send_times = []
        sdk = MagicMock()

        def fail_exc(*, securities):
            send_times.append(self.clock.monotonic())
            raise ConnectionError("simulated SDK transport error")

        sdk.quote_data.side_effect = fail_exc
        guarded = cloud_guard.ReadOnlyBroker(sdk, policy=cloud_guard.READ_ONLY)

        with self.assertRaises(ConnectionError):
            market_preflight.latest_quote(guarded, "23", "NSE_EQ", self.cal, self.clock.now_ist)
        self.assertEqual(sdk.quote_data.call_count, 1)

        def fail_null_remarks(*, securities):
            send_times.append(self.clock.monotonic())
            return {"status": "failure", "remarks": None, "data": ""}

        sdk.quote_data.side_effect = fail_null_remarks
        self.clock.advance(0.15)
        with self.assertRaisesRegex(ValueError, "Quote rejected"):
            market_preflight.latest_quote(guarded, "23", "NSE_EQ", self.cal, self.clock.now_ist)
        self.assertEqual(sdk.quote_data.call_count, 2)
        self.assertGreaterEqual(send_times[1] - send_times[0], 1.1 - 1e-9)

        for write_method in ("place_order", "modify_order", "cancel_order"):
            getattr(sdk, write_method).assert_not_called()

    def test_bounded_wait_fails_closed_on_contended_lock_or_insufficient_budget(self):
        sdk = MagicMock()
        sdk.quote_data.return_value = _ok_quote(100.0, self.clock.now_ist())

        # Contended flock held by another fd -> fails closed at max_wait without calling SDK
        holder_fd = os.open(self.lock_path, os.O_CREAT | os.O_RDWR, 0o600)
        try:
            _flock_exclusive(holder_fd, nonblocking=True)
            self._patch_default_limiter(min_interval=1.1, max_wait=0.5, poll_interval=0.1)
            with self.assertRaises(market_preflight.QuoteRateLimitError):
                market_preflight.latest_quote(sdk, "23", "NSE_EQ", self.cal, self.clock.now_ist)
        finally:
            os.close(holder_fd)
        sdk.quote_data.assert_not_called()
        self.assertLessEqual(sum(self.clock.sleeps), 0.5 + 1e-9)

        # Fresh lock path: required interval exceeds max_wait -> fails closed immediately
        fresh_lock = os.path.join(self.tmp, ".fresh.lock")
        self.clock.sleeps.clear()
        self._patch_default_limiter(lock_path=fresh_lock, min_interval=1.1, max_wait=0.4, poll_interval=0.1)
        self.assertEqual(market_preflight.latest_quote(sdk, "23", "NSE_EQ", self.cal, self.clock.now_ist), 100.0)
        self.clock.advance(0.1)
        with self.assertRaises(market_preflight.QuoteRateLimitError):
            market_preflight.latest_quote(sdk, "23", "NSE_EQ", self.cal, self.clock.now_ist)
        self.assertEqual(sdk.quote_data.call_count, 1)
        self.assertEqual(self.clock.sleeps, [])

    def test_engine_get_latest_tick_ltp_fails_closed_on_rate_limit_error_with_no_order_writes(self):
        import survivor_engine as se

        self._patch_default_limiter(min_interval=1.1, max_wait=0.2, poll_interval=0.05)
        # Create lock file and corrupt state file
        os.close(os.open(self.lock_path, os.O_CREAT | os.O_RDWR, 0o600))
        fd = os.open(self.state_path, os.O_CREAT | os.O_RDWR, 0o600)
        os.write(fd, b"{bad-state")
        os.close(fd)

        sdk = MagicMock()
        guarded = cloud_guard.ReadOnlyBroker(sdk, policy=cloud_guard.RolePolicy(trade=True))
        fake_client = MagicMock(dhan=guarded, _policy=cloud_guard.RolePolicy(trade=True))

        with (patch.object(se, "BASE_DIR", self.tmp),
              patch.object(se, "_exchange_calendar", return_value=self.cal)):
            ltp = se._get_latest_tick_ltp(fake_client, "23", "NSE_EQ", "EQUITY")
            self.assertIsNone(ltp)
            trade = {
                "security_id": "23", "exchange_segment": "NSE_EQ", "instrument_type": "EQUITY",
                "tick_size": 0.05, "lot_size": 1, "quantity": 1, "stop_loss": 95.0,
            }
            with patch.object(se, "_entry_market_open", return_value=True):
                outcome = se._start_entry(fake_client, {"status": "ALIVE"}, trade, "BUY", "LIMIT", 100.0)
            self.assertEqual(outcome, "denied")

        sdk.quote_data.assert_not_called()
        for write_method in ("place_order", "modify_order", "cancel_order"):
            getattr(sdk, write_method).assert_not_called()

    # ------------------------------------------------------------------
    # Issue (1): Lock held through actual SDK call + post-call cooldown;
    #            forced adversarial interleaving with 2 independent procs
    # ------------------------------------------------------------------

    def test_issue1_lock_held_through_sdk_call_prevents_adversarial_interleaving_two_processes(self):
        """Process A pauses inside quote_data while B attempts to send immediately.

        With the lock held through quote_data and post-call completion timestamp written
        before releasing flock, B must wait until A finishes AND min_interval elapses.
        """
        interval = 0.25
        a_pause = 0.25
        log_path = os.path.join(self.tmp, "interleave.jsonl")
        a_entered = os.path.join(self.tmp, "a_entered.flag")

        ctx = multiprocessing.get_context("fork")

        def _proc_a():
            limiter = market_preflight.QuoteRateLimiter(
                lock_path=self.lock_path,
                min_interval=interval,
                max_wait=5.0,
                poll_interval=0.01,
            )

            def slow_quote():
                # Verify lock is STILL held while inside quote_data!
                probe_fd = os.open(self.lock_path, os.O_RDWR)
                try:
                    try:
                        _flock_exclusive(probe_fd, nonblocking=True)
                        # If we got the lock, the limiter released it before quote_data -> BUG!
                        os._exit(99)
                    except BlockingIOError:
                        pass
                finally:
                    os.close(probe_fd)

                t_enter = time.monotonic()
                Path(a_entered).write_text("IN", encoding="utf-8")
                time.sleep(a_pause)
                t_send = time.monotonic()
                with open(log_path, "a", encoding="utf-8") as f:
                    f.write(json.dumps({
                        "proc": "A", "pid": os.getpid(),
                        "enter": t_enter, "send": t_send,
                    }) + "\n")
                    f.flush()
                return {"status": "success"}

            res = limiter.call(slow_quote)
            assert res["status"] == "success"
            os._exit(0)

        def _proc_b():
            limiter = market_preflight.QuoteRateLimiter(
                lock_path=self.lock_path,
                min_interval=interval,
                max_wait=5.0,
                poll_interval=0.01,
            )
            while not os.path.exists(a_entered):
                time.sleep(0.005)

            def fast_quote():
                t_send = time.monotonic()
                with open(log_path, "a", encoding="utf-8") as f:
                    f.write(json.dumps({
                        "proc": "B", "pid": os.getpid(),
                        "enter": t_send, "send": t_send,
                    }) + "\n")
                    f.flush()
                return {"status": "success"}

            res = limiter.call(fast_quote)
            assert res["status"] == "success"
            os._exit(0)

        pa = ctx.Process(target=_proc_a)
        pb = ctx.Process(target=_proc_b)
        pa.start()
        pb.start()
        try:
            pa.join(timeout=10)
            pb.join(timeout=10)
            self.assertFalse(pa.is_alive())
            self.assertFalse(pb.is_alive())
            self.assertEqual(pa.exitcode, 0, f"Proc A failed (exitcode={pa.exitcode})")
            self.assertEqual(pb.exitcode, 0, f"Proc B failed (exitcode={pb.exitcode})")
        finally:
            for p in (pa, pb):
                if p.is_alive():
                    p.kill()
                    p.join(timeout=2)

        rows = [json.loads(line) for line in Path(log_path).read_text(encoding="utf-8").splitlines() if line.strip()]
        self.assertEqual(len(rows), 2)
        by_proc = {r["proc"]: r for r in rows}
        self.assertNotEqual(by_proc["A"]["pid"], by_proc["B"]["pid"])
        # B must start at least `interval` AFTER A sent/finished (never overlapping!)
        gap = by_proc["B"]["send"] - by_proc["A"]["send"]
        self.assertGreaterEqual(gap, interval - 0.02, f"Adversarial interleaving gap too small: {gap:.4f}s")

    def test_issue1_concurrent_multiprocess_pacing_and_stable_inode(self):
        """Two independent processes serialize quote_data calls and preserve the lock inode."""
        interval = 0.15
        calls_per_proc = 3
        log_path = os.path.join(self.tmp, "mp_sends.jsonl")
        start_file = os.path.join(self.tmp, "go.flag")

        # Initialize lock + state via one clean call, then record stable lock inode
        init_limiter = market_preflight.QuoteRateLimiter(
            lock_path=self.lock_path, min_interval=interval, max_wait=5.0, poll_interval=0.01
        )
        init_limiter.call(lambda: {"status": "success"})
        initial_ino = os.stat(self.lock_path).st_ino

        ctx = multiprocessing.get_context("fork")

        def _worker():
            market_preflight.QUOTE_RATE_LIMIT_FILE = self.lock_path
            market_preflight.QUOTE_MIN_INTERVAL_SECONDS = interval
            market_preflight.QUOTE_MAX_WAIT_SECONDS = 5.0
            market_preflight._DEFAULT_QUOTE_LIMITER = market_preflight.QuoteRateLimiter()

            class MockSDK:
                def quote_data(self, *, securities):
                    ts = time.monotonic()
                    with open(log_path, "a", encoding="utf-8") as f:
                        f.write(json.dumps({"pid": os.getpid(), "mono": ts}) + "\n")
                        f.flush()
                    return {"status": "success", "data": {"data": {"NSE_EQ": {"23": {"last_price": 100.0}}}}}

            broker = cloud_guard.ReadOnlyBroker(MockSDK(), policy=cloud_guard.READ_ONLY)
            while not os.path.exists(start_file):
                time.sleep(0.005)
            for _ in range(calls_per_proc):
                res = broker.quote_data(securities={"NSE_EQ": [23]})
                assert res["status"] == "success"
            os._exit(0)

        procs = [ctx.Process(target=_worker) for _ in range(2)]
        for p in procs:
            p.start()
        try:
            Path(start_file).write_text("GO", encoding="utf-8")
            for p in procs:
                p.join(timeout=15)
                self.assertFalse(p.is_alive())
                self.assertEqual(p.exitcode, 0)
        finally:
            for p in procs:
                if p.is_alive():
                    p.kill()
                    p.join(timeout=2)

        self.assertEqual(os.stat(self.lock_path).st_ino, initial_ino)
        rows = [json.loads(line) for line in Path(log_path).read_text(encoding="utf-8").splitlines() if line.strip()]
        self.assertEqual(len(rows), 2 * calls_per_proc)
        self.assertEqual(len({r["pid"] for r in rows}), 2)
        rows.sort(key=lambda r: r["mono"])
        gaps = [b["mono"] - a["mono"] for a, b in zip(rows, rows[1:])]
        for gap in gaps:
            self.assertGreaterEqual(gap, interval - 0.02, f"Cross-process quote burst detected: {gaps}")

    # ------------------------------------------------------------------
    # Issue (2): No fail-open on empty/truncated/partial state; durable
    #            pre-call lease covering timeout+interval; post-call
    #            completion; no permanent wedge; fsync error handling
    # ------------------------------------------------------------------

    def test_issue2_empty_and_partial_state_never_fail_open_and_recover_after_lease(self):
        sdk = MagicMock()
        sdk.quote_data.return_value = _ok_quote(100.0, self.clock.now_ist())
        self._patch_default_limiter(min_interval=1.1, max_wait=5.0, max_request_timeout=20.0)

        # Initial valid call establishes lock + state files
        self.assertEqual(market_preflight.latest_quote(sdk, "23", "NSE_EQ", self.cal, self.clock.now_ist), 100.0)
        self.assertEqual(sdk.quote_data.call_count, 1)

        # Case A: State file truncated to 0 bytes -> MUST NOT fail open!
        fd = os.open(self.state_path, os.O_WRONLY | os.O_TRUNC)
        os.close(fd)
        with self.assertRaises(market_preflight.QuoteRateLimitError):
            market_preflight.latest_quote(sdk, "23", "NSE_EQ", self.cal, self.clock.now_ist)
        self.assertEqual(sdk.quote_data.call_count, 1)

        # During the conservative recovery lease (20.0 + 1.1 = 21.1s), calls fail closed
        self.clock.advance(5.0)
        with self.assertRaises(market_preflight.QuoteRateLimitError):
            market_preflight.latest_quote(sdk, "23", "NSE_EQ", self.cal, self.clock.now_ist)
        self.assertEqual(sdk.quote_data.call_count, 1)

        # Once the conservative recovery lease expires -> recovers cleanly (no permanent wedge!)
        self.clock.advance(16.2)
        sdk.quote_data.return_value = _ok_quote(102.0, self.clock.now_ist())
        self.assertEqual(market_preflight.latest_quote(sdk, "23", "NSE_EQ", self.cal, self.clock.now_ist), 102.0)
        self.assertEqual(sdk.quote_data.call_count, 2)

        # Case B: Partial/corrupt JSON -> MUST NOT fail open, arms recovery lease, recovers after lease
        fd = os.open(self.state_path, os.O_WRONLY | os.O_TRUNC)
        os.write(fd, b'{"version": 2, "phase": "in_fligh')
        os.close(fd)
        with self.assertRaises(market_preflight.QuoteRateLimitError):
            market_preflight.latest_quote(sdk, "23", "NSE_EQ", self.cal, self.clock.now_ist)
        self.assertEqual(sdk.quote_data.call_count, 2)

        self.clock.advance(21.2)
        sdk.quote_data.return_value = _ok_quote(103.0, self.clock.now_ist())
        self.assertEqual(market_preflight.latest_quote(sdk, "23", "NSE_EQ", self.cal, self.clock.now_ist), 103.0)
        self.assertEqual(sdk.quote_data.call_count, 3)

    def test_issue2_process_death_mid_call_leaves_durable_pre_call_lease_blocking_early_next_call(self):
        """If Process A dies (os._exit) inside quote_data, its pre-call lease blocks Process B."""
        ctx = multiprocessing.get_context("fork")

        def _dying_worker():
            limiter = market_preflight.QuoteRateLimiter(
                lock_path=self.lock_path,
                min_interval=1.1,
                max_wait=5.0,
                max_request_timeout=30.0,
            )

            def crash_mid_call():
                os._exit(42)

            limiter.call(crash_mid_call)

        p = ctx.Process(target=_dying_worker)
        p.start()
        try:
            p.join(timeout=10)
            self.assertFalse(p.is_alive(), "Dying worker exceeded bounded wait")
            self.assertEqual(p.exitcode, 42)
        finally:
            if p.is_alive():
                p.kill()
                p.join(timeout=2)

        # State file must contain durable in_flight lease covering max_request_timeout + min_interval
        state = json.loads(Path(self.state_path).read_text(encoding="utf-8"))
        self.assertEqual(state["phase"], "in_flight")
        self.assertGreaterEqual(state["until_mono"] - state["started_mono"], 31.1 - 1e-6)

        # Next process with 0.3s budget must fail closed immediately without calling SDK
        sdk = MagicMock()
        next_limiter = market_preflight.QuoteRateLimiter(
            lock_path=self.lock_path,
            min_interval=1.1,
            max_wait=0.3,
            max_request_timeout=30.0,
        )
        t0 = time.monotonic()
        with self.assertRaises(market_preflight.QuoteRateLimitError):
            next_limiter.call(sdk.quote_data)
        elapsed = time.monotonic() - t0
        self.assertLess(elapsed, 0.25)
        sdk.quote_data.assert_not_called()

    def test_issue2_fsync_failure_fails_closed_without_calling_sdk_or_corrupting_prior_state(self):
        sdk = MagicMock()
        sdk.quote_data.return_value = _ok_quote(100.0, self.clock.now_ist())
        self._patch_default_limiter(min_interval=1.1, max_wait=5.0, max_request_timeout=20.0)

        # First call succeeds and writes durable state
        self.assertEqual(market_preflight.latest_quote(sdk, "23", "NSE_EQ", self.cal, self.clock.now_ist), 100.0)
        prior_state_bytes = Path(self.state_path).read_bytes()
        self.clock.advance(2.0)

        # Inject fsync failure on pre-call lease write -> must fail closed BEFORE calling SDK
        # and leave prior state file intact!
        with patch.object(market_preflight.os, "fsync", side_effect=OSError("simulated fsync EIO")):
            with self.assertRaises(market_preflight.QuoteRateLimitError):
                market_preflight.latest_quote(sdk, "23", "NSE_EQ", self.cal, self.clock.now_ist)
        self.assertEqual(sdk.quote_data.call_count, 1)
        self.assertEqual(Path(self.state_path).read_bytes(), prior_state_bytes)

        # Inject fsync failure ONLY on post-call completion write -> pre-call lease remains intact on disk
        real_fsync = os.fsync
        fsync_calls = [0]

        def fail_on_post_call_fsync(fd):
            fsync_calls[0] += 1
            # Pre-call lease does 2 fsyncs (file + dir); fail on 3rd (post-call file fsync)
            if fsync_calls[0] >= 3:
                raise OSError("simulated post-call fsync EIO")
            return real_fsync(fd)

        sdk.quote_data.return_value = _ok_quote(101.0, self.clock.now_ist())
        with patch.object(market_preflight.os, "fsync", side_effect=fail_on_post_call_fsync):
            with self.assertRaises(market_preflight.QuoteRateLimitError):
                market_preflight.latest_quote(sdk, "23", "NSE_EQ", self.cal, self.clock.now_ist)
        self.assertEqual(sdk.quote_data.call_count, 2)
        state = json.loads(Path(self.state_path).read_text(encoding="utf-8"))
        self.assertEqual(state["phase"], "in_flight")

    # ------------------------------------------------------------------
    # Issue (3): Boot ID persistence + reboot with larger new uptime +
    #            wall NTP forward/backward jumps
    # ------------------------------------------------------------------

    def test_issue3_reboot_with_larger_new_uptime_does_not_fail_open_and_ntp_jumps_handled(self):
        self._patch_default_limiter(min_interval=1.1, max_wait=5.0, max_request_timeout=20.0)
        sdk = MagicMock()
        send_times = []

        def record(*, securities):
            send_times.append(self.clock.monotonic())
            return _ok_quote(100.0, self.clock.now_ist())

        sdk.quote_data.side_effect = record
        market_preflight.latest_quote(sdk, "23", "NSE_EQ", self.cal, self.clock.now_ist)

        # 1. Same boot + NTP wall jump FORWARD by 60s while mono only advanced 0.2s -> MUST wait 0.9s
        self.clock.mono += 0.2
        self.clock.wall += 60.0
        self.clock.sleeps.clear()
        market_preflight.latest_quote(sdk, "23", "NSE_EQ", self.cal, self.clock.now_ist)
        self.assertAlmostEqual(sum(self.clock.sleeps), 0.9, places=6)

        # 2. Same boot + NTP wall jump BACKWARD by 30s while mono only advanced 0.2s -> MUST wait 0.9s
        self.clock.mono += 0.2
        self.clock.wall -= 30.0
        self.clock.sleeps.clear()
        market_preflight.latest_quote(sdk, "23", "NSE_EQ", self.cal, self.clock.now_ist)
        self.assertAlmostEqual(sum(self.clock.sleeps), 0.9, places=6)

        # 3. REBOOT (boot_id changes) where new uptime (5000.0) is LARGER than old mono (~1002.2),
        #    while wall only advanced 0.2s -> MUST NOT fail open; must wait 0.9s!
        self.clock.boot_id = "boot-2"
        self.clock.mono = 5000.0
        self.clock.wall += 0.2
        self.clock.sleeps.clear()
        market_preflight.latest_quote(sdk, "23", "NSE_EQ", self.cal, self.clock.now_ist)
        self.assertAlmostEqual(sum(self.clock.sleeps), 0.9, places=6)

        # 4. REBOOT (boot_id changes) + new uptime LARGER (9000.0) + wall jumped BACKWARD 30s ->
        #    conservative full min_interval wait (1.1s)!
        self.clock.boot_id = "boot-3"
        self.clock.mono = 9000.0
        self.clock.wall -= 30.0
        self.clock.sleeps.clear()
        market_preflight.latest_quote(sdk, "23", "NSE_EQ", self.cal, self.clock.now_ist)
        self.assertAlmostEqual(sum(self.clock.sleeps), 1.1, places=6)

        # 5. REBOOT (boot_id changes) with normal 60s wall elapsed and small new uptime (5.0) ->
        #    proceeds immediately without stall!
        self.clock.boot_id = "boot-4"
        self.clock.mono = 5.0
        self.clock.wall += 60.0
        self.clock.sleeps.clear()
        market_preflight.latest_quote(sdk, "23", "NSE_EQ", self.cal, self.clock.now_ist)
        self.assertEqual(self.clock.sleeps, [])

        # 6. REBOOT during an active in_flight lease with larger new uptime and only 2s wall elapsed ->
        #    MUST fail closed (does not fail open on larger new uptime)!
        in_flight_state = {
            "version": 2,
            "phase": "in_flight",
            "boot_id": "boot-4",
            "pid": 99999,
            "started_mono": 5.0,
            "started_wall": self.clock.wall,
            "until_mono": 26.1,
            "until_wall": self.clock.wall + 21.1,
        }
        Path(self.state_path).write_text(json.dumps(in_flight_state), encoding="utf-8")
        os.chmod(self.state_path, 0o600)
        self.clock.boot_id = "boot-5"
        self.clock.mono = 5000.0  # larger than until_mono=26.1
        self.clock.wall += 2.0    # 19.1s of lease still remaining
        with self.assertRaises(market_preflight.QuoteRateLimitError):
            market_preflight.latest_quote(sdk, "23", "NSE_EQ", self.cal, self.clock.now_ist)

        # 7. Missing boot_id (None) with wall jump backward -> conservative full min_interval wait
        self.clock.boot_id = None
        completed_state = {
            "version": 2,
            "phase": "completed",
            "boot_id": None,
            "pid": 99999,
            "completed_mono": 100.0,
            "completed_wall": self.clock.wall,
            "until_mono": 101.1,
            "until_wall": self.clock.wall + 1.1,
        }
        Path(self.state_path).write_text(json.dumps(completed_state), encoding="utf-8")
        os.chmod(self.state_path, 0o600)
        self.clock.mono = 500.0
        self.clock.wall -= 15.0
        self.clock.sleeps.clear()
        market_preflight.latest_quote(sdk, "23", "NSE_EQ", self.cal, self.clock.now_ist)
        self.assertAlmostEqual(sum(self.clock.sleeps), 1.1, places=6)

    # ------------------------------------------------------------------
    # Issue (4): Reject symlink, nonregular, wrong-owner, permissive mode,
    #            and path replacement inode split
    # ------------------------------------------------------------------

    def test_issue4_rejects_symlink_nonregular_wrong_owner_permissive_and_inode_split(self):
        sdk = MagicMock()
        sdk.quote_data.return_value = _ok_quote(100.0, self.clock.now_ist())

        # 1. Symlink lock file -> rejected
        sym_lock = os.path.join(self.tmp, "sym.lock")
        target = os.path.join(self.tmp, "real_target")
        Path(target).write_text("", encoding="utf-8")
        os.chmod(target, 0o600)
        os.symlink(target, sym_lock)
        limiter = self._make_limiter(lock_path=sym_lock)
        with self.assertRaises(market_preflight.QuoteRateLimitError):
            limiter.call(sdk.quote_data)
        sdk.quote_data.assert_not_called()

        # 2. Symlink state file -> rejected (and target untouched)
        sym_state_lock = os.path.join(self.tmp, "symstate.lock")
        os.close(os.open(sym_state_lock, os.O_CREAT | os.O_RDWR, 0o600))
        secret = os.path.join(self.tmp, "secret.txt")
        Path(secret).write_text("DO_NOT_OVERWRITE", encoding="utf-8")
        os.chmod(secret, 0o600)
        os.symlink(secret, _state_path_for(sym_state_lock))
        limiter = self._make_limiter(lock_path=sym_state_lock)
        with self.assertRaises(market_preflight.QuoteRateLimitError):
            limiter.call(sdk.quote_data)
        self.assertEqual(Path(secret).read_text(encoding="utf-8"), "DO_NOT_OVERWRITE")
        sdk.quote_data.assert_not_called()

        # 3. Non-regular lock file: directory -> rejected
        dir_lock = os.path.join(self.tmp, "dir.lock")
        os.mkdir(dir_lock, 0o700)
        limiter = self._make_limiter(lock_path=dir_lock)
        with self.assertRaises(market_preflight.QuoteRateLimitError):
            limiter.call(sdk.quote_data)
        sdk.quote_data.assert_not_called()

        # 4. Non-regular lock file: FIFO (named pipe) -> rejected immediately without hanging
        fifo_lock = os.path.join(self.tmp, "fifo.lock")
        os.mkfifo(fifo_lock, 0o600)
        limiter = self._make_limiter(lock_path=fifo_lock)
        with self.assertRaises(market_preflight.QuoteRateLimitError):
            limiter.call(sdk.quote_data)
        sdk.quote_data.assert_not_called()

        # 5. Permissive lock file (0o644) -> rejected
        perm_lock = os.path.join(self.tmp, "perm.lock")
        os.close(os.open(perm_lock, os.O_CREAT | os.O_RDWR, 0o600))
        os.chmod(perm_lock, 0o644)
        limiter = self._make_limiter(lock_path=perm_lock)
        with self.assertRaises(market_preflight.QuoteRateLimitError):
            limiter.call(sdk.quote_data)
        sdk.quote_data.assert_not_called()

        # 6. Permissive state file (0o644) -> rejected
        perm_state_lock = os.path.join(self.tmp, "permstate.lock")
        limiter = self._make_limiter(lock_path=perm_state_lock)
        limiter.call(lambda: {"status": "success"})
        os.chmod(_state_path_for(perm_state_lock), 0o644)
        with self.assertRaises(market_preflight.QuoteRateLimitError):
            limiter.call(sdk.quote_data)
        sdk.quote_data.assert_not_called()

        # 7. Wrong owner (st_uid != geteuid()) -> rejected
        owner_lock = os.path.join(self.tmp, "owner.lock")
        limiter = self._make_limiter(lock_path=owner_lock)
        limiter.call(lambda: {"status": "success"})
        with patch.object(market_preflight.os, "geteuid", return_value=os.geteuid() + 1):
            with self.assertRaises(market_preflight.QuoteRateLimitError):
                limiter.call(sdk.quote_data)
        sdk.quote_data.assert_not_called()

        # 8. Path replacement / inode split during lock acquisition -> rejected before calling SDK
        split_lock = os.path.join(self.tmp, "split.lock")
        limiter = self._make_limiter(lock_path=split_lock)
        limiter.call(lambda: {"status": "success"})
        self.clock.advance(2.0)

        real_flock = market_preflight._flock_exclusive

        def replace_after_flock(fd, *, nonblocking=False):
            real_flock(fd, nonblocking=nonblocking)
            # Replace split_lock with a brand new file (different inode!)
            replacement = split_lock + ".new"
            os.close(os.open(replacement, os.O_CREAT | os.O_RDWR, 0o600))
            os.replace(replacement, split_lock)

        with patch.object(market_preflight, "_flock_exclusive", side_effect=replace_after_flock):
            with self.assertRaises(market_preflight.QuoteRateLimitError):
                limiter.call(sdk.quote_data)
        sdk.quote_data.assert_not_called()

    # ------------------------------------------------------------------
    # Issue (5): fork while thread lock held must not hang beyond budget
    # ------------------------------------------------------------------

    def test_issue5_fork_while_thread_lock_held_does_not_hang_beyond_budget(self):
        """Child forked while parent thread holds _thread_lock (and/or flock) never hangs past budget."""
        # Case A: Parent thread holds ONLY _thread_lock -> child must not deadlock at all
        lock_a = os.path.join(self.tmp, "fork_a.lock")
        limiter_a = market_preflight.QuoteRateLimiter(
            lock_path=lock_a, min_interval=0.05, max_wait=0.3, poll_interval=0.01
        )
        entered = threading.Event()
        release = threading.Event()

        def hold_thread_lock():
            limiter_a._thread_lock.acquire()
            try:
                entered.set()
                release.wait(timeout=5.0)
            finally:
                limiter_a._thread_lock.release()

        t = threading.Thread(target=hold_thread_lock, daemon=True)
        t.start()
        self.assertTrue(entered.wait(timeout=2.0))
        pid = None
        reaped = False
        try:
            pid = os.fork()
            if pid == 0:
                try:
                    t0 = time.monotonic()
                    res = limiter_a.call(lambda: {"status": "success"})
                    elapsed = time.monotonic() - t0
                    ok = (res.get("status") == "success" and elapsed < 0.25)
                    os._exit(0 if ok else 2)
                except BaseException:
                    os._exit(3)
            status = self._waitpid_bounded(pid, timeout=5.0, label="fork Case A child")
            reaped = True
            self.assertTrue(os.WIFEXITED(status))
            self.assertEqual(os.WEXITSTATUS(status), 0, "Child deadlocked or failed when parent held _thread_lock")
        finally:
            if pid and not reaped:
                try:
                    os.kill(pid, signal.SIGKILL)
                except ProcessLookupError:
                    pass
                try:
                    os.waitpid(pid, os.WNOHANG)
                except ChildProcessError:
                    pass
            release.set()
            t.join(timeout=2.0)

        # Case B: Parent thread holds BOTH _thread_lock AND flock inside call() while a child
        #         is forked mid-SDK-call. Child's _reset_after_fork closes its inherited fd,
        #         child fails closed within budget and exits while parent is STILL inside the
        #         SDK call, and parent's flock MUST remain held (fresh nonblocking flock probe
        #         still raises BlockingIOError) until parent finishes, after which the lock
        #         is cleanly released with no leak.
        lock_b = os.path.join(self.tmp, "fork_b.lock")
        limiter_b = market_preflight.QuoteRateLimiter(
            lock_path=lock_b, min_interval=0.05, max_wait=0.2, poll_interval=0.01
        )
        in_call = threading.Event()
        release_call = threading.Event()

        def hold_full_call():
            def slow():
                in_call.set()
                release_call.wait(timeout=5.0)
                return {"status": "success"}
            limiter_b.call(slow)

        t2 = threading.Thread(target=hold_full_call, daemon=True)
        t2.start()
        self.assertTrue(in_call.wait(timeout=2.0))
        pid = None
        reaped = False
        try:
            pid = os.fork()
            if pid == 0:
                try:
                    # _reset_after_fork must have cleared and closed the inherited lock fd
                    if limiter_b._active_fd is not None:
                        os._exit(9)
                    t0 = time.monotonic()
                    try:
                        limiter_b.call(lambda: {"status": "success"})
                        os._exit(10)  # Should have failed closed while parent held flock
                    except market_preflight.QuoteRateLimitError:
                        elapsed = time.monotonic() - t0
                        if elapsed > 0.5:
                            os._exit(11)  # Exceeded budget
                    # Exit while parent is STILL inside the SDK call!
                    os._exit(0)
                except BaseException:
                    os._exit(13)

            # Reap child BEFORE releasing parent's SDK call
            status = self._waitpid_bounded(pid, timeout=5.0, label="fork Case B child")
            reaped = True
            self.assertTrue(os.WIFEXITED(status))
            self.assertEqual(os.WEXITSTATUS(status), 0, f"Child failed in Case B: exit={os.WEXITSTATUS(status)}")

            # Parent is STILL inside the SDK call after child closed inherited fd and exited:
            # a nonblocking flock probe on a fresh fd MUST still raise BlockingIOError!
            self.assertTrue(t2.is_alive(), "Parent thread exited SDK call prematurely")
            probe_fd = os.open(lock_b, os.O_RDWR)
            try:
                with self.assertRaises(
                    BlockingIOError,
                    msg="Parent flock was prematurely released after forked child closed inherited fd and exited",
                ):
                    _flock_exclusive(probe_fd, nonblocking=True)
            finally:
                os.close(probe_fd)

            # Now let parent finish its SDK call and verify flock is cleanly released (no leak)
            release_call.set()
            t2.join(timeout=2.0)
            self.assertFalse(t2.is_alive())

            probe_fd_after = os.open(lock_b, os.O_RDWR)
            try:
                _flock_exclusive(probe_fd_after, nonblocking=True)
            finally:
                os.close(probe_fd_after)

            # Verify limiter works cleanly after parent finishes
            res = limiter_b.call(lambda: {"status": "success"})
            self.assertEqual(res.get("status"), "success")
        finally:
            if pid and not reaped:
                try:
                    os.kill(pid, signal.SIGKILL)
                except ProcessLookupError:
                    pass
                try:
                    os.waitpid(pid, os.WNOHANG)
                except ChildProcessError:
                    pass
            release_call.set()
            t2.join(timeout=2.0)

    # ------------------------------------------------------------------
    # SDK-boundary binding: direct raw SDK quote_data must remain
    # available AND paced without double pacing on ReadOnlyBroker / latest_quote
    # ------------------------------------------------------------------

    def test_raw_sdk_from_survivor_dhan_client_construction_is_paced_without_double_gating(self):
        import types
        import survivor_engine as se

        self._patch_default_limiter(min_interval=1.1, max_wait=5.0)
        send_times = []
        created_sdks = []

        class FakeDhanSDK:
            def __init__(self, ctx):
                self.ctx = ctx

            def quote_data(self, *, securities):
                send_times.append(self.clock.monotonic())
                seg, ids = next(iter(securities.items()))
                return _ok_quote(105.25, self.clock.now_ist(), segment=seg, security_id=ids[0])

        FakeDhanSDK.clock = self.clock

        def fake_dhanhq_factory(ctx):
            sdk_obj = FakeDhanSDK(ctx)
            created_sdks.append(sdk_obj)
            return sdk_obj

        fake_dhanhq_mod = types.SimpleNamespace(dhanhq=fake_dhanhq_factory)

        with (patch.dict(sys.modules, {"dhanhq": fake_dhanhq_mod}),
              patch.object(se.DhanTokenManager, "__init__", lambda s, **kw: None),
              patch.object(se.DhanTokenManager, "get_dhan_context", lambda s: "fake-ctx")):
            client = se.SurvivorDhanClient(policy=cloud_guard.READ_ONLY)

        self.assertEqual(len(created_sdks), 1)
        raw_sdk = created_sdks[0]
        # Raw SDK handle remains accessible via ReadOnlyBroker._broker
        self.assertIs(client.dhan._broker, raw_sdk)

        # No convenience unpaced callable attribute (__wrapped__ / __func__) on wrapper
        # (deliberate Python introspection of _invoke.__closure__ or type(raw_sdk).quote_data
        # remains possible in-process and is outside this boundary).
        self.assertFalse(hasattr(raw_sdk.quote_data, "__wrapped__"))
        self.assertFalse(hasattr(raw_sdk.quote_data, "__func__"))

        # 1 & 2: Direct raw_sdk.quote_data calls twice -> both must use shared 1.1s limiter
        r1 = raw_sdk.quote_data(securities={"NSE_EQ": [23]})
        self.assertEqual(r1["status"], "success")
        self.clock.advance(0.20)
        r2 = raw_sdk.quote_data(securities={"NSE_EQ": [23]})
        self.assertEqual(r2["status"], "success")
        self.assertEqual(len(send_times), 2)
        self.assertGreaterEqual(send_times[1] - send_times[0], 1.1 - 1e-9)
        self.assertEqual(len(self.clock.sleeps), 1)
        self.assertAlmostEqual(self.clock.sleeps[0], 0.90, places=6)

        # 3: Through ReadOnlyBroker.quote_data -> shares same limiter, NO double pacing / extra wait
        self.clock.advance(0.15)
        r3 = client.dhan.quote_data(securities={"NSE_EQ": [23]})
        self.assertEqual(r3["status"], "success")
        self.assertEqual(len(send_times), 3)
        self.assertGreaterEqual(send_times[2] - send_times[1], 1.1 - 1e-9)
        self.assertEqual(len(self.clock.sleeps), 2)
        self.assertAlmostEqual(self.clock.sleeps[1], 0.95, places=6)

        # 4: Through latest_quote(client.dhan, ...) -> single pacing, NO double gating
        self.clock.advance(0.25)
        px4 = market_preflight.latest_quote(client.dhan, "23", "NSE_EQ", self.cal, self.clock.now_ist)
        self.assertEqual(px4, 105.25)
        self.assertEqual(len(send_times), 4)
        self.assertGreaterEqual(send_times[3] - send_times[2], 1.1 - 1e-9)
        self.assertEqual(len(self.clock.sleeps), 3)
        self.assertAlmostEqual(self.clock.sleeps[2], 0.85, places=6)

        # 5: Through latest_quote(raw_sdk, ...) -> single pacing, NO double gating / deadlock
        self.clock.advance(0.10)
        px5 = market_preflight.latest_quote(raw_sdk, "23", "NSE_EQ", self.cal, self.clock.now_ist)
        self.assertEqual(px5, 105.25)
        self.assertEqual(len(send_times), 5)
        self.assertGreaterEqual(send_times[4] - send_times[3], 1.1 - 1e-9)
        self.assertEqual(len(self.clock.sleeps), 4)
        self.assertAlmostEqual(self.clock.sleeps[3], 1.00, places=6)

    def test_raw_sdk_reconnect_readonly_constructor_and_fail_closed_binding(self):
        import types
        import survivor_engine as se

        self._patch_default_limiter(min_interval=1.1, max_wait=5.0)
        send_times = []
        created_sdks = []

        class FakeDhanSDK:
            def __init__(self, ctx):
                self.ctx = ctx

            def quote_data(self, *, securities):
                send_times.append(self.clock.monotonic())
                seg, ids = next(iter(securities.items()))
                return _ok_quote(101.0, self.clock.now_ist(), segment=seg, security_id=ids[0])

        FakeDhanSDK.clock = self.clock

        def fake_dhanhq_factory(ctx):
            sdk_obj = FakeDhanSDK(ctx)
            created_sdks.append(sdk_obj)
            return sdk_obj

        fake_dhanhq_mod = types.SimpleNamespace(dhanhq=fake_dhanhq_factory)

        with (patch.dict(sys.modules, {"dhanhq": fake_dhanhq_mod}),
              patch.object(se.DhanTokenManager, "__init__", lambda s, **kw: None),
              patch.object(se.DhanTokenManager, "get_dhan_context", lambda s: "fake-ctx")):
            client = se.SurvivorDhanClient(policy=cloud_guard.READ_ONLY)
            raw_1 = created_sdks[0]
            raw_1.quote_data(securities={"NSE_EQ": [23]})

            # Reconnect produces a brand-new raw SDK object; it must also be bound & share pacing
            client.reconnect_with_fresh_token()
            self.assertEqual(len(created_sdks), 2)
            raw_2 = created_sdks[1]
            self.assertIsNot(raw_1, raw_2)
            self.assertIs(client.dhan._broker, raw_2)

            self.clock.advance(0.20)
            raw_2.quote_data(securities={"NSE_EQ": [23]})
            self.assertGreaterEqual(send_times[1] - send_times[0], 1.1 - 1e-9)
            self.assertEqual(len(self.clock.sleeps), 1)

            self.clock.advance(0.10)
            client.dhan.quote_data(securities={"NSE_EQ": [23]})
            self.assertGreaterEqual(send_times[2] - send_times[1], 1.1 - 1e-9)
            self.assertEqual(len(self.clock.sleeps), 2)

        # Direct ReadOnlyBroker(raw_sdk) constructor must also bind raw_sdk.quote_data
        raw_3 = FakeDhanSDK("direct-ctx")
        guarded_3 = cloud_guard.ReadOnlyBroker(raw_3, policy=cloud_guard.READ_ONLY)
        self.assertIs(guarded_3._broker, raw_3)
        self.clock.advance(0.30)
        raw_3.quote_data(securities={"NSE_EQ": [23]})
        self.assertGreaterEqual(send_times[3] - send_times[2], 1.1 - 1e-9)
        self.clock.advance(0.20)
        raw_3.quote_data(securities={"NSE_EQ": [23]})
        self.assertGreaterEqual(send_times[4] - send_times[3], 1.1 - 1e-9)
        self.assertEqual(len(self.clock.sleeps), 4)

        # Fail-closed binding: immutable __slots__ SDK without writable quote_data must be rejected
        class ImmutableSDK:
            __slots__ = ()

            def quote_data(self, *, securities):
                return _ok_quote(99.0, self.clock.now_ist())

        ImmutableSDK.clock = self.clock
        bad_mod = types.SimpleNamespace(dhanhq=lambda ctx: ImmutableSDK())
        with (patch.dict(sys.modules, {"dhanhq": bad_mod}),
              patch.object(se.DhanTokenManager, "__init__", lambda s, **kw: None),
              patch.object(se.DhanTokenManager, "get_dhan_context", lambda s: "fake-ctx")):
            with self.assertRaises(market_preflight.QuoteRateLimitError):
                se.SurvivorDhanClient(policy=cloud_guard.READ_ONLY)

        with self.assertRaises(market_preflight.QuoteRateLimitError):
            cloud_guard.ReadOnlyBroker(ImmutableSDK(), policy=cloud_guard.READ_ONLY)

        # Fail-closed binding: SDK missing quote_data must be rejected by SurvivorDhanClient
        missing_mod = types.SimpleNamespace(dhanhq=lambda ctx: object())
        with (patch.dict(sys.modules, {"dhanhq": missing_mod}),
              patch.object(se.DhanTokenManager, "__init__", lambda s, **kw: None),
              patch.object(se.DhanTokenManager, "get_dhan_context", lambda s: "fake-ctx")):
            with self.assertRaises(market_preflight.QuoteRateLimitError):
                se.SurvivorDhanClient(policy=cloud_guard.READ_ONLY)

    def test_arbitrary_class_marker_cannot_bypass_latest_quote_pacing(self):
        """A broker carrying `_quote_rate_limited = True` without a verified wrapper must still be paced."""
        self._patch_default_limiter(min_interval=1.1, max_wait=5.0)
        send_times = []

        class SpoofedMarkerBroker:
            _quote_rate_limited = True

            def quote_data(self_inner, *, securities):
                send_times.append(self.clock.monotonic())
                seg, ids = next(iter(securities.items()))
                return _ok_quote(100.0, self.clock.now_ist(), segment=seg, security_id=ids[0])

        spoofed = SpoofedMarkerBroker()
        self.assertFalse(market_preflight.is_quote_rate_limited(spoofed))

        self.assertEqual(
            market_preflight.latest_quote(spoofed, "23", "NSE_EQ", self.cal, self.clock.now_ist),
            100.0,
        )
        self.clock.advance(0.15)
        self.assertEqual(
            market_preflight.latest_quote(spoofed, "23", "NSE_EQ", self.cal, self.clock.now_ist),
            100.0,
        )
        self.assertEqual(len(send_times), 2)
        self.assertGreaterEqual(
            send_times[1] - send_times[0],
            1.1 - 1e-9,
            f"Marked unpaced broker bypassed latest_quote pacing: gap={send_times[1] - send_times[0]:.3f}s",
        )
        self.assertEqual(len(self.clock.sleeps), 1)
        self.assertAlmostEqual(self.clock.sleeps[0], 0.95, places=6)

        # Subclass of ReadOnlyBroker overriding quote_data with an unpaced method must also be paced
        class UnpacedReadOnlySubclass(cloud_guard.ReadOnlyBroker):
            def quote_data(self_inner, *, securities):
                send_times.append(self.clock.monotonic())
                seg, ids = next(iter(securities.items()))
                return _ok_quote(101.0, self.clock.now_ist(), segment=seg, security_id=ids[0])

        sub = UnpacedReadOnlySubclass(MagicMock(), policy=cloud_guard.READ_ONLY)
        self.assertFalse(market_preflight.is_quote_rate_limited(sub))
        self.clock.advance(0.10)
        self.assertEqual(
            market_preflight.latest_quote(sub, "23", "NSE_EQ", self.cal, self.clock.now_ist),
            101.0,
        )
        self.assertEqual(len(send_times), 3)
        self.assertGreaterEqual(send_times[2] - send_times[1], 1.1 - 1e-9)

        # Subclass of _PacedQuoteCallable overriding __call__ without pacing must not be trusted
        class SpoofedWrapperSubclass(market_preflight._PacedQuoteCallable):
            def __init__(self_inner):
                pass

            def __call__(self_inner, *, securities):
                send_times.append(self.clock.monotonic())
                seg, ids = next(iter(securities.items()))
                return _ok_quote(102.0, self.clock.now_ist(), segment=seg, security_id=ids[0])

        class SpoofedWrapperBroker:
            def __init__(self_inner):
                self_inner.quote_data = SpoofedWrapperSubclass()

        spoofed_wrap = SpoofedWrapperBroker()
        self.assertFalse(market_preflight.is_quote_rate_limited(spoofed_wrap))
        self.assertFalse(market_preflight.is_quote_rate_limited(spoofed_wrap.quote_data))
        self.clock.advance(0.10)
        self.assertEqual(
            market_preflight.latest_quote(spoofed_wrap, "23", "NSE_EQ", self.cal, self.clock.now_ist),
            102.0,
        )
        self.assertEqual(len(send_times), 4)
        self.assertGreaterEqual(send_times[3] - send_times[2], 1.1 - 1e-9)

    def test_real_installed_dhanhq_object_creation_offline_binds_quote_data_without_network(self):
        """Exercise real installed `dhanhq` SDK construction offline with synthetic token context.

        Verifies both `SurvivorDhanClient` and separately constructed `dhanhq(...)` instances
        expose verified `_PacedQuoteCallable` after application bootstrap without any network I/O.
        """
        from dhanhq import DhanContext, dhanhq
        import requests
        import survivor_engine as se

        synthetic_ctx = DhanContext("SYNTHETIC_CLIENT_ID", "SYNTHETIC_ACCESS_TOKEN")

        with (patch.object(
                  requests.Session, "request",
                  side_effect=AssertionError("Offline test must never perform network I/O"),
              ) as mock_request,
              patch.object(se.DhanTokenManager, "__init__", lambda s, **kw: None),
              patch.object(se.DhanTokenManager, "get_dhan_context", lambda s: synthetic_ctx)):
            client = se.SurvivorDhanClient(policy=cloud_guard.READ_ONLY)
            separate_sdk = dhanhq(synthetic_ctx)

        mock_request.assert_not_called()
        raw_sdk = client.dhan._broker
        self.assertIsInstance(raw_sdk, dhanhq)
        self.assertIs(client.dhan._broker, raw_sdk)
        self.assertIs(type(raw_sdk.quote_data), market_preflight._PacedQuoteCallable)
        self.assertIs(type(client.dhan.quote_data), market_preflight._PacedQuoteCallable)
        self.assertIsNot(raw_sdk.quote_data, raw_sdk.quote_data)
        self.assertTrue(market_preflight.is_quote_rate_limited(raw_sdk))
        self.assertTrue(market_preflight.is_quote_rate_limited(client.dhan))
        self.assertFalse(hasattr(raw_sdk.quote_data, "__wrapped__"))
        self.assertFalse(hasattr(raw_sdk.quote_data, "__func__"))

        # Level B: separately constructed dhanhq() after Survivor bootstrap IS also paced
        self.assertIsInstance(separate_sdk, dhanhq)
        self.assertTrue(market_preflight.is_quote_rate_limited(separate_sdk))
        self.assertIs(type(separate_sdk.quote_data), market_preflight._PacedQuoteCallable)
        self.assertFalse(hasattr(separate_sdk.quote_data, "__wrapped__"))
        self.assertFalse(hasattr(separate_sdk.quote_data, "__func__"))
        self.assertTrue(market_preflight.is_quote_rate_limited(dhanhq))
        self.assertIs(type(dhanhq.quote_data), market_preflight._PacedQuoteCallable)

    # ------------------------------------------------------------------
    # Level B: SDK class-level bootstrap for independently constructed
    #          dhanhq(...) objects, reconnects, class-method access,
    #          fail-closed validation, and cross-process pacing
    # ------------------------------------------------------------------

    def test_level_b_independent_dhanhq_direct_quote_data_shared_limiter_reconnect_and_class_access(self):
        """Independently constructed real `dhanhq(...)` objects share the durable limiter
        with `SurvivorDhanClient`, `ReadOnlyBroker`, `latest_quote`, reconnects, and unbound
        `dhanhq.quote_data(sdk, ...)` class-method calls with zero double pacing.
        """
        from dhanhq import DhanContext, dhanhq
        import requests
        import survivor_engine as se

        self._patch_default_limiter(min_interval=1.1, max_wait=5.0)
        synthetic_ctx = DhanContext("SYNTHETIC_CLIENT_ID", "SYNTHETIC_ACCESS_TOKEN")
        send_times = []

        def make_fake_post(tag):
            def fake_post(endpoint, payload):
                self.assertEqual(endpoint, "/marketfeed/quote")
                send_times.append((tag, self.clock.monotonic()))
                seg, ids = next(iter(payload.items()))
                return _ok_quote(108.75, self.clock.now_ist(), segment=seg, security_id=ids[0])
            return fake_post

        with (patch.object(
                  requests.Session, "request",
                  side_effect=AssertionError("Offline Level B test must never perform network I/O"),
              ) as mock_request,
              patch.object(se.DhanTokenManager, "__init__", lambda s, **kw: None),
              patch.object(se.DhanTokenManager, "get_dhan_context", lambda s: synthetic_ctx)):
            # Ensure bootstrap is active (and idempotent)
            market_preflight.install_dhanhq_quote_rate_limit()

            # Independently constructed real dhanhq SDK instances (no SurvivorDhanClient)
            sdk_a = dhanhq(synthetic_ctx)
            sdk_b = dhanhq(synthetic_ctx)
            sdk_a.dhan_http.post = make_fake_post("sdk_a")
            sdk_b.dhan_http.post = make_fake_post("sdk_b")

            # Also construct a SurvivorDhanClient wrapping a real dhanhq instance
            client = se.SurvivorDhanClient(policy=cloud_guard.READ_ONLY)
            raw_c = client.dhan._broker
            self.assertIsInstance(raw_c, dhanhq)
            raw_c.dhan_http.post = make_fake_post("client_initial")

            # 1: Direct sdk_a.quote_data(...)
            r1 = sdk_a.quote_data(securities={"NSE_EQ": [23]})
            self.assertEqual(r1["status"], "success")

            # 2: Direct sdk_b.quote_data(...) shares the exact same durable limiter
            self.clock.advance(0.20)
            r2 = sdk_b.quote_data(securities={"NSE_EQ": [23]})
            self.assertEqual(r2["status"], "success")
            self.assertAlmostEqual(self.clock.sleeps[-1], 0.90, places=6)

            # 3: ReadOnlyBroker wrapper (client.dhan.quote_data) -> single wait, no double pacing
            self.clock.advance(0.15)
            r3 = client.dhan.quote_data(securities={"NSE_EQ": [23]})
            self.assertEqual(r3["status"], "success")
            self.assertAlmostEqual(self.clock.sleeps[-1], 0.95, places=6)

            # 4: latest_quote(sdk_a, ...) -> single wait, no double pacing / deadlock
            self.clock.advance(0.25)
            px4 = market_preflight.latest_quote(sdk_a, "23", "NSE_EQ", self.cal, self.clock.now_ist)
            self.assertEqual(px4, 108.75)
            self.assertAlmostEqual(self.clock.sleeps[-1], 0.85, places=6)

            # 5: latest_quote(client.dhan, ...) -> single wait, no double pacing / deadlock
            self.clock.advance(0.10)
            px5 = market_preflight.latest_quote(client.dhan, "23", "NSE_EQ", self.cal, self.clock.now_ist)
            self.assertEqual(px5, 108.75)
            self.assertAlmostEqual(self.clock.sleeps[-1], 1.00, places=6)

            # 6: Reconnect creates a brand-new real dhanhq instance; direct quote_data is paced
            client.reconnect_with_fresh_token()
            raw_d = client.dhan._broker
            self.assertIsInstance(raw_d, dhanhq)
            self.assertIsNot(raw_d, raw_c)
            raw_d.dhan_http.post = make_fake_post("client_reconnected")
            self.clock.advance(0.30)
            r6 = raw_d.quote_data(securities={"NSE_EQ": [23]})
            self.assertEqual(r6["status"], "success")
            self.assertAlmostEqual(self.clock.sleeps[-1], 0.80, places=6)

            # 7: Unbound class-method access dhanhq.quote_data(sdk_b, ...) is ALSO paced
            self.clock.advance(0.20)
            r7 = dhanhq.quote_data(sdk_b, securities={"NSE_EQ": [23]})
            self.assertEqual(r7["status"], "success")
            self.assertAlmostEqual(self.clock.sleeps[-1], 0.90, places=6)

        mock_request.assert_not_called()
        self.assertEqual(len(send_times), 7)
        self.assertEqual(len(self.clock.sleeps), 6)
        times = [t for _, t in send_times]
        gaps = [b - a for a, b in zip(times, times[1:])]
        for gap in gaps:
            self.assertGreaterEqual(gap, 1.1 - 1e-9, f"Level B pacing violated: {gaps}")

    def test_level_b_idempotent_fail_closed_unsupported_sdk_and_no_bypass_or_double_wait(self):
        """Verify idempotency, read-only descriptor (no accidental bypass), instance+class
        coexistence without double wait/deadlock, subclass non-trust, and fail-closed errors.
        """
        import types
        from dhanhq import DhanContext, dhanhq
        from dhanhq._market_feed import MarketFeed

        self._patch_default_limiter(min_interval=1.1, max_wait=5.0)

        # 1. Idempotency on real dhanhq class
        market_preflight.install_dhanhq_quote_rate_limit()
        desc_first = MarketFeed.__dict__["quote_data"]
        self.assertIs(type(desc_first), market_preflight._PacedQuoteDescriptor)
        market_preflight.install_dhanhq_quote_rate_limit()
        market_preflight.install_dhanhq_quote_rate_limit(dhanhq)
        self.assertIs(MarketFeed.__dict__["quote_data"], desc_first)

        # 2. Data descriptor blocks accidental instance-level overwrite / delete bypass
        sdk = dhanhq(DhanContext("SYNTHETIC_CLIENT_ID", "SYNTHETIC_ACCESS_TOKEN"))
        with self.assertRaises(AttributeError):
            sdk.quote_data = lambda **kw: {"status": "bypassed"}
        with self.assertRaises(AttributeError):
            del sdk.quote_data
        self.assertTrue(market_preflight.is_quote_rate_limited(sdk))

        # 3. Pre-existing instance-bound wrapper + subsequent class-level patch -> no deadlock / double wait
        send_times = []

        class LocalSDK:
            def quote_data(self_inner, *, securities):
                send_times.append(self.clock.monotonic())
                seg, ids = next(iter(securities.items()))
                return _ok_quote(104.0, self.clock.now_ist(), segment=seg, security_id=ids[0])

        inst = LocalSDK()
        market_preflight.bind_quote_rate_limit(inst)
        saved_instance_fn = inst.quote_data
        market_preflight.install_dhanhq_quote_rate_limit(LocalSDK)

        # Calling via instance, class, latest_quote, and pre-patch saved wrapper -> single wait each
        inst.quote_data(securities={"NSE_EQ": [23]})
        self.clock.advance(0.20)
        LocalSDK.quote_data(inst, securities={"NSE_EQ": [23]})
        self.clock.advance(0.15)
        self.assertEqual(market_preflight.latest_quote(inst, "23", "NSE_EQ", self.cal, self.clock.now_ist), 104.0)
        self.clock.advance(0.25)
        saved_instance_fn(securities={"NSE_EQ": [23]})

        self.assertEqual(len(send_times), 4)
        self.assertEqual(len(self.clock.sleeps), 3)
        for gap in [b - a for a, b in zip(send_times, send_times[1:])]:
            self.assertGreaterEqual(gap, 1.1 - 1e-9)

        # 4. Subclass overriding quote_data with an unpaced method is NOT trusted by latest_quote
        class UnpacedSubclass(LocalSDK):
            def quote_data(self_inner, *, securities):
                send_times.append(self.clock.monotonic())
                seg, ids = next(iter(securities.items()))
                return _ok_quote(105.0, self.clock.now_ist(), segment=seg, security_id=ids[0])

        sub = UnpacedSubclass()
        self.assertFalse(market_preflight.is_quote_rate_limited(sub))
        self.clock.advance(0.10)
        self.assertEqual(market_preflight.latest_quote(sub, "23", "NSE_EQ", self.cal, self.clock.now_ist), 105.0)
        self.assertEqual(len(send_times), 5)
        self.assertGreaterEqual(send_times[-1] - send_times[-2], 1.1 - 1e-9)

        # 5. Fail-closed on unsupported SDKs
        with self.assertRaises(market_preflight.QuoteRateLimitError):
            market_preflight.install_dhanhq_quote_rate_limit(object)
        with self.assertRaises(market_preflight.QuoteRateLimitError):
            market_preflight.install_dhanhq_quote_rate_limit(123)

        class NonCallableAttrSDK:
            quote_data = 42

        with self.assertRaises(market_preflight.QuoteRateLimitError):
            market_preflight.install_dhanhq_quote_rate_limit(NonCallableAttrSDK)

        class FrozenMeta(type):
            def __setattr__(cls, name, value):
                raise TypeError("immutable class")

        class FrozenSDK(metaclass=FrozenMeta):
            def quote_data(self_inner, *, securities):
                return {"status": "success"}

        with self.assertRaises(market_preflight.QuoteRateLimitError):
            market_preflight.install_dhanhq_quote_rate_limit(FrozenSDK)

        bad_pkg = types.SimpleNamespace(dhanhq=lambda ctx: None)
        with patch.dict(sys.modules, {"dhanhq": bad_pkg}):
            with self.assertRaises(market_preflight.QuoteRateLimitError):
                market_preflight.install_dhanhq_quote_rate_limit()

    def test_level_b_cross_process_independent_dhanhq_instances_share_durable_limiter(self):
        """Two independent processes each constructing real `dhanhq(...)` outside
        `SurvivorDhanClient` serialize direct `sdk.quote_data(...)` calls across processes.
        """
        interval = 0.15
        calls_per_proc = 2
        log_path = os.path.join(self.tmp, "level_b_mp.jsonl")
        start_file = os.path.join(self.tmp, "level_b_go.flag")

        ctx = multiprocessing.get_context("fork")

        def _worker():
            from dhanhq import DhanContext, dhanhq
            import requests

            requests.Session.request = lambda *a, **kw: (_ for _ in ()).throw(
                AssertionError("Offline cross-process Level B test must never do HTTP")
            )
            market_preflight.QUOTE_RATE_LIMIT_FILE = self.lock_path
            market_preflight.QUOTE_MIN_INTERVAL_SECONDS = interval
            market_preflight.QUOTE_MAX_WAIT_SECONDS = 5.0
            market_preflight._DEFAULT_QUOTE_LIMITER = market_preflight.QuoteRateLimiter()
            market_preflight.install_dhanhq_quote_rate_limit()

            sdk = dhanhq(DhanContext("SYNTHETIC_CLIENT_ID", "SYNTHETIC_ACCESS_TOKEN"))

            def fake_post(endpoint, payload):
                ts = time.monotonic()
                with open(log_path, "a", encoding="utf-8") as f:
                    f.write(json.dumps({"pid": os.getpid(), "mono": ts}) + "\n")
                    f.flush()
                return {"status": "success", "data": {"data": {"NSE_EQ": {"23": {"last_price": 100.0}}}}}

            sdk.dhan_http.post = fake_post
            while not os.path.exists(start_file):
                time.sleep(0.005)
            for _ in range(calls_per_proc):
                res = sdk.quote_data(securities={"NSE_EQ": [23]})
                assert res["status"] == "success"
            os._exit(0)

        procs = [ctx.Process(target=_worker) for _ in range(2)]
        for p in procs:
            p.start()
        try:
            Path(start_file).write_text("GO", encoding="utf-8")
            for p in procs:
                p.join(timeout=15)
                self.assertFalse(p.is_alive())
                self.assertEqual(p.exitcode, 0)
        finally:
            for p in procs:
                if p.is_alive():
                    p.kill()
                    p.join(timeout=2)

        rows = [json.loads(line) for line in Path(log_path).read_text(encoding="utf-8").splitlines() if line.strip()]
        self.assertEqual(len(rows), 2 * calls_per_proc)
        self.assertEqual(len({r["pid"] for r in rows}), 2)
        rows.sort(key=lambda r: r["mono"])
        gaps = [b["mono"] - a["mono"] for a, b in zip(rows, rows[1:])]
        for gap in gaps:
            self.assertGreaterEqual(gap, interval - 0.02, f"Cross-process Level B burst detected: {gaps}")

    # ------------------------------------------------------------------
    # Review fixes:
    #  1) _PacedQuoteDescriptor must not leak SDK instances via cache
    #  2) Default lock path must be shared across separate checkouts
    #  3) Fresh spawn process bootstrap (no fork inheritance)
    # ------------------------------------------------------------------

    def test_descriptor_does_not_leak_sdk_instances_on_gc_or_reconnect(self):
        """Patched SDK class descriptor must not strongly retain SDK instances on GC or reconnect."""
        import types
        import survivor_engine as se

        self._patch_default_limiter(min_interval=1.1, max_wait=5.0)
        send_times = []

        class ReconnectableSDK:
            def __init__(self, ctx="ctx"):
                self.ctx = ctx

            def quote_data(self_inner, *, securities):
                send_times.append(self.clock.monotonic())
                seg, ids = next(iter(securities.items()))
                return _ok_quote(103.5, self.clock.now_ist(), segment=seg, security_id=ids[0])

        market_preflight.install_dhanhq_quote_rate_limit(ReconnectableSDK)

        # 1. Direct instance accessed + invoked, then dropped -> must be GC-collected
        sdk = ReconnectableSDK("direct")
        ref = weakref.ref(sdk)
        res = sdk.quote_data(securities={"NSE_EQ": [23]})
        self.assertEqual(res["status"], "success")
        self.assertTrue(market_preflight.is_quote_rate_limited(sdk))
        del sdk
        gc.collect()
        self.assertIsNone(ref(), "SDK instance leaked via _PacedQuoteDescriptor cache")

        # 2. Saved bound wrapper keeps instance alive while referenced, then releases on drop
        sdk2 = ReconnectableSDK("saved")
        ref2 = weakref.ref(sdk2)
        saved_fn = sdk2.quote_data
        del sdk2
        gc.collect()
        self.assertIsNotNone(ref2())
        self.clock.advance(0.20)
        res2 = saved_fn(securities={"NSE_EQ": [23]})
        self.assertEqual(res2["status"], "success")
        self.assertGreaterEqual(send_times[-1] - send_times[-2], 1.1 - 1e-9)
        del saved_fn
        gc.collect()
        self.assertIsNone(ref2(), "SDK instance leaked after saved bound wrapper was dropped")

        # 3. SurvivorDhanClient reconnects must allow prior SDK instance to be GC-collected
        fake_mod = types.SimpleNamespace(dhanhq=ReconnectableSDK)
        with (patch.dict(sys.modules, {"dhanhq": fake_mod}),
              patch.object(se.DhanTokenManager, "__init__", lambda s, **kw: None),
              patch.object(se.DhanTokenManager, "get_dhan_context", lambda s: "fake-ctx")):
            client = se.SurvivorDhanClient(policy=cloud_guard.READ_ONLY)
            raw_1 = client.dhan._broker
            ref_1 = weakref.ref(raw_1)
            self.clock.advance(0.15)
            raw_1.quote_data(securities={"NSE_EQ": [23]})
            self.assertGreaterEqual(send_times[-1] - send_times[-2], 1.1 - 1e-9)
            del raw_1

            client.reconnect_with_fresh_token()
            gc.collect()
            self.assertIsNone(ref_1(), "Old SDK instance leaked after SurvivorDhanClient reconnect")

            # New instance works and remains single-paced (no double pacing)
            self.clock.advance(0.25)
            self.assertEqual(
                market_preflight.latest_quote(client.dhan, "23", "NSE_EQ", self.cal, self.clock.now_ist),
                103.5,
            )
            self.assertGreaterEqual(send_times[-1] - send_times[-2], 1.1 - 1e-9)

        # 4. Mock compatibility preserved for class-level mock attribute and instance mock
        mock_fn = MagicMock(return_value={"status": "success"})

        class MockAttrSDK:
            quote_data = mock_fn

        market_preflight.install_dhanhq_quote_rate_limit(MockAttrSDK)
        m_sdk = MockAttrSDK()
        m_ref = weakref.ref(m_sdk)
        self.clock.advance(1.5)
        m_sdk.quote_data(securities={"NSE_EQ": [23]})
        m_sdk.quote_data.assert_called_once_with(securities={"NSE_EQ": [23]})
        del m_sdk
        gc.collect()
        self.assertIsNone(m_ref(), "MockAttrSDK instance leaked via _PacedQuoteDescriptor cache")

    def test_default_lock_path_ignores_xdg_and_home_env_differences_in_process(self):
        """In-process equivalent of the subprocess UID-canonical default lock path check.

        Differing HOME/XDG_STATE_HOME (and unset values) must resolve the exact same
        canonical UID-based default lock path without performing any host filesystem I/O,
        while explicit SURVIVOR_QUOTE_RATE_LIMIT_FILE / SURVIVOR_QUOTE_RATE_LIMIT_DIR
        overrides remain supported.
        """
        import pwd
        import types

        injected_home = os.path.join(self.tmp, "canonical_uid_home")
        expected_canonical = os.path.join(
            os.path.abspath(injected_home),
            ".local",
            "state",
            "survivor-bot",
            ".dhan_quote_rate_limit.lock",
        )
        home_a = os.path.join(self.tmp, "cron_home_a")
        home_b = os.path.join(self.tmp, "cron_home_b")
        xdg_a = os.path.join(self.tmp, "cron_xdg_a")
        xdg_b = os.path.join(self.tmp, "cron_xdg_b")

        clean_base = {
            k: v for k, v in os.environ.items()
            if k not in (
                "HOME",
                "XDG_STATE_HOME",
                "SURVIVOR_QUOTE_RATE_LIMIT_FILE",
                "SURVIVOR_QUOTE_RATE_LIMIT_DIR",
            )
        }
        with patch.object(
            market_preflight.pwd,
            "getpwuid",
            return_value=types.SimpleNamespace(pw_dir=injected_home),
        ):
            results = []
            for label, env in (
                ("A", dict(clean_base, HOME=home_a, XDG_STATE_HOME=xdg_a)),
                ("B", dict(clean_base, HOME=home_b, XDG_STATE_HOME=xdg_b)),
                ("unset", dict(clean_base)),
            ):
                with patch.dict(os.environ, env, clear=True):
                    results.append((label, market_preflight.default_quote_rate_limit_file()))

            resolved_paths = {path for _, path in results}
            self.assertEqual(len(resolved_paths), 1, f"Same-UID envs diverged: {results}")
            canonical = next(iter(resolved_paths))
            self.assertEqual(canonical, expected_canonical)
            for bad_prefix in (home_a, home_b, xdg_a, xdg_b):
                self.assertFalse(canonical.startswith(bad_prefix + os.sep))

            # Explicit overrides remain supported for tests/operators and intentionally partition
            override_file_a = os.path.join(self.tmp, "override_a.lock")
            override_dir_b = os.path.join(self.tmp, "override_dir_b")
            with patch.dict(
                os.environ,
                dict(clean_base, HOME=home_a, XDG_STATE_HOME=xdg_a, SURVIVOR_QUOTE_RATE_LIMIT_FILE=override_file_a),
                clear=True,
            ):
                self.assertEqual(
                    market_preflight.default_quote_rate_limit_file(),
                    os.path.abspath(override_file_a),
                )
            with patch.dict(
                os.environ,
                dict(clean_base, HOME=home_b, XDG_STATE_HOME=xdg_b, SURVIVOR_QUOTE_RATE_LIMIT_DIR=override_dir_b),
                clear=True,
            ):
                self.assertEqual(
                    market_preflight.default_quote_rate_limit_file(),
                    os.path.join(os.path.abspath(override_dir_b), ".dhan_quote_rate_limit.lock"),
                )

        # Also verify real pwd.getpwuid pure path computation ignores HOME/XDG without touching disk
        expected_real = os.path.join(
            os.path.abspath(pwd.getpwuid(os.geteuid()).pw_dir),
            ".local",
            "state",
            "survivor-bot",
            ".dhan_quote_rate_limit.lock",
        )
        with patch.dict(os.environ, dict(clean_base, HOME=home_a, XDG_STATE_HOME=xdg_a), clear=True):
            p_a = market_preflight.default_quote_rate_limit_file()
        with patch.dict(os.environ, dict(clean_base, HOME=home_b, XDG_STATE_HOME=xdg_b), clear=True):
            p_b = market_preflight.default_quote_rate_limit_file()
        self.assertEqual(p_a, expected_real)
        self.assertEqual(p_b, expected_real)

    def test_default_lock_path_shared_across_two_checkouts_in_forked_processes(self):
        """Fork-based offline equivalent of two-checkout cross-process pacing without subprocess.Popen.

        Two independent forked processes freshly importing market_preflight from two distinct
        checkouts with differing HOME/XDG_STATE_HOME must resolve the same canonical UID-based
        default lock path outside both checkouts and pace calls.
        """
        import pwd
        import types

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

        log_path = os.path.join(self.tmp, "two_checkouts_fork.jsonl")
        start_file = os.path.join(self.tmp, "two_checkouts_fork_go.flag")

        ctx = multiprocessing.get_context("fork")

        def _checkout_worker(checkout_app_str, checkout_tag, home_dir, xdg_dir):
            try:
                for key in (
                    "SURVIVOR_QUOTE_RATE_LIMIT_FILE",
                    "SURVIVOR_QUOTE_RATE_LIMIT_DIR",
                ):
                    os.environ.pop(key, None)
                os.environ["HOME"] = home_dir
                os.environ["XDG_STATE_HOME"] = xdg_dir
                pwd.getpwuid = lambda uid: types.SimpleNamespace(pw_dir=str(injected_canonical_home))

                for mod_name in ("market_preflight", "eod_ownership", "verified_exit"):
                    sys.modules.pop(mod_name, None)
                sys.path.insert(0, checkout_app_str)
                import market_preflight as fresh_mp

                resolved_lock = os.path.abspath(fresh_mp.QUOTE_RATE_LIMIT_FILE)
                fresh_mp.QUOTE_MIN_INTERVAL_SECONDS = interval
                fresh_mp.QUOTE_MAX_WAIT_SECONDS = 5.0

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
                        }) + "\n")
                        f.flush()
                    return {"status": "success"}

                for _ in range(calls_per_proc):
                    res = fresh_mp.paced_quote_data(fake_quote)
                    assert res["status"] == "success"
                os._exit(0)
            except BaseException:
                os._exit(1)

        pa = ctx.Process(
            target=_checkout_worker,
            args=(str(checkout_a_app), "A", os.path.join(self.tmp, "env_home_a"), os.path.join(self.tmp, "env_xdg_a")),
        )
        pb = ctx.Process(
            target=_checkout_worker,
            args=(str(checkout_b_app), "B", os.path.join(self.tmp, "env_home_b"), os.path.join(self.tmp, "env_xdg_b")),
        )
        pa.start()
        pb.start()
        try:
            Path(start_file).write_text("GO", encoding="utf-8")
            pa.join(timeout=15)
            pb.join(timeout=15)
            self.assertFalse(pa.is_alive())
            self.assertFalse(pb.is_alive())
            self.assertEqual(pa.exitcode, 0, f"Checkout A worker failed (exitcode={pa.exitcode})")
            self.assertEqual(pb.exitcode, 0, f"Checkout B worker failed (exitcode={pb.exitcode})")
        finally:
            for p in (pa, pb):
                if p.is_alive():
                    p.kill()
                    p.join(timeout=2)

        rows = [json.loads(line) for line in Path(log_path).read_text(encoding="utf-8").splitlines() if line.strip()]
        self.assertEqual(len(rows), 2 * calls_per_proc)
        self.assertEqual({r["checkout"] for r in rows}, {"A", "B"})
        self.assertEqual(len({r["pid"] for r in rows}), 2)

        lock_paths = {r["lock_path"] for r in rows}
        self.assertEqual(len(lock_paths), 1, f"Separate checkouts resolved different lock paths: {lock_paths}")
        common_lock = next(iter(lock_paths))
        self.assertFalse(common_lock.startswith(str(checkout_a_app.parent) + os.sep))
        self.assertFalse(common_lock.startswith(str(checkout_b_app.parent) + os.sep))
        self.assertTrue(common_lock.startswith(str(injected_canonical_home) + os.sep))
        self.assertTrue(os.path.exists(common_lock))

        rows.sort(key=lambda r: r["mono"])
        gaps = [b["mono"] - a["mono"] for a, b in zip(rows, rows[1:])]
        for gap in gaps:
            self.assertGreaterEqual(gap, interval - 0.02, f"Cross-checkout quote burst violated shared pacing: {gaps}")

    def test_fork_fresh_import_bootstrap_installs_class_patch_before_first_quote_and_fails_closed(self):
        """Fork-isolated fresh-import bootstrap test (no subprocess.Popen) verifying:
        1) Fresh import of market_preflight installs _PacedQuoteDescriptor on fake dhanhq
           before the first direct sdk.quote_data(...) call and paces calls.
        2) Unsupported fake dhanhq shapes fail closed with QuoteRateLimitError on import.
        3) Fresh import of survivor_engine patches real installed dhanhq without network I/O.
        """
        spawn_state_dir = Path(self.tmp) / "fork_bootstrap_state"
        spawn_state_dir.mkdir(mode=0o700)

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

        ctx = multiprocessing.get_context("fork")

        def _clear_modules():
            for name in list(sys.modules):
                if name == "dhanhq" or name.startswith("dhanhq.") or name in (
                    "market_preflight", "survivor_engine", "dhan_broker", "cloud_guard",
                ):
                    sys.modules.pop(name, None)

        def _run_in_fork(target_fn, label):
            p = ctx.Process(target=target_fn)
            p.start()
            try:
                p.join(timeout=15)
                self.assertFalse(p.is_alive(), f"{label} exceeded timeout")
                self.assertEqual(p.exitcode, 0, f"{label} failed with exitcode={p.exitcode}")
            finally:
                if p.is_alive():
                    p.kill()
                    p.join(timeout=2)

        # 1. Valid fake dhanhq package on sys.path
        def _valid_worker():
            try:
                os.environ.pop("SURVIVOR_QUOTE_RATE_LIMIT_FILE", None)
                os.environ["SURVIVOR_QUOTE_RATE_LIMIT_DIR"] = str(spawn_state_dir)
                _clear_modules()
                sys.path.insert(0, str(valid_sdk_dir))
                import market_preflight as fresh_mp
                from dhanhq import MarketFeed, dhanhq

                assert type(MarketFeed.__dict__["quote_data"]) is fresh_mp._PacedQuoteDescriptor
                assert fresh_mp.is_quote_rate_limited(dhanhq)
                assert os.path.abspath(fresh_mp.QUOTE_RATE_LIMIT_FILE).startswith(
                    os.path.abspath(str(spawn_state_dir)) + os.sep
                )

                fresh_mp.QUOTE_MIN_INTERVAL_SECONDS = 0.15
                fresh_mp.QUOTE_MAX_WAIT_SECONDS = 5.0

                sdk = dhanhq("synthetic-ctx")
                assert type(sdk.quote_data) is fresh_mp._PacedQuoteCallable
                r1 = sdk.quote_data(securities={"NSE_EQ": [23]})
                r2 = sdk.quote_data(securities={"NSE_EQ": [23]})
                assert r1["status"] == "success" and r2["status"] == "success"
                assert len(sdk.calls) == 2
                assert (sdk.calls[1] - sdk.calls[0]) >= 0.13
                os._exit(0)
            except BaseException:
                os._exit(1)

        _run_in_fork(_valid_worker, "fork valid bootstrap")

        # 2. Unsupported fake dhanhq packages fail closed on import
        unsupported_cases = {
            "missing_quote_data": "class dhanhq:\n    pass\n",
            "non_class_dhanhq": "dhanhq = object()\n",
            "non_callable_quote_data": "class dhanhq:\n    quote_data = 42\n",
        }
        for label, sdk_src in unsupported_cases.items():
            bad_dir = Path(self.tmp) / f"fake_bad_sdk_{label}"
            (bad_dir / "dhanhq").mkdir(parents=True)
            (bad_dir / "dhanhq" / "__init__.py").write_text(sdk_src, encoding="utf-8")

            def _bad_worker(bad_sdk_path=str(bad_dir)):
                try:
                    os.environ.pop("SURVIVOR_QUOTE_RATE_LIMIT_FILE", None)
                    os.environ["SURVIVOR_QUOTE_RATE_LIMIT_DIR"] = str(spawn_state_dir)
                    _clear_modules()
                    sys.path.insert(0, bad_sdk_path)
                    try:
                        import market_preflight  # noqa: F401
                    except Exception as exc:
                        if type(exc).__name__ == "QuoteRateLimitError":
                            os._exit(0)
                        os._exit(2)
                    os._exit(3)
                except BaseException:
                    os._exit(4)

            _run_in_fork(_bad_worker, f"fork unsupported SDK {label}")

        # 3. Fresh import of survivor_engine with real installed dhanhq
        def _real_worker():
            try:
                os.environ.pop("SURVIVOR_QUOTE_RATE_LIMIT_FILE", None)
                os.environ["SURVIVOR_QUOTE_RATE_LIMIT_DIR"] = str(spawn_state_dir)
                _clear_modules()
                import survivor_engine  # noqa: F401
                import market_preflight as fresh_mp
                from dhanhq import dhanhq
                from dhanhq._market_feed import MarketFeed

                assert type(MarketFeed.__dict__["quote_data"]) is fresh_mp._PacedQuoteDescriptor
                assert fresh_mp.is_quote_rate_limited(dhanhq)
                assert type(dhanhq.quote_data) is fresh_mp._PacedQuoteCallable
                os._exit(0)
            except BaseException:
                os._exit(1)

        _run_in_fork(_real_worker, "fork real survivor_engine bootstrap")

    def test_descriptor_has_no_cache_lock_and_fork_cannot_hang_on_descriptor_access(self):
        """_PacedQuoteDescriptor must have no cache/lock that could deadlock across fork."""
        class ForkableSDK:
            def quote_data(self_inner, *, securities):
                return {"status": "success", "securities": securities}

        market_preflight.install_dhanhq_quote_rate_limit(ForkableSDK)
        desc = ForkableSDK.__dict__["quote_data"]
        self.assertIs(type(desc), market_preflight._PacedQuoteDescriptor)

        # Adversarial fork test: if a cache lock exists, hold it in a thread across os.fork()
        # so the child would deadlock on sdk.quote_data before reaching the limiter budget.
        cache_lock = getattr(desc, "_cache_lock", None)
        sdk = ForkableSDK()
        fork_lock_path = os.path.join(self.tmp, "desc_fork.lock")
        entered = threading.Event()
        release = threading.Event()

        def hold_or_hammer():
            if cache_lock is not None:
                cache_lock.acquire()
                try:
                    entered.set()
                    release.wait(timeout=5.0)
                finally:
                    cache_lock.release()
            else:
                entered.set()
                while not release.is_set():
                    _ = sdk.quote_data

        t = threading.Thread(target=hold_or_hammer, daemon=True)
        t.start()
        self.assertTrue(entered.wait(timeout=2.0))
        pid = None
        reaped = False
        try:
            pid = os.fork()
            if pid == 0:
                try:
                    market_preflight._DEFAULT_QUOTE_LIMITER = market_preflight.QuoteRateLimiter(
                        lock_path=fork_lock_path, min_interval=0.05, max_wait=0.5, poll_interval=0.01
                    )
                    t0 = time.monotonic()
                    res = sdk.quote_data(securities={"NSE_EQ": [23]})
                    elapsed = time.monotonic() - t0
                    ok = (res.get("status") == "success" and elapsed < 0.4)
                    os._exit(0 if ok else 2)
                except BaseException:
                    os._exit(3)
            status = self._waitpid_bounded(pid, timeout=1.5, label="descriptor fork child")
            reaped = True
            self.assertTrue(os.WIFEXITED(status))
            self.assertEqual(
                os.WEXITSTATUS(status), 0,
                "Forked child deadlocked or failed on _PacedQuoteDescriptor access",
            )
        finally:
            if pid and not reaped:
                try:
                    os.kill(pid, signal.SIGKILL)
                except ProcessLookupError:
                    pass
                try:
                    os.waitpid(pid, os.WNOHANG)
                except ChildProcessError:
                    pass
            release.set()
            t.join(timeout=2.0)

        # Proof that no cache or lock attributes remain on _PacedQuoteDescriptor
        self.assertNotIn("_cache_lock", market_preflight._PacedQuoteDescriptor.__slots__)
        self.assertNotIn("_bound_cache", market_preflight._PacedQuoteDescriptor.__slots__)
        self.assertFalse(hasattr(desc, "_cache_lock"))
        self.assertFalse(hasattr(desc, "_bound_cache"))
        # Each attribute access yields a fresh paced wrapper (like standard Python bound methods)
        w1 = sdk.quote_data
        w2 = sdk.quote_data
        self.assertIs(type(w1), market_preflight._PacedQuoteCallable)
        self.assertIs(type(w2), market_preflight._PacedQuoteCallable)
        self.assertIsNot(w1, w2)


if __name__ == "__main__":
    unittest.main()
