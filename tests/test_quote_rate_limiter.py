"""Regression tests for the in-process broker quote rate limiter in market_preflight.latest_quote."""

from concurrent.futures import ThreadPoolExecutor
from contextlib import redirect_stdout
from datetime import datetime, timedelta
import io
import json
from pathlib import Path
import sys
import tempfile
import threading
import time
from types import SimpleNamespace
import unittest
from unittest.mock import patch

REPO_ROOT = Path(__file__).resolve().parents[1]
APP_DIR = REPO_ROOT / "app"
if str(APP_DIR) not in sys.path:
    sys.path.insert(0, str(APP_DIR))

from cloud_guard import ReadOnlyBroker, RolePolicy
from eod_ownership import IST
import market_preflight as mp
import survivor_engine as se


class RateLimitedFakeBroker:
    """Fake Dhan SDK that refuses quote_data() calls arriving < min_quote_gap_s apart."""

    BUY = "BUY"
    SELL = "SELL"
    INTRA = "INTRADAY"
    LIMIT = "LIMIT"
    MARKET = "MARKET"
    SL = "STOP_LOSS"
    DAY = "DAY"

    def __init__(self, clock_fn, *, min_quote_gap_s=1.0, fills_at_send=False):
        self._lock = threading.Lock()
        self._clock_fn = clock_fn
        self.min_quote_gap_s = min_quote_gap_s
        self.fills_at_send = fills_at_send
        self.last_quote_mono = None
        self.quote_timestamps = []
        self.quote_gaps = []
        self.rate_limit_refusals = 0
        self.prices = {}
        self.working_prices = {}
        self.quote_override = None
        self.book = {}
        self.details = {}
        self.net_by_key = {}
        self.placed_orders = []
        self.modified_orders = []
        self.cancelled_orders = []
        self.amend_fills_entry = False

    @staticmethod
    def _ok(data):
        return {"status": "success", "data": data}

    def get_fund_limits(self):
        return self._ok({"availabelBalance": 30000.0, "utilizedAmount": 0.0})

    def get_positions(self):
        rows = [
            {
                "securityId": sec_id,
                "exchangeSegment": seg,
                "productType": prod,
                "netQty": qty,
            }
            for (sec_id, seg, prod), qty in self.net_by_key.items()
            if qty != 0
        ]
        return self._ok(rows)

    def get_order_list(self):
        return self._ok([row.copy() for row in self.book.values()])

    def get_order_by_id(self, oid):
        oid_str = str(oid)
        if oid_str not in self.details:
            return {"status": "failure", "remarks": f"Unknown order {oid_str}"}
        return self._ok(self.details[oid_str].copy())

    def quote_data(self, securities):
        with self._lock:
            now_mono = time.monotonic()
            gap = None if self.last_quote_mono is None else (now_mono - self.last_quote_mono)
            self.last_quote_mono = now_mono
            self.quote_timestamps.append(now_mono)
            self.quote_gaps.append(gap)
            call_no = len(self.quote_timestamps)

            if gap is not None and gap < self.min_quote_gap_s:
                self.rate_limit_refusals += 1
                return {
                    "status": "failure",
                    "remarks": f"DH-904 Too Many Requests ({gap:.3f}s < {self.min_quote_gap_s:.1f}s)",
                }

            if self.quote_override is not None:
                result = self.quote_override(call_no, securities)
                if result is not None:
                    return result

            segment, (security_id,) = next(iter(securities.items()))
            sid = str(security_id)
            has_working_unfilled = any(
                row["securityId"] == sid
                and row["orderStatus"] not in se.TERMINAL
                and int(row["filledQty"]) == 0
                for row in self.book.values()
            )
            if has_working_unfilled and sid in self.working_prices:
                price = self.working_prices[sid]
            else:
                price = self.prices.get(sid, 100.0)
            now_ist = self._clock_fn()
            return self._ok({
                "data": {
                    segment: {
                        sid: {
                            "last_price": price,
                            "last_trade_time": now_ist.isoformat(),
                        }
                    }
                }
            })

    def place_order(self, **params):
        self.placed_orders.append(params.copy())
        oid = str(len(self.book) + 1)
        sid = str(params["security_id"])
        seg = params["exchange_segment"]
        prod = params["product_type"]
        key = (sid, seg, prod)
        side = params["transaction_type"]
        qty = int(params["quantity"])
        kind = params["order_type"]

        current_net = self.net_by_key.get(key, 0)
        reduces_exposure = (side == "SELL" and current_net > 0) or (side == "BUY" and current_net < 0)
        if kind == self.SL:
            status, filled = "TRIGGER_PENDING", 0
            avg_px = 0.0
        elif kind == self.MARKET and reduces_exposure:
            # Market flatten / exit order against open exposure
            status, filled = "TRADED", qty
            avg_px = self.prices.get(sid, 100.0)
            self.net_by_key[key] = current_net + (qty if side == "BUY" else -qty)
        elif self.fills_at_send:
            status, filled = "TRADED", qty
            avg_px = float(params["price"]) if float(params.get("price") or 0) > 0 else self.prices.get(sid, 100.0)
            self.net_by_key[key] = self.net_by_key.get(key, 0) + (qty if side == "BUY" else -qty)
        else:
            status, filled = "PENDING", 0
            avg_px = 0.0

        row = {
            "orderId": oid,
            "securityId": sid,
            "exchangeSegment": seg,
            "productType": prod,
            "transactionType": side,
            "quantity": qty,
            "filledQty": filled,
            "orderStatus": status,
            "averageTradedPrice": avg_px,
            "orderType": kind,
            "price": float(params.get("price", 0)),
            "triggerPrice": float(params.get("trigger_price", 0)),
            "correlationId": params.get("tag", ""),
            "createTime": f"2026-11-23 10:00:0{oid}",
        }
        self.book[oid] = row
        self.details[oid] = row.copy()
        return self._ok({"orderId": oid})

    def modify_order(self, **params):
        self.modified_orders.append(params.copy())
        oid = str(params["order_id"])
        row = self.book[oid]
        if "price" in params:
            row["price"] = float(params["price"])
        if "trigger_price" in params:
            row["triggerPrice"] = float(params["trigger_price"])
        if self.amend_fills_entry and row["orderType"] == self.LIMIT:
            qty = int(row["quantity"])
            key = (row["securityId"], row["exchangeSegment"], row["productType"])
            row["orderStatus"] = "TRADED"
            row["filledQty"] = qty
            row["averageTradedPrice"] = float(params["price"])
            self.net_by_key[key] = qty if row["transactionType"] == "BUY" else -qty
        self.details[oid] = row.copy()
        return self._ok({"orderId": oid})

    def cancel_order(self, oid):
        oid_str = str(oid)
        self.cancelled_orders.append(oid_str)
        if oid_str in self.book and self.book[oid_str]["orderStatus"] not in se.TERMINAL:
            self.book[oid_str]["orderStatus"] = "CANCELLED"
            self.details[oid_str] = self.book[oid_str].copy()
        return self._ok({"orderId": oid_str})


class QuoteRateLimiterRegressionTests(unittest.TestCase):
    def setUp(self):
        mp._QUOTE_RATE_LIMITER.reset()
        self.addCleanup(mp._QUOTE_RATE_LIMITER.reset)
        qrl_dir = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="survivor_qrl_")))
        self.enterContext(patch.object(
            mp, "QUOTE_RATE_LIMIT_FILE", str(qrl_dir / ".dhan_quote_rate_limit.lock")
        ))
        self.tmp = Path(self.enterContext(tempfile.TemporaryDirectory(dir=REPO_ROOT)))
        self.base_time = datetime.fromisoformat("2026-11-23T10:05:00+05:30")
        self.mono_start = time.monotonic()

        def current_ist(tz=IST):
            now = self.base_time + timedelta(seconds=max(0.0, time.monotonic() - self.mono_start))
            return now.astimezone(tz) if tz is not None else now.replace(tzinfo=None)

        self.current_ist = current_ist

        for attr, val in {
            "BASE_DIR": str(self.tmp),
            "STATE_FILE": self.tmp / "survivor_state.json",
            "_STATE_LOCK_FILE": self.tmp / ".survivor_state.flock",
            "EXIT_LEDGER": self.tmp / "survivor_exits.json",
            "JOURNAL_FILE": self.tmp / "survivor_trades.json",
            "OBITUARY_FILE": self.tmp / "survivor_obituary.json",
            "ENTRY_SETTLE_TRIES": 2,
            "ENTRY_SETTLE_POLL_S": 0.01,
            "FLATTEN_POLL_N": 3,
            "FLATTEN_POLL_S": 0.01,
            "CANDLE_FETCH_MIN_INTERVAL_S": 0.0,
            "datetime": SimpleNamespace(
                now=current_ist,
                fromisoformat=datetime.fromisoformat,
            ),
        }.items():
            self.enterContext(patch.object(se, attr, val))

        self.enterContext(patch.object(se, "send_alert", return_value=True))
        (self.tmp / "exchange_calendar.json").write_text(
            json.dumps({
                "source": "NSE synthetic calendar fixture",
                "sessions": {
                    "2026-11-23": ["09:15", "15:30"],
                    "2026-11-24": ["09:15", "15:30"],
                },
            }),
            encoding="utf-8",
        )
        (self.tmp / ".tick_size_cache.json").write_text(
            json.dumps({
                "NSE_EQ:2885": {"lot_size": 1, "tick_size": 0.05},
                "NSE_FNO:47835": {"lot_size": 15, "tick_size": 0.05},
            }),
            encoding="utf-8",
        )

    def _seed_clean_state(self, *, active_trade=None):
        state = {
            "status": "ALIVE",
            "mortality_armed": True,
            "seed_capital": 30000.0,
            "death_floor": 3300.0,
            "peak_equity": 30000.0,
            "current_equity": 30000.0,
            "available_cash": 30000.0,
            "unrealized_pnl": 0.0,
            "realized_pnl_total": 0.0,
            "daily_start_equity": 30000.0,
            "daily_date": "2026-11-23",
            "daily_trades_count": 0,
            "daily_consecutive_losses": 0,
            "daily_halted": False,
            "daily_halt_reason": "",
            "last_sl_direction": None,
            "last_sl_time": None,
            "active_trade": active_trade,
            "total_trades": 0,
            "wins": 0,
            "losses": 0,
            "created_at": "2026-11-23T09:15:00+05:30",
            "last_heartbeat": "2026-11-23T10:04:00+05:30",
            "death_timestamp": None,
            "death_reason": None,
        }
        (self.tmp / "survivor_state.json").write_text(json.dumps(state), encoding="utf-8")
        for extra in ("survivor_exits.json", "survivor_trades.json"):
            p = self.tmp / extra
            if p.exists():
                p.unlink()

    def _make_client(self, broker, *, policy=None):
        policy = policy or RolePolicy(trade=True)
        client = object.__new__(se.SurvivorDhanClient)
        client._policy = policy
        client.dhan = ReadOnlyBroker(broker, policy=policy)
        client.tm = SimpleNamespace(
            access_token="synthetic-token",
            token_expiry=datetime(2026, 11, 24, 9, 0),
            client_id="cid",
            get_token=lambda: "synthetic-token",
        )
        return client

    def _run_real_equity_tick(self, broker, *, quiet_scan=False):
        client = self._make_client(broker, policy=RolePolicy(trade=True))
        eq_candidate = {
            "symbol": "RELIANCE",
            "security_id": "2885",
            "direction": "LONG",
            "ltp": 1500.0,
            "atr": 15.0,
            "regime": "TRENDING",
            "reason": "VWAP + EMA breakout",
            "lot_size": 1,
        }
        client.fetch_candles = lambda *args, **kwargs: SimpleNamespace(empty=True)
        buf = io.StringIO()
        with (patch.object(se, "SurvivorDhanClient", return_value=client),
              patch.object(se, "INDEX_UNIVERSE", {"BankNifty": {"security_id": "25", "lot_size": 15, "symbol_prefix": "BANKNIFTY"}}),
              patch.object(se, "evaluate_index_signal", return_value={"signal": "NONE", "reason": "no index signal"}),
              patch.object(se, "scan_equity_candidates", return_value=eq_candidate),
              patch.object(se, "monitor_active_trade_loop", return_value=0),
              redirect_stdout(buf)):
            rc = se.cmd_tick(policy=RolePolicy(trade=True), quiet_scan=quiet_scan)
        return rc, buf.getvalue()

    def _run_real_option_tick(self, broker, *, quiet_scan=False):
        client = self._make_client(broker, policy=RolePolicy(trade=True))
        opt_candidate = {
            "symbol": "BANKNIFTY 2026-11-24 52000 CE",
            "security_id": "47835",
            "exchange_segment": "NSE_FNO",
            "instrument_type": "OPTIDX",
            "lot_size": 15,
            "tick_size": 0.05,
            "ltp": 100.0,
            "bid": 99.5,
            "ask": 100.5,
            "lot_cost": 1500.0,
            "delta": 0.48,
            "theta": -6.0,
            "expiry": "2026-11-24",
        }
        client.fetch_candles = lambda *args, **kwargs: SimpleNamespace(empty=True)
        client.get_nearest_nifty_option = lambda *args, **kwargs: opt_candidate
        buf = io.StringIO()
        with (patch.object(se, "SurvivorDhanClient", return_value=client),
              patch.object(se, "INDEX_UNIVERSE", {"BankNifty": {"security_id": "25", "lot_size": 15, "symbol_prefix": "BANKNIFTY"}}),
              patch.object(se, "evaluate_index_signal", return_value={
                  "signal": "LONG", "confidence": 92.0, "reason": "ORB breakout", "setup": "FAST_STRIKE",
              }),
              patch.object(se, "verify_option_chart_momentum", return_value=(True, "3m momentum ok")),
              patch.object(se, "monitor_active_trade_loop", return_value=0),
              redirect_stdout(buf)):
            rc = se.cmd_tick(policy=RolePolicy(trade=True), quiet_scan=quiet_scan)
        return rc, buf.getvalue()

    def test_hermes_2026_12_08_repeat_quote_denial_reproduced_and_fixed_for_equity_and_options(self):
        """
        Main regression test (Hermes 2026-12-08):
        1. Before the fix (limiter disabled): first quote in tick passes, repeat quote in
           _start_entry (<1s later) is refused by broker, printing:
           'Entry preflight denied: exchange session, expiry or broker quote unverified.'
           and sending 0 orders.
        2. After the fix (shared 1.1s limiter in latest_quote): all repeated quotes for the
           candidate (tick -> _start_entry -> enter() -> submit()) succeed >=1.1s apart and
           send exactly one entry order.
        """
        for weapon, runner, sec_id, price, expected_type in (
            ("equity", self._run_real_equity_tick, "2885", 1500.0, "MARKET"),
            ("options", self._run_real_option_tick, "47835", 100.0, "LIMIT"),
        ):
            with self.subTest(weapon=weapon):
                # ── 1. BEFORE FIX (limiter interval = 0) ──
                self._seed_clean_state()
                mp._QUOTE_RATE_LIMITER.reset()
                pre_fix_broker = RateLimitedFakeBroker(self.current_ist, min_quote_gap_s=1.0, fills_at_send=False)
                pre_fix_broker.prices[sec_id] = price
                with patch.object(mp, "QUOTE_MIN_INTERVAL_S", 0.0):
                    rc_before, out_before = runner(pre_fix_broker, quiet_scan=False)

                self.assertEqual(rc_before, 1)
                self.assertIn(
                    "Entry preflight denied: exchange session, expiry or broker quote unverified.",
                    out_before,
                )
                self.assertNotIn("equity broker quote unverified", out_before)
                self.assertNotIn("option broker quote unverified", out_before)
                # Quote #1 in _tick_with_state succeeded; Quote #2 in _start_entry collided <1s and was refused
                self.assertEqual(len(pre_fix_broker.quote_timestamps), 2)
                self.assertEqual(pre_fix_broker.rate_limit_refusals, 1)
                self.assertEqual(len(pre_fix_broker.placed_orders), 0)

                # ── 2. AFTER FIX (default 1.1s limiter in latest_quote) ──
                self._seed_clean_state()
                mp._QUOTE_RATE_LIMITER.reset()
                fixed_broker = RateLimitedFakeBroker(self.current_ist, min_quote_gap_s=1.0, fills_at_send=False)
                fixed_broker.prices[sec_id] = price
                rc_after, out_after = runner(fixed_broker, quiet_scan=False)

                self.assertEqual(rc_after, 0, f"Unexpected failure output: {out_after}")
                self.assertNotIn("Entry preflight denied", out_after)
                self.assertEqual(fixed_broker.rate_limit_refusals, 0)
                # Equity: 4 quotes (tick, _start_entry, enter, submit).
                # Options (resting LIMIT): 5 quotes (tick, _start_entry, enter, submit, _entry_chase).
                expected_quotes = 4 if weapon == "equity" else 5
                self.assertEqual(len(fixed_broker.quote_timestamps), expected_quotes)
                for gap in fixed_broker.quote_gaps[1:]:
                    self.assertGreaterEqual(gap, 1.05)
                # Resting entry order sent exactly once
                self.assertEqual(len(fixed_broker.placed_orders), 1)
                self.assertEqual(fixed_broker.placed_orders[0]["order_type"], expected_type)
                self.assertEqual(fixed_broker.placed_orders[0]["security_id"], sec_id)

    def test_limit_price_chasing_succeeds_under_1s_broker_quote_limit(self):
        self._seed_clean_state()
        mp._QUOTE_RATE_LIMITER.reset()
        broker = RateLimitedFakeBroker(self.current_ist, min_quote_gap_s=1.0, fills_at_send=False)
        broker.prices["47835"] = 100.0
        # While entry LIMIT order rests unfilled, quote moves to 100.60 (within 1.5% chase cap -> amends to 101.10)
        broker.working_prices["47835"] = 100.60
        broker.amend_fills_entry = True

        rc, out = self._run_real_option_tick(broker, quiet_scan=True)

        self.assertEqual(rc, 0, out)
        self.assertEqual(broker.rate_limit_refusals, 0)
        self.assertEqual(len(broker.quote_timestamps), 5)
        for gap in broker.quote_gaps[1:]:
            self.assertGreaterEqual(gap, 1.05)
        self.assertEqual(len(broker.modified_orders), 1)
        self.assertGreater(broker.modified_orders[0]["price"], 100.0)
        # 1 LIMIT entry order + 1 protective STOP_LOSS order after chased fill
        self.assertEqual([o["order_type"] for o in broker.placed_orders], ["LIMIT", "STOP_LOSS"])

    def test_stop_trailing_ratchets_under_1s_broker_quote_limit(self):
        """
        monitor_active_trade_loop fetches curr_ltp and immediately calls _inspect_active_stop(trigger=new_sl)
        -> amend_allowed() -> latest_quote(). Without the limiter, the second quote is refused (<1s) and
        the trailing SL amendment is skipped; with the limiter, it waits >=1.1s and amends the stop.
        """
        def setup_open_option_trade(broker):
            active = {
                "weapon": "OPTIONS",
                "setup": "FAST_STRIKE",
                "symbol": "BANKNIFTY 2026-11-24 52000 CE",
                "security_id": "47835",
                "exchange_segment": "NSE_FNO",
                "product_type": "INTRADAY",
                "instrument_type": "OPTIDX",
                "direction": "LONG",
                "entry_side": "BUY",
                "order_id": "1",
                "sl_order_id": "2",
                "entry_cycle": "cycle-trail-1",
                "quantity": 15,
                "lot_size": 15,
                "tick_size": 0.05,
                "entry_price": 100.0,
                "stop_loss": 90.0,
                "sl_limit_price": 88.2,
                "target_price": 130.0,
                "entry_time": "2026-11-23T09:55:00+05:30",
            }
            self._seed_clean_state(active_trade=active)
            key = ("47835", "NSE_FNO", "INTRADAY")
            broker.net_by_key[key] = 15
            broker.prices["47835"] = 109.0  # +9 pts gain -> trails SL from 90.0 to 105.85
            broker.book["1"] = {
                "orderId": "1", "securityId": "47835", "exchangeSegment": "NSE_FNO",
                "productType": "INTRADAY", "transactionType": "BUY", "quantity": 15,
                "filledQty": 15, "orderStatus": "TRADED", "averageTradedPrice": 100.0,
                "orderType": "LIMIT", "price": 100.0, "triggerPrice": 0.0,
                "correlationId": "entry-tag", "createTime": "2026-11-23 09:55:00",
            }
            broker.details["1"] = broker.book["1"].copy()
            broker.book["2"] = {
                "orderId": "2", "securityId": "47835", "exchangeSegment": "NSE_FNO",
                "productType": "INTRADAY", "transactionType": "SELL", "quantity": 15,
                "filledQty": 0, "orderStatus": "TRIGGER_PENDING", "averageTradedPrice": 0.0,
                "orderType": "STOP_LOSS", "price": 88.2, "triggerPrice": 90.0,
                "correlationId": "sl-tag", "createTime": "2026-11-23 09:55:01",
            }
            broker.details["2"] = broker.book["2"].copy()
            ledger = {
                "cycle": {
                    "id": "cycle-trail-1",
                    "flatten": False,
                    "protected": True,
                    "deadline": time.time() + 3600,
                    "confirmed": {},
                    "exposure": {},
                    "observed": {"1": [["47835", "NSE_FNO", "INTRADAY"], 15]},
                    "pending": {
                        "oid": "2", "tag": "sl-tag",
                        "key": ["47835", "NSE_FNO", "INTRADAY"],
                        "net": 15, "side": "SELL", "quantity": 15, "filled": 0,
                        "protection": True, "entry": False, "market": False,
                        "requested_type": "STOP_LOSS",
                        "prices": {"price": 88.2, "trigger_price": 90.0},
                    },
                },
                "alerts": {},
                "fills": {},
                "flat_book": {},
            }
            (self.tmp / "survivor_exits.json").write_text(json.dumps(ledger), encoding="utf-8")

        # 1. Without limiter: 2nd quote in amend_allowed is refused (<1s) -> stop fails to trail
        broker_unpaced = RateLimitedFakeBroker(self.current_ist, min_quote_gap_s=1.0)
        setup_open_option_trade(broker_unpaced)
        client_unpaced = self._make_client(broker_unpaced)
        state_unpaced = se.load_state()
        mp._QUOTE_RATE_LIMITER.reset()
        with (patch.object(mp, "QUOTE_MIN_INTERVAL_S", 0.0),
              patch.object(se, "MONITOR_POLL_S", 0.01)):
            se.monitor_active_trade_loop(client_unpaced, state_unpaced, live=True, max_seconds=0.005, quiet_scan=True)
        self.assertEqual(broker_unpaced.rate_limit_refusals, 1)
        self.assertEqual(len(broker_unpaced.modified_orders), 0)

        # 2. With 1.1s limiter: 2nd quote in amend_allowed waits >=1.1s and ratchets SL to 105.85
        broker_paced = RateLimitedFakeBroker(self.current_ist, min_quote_gap_s=1.0)
        setup_open_option_trade(broker_paced)
        client_paced = self._make_client(broker_paced)
        state_paced = se.load_state()
        mp._QUOTE_RATE_LIMITER.reset()
        with patch.object(se, "MONITOR_POLL_S", 0.01):
            se.monitor_active_trade_loop(client_paced, state_paced, live=True, max_seconds=0.05, quiet_scan=True)
        self.assertEqual(broker_paced.rate_limit_refusals, 0)
        self.assertEqual(len(broker_paced.quote_timestamps), 2)
        self.assertGreaterEqual(broker_paced.quote_gaps[1], 1.05)
        self.assertEqual(len(broker_paced.modified_orders), 1)
        self.assertAlmostEqual(broker_paced.modified_orders[0]["trigger_price"], 105.85, places=2)

    def test_concurrent_callers_are_serialized_at_least_1_1s_apart(self):
        cal = mp.ExchangeCalendar(self.tmp)
        broker = RateLimitedFakeBroker(self.current_ist, min_quote_gap_s=1.0)
        broker.prices["2885"] = 1512.50
        mp._QUOTE_RATE_LIMITER.reset()

        barrier = threading.Barrier(3)

        def worker():
            barrier.wait(timeout=5)
            return mp.latest_quote(broker, "2885", "NSE_EQ", cal, self.current_ist)

        with ThreadPoolExecutor(max_workers=3) as pool:
            results = [fut.result(timeout=15) for fut in [pool.submit(worker) for _ in range(3)]]

        self.assertEqual(results, [1512.50, 1512.50, 1512.50])
        self.assertEqual(broker.rate_limit_refusals, 0)
        self.assertEqual(len(broker.quote_timestamps), 3)
        for gap in broker.quote_gaps[1:]:
            self.assertGreaterEqual(gap, 1.05)

    def test_refused_or_stale_quote_blocks_entry_without_cache_or_retry(self):
        # 1. Quote #1 passes, Quote #2 explicitly refused by broker -> no cached quote reuse, no retry, 0 orders
        self._seed_clean_state()
        mp._QUOTE_RATE_LIMITER.reset()
        broker = RateLimitedFakeBroker(self.current_ist, min_quote_gap_s=1.0)
        broker.prices["2885"] = 1500.0

        def refuse_second_quote(call_no, securities):
            if call_no == 2:
                return {"status": "failure", "remarks": "Feed disconnected"}
            return None

        broker.quote_override = refuse_second_quote
        rc, out = self._run_real_equity_tick(broker, quiet_scan=False)
        self.assertEqual(rc, 1)
        self.assertIn("Entry preflight denied: exchange session, expiry or broker quote unverified.", out)
        # Exactly 2 quote calls (no retry on failure, and did not proceed to enter()/submit())
        self.assertEqual(len(broker.quote_timestamps), 2)
        self.assertEqual(len(broker.placed_orders), 0)

        # 2. Stale quote (>30s MAX_QUOTE_AGE) fails closed and blocks entry
        self._seed_clean_state()
        mp._QUOTE_RATE_LIMITER.reset()
        stale_broker = RateLimitedFakeBroker(self.current_ist, min_quote_gap_s=1.0)

        def stale_on_second(call_no, securities):
            if call_no == 2:
                stale_ts = (self.current_ist() - timedelta(seconds=31)).isoformat()
                return {
                    "status": "success",
                    "data": {"data": {"NSE_EQ": {"2885": {"last_price": 1500.0, "last_trade_time": stale_ts}}}},
                }
            return None

        stale_broker.quote_override = stale_on_second
        rc_stale, out_stale = self._run_real_equity_tick(stale_broker, quiet_scan=False)
        self.assertEqual(rc_stale, 1)
        self.assertIn("Entry preflight denied: exchange session, expiry or broker quote unverified.", out_stale)
        self.assertEqual(len(stale_broker.quote_timestamps), 2)
        self.assertEqual(len(stale_broker.placed_orders), 0)

    def test_exits_flatten_and_non_quote_orders_not_delayed_and_no_limiter_files_created(self):
        cal = mp.ExchangeCalendar(self.tmp)
        broker = RateLimitedFakeBroker(self.current_ist, min_quote_gap_s=1.0)
        broker.prices["2885"] = 1500.0
        key = ("2885", "NSE_EQ", "INTRADAY")
        broker.net_by_key[key] = 10
        broker.book["1"] = {
            "orderId": "1", "securityId": "2885", "exchangeSegment": "NSE_EQ",
            "productType": "INTRADAY", "transactionType": "BUY", "quantity": 10,
            "filledQty": 10, "orderStatus": "TRADED", "averageTradedPrice": 1500.0,
            "orderType": "MARKET", "price": 0.0, "triggerPrice": 0.0,
            "correlationId": "open-1", "createTime": "2026-11-23 09:50:00",
        }
        broker.details["1"] = broker.book["1"].copy()
        self._seed_clean_state()

        files_before = {p.name for p in self.tmp.iterdir()}
        mp._QUOTE_RATE_LIMITER.reset()
        # Arm the quote limiter so any subsequent quote within 1.1s would block
        self.assertEqual(mp.latest_quote(broker, "2885", "NSE_EQ", cal, self.current_ist), 1500.0)
        files_after_quote = {p.name for p in self.tmp.iterdir()}
        # In-process limiter must not create any lock or state files on disk
        self.assertEqual(files_after_quote, files_before)

        # Immediate emergency flatten must execute with zero quote delay (< 0.4s << 1.1s)
        flatten_policy = RolePolicy(flatten=True)
        client = self._make_client(broker, policy=flatten_policy)
        t0 = time.monotonic()
        with patch.object(se, "SurvivorDhanClient", return_value=client):
            rc = se.cmd_flatten(flatten_policy)
        elapsed = time.monotonic() - t0

        self.assertEqual(rc, 0)
        self.assertLess(elapsed, 0.4, f"cmd_flatten was unexpectedly delayed by quote limiter ({elapsed:.3f}s)")
        self.assertEqual(len(broker.quote_timestamps), 1)
        self.assertEqual(len(broker.placed_orders), 1)
        self.assertEqual(broker.placed_orders[0]["order_type"], "MARKET")
        self.assertEqual(broker.placed_orders[0]["transaction_type"], "SELL")
        self.assertEqual(broker.net_by_key[key], 0)


if __name__ == "__main__":
    unittest.main()
