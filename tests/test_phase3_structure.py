"""Structural & hygiene regression tests for Phase 3 (P2.1-P2.5, P3.2)."""

from datetime import datetime, timedelta
import json
import os
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch

REPO_ROOT = Path(__file__).resolve().parents[1]
APP_DIR = REPO_ROOT / "app"
RELEASE_DIR = REPO_ROOT / "release"
for path in (APP_DIR, RELEASE_DIR, REPO_ROOT):
    if path.exists() and str(path) not in sys.path:
        sys.path.insert(0, str(path))

from cloud_guard import RolePolicy
import dhan_broker
import exit_accounting
import rollback_preflight
import strategy_signals
import survivor_engine as se


class Phase3StructureTests(unittest.TestCase):
    def test_p2_2_legacy_modules_and_dead_dhan_broker_removed(self):
        legacy = {
            "backtester.py", "config.py", "data_fetcher.py", "live_trader.py",
            "risk_manager.py", "run_backtest.py", "signals.py", "telegram_reporter.py",
            "trade_logger.py", "warrior_config.py", "warrior_scanner.py",
        }
        present = {p.name for p in APP_DIR.glob("*.py")}
        self.assertEqual(present & legacy, set())
        self.assertFalse(hasattr(dhan_broker, "DhanBroker"))
        self.assertFalse(hasattr(dhan_broker, "DHAN_INDEX_SECURITY_IDS"))
        self.assertFalse(hasattr(se, "MIN_CAPITAL_FOR_OPTIONS"))

    def test_p2_5_no_residual_telegram_setup_in_active_app(self):
        self.assertTrue(callable(se.send_alert))
        self.assertFalse(hasattr(se, "send_telegram"))
        hits = [
            f"{p.name}:{i}"
            for p in sorted(APP_DIR.glob("*.py"))
            for i, line in enumerate(p.read_text(encoding="utf-8").splitlines(), 1)
            if "telegram" in line.lower()
        ]
        self.assertEqual(hits, [])

    def test_p2_3_dhan_token_save_state_uses_fsync_and_dir_fsync(self):
        with tempfile.TemporaryDirectory() as tmp:
            token_path = Path(tmp) / ".dhan_token_state.json"
            with (patch.object(dhan_broker, "TOKEN_STATE_FILE", str(token_path)),
                  patch.object(dhan_broker.os, "fsync", wraps=os.fsync) as fsync_spy,
                  patch.object(dhan_broker, "_fsync_dir") as dir_fsync_spy):
                tm = dhan_broker.DhanTokenManager(
                    client_id="cid", pin="1234", totp="SECRET",
                    policy=RolePolicy(renew_token=True),
                )
                expiry = datetime.now() + timedelta(hours=23)
                tm._save_state(replacement=("tok-durable", expiry))
            fsync_spy.assert_called_once()
            dir_fsync_spy.assert_called_once_with(str(Path(tmp).resolve()))
            saved = json.loads(token_path.read_text(encoding="utf-8"))
            self.assertEqual(saved["access_token"], "tok-durable")

    def test_p2_1_extracted_modules_and_engine_facade_parity(self):
        self.assertIs(se.compute_supertrend, strategy_signals.compute_supertrend)
        self.assertIs(se.compute_indicators, strategy_signals.compute_indicators)
        self.assertIs(se._trade_identity, exit_accounting._trade_identity)
        self.assertIs(se._closure_fields, exit_accounting._closure_fields)
        self.assertIs(se._journal_proof, exit_accounting._journal_proof)
        self.assertIs(se._reset_daily_state, exit_accounting._reset_daily_state)

        # Facade forwards engine-level constant overrides cleanly
        with patch.object(se, "DEATH_FLOOR", 5000.0):
            tier = se.get_survival_tier(4900.0)
        self.assertEqual(tier["tier"], "DEAD")

        state = {"daily_date": "2026-11-22", "daily_trades_count": 3, "daily_halted": True,
                 "daily_halt_reason": "hit", "last_sl_direction": "LONG", "last_sl_time": "2026-11-22T10:00:00+05:30"}
        se._reset_daily_state(state, "2026-11-23", 25000.0)
        self.assertEqual(state["daily_date"], "2026-11-23")
        self.assertEqual(state["daily_start_equity"], 25000.0)
        self.assertEqual(state["daily_trades_count"], 0)
        self.assertFalse(state["daily_halted"])
        self.assertIsNone(state["last_sl_direction"])

    def test_p2_4_release_tooling_parity_crlf_and_quote_outage(self):
        # 1. rollback_preflight (always packaged in both repo and candidate archive)
        base_state = {
            "status": "ALIVE",
            "active_trade": None,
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
            "daily_halted": False,
            "daily_halt_reason": "",
            "daily_trades_count": 0,
            "daily_consecutive_losses": 0,
            "last_sl_direction": None,
            "last_sl_time": None,
            "total_trades": 0,
            "wins": 0,
            "losses": 0,
            "created_at": "2026-11-23T09:15:00+05:30",
            "last_heartbeat": "2026-11-23T15:25:00+05:30",
            "death_timestamp": None,
            "death_reason": None,
            "quote_outage": None,
        }
        rollback_preflight.validate_state(base_state)
        active_outage_state = dict(base_state, quote_outage={"security_id": "13", "exchange_segment": "IDX_I"})
        with self.assertRaises(ValueError):
            rollback_preflight.validate_state(active_outage_state)

        # 2. parity.py & source_review.py checks run in repo checkouts (not packaged inside candidate-source.zip)
        if not (RELEASE_DIR / "parity.py").exists():
            return
        import parity
        import source_review

        active_stems = {p.stem for p in APP_DIR.glob("*.py")}
        self.assertEqual(set(parity.CANDIDATE_MODULES), active_stems)

        lf_src = b"def f():\n    return 1\n"
        crlf_src = b"def f():\r\n    return 1\r\n"
        review = {
            "source_sha256": {
                "deployed": source_review.digest(lf_src),
                "candidate": source_review.digest(lf_src),
            },
            "scopes": {},
        }
        result = source_review.review_module("survivor_engine", lf_src, crlf_src, review, {}, {})
        self.assertTrue(result["matches_ledger"])

        # source_review.MODULES covers all 10 active runtime modules (and excludes deleted risk_manager)
        self.assertNotIn("risk_manager", source_review.MODULES)
        self.assertEqual(set(source_review.MODULES), active_stems)
        active = {f"app/{m}.py": b"x = 1\n" for m in parity.CANDIDATE_MODULES}
        rb_no_rm = {f"app/{m}.py": b"x = 1\n" for m in parity.ROLLBACK_MODULES}
        drift = parity.compare(active, rb_no_rm)
        sr = source_review.review_sources(active, rb_no_rm, active)
        parity.apply_source_review(drift, sr)
        self.assertNotIn("app/risk_manager.py", drift)

    def test_dhanhq_sdk_symbols_importable(self):
        if (REPO_ROOT / "manifest.json").exists():
            self.skipTest("dhanhq SDK is excluded from minimal offline bundle venv")
        from dhanhq import dhanhq, DhanLogin

        self.assertTrue(callable(dhanhq))
        self.assertTrue(callable(DhanLogin))


if __name__ == "__main__":
    unittest.main()
