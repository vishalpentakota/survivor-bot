"""Regression tests for release parity source review after removing retired risk_manager."""

from pathlib import Path
import sys
import unittest

REPO_ROOT = Path(__file__).resolve().parents[1]
RELEASE_DIR = REPO_ROOT / "release"
for path in (RELEASE_DIR, REPO_ROOT):
    if path.exists() and str(path) not in sys.path:
        sys.path.insert(0, str(path))

import parity
import source_review


class ReleaseParitySourceReviewTests(unittest.TestCase):
    def _candidate_and_payload(self):
        candidate = parity.source_bundle(REPO_ROOT, parity.CANDIDATE_MODULES)
        payload = {}
        for path in sorted((REPO_ROOT / "tests").glob("test_*.py")):
            payload[path.relative_to(REPO_ROOT).as_posix()] = path.read_bytes()
        return candidate, payload

    def _synthetic_baseline(self, candidate):
        baseline = {
            f"app/{name}.py": candidate[f"app/{name}.py"]
            for name in parity.ROLLBACK_MODULES
            if f"app/{name}.py" in candidate
        }
        for name in ("dhan_broker", "entry_protection", "eod_ownership",
                     "market_preflight", "survivor_engine", "verified_exit"):
            key = f"app/{name}.py"
            baseline[key] = baseline[key] + b"\n# baseline-synthetic-diff\n"
        return baseline

    def _baseline_sources(self, candidate):
        try:
            if (parity.DEPLOYED / "app").is_dir():
                return parity.source_bundle(parity.DEPLOYED, parity.ROLLBACK_CORE_MODULES), True
        except (OSError, PermissionError):
            pass
        return self._synthetic_baseline(candidate), False

    def test_both_baseline_and_candidate_missing_retired_risk_manager(self):
        candidate, payload = self._candidate_and_payload()
        baseline, is_actual_deployed = self._baseline_sources(candidate)

        self.assertNotIn("risk_manager", source_review.MODULES)
        self.assertNotIn("app/risk_manager.py", candidate)
        self.assertNotIn("app/risk_manager.py", baseline)

        drift = parity.compare(candidate, baseline)
        self.assertNotIn("app/risk_manager.py", drift)

        review = source_review.review_sources(candidate, baseline, payload)
        self.assertNotIn("app/risk_manager.py", review["modules"])

        # Must not raise KeyError('app/risk_manager.py') and must keep it absent
        parity.apply_source_review(drift, review)
        self.assertNotIn("app/risk_manager.py", drift)

        # Active modules must still be reviewed and remain unreviewed on unapproved drift
        self.assertIn("unreviewed_scopes", drift["app/survivor_engine.py"])
        self.assertEqual(drift["app/survivor_engine.py"]["classification"], "unreviewed")
        self.assertIn("unreviewed_scopes", drift["app/dhan_broker.py"])
        self.assertEqual(drift["app/dhan_broker.py"]["classification"], "unreviewed")

        unreviewed = sorted(
            name for name, row in drift.items() if row["classification"] == "unreviewed"
        )
        self.assertNotIn("app/risk_manager.py", unreviewed)
        if is_actual_deployed:
            self.assertEqual(
                unreviewed,
                [
                    "app/dhan_broker.py",
                    "app/entry_protection.py",
                    "app/eod_ownership.py",
                    "app/exit_accounting.py",
                    "app/market_preflight.py",
                    "app/strategy_signals.py",
                    "app/survivor_engine.py",
                    "app/verified_exit.py",
                ],
            )

    def test_retired_risk_manager_present_in_baseline_only_remains_retired_excluded(self):
        candidate, payload = self._candidate_and_payload()
        baseline = self._synthetic_baseline(candidate)
        baseline["app/risk_manager.py"] = b"class TradeSimulator:\n    pass\n"

        drift = parity.compare(candidate, baseline)
        review = source_review.review_sources(candidate, baseline, payload)
        parity.apply_source_review(drift, review)

        self.assertEqual(drift["app/risk_manager.py"]["change"], "removed")
        self.assertEqual(drift["app/risk_manager.py"]["classification"], "retired_excluded")

    def test_apply_source_review_skips_absent_retired_excluded_entry(self):
        candidate, payload = self._candidate_and_payload()
        baseline = self._synthetic_baseline(candidate)

        drift = parity.compare(candidate, baseline)
        review = source_review.review_sources(candidate, baseline, payload)
        review["modules"]["app/risk_manager.py"] = {
            "source_sha256": {"deployed": None, "candidate": None},
            "matches_ledger": True,
            "normalized_sha256": {"deployed": None, "candidate": None},
            "lifecycle": "retired_excluded",
            "inventory": {},
            "normalized_diff": [],
        }

        parity.apply_source_review(drift, review)
        self.assertNotIn("app/risk_manager.py", drift)

    def test_missing_non_retired_module_from_drift_still_raises_key_error(self):
        candidate, payload = self._candidate_and_payload()
        baseline = self._synthetic_baseline(candidate)

        drift = parity.compare(candidate, baseline)
        review = source_review.review_sources(candidate, baseline, payload)
        drift.pop("app/dhan_broker.py")

        with self.assertRaises(KeyError) as ctx:
            parity.apply_source_review(drift, review)
        self.assertEqual(ctx.exception.args, ("app/dhan_broker.py",))


if __name__ == "__main__":
    unittest.main()
