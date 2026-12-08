"""Permanent release source-provenance gate tests."""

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


class ReleaseSourceProvenanceGateTests(unittest.TestCase):
    def _build_pinned_review(self, before: bytes, after: bytes, *, qa_ref: str, test_path: str, test_name: str, test_bytes: bytes):
        old_scopes = source_review.inventory(before)
        new_scopes = source_review.inventory(after)
        review = {
            "source_sha256": {
                "deployed": source_review.digest(source_review.normalized(before)),
                "candidate": source_review.digest(source_review.normalized(after)),
            },
            "scopes": {
                "f": {
                    "decision": "intentional",
                    "reason": "Synthetic pinned change",
                    "qa": [qa_ref],
                    "sha256": {
                        "deployed": source_review.scope_sha(old_scopes["f"]),
                        "candidate": source_review.scope_sha(new_scopes["f"]),
                    },
                }
            },
        }
        qa_catalog = {
            qa_ref: {
                "path": test_path,
                "test": test_name,
                "sha256": source_review.digest(source_review.normalized(test_bytes)),
            }
        }
        return review, qa_catalog

    def _run_gate(self, before: bytes, after: bytes, review: dict, qa_catalog: dict, payload: dict):
        module_name = "dhan_broker"
        rel_path = f"app/{module_name}.py"
        module_review = source_review.review_module(module_name, before, after, review, qa_catalog, payload)
        drift = parity.compare({rel_path: after}, {rel_path: before})
        parity.apply_source_review(drift, {"modules": {rel_path: module_review}})
        return module_review, drift[rel_path]

    def test_gate_unpinned_change_is_unreviewed(self):
        before = b"def f():\n    return 1\n"
        after = b"def f():\n    return 2\n"

        # 1. Empty review record
        mod_review, drift_row = self._run_gate(before, after, {}, {}, {})
        self.assertFalse(mod_review["matches_ledger"])
        self.assertEqual(mod_review["inventory"]["f"]["classification"], "unreviewed")
        self.assertEqual(drift_row["classification"], "unreviewed")
        self.assertEqual(drift_row["unreviewed_scopes"], ["f"])

        # 2. Pinned for an earlier candidate, then source modified further without re-pinning
        test_path = "tests/test_synthetic_gate.py"
        test_bytes = b"def test_f_returns_two():\n    assert True\n"
        review, qa_catalog = self._build_pinned_review(
            before, after,
            qa_ref="test_synthetic_gate.test_f_returns_two",
            test_path=test_path,
            test_name="test_f_returns_two",
            test_bytes=test_bytes,
        )
        drifted_after = b"def f():\n    return 3\n"
        mod_review2, drift_row2 = self._run_gate(
            before, drifted_after, review, qa_catalog, {test_path: test_bytes}
        )
        self.assertFalse(mod_review2["matches_ledger"])
        self.assertEqual(mod_review2["inventory"]["f"]["classification"], "unreviewed")
        self.assertEqual(drift_row2["classification"], "unreviewed")
        self.assertEqual(drift_row2["unreviewed_scopes"], ["f"])

    def test_gate_pinned_change_with_qa_is_intentional(self):
        before = b"def f():\n    return 1\n"
        after = b"def f():\n    return 2\n"
        test_path = "tests/test_synthetic_gate.py"
        test_bytes = b"def test_f_returns_two():\n    assert True\n"
        review, qa_catalog = self._build_pinned_review(
            before, after,
            qa_ref="test_synthetic_gate.test_f_returns_two",
            test_path=test_path,
            test_name="test_f_returns_two",
            test_bytes=test_bytes,
        )

        mod_review, drift_row = self._run_gate(
            before, after, review, qa_catalog, {test_path: test_bytes}
        )
        self.assertTrue(mod_review["matches_ledger"])
        self.assertEqual(mod_review["inventory"]["f"]["classification"], "intentional")
        self.assertEqual(drift_row["classification"], "intentional")
        self.assertEqual(drift_row["unreviewed_scopes"], [])

    def test_gate_pinned_change_with_missing_qa_test_is_unreviewed(self):
        before = b"def f():\n    return 1\n"
        after = b"def f():\n    return 2\n"
        qa_ref = "test_synthetic_gate.test_f_returns_two"
        test_path = "tests/test_synthetic_gate.py"
        test_bytes = b"def test_f_returns_two():\n    assert True\n"
        review, qa_catalog = self._build_pinned_review(
            before, after,
            qa_ref=qa_ref,
            test_path=test_path,
            test_name="test_f_returns_two",
            test_bytes=test_bytes,
        )

        # Case 1: QA test file absent from exported payload
        mod_missing_file, drift_missing_file = self._run_gate(
            before, after, review, qa_catalog, {}
        )
        self.assertTrue(mod_missing_file["matches_ledger"])
        self.assertEqual(mod_missing_file["inventory"]["f"]["classification"], "unreviewed")
        self.assertEqual(drift_missing_file["classification"], "unreviewed")
        self.assertEqual(drift_missing_file["unreviewed_scopes"], ["f"])

        # Case 2: QA test file present with matching hash, but referenced test function is absent
        without_fn = b"def test_something_else():\n    assert True\n"
        review_no_fn, qa_no_fn = self._build_pinned_review(
            before, after,
            qa_ref=qa_ref,
            test_path=test_path,
            test_name="test_f_returns_two",
            test_bytes=without_fn,
        )
        mod_missing_fn, drift_missing_fn = self._run_gate(
            before, after, review_no_fn, qa_no_fn, {test_path: without_fn}
        )
        self.assertTrue(mod_missing_fn["matches_ledger"])
        self.assertEqual(mod_missing_fn["inventory"]["f"]["classification"], "unreviewed")
        self.assertEqual(drift_missing_fn["classification"], "unreviewed")
        self.assertEqual(drift_missing_fn["unreviewed_scopes"], ["f"])

        # Case 3: QA test file modified (digest mismatch against pinned catalog)
        altered_bytes = b"def test_f_returns_two():\n    assert False\n"
        mod_hash_mismatch, drift_hash_mismatch = self._run_gate(
            before, after, review, qa_catalog, {test_path: altered_bytes}
        )
        self.assertTrue(mod_hash_mismatch["matches_ledger"])
        self.assertEqual(mod_hash_mismatch["inventory"]["f"]["classification"], "unreviewed")
        self.assertEqual(drift_hash_mismatch["classification"], "unreviewed")
        self.assertEqual(drift_hash_mismatch["unreviewed_scopes"], ["f"])


if __name__ == "__main__":
    unittest.main()
