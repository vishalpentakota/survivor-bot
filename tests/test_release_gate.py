"""Permanent release source-provenance gate tests."""

import importlib.util
from pathlib import Path
import sys
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch
from zipfile import ZipFile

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


class CandidateArchiveScriptAllowlistTests(unittest.TestCase):
    def _build_temp_candidate(self, root: Path):
        """Mirror a candidate tree plus decoy credential/cache/unreviewed files."""
        (root / "app").mkdir(parents=True)
        for mod in parity.CANDIDATE_MODULES:
            src = REPO_ROOT / "app" / f"{mod}.py"
            (root / "app" / f"{mod}.py").write_bytes(src.read_bytes())

        (root / "release").mkdir(parents=True)
        for name in set(parity.HARNESS) | set(parity.RELEASE_TEST_FILES):
            src = REPO_ROOT / "release" / name
            if not src.is_file():
                src = REPO_ROOT / name
            (root / "release" / name).write_bytes(src.read_bytes())

        for rel in parity.SCRIPT_TEST_FILES:
            src = REPO_ROOT / rel
            dst = root / rel
            dst.parent.mkdir(parents=True, exist_ok=True)
            dst.write_bytes(src.read_bytes())

        (root / "tests").mkdir(parents=True)
        renewal_test_src = REPO_ROOT / "tests" / "test_renew_dhan_token_only.py"
        (root / "tests" / "test_renew_dhan_token_only.py").write_bytes(renewal_test_src.read_bytes())

        # Decoy credential, token cache, watchdog URL, and unreviewed files that must NEVER be packaged.
        (root / ".env").write_text("DHAN_ACCESS_TOKEN=SECRET\n", encoding="utf-8")
        (root / ".watchdog_ping_url").write_text("https://hc-ping.example.invalid/SECRET-WATCHDOG\n", encoding="utf-8")
        (root / "app" / ".env").write_text("DHAN_PIN=999999\n", encoding="utf-8")
        (root / "app" / ".watchdog_ping_url").write_text(
            "https://hc-ping.example.invalid/SECRET-WATCHDOG\n", encoding="utf-8"
        )
        (root / "app" / "dhan_token.json").write_text('{"access_token":"SECRET"}\n', encoding="utf-8")
        (root / "scripts" / ".watchdog_ping_url").write_text(
            "https://hc-ping.example.invalid/SECRET-WATCHDOG\n", encoding="utf-8"
        )
        (root / "scripts" / "unreviewed_watchdog.sh").write_text("#!/bin/bash\necho unreviewed\n", encoding="utf-8")
        (root / "staging-handoffs" / ".env").write_text("DHAN_TOTP_SECRET=SECRET\n", encoding="utf-8")
        (root / "staging-handoffs" / "dhan_token.json").write_text('{"access_token":"SECRET"}\n', encoding="utf-8")
        (root / "staging-handoffs" / "dhan_token_cache.json").write_text('{"access_token":"SECRET"}\n', encoding="utf-8")
        (root / "staging-handoffs" / "unreviewed_helper.py").write_text("print('unreviewed')\n", encoding="utf-8")

    def test_candidate_archive_includes_only_reviewed_renewal_script_no_credentials_or_cache(self):
        expected_rel = "staging-handoffs/renew_dhan_token_only.py"
        expected_bytes = (REPO_ROOT / expected_rel).read_bytes()
        expected_scripts = sorted(rel for rel in parity.SCRIPT_TEST_FILES if rel.startswith("scripts/"))

        with TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            candidate_root = tmp_path / "candidate"
            self._build_temp_candidate(candidate_root)
            archive_path = tmp_path / "candidate-source.zip"

            with patch.object(parity, "CANDIDATE", candidate_root):
                source = parity.source_bundle(candidate_root, parity.CANDIDATE_MODULES)
                runtime_only = parity.export_files(source, parity.CANDIDATE_MODULES, tests=False)
                self.assertFalse(
                    any(
                        name.startswith("staging-handoffs/") or name.startswith("scripts/")
                        for name in runtime_only
                    ),
                    f"Runtime-only payload must not include staging-handoffs or scripts: {sorted(runtime_only)}",
                )

                payload = parity.export_files(source, parity.CANDIDATE_MODULES, tests=True)
                parity.write_bundle(archive_path, "candidate", payload)

            with ZipFile(archive_path) as archive:
                names = sorted(archive.namelist())
                handoff_entries = [name for name in names if name.startswith("staging-handoffs/")]
                self.assertEqual(handoff_entries, [expected_rel])
                self.assertEqual(archive.read(expected_rel), expected_bytes)

                script_entries = [name for name in names if name.startswith("scripts/")]
                self.assertEqual(script_entries, expected_scripts)
                for rel in expected_scripts:
                    self.assertEqual(archive.read(rel), (REPO_ROOT / rel).read_bytes())

                forbidden = (
                    ".env",
                    ".watchdog_ping_url",
                    "app/.env",
                    "app/.watchdog_ping_url",
                    "app/dhan_token.json",
                    "scripts/.watchdog_ping_url",
                    "scripts/unreviewed_watchdog.sh",
                    "staging-handoffs/.env",
                    "staging-handoffs/dhan_token.json",
                    "staging-handoffs/dhan_token_cache.json",
                    "staging-handoffs/unreviewed_helper.py",
                )
                for path in forbidden:
                    self.assertNotIn(path, names)
                self.assertFalse(
                    any(
                        name.endswith(".env")
                        or "token.json" in name
                        or "token_cache" in name
                        or "watchdog_ping_url" in name
                        for name in names
                    ),
                    f"Unexpected credential/cache artifact in archive: {names}",
                )

    def test_exported_renewal_tests_run_against_packaged_script(self):
        with TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            candidate_root = tmp_path / "candidate"
            self._build_temp_candidate(candidate_root)
            archive_path = tmp_path / "candidate-source.zip"
            extracted = tmp_path / "extracted"

            with patch.object(parity, "CANDIDATE", candidate_root):
                source = parity.source_bundle(candidate_root, parity.CANDIDATE_MODULES)
                payload = parity.export_files(source, parity.CANDIDATE_MODULES, tests=True)
                parity.write_bundle(archive_path, "candidate", payload)

            with ZipFile(archive_path) as archive:
                archive.extractall(extracted)

            exported_test_path = extracted / "tests" / "test_renew_dhan_token_only.py"
            self.assertTrue(exported_test_path.is_file())
            spec = importlib.util.spec_from_file_location(
                "exported_test_renew_dhan_token_only", exported_test_path
            )
            exported_mod = importlib.util.module_from_spec(spec)
            spec.loader.exec_module(exported_mod)

            self.assertEqual(exported_mod.REPO_ROOT.resolve(), extracted.resolve())
            self.assertEqual(
                exported_mod.SCRIPT_PATH.resolve(),
                (extracted / "staging-handoffs" / "renew_dhan_token_only.py").resolve(),
            )

            suite = unittest.TestSuite([
                exported_mod.RenewDhanTokenOnlyTests("test_pins_and_documentation_match_target_release"),
                exported_mod.RenewDhanTokenOnlyTests(
                    "test_offline_preflight_passes_with_tz_aware_floor_and_no_network"
                ),
            ])
            result = unittest.TestResult()
            suite.run(result)
            self.assertEqual(result.testsRun, 2)
            self.assertTrue(
                result.wasSuccessful(),
                f"Exported renewal tests failed: errors={result.errors}, failures={result.failures}",
            )

    def test_tampered_allowlisted_renewal_script_rejected_on_export_with_no_credentials_or_cache(self):
        expected_rel = "staging-handoffs/renew_dhan_token_only.py"

        with TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            candidate_root = tmp_path / "candidate"
            self._build_temp_candidate(candidate_root)
            tampered_path = candidate_root / expected_rel
            tampered_path.write_bytes(tampered_path.read_bytes() + b"\n# tampered\n")
            archive_path = tmp_path / "candidate-source.zip"

            with patch.object(parity, "CANDIDATE", candidate_root):
                source = parity.source_bundle(candidate_root, parity.CANDIDATE_MODULES)
                runtime_only = parity.export_files(source, parity.CANDIDATE_MODULES, tests=False)
                self.assertFalse(
                    any(
                        name.startswith("staging-handoffs/")
                        or name.startswith("scripts/")
                        or name.endswith(".env")
                        or "token.json" in name
                        or "token_cache" in name
                        or "watchdog_ping_url" in name
                        for name in runtime_only
                    ),
                    f"Runtime-only payload leaked handoff, script, or credential/cache file: {sorted(runtime_only)}",
                )

                with self.assertRaises(ValueError) as ctx:
                    payload = parity.export_files(source, parity.CANDIDATE_MODULES, tests=True)
                    parity.write_bundle(archive_path, "candidate", payload)

            self.assertIn(expected_rel, str(ctx.exception))
            self.assertNotIn("SECRET", str(ctx.exception))
            self.assertFalse(
                archive_path.exists(),
                "Tampered allowlisted script must fail before archive generation",
            )


if __name__ == "__main__":
    unittest.main()
