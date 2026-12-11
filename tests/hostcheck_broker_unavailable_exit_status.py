"""Host-only wrapper exit-code propagation checks (GH #49).

Named ``hostcheck_*.py`` so neither default ``pytest``, default ``unittest``
discovery (``test*.py``), CI portable integration discovery
(``testintegration_*.py``), nor the packaged offline gate (``test_*.py``)
executes it.

Invoke explicitly on the deployment host only:
    python -m unittest discover -s tests -p "hostcheck_*.py" -v

If the expected host scripts directory or any required wrapper script is absent,
this suite FAILS loudly rather than skipping.
"""
from pathlib import Path
import stat
import subprocess
import tempfile
import unittest

REPO_ROOT = Path(__file__).resolve().parents[1]
HOST_SCRIPTS_DIR = Path("/opt/data/Projects/Survivor-bot/scripts")
HOST_DEPLOY_DIR = "/opt/data/Projects/Survivor-bot/survivor-cloud-migration"

EXPECTED_HOST_INVOCATIONS = {
    "survivor_tick.sh": "app/survivor_engine.py tick --live --quiet",
    "survivor_premarket.sh": "app/survivor_engine.py premarket --live --repair",
    "survivor_reconcile.sh": "app/survivor_engine.py reconcile --live",
    "survivor_probe.sh": "app/cloud_probe.py --broker",
    "survivor_eod.sh": "app/survivor_engine.py flatten --live",
}


class HostWrapperExitStatusChecks(unittest.TestCase):
    def _assert_host_wrappers_propagate_nonzero_exit(self, host_scripts_dir: Path):
        if not host_scripts_dir.is_dir():
            self.fail(f"Required host scripts directory is absent: {host_scripts_dir}")
        for name, expected_args in EXPECTED_HOST_INVOCATIONS.items():
            script_path = host_scripts_dir / name
            if not script_path.is_file():
                self.fail(f"Required host wrapper script is missing: {script_path}")
            original = script_path.read_text(encoding="utf-8")
            with self.subTest(host_script=name):
                self.assertIn(HOST_DEPLOY_DIR, original)
                with tempfile.TemporaryDirectory(dir=REPO_ROOT) as tmp:
                    fake_deploy = Path(tmp) / "fake_deploy"
                    fake_venv_bin = fake_deploy / ".venv" / "bin"
                    fake_venv_bin.mkdir(parents=True)
                    argv_log = fake_deploy / "invoked_args.txt"
                    fake_python = fake_venv_bin / "python"
                    fake_python.write_text(
                        f"#!/usr/bin/env bash\nprintf '%s' \"$*\" > \"{argv_log}\"\necho 'BROKER_UNAVAILABLE_FAKE'\nexit 17\n",
                        encoding="utf-8",
                    )
                    fake_python.chmod(fake_python.stat().st_mode | stat.S_IXUSR)

                    rewritten = original.replace(HOST_DEPLOY_DIR, str(fake_deploy))
                    wrapper_copy = Path(tmp) / name
                    wrapper_copy.write_text(rewritten, encoding="utf-8")
                    wrapper_copy.chmod(0o755)

                    proc = subprocess.run(
                        ["bash", str(wrapper_copy)],
                        capture_output=True,
                        text=True,
                        timeout=10,
                    )
                    self.assertEqual(
                        proc.returncode,
                        17,
                        f"host wrapper {name} masked nonzero exit code; out={proc.stdout!r} err={proc.stderr!r}",
                    )
                    self.assertIn("BROKER_UNAVAILABLE_FAKE", proc.stdout)
                    self.assertEqual(argv_log.read_text(encoding="utf-8"), expected_args)

    def test_host_shell_wrappers_propagate_nonzero_exit_in_isolated_fake_target(self):
        self._assert_host_wrappers_propagate_nonzero_exit(HOST_SCRIPTS_DIR)

    def test_missing_host_scripts_directory_fails_rather_than_skips(self):
        with tempfile.TemporaryDirectory(dir=REPO_ROOT) as tmp:
            missing_dir = Path(tmp) / "absent-scripts"
            with self.assertRaises(AssertionError):
                self._assert_host_wrappers_propagate_nonzero_exit(missing_dir)


if __name__ == "__main__":
    unittest.main()
