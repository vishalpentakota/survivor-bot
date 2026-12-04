"""Offline broker-auth safety remediation tests for app/dhan_broker.py."""

from datetime import datetime, timedelta, timezone
import importlib.util
import json
import os
from pathlib import Path
import socket
import stat
import subprocess
import sys
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import MagicMock, patch

REPO_ROOT = Path(__file__).resolve().parents[1]
APP_DIR = REPO_ROOT / "app"
if str(APP_DIR) not in sys.path:
    sys.path.insert(0, str(APP_DIR))

from cloud_guard import READ_ONLY, RolePolicy
import dhan_broker
from eod_ownership import IST
import verified_exit


class DhanBrokerAuthSafetyTests(unittest.TestCase):
    # ─── (1) Zero credential / unsanitized response leakage ───────────

    def test_requests_post_exception_never_leaks_credentials_in_logs_or_exception(self):
        secret_cid = "CID-SECRET-7788"
        secret_pin = "948271"
        secret_totp_code = "615243"
        leaky_url = (
            "https://auth.dhan.co/app/generateAccessToken"
            f"?dhanClientId={secret_cid}&pin={secret_pin}&totp={secret_totp_code}"
        )

        class SyntheticRequestError(RuntimeError):
            pass

        fake_requests = SimpleNamespace(
            post=MagicMock(side_effect=SyntheticRequestError(f"Connection failed for {leaky_url}"))
        )
        fake_pyotp = SimpleNamespace(TOTP=lambda seed: SimpleNamespace(now=lambda: secret_totp_code))

        with tempfile.TemporaryDirectory() as tmp:
            state_path = Path(tmp) / "token.json"
            with (patch.object(dhan_broker, "TOKEN_STATE_FILE", str(state_path)),
                  patch.dict(sys.modules, {"requests": fake_requests, "pyotp": fake_pyotp}),
                  patch.object(dhan_broker.time, "time", return_value=10.0),
                  patch.object(dhan_broker.time, "sleep"),
                  self.assertLogs("dhan_broker", level="WARNING") as logs):
                tm = dhan_broker.DhanTokenManager(
                    client_id=secret_cid,
                    pin=secret_pin,
                    totp="BASE32SEED",
                    policy=RolePolicy(renew_token=True),
                )
                with self.assertRaises(Exception) as ctx:
                    tm.get_token()

        self.assertIsNone(ctx.exception.__cause__)
        self.assertIsNone(ctx.exception.__context__)
        combined = "\n".join(logs.output) + "\n" + str(ctx.exception)
        for sensitive in (secret_cid, secret_pin, secret_totp_code, "pin=", "totp=", "dhanClientId"):
            self.assertNotIn(sensitive, combined)
        self.assertIn("SyntheticRequestError", str(ctx.exception))
        self.assertTrue(any("SyntheticRequestError" in line for line in logs.output))

    def test_non_json_response_text_never_logged_or_raised(self):
        def _bad_json():
            raise ValueError("No JSON object could be decoded")

        leaky_html = "<html>502 Bad Gateway echo pin=948271 totp=615243 secret-proxy-body</html>"
        fake_requests = SimpleNamespace(
            post=MagicMock(return_value=SimpleNamespace(status_code=502, text=leaky_html, json=_bad_json))
        )
        fake_pyotp = SimpleNamespace(TOTP=lambda seed: SimpleNamespace(now=lambda: "615243"))

        with tempfile.TemporaryDirectory() as tmp:
            state_path = Path(tmp) / "token.json"
            with (patch.object(dhan_broker, "TOKEN_STATE_FILE", str(state_path)),
                  patch.dict(sys.modules, {"requests": fake_requests, "pyotp": fake_pyotp}),
                  patch.object(dhan_broker.time, "time", return_value=10.0),
                  patch.object(dhan_broker.time, "sleep"),
                  self.assertLogs("dhan_broker", level="WARNING") as logs):
                tm = dhan_broker.DhanTokenManager(
                    client_id="CID-SECRET",
                    pin="948271",
                    totp="BASE32SEED",
                    policy=RolePolicy(renew_token=True),
                )
                with self.assertRaises(Exception) as ctx:
                    tm.get_token()

        self.assertIsNone(ctx.exception.__cause__)
        self.assertIsNone(ctx.exception.__context__)
        combined = "\n".join(logs.output) + "\n" + str(ctx.exception)
        for sensitive in ("948271", "615243", "secret-proxy-body", "<html>", "Bad Gateway"):
            self.assertNotIn(sensitive, combined)
        self.assertIn("HTTP 502", str(ctx.exception))

    def test_json_error_message_and_full_dict_never_logged_or_raised(self):
        cases = [
            (200, {"message": "invalid pin=948271", "debug": "totp=615243"}, "HTTP 200"),
            (200, {"raw_key": "sensitive-dict-payload-xyz"}, "HTTP 200"),
            (401, {"message": "unauthorized for CID-SECRET pin 948271"}, "HTTP 401"),
        ]
        for status_code, payload, expected_status in cases:
            with self.subTest(status_code=status_code, payload=payload), tempfile.TemporaryDirectory() as tmp:
                state_path = Path(tmp) / "token.json"
                fake_requests = SimpleNamespace(
                    post=MagicMock(return_value=SimpleNamespace(
                        status_code=status_code,
                        text=json.dumps(payload),
                        json=lambda p=payload: p,
                    ))
                )
                fake_pyotp = SimpleNamespace(TOTP=lambda seed: SimpleNamespace(now=lambda: "615243"))
                with (patch.object(dhan_broker, "TOKEN_STATE_FILE", str(state_path)),
                      patch.dict(sys.modules, {"requests": fake_requests, "pyotp": fake_pyotp}),
                      patch.object(dhan_broker.time, "time", return_value=10.0),
                      patch.object(dhan_broker.time, "sleep"),
                      self.assertLogs("dhan_broker", level="WARNING") as logs):
                    tm = dhan_broker.DhanTokenManager(
                        client_id="CID-SECRET",
                        pin="948271",
                        totp="BASE32SEED",
                        policy=RolePolicy(renew_token=True),
                    )
                    with self.assertRaises(Exception) as ctx:
                        tm.get_token()

                combined = "\n".join(logs.output) + "\n" + str(ctx.exception)
                for sensitive in (
                    "948271",
                    "615243",
                    "CID-SECRET",
                    "invalid pin",
                    "sensitive-dict-payload-xyz",
                    "unauthorized for",
                    "raw_key",
                ):
                    self.assertNotIn(sensitive, combined)
                self.assertIn(expected_status, str(ctx.exception))

    def test_success_response_never_logs_untrusted_account_fields_or_secrets(self):
        secret_pin = "948271"
        secret_totp = "615243"
        secret_token = "SECRET-ACCESS-TOKEN-998877"
        adv_name = f"Evil\nAccount pin={secret_pin} totp={secret_totp} token={secret_token}"
        adv_cid = "CID-ADV-4455"
        fake_requests = SimpleNamespace(
            post=MagicMock(return_value=SimpleNamespace(
                status_code=200,
                json=lambda: {
                    "accessToken": secret_token,
                    "dhanClientName": adv_name,
                    "dhanClientId": adv_cid,
                },
            ))
        )
        fake_pyotp = SimpleNamespace(TOTP=lambda seed: SimpleNamespace(now=lambda: secret_totp))

        with tempfile.TemporaryDirectory() as tmp:
            state_path = Path(tmp) / "token.json"
            with (patch.object(dhan_broker, "TOKEN_STATE_FILE", str(state_path)),
                  patch.dict(sys.modules, {"requests": fake_requests, "pyotp": fake_pyotp}),
                  patch.object(dhan_broker.time, "time", return_value=10.0),
                  patch.object(dhan_broker.time, "sleep"),
                  self.assertLogs("dhan_broker", level="INFO") as logs):
                tm = dhan_broker.DhanTokenManager(
                    client_id="CID-REAL",
                    pin=secret_pin,
                    totp="BASE32SEED",
                    policy=RolePolicy(renew_token=True),
                )
                self.assertEqual(tm.get_token(), secret_token)

        combined = "\n".join(logs.output)
        self.assertIn("Token renewed successfully", combined)
        for forbidden in (adv_name, "Evil", adv_cid, "Account:", secret_pin, secret_totp, secret_token):
            self.assertNotIn(forbidden, combined)

    # ─── (2) Malformed cache fail-closed & UTC/naive expiry ───────────

    def test_malformed_token_cache_non_dict_and_null_fail_closed(self):
        malformed_payloads = [
            "null",
            "[]",
            '"just-a-string"',
            "12345",
            "true",
            json.dumps({"access_token": "tok", "expiry": None}),
            json.dumps({"access_token": 12345, "expiry": (datetime.now(timezone.utc) + timedelta(hours=5)).isoformat()}),
            json.dumps({"access_token": "", "expiry": (datetime.now(timezone.utc) + timedelta(hours=5)).isoformat()}),
        ]
        for raw in malformed_payloads:
            with self.subTest(raw=raw), tempfile.TemporaryDirectory() as tmp:
                state_path = Path(tmp) / "token.json"
                state_path.write_text(raw, encoding="utf-8")
                with patch.object(dhan_broker, "TOKEN_STATE_FILE", str(state_path)):
                    tm = dhan_broker.DhanTokenManager(client_id="cid", policy=READ_ONLY)
                    self.assertIsNone(tm.access_token)
                    self.assertIsNone(tm.token_expiry)
                    with self.assertRaises(dhan_broker.CachedTokenUnavailable):
                        tm.get_token()

    def test_newly_minted_expiry_is_naive_local_for_rollback_and_premarket_interop(self):
        with tempfile.TemporaryDirectory() as tmp:
            state_path = Path(tmp) / "token.json"
            fake_requests = SimpleNamespace(
                post=MagicMock(return_value=SimpleNamespace(
                    status_code=200,
                    json=lambda: {"accessToken": "naive-minted-tok", "dhanClientName": "T", "dhanClientId": "cid"},
                ))
            )
            fake_pyotp = SimpleNamespace(TOTP=lambda seed: SimpleNamespace(now=lambda: "123456"))

            with (patch.object(dhan_broker, "TOKEN_STATE_FILE", str(state_path)),
                  patch.dict(sys.modules, {"requests": fake_requests, "pyotp": fake_pyotp}),
                  patch.object(dhan_broker.time, "time", return_value=10.0),
                  patch.object(dhan_broker.time, "sleep")):
                tm = dhan_broker.DhanTokenManager(
                    client_id="cid", pin="1234", totp="SECRET",
                    policy=RolePolicy(renew_token=True),
                )
                self.assertEqual(tm.get_token(), "naive-minted-tok")
                self.assertIsNotNone(tm.token_expiry)
                self.assertIsNone(tm.token_expiry.tzinfo)

            persisted = json.loads(state_path.read_text(encoding="utf-8"))
            parsed_expiry = datetime.fromisoformat(persisted["expiry"])
            self.assertIsNone(parsed_expiry.tzinfo)

            # Premarket naive subtraction (app/survivor_engine.py:2694) must succeed
            self.assertFalse(tm.token_expiry - datetime.now() < timedelta(hours=8))

            # Unchanged deployed rollback comparison (app/dhan_broker.py:73,103) must succeed
            self.assertFalse(datetime.now() >= parsed_expiry - timedelta(hours=1))
            self.assertTrue(datetime.now() < parsed_expiry)

            # In-tree (outside packaged /opt/data audit sandbox), exercise the literal unchanged
            # deployed rollback DhanTokenManager loading the newly written cache.
            packaged_offline = REPO_ROOT / "offline.py"
            if not (packaged_offline.is_file() and sys.flags.isolated and sys.flags.no_site):
                deployed_broker = Path("/opt/data/Projects/Survivor-bot/survivor-cloud-migration/app/dhan_broker.py")
                self.assertTrue(deployed_broker.is_file(), f"Missing deployed rollback broker at {deployed_broker}")
                spec = importlib.util.spec_from_file_location("_deployed_rollback_dhan_broker", deployed_broker)
                rollback_mod = importlib.util.module_from_spec(spec)
                spec.loader.exec_module(rollback_mod)
                with patch.object(rollback_mod, "TOKEN_STATE_FILE", str(state_path)):
                    rollback_ro = rollback_mod.DhanTokenManager(client_id="cid", policy=READ_ONLY)
                    self.assertEqual(rollback_ro.get_token(), "naive-minted-tok")
                    self.assertIsNone(rollback_ro.token_expiry.tzinfo)
                    rollback_rw = rollback_mod.DhanTokenManager(
                        client_id="cid", policy=RolePolicy(renew_token=True)
                    )
                    self.assertEqual(rollback_rw.get_token(), "naive-minted-tok")

            # Reload newly minted naive token in candidate READ_ONLY
            with patch.object(dhan_broker, "TOKEN_STATE_FILE", str(state_path)):
                ro = dhan_broker.DhanTokenManager(client_id="cid", policy=READ_ONLY)
                self.assertEqual(ro.get_token(), "naive-minted-tok")
                self.assertFalse(ro.token_expiry - datetime.now() < timedelta(hours=8))

            # Candidate still accepts aware UTC/IST cache files if present and keeps premarket subtraction safe
            utc_future = (datetime.now(timezone.utc) + timedelta(hours=10)).isoformat()
            state_path.write_text(json.dumps({"access_token": "aware-utc", "expiry": utc_future}), encoding="utf-8")
            with patch.object(dhan_broker, "TOKEN_STATE_FILE", str(state_path)):
                ro_utc = dhan_broker.DhanTokenManager(client_id="cid", policy=READ_ONLY)
                self.assertEqual(ro_utc.get_token(), "aware-utc")
                self.assertFalse(ro_utc.token_expiry - datetime.now() < timedelta(hours=8))

            # Expired naive local fails closed
            naive_past = (datetime.now() - timedelta(minutes=5)).isoformat()
            state_path.write_text(json.dumps({"access_token": "legacy-expired", "expiry": naive_past}), encoding="utf-8")
            with patch.object(dhan_broker, "TOKEN_STATE_FILE", str(state_path)):
                ro_expired = dhan_broker.DhanTokenManager(client_id="cid", policy=READ_ONLY)
                self.assertIsNone(ro_expired.access_token)
                with self.assertRaises(dhan_broker.CachedTokenUnavailable):
                    ro_expired.get_token()

            # Aware non-UTC expiry (IST) expired fails closed
            ist_past = (datetime.now(IST) - timedelta(minutes=5)).isoformat()
            state_path.write_text(json.dumps({"access_token": "ist-expired", "expiry": ist_past}), encoding="utf-8")
            with patch.object(dhan_broker, "TOKEN_STATE_FILE", str(state_path)):
                ro_ist_exp = dhan_broker.DhanTokenManager(client_id="cid", policy=READ_ONLY)
                self.assertIsNone(ro_ist_exp.access_token)

    # ─── (3) Durable atomic save, closed temp cleanup, post-replace fsync ───

    def test_save_state_real_fd_fsync_0o600_and_temp_closed_before_cleanup(self):
        with tempfile.TemporaryDirectory() as tmp:
            state_path = Path(tmp) / ".dhan_token_state.json"
            with patch.object(dhan_broker, "TOKEN_STATE_FILE", str(state_path)):
                tm = dhan_broker.DhanTokenManager(
                    client_id="cid", pin="1234", totp="SECRET",
                    policy=RolePolicy(renew_token=True),
                )
                expiry = datetime.now(timezone.utc) + timedelta(hours=23)
                with patch.object(dhan_broker.os, "fsync", wraps=os.fsync) as fsync_spy:
                    tm._save_state(replacement=("durable-tok", expiry))
                fsync_spy.assert_called()
                self.assertIsInstance(fsync_spy.call_args_list[0].args[0], int)

            mode = stat.S_IMODE(os.stat(state_path).st_mode)
            self.assertEqual(mode, 0o600)
            self.assertEqual([p.name for p in Path(tmp).iterdir()], [".dhan_token_state.json"])

            # Verify temp file is CLOSED before os.unlink runs when fsync fails mid-write
            created_handles = []
            real_ntf = tempfile.NamedTemporaryFile

            def _tracking_ntf(*args, **kwargs):
                handle = real_ntf(*args, **kwargs)
                created_handles.append(handle)
                return handle

            closed_at_unlink = []
            real_unlink = os.unlink

            def _checking_unlink(path):
                closed_at_unlink.append(created_handles[-1].closed)
                return real_unlink(path)

            with (patch.object(dhan_broker, "TOKEN_STATE_FILE", str(state_path)),
                  patch.object(dhan_broker.tempfile, "NamedTemporaryFile", side_effect=_tracking_ntf),
                  patch.object(dhan_broker.os, "fsync", side_effect=OSError("synthetic fsync error")),
                  patch.object(dhan_broker.os, "unlink", side_effect=_checking_unlink)):
                with self.assertRaisesRegex(OSError, "synthetic fsync error"):
                    tm._save_state(replacement=("failed-tok", expiry))

            self.assertEqual(closed_at_unlink, [True])
            self.assertEqual([p.name for p in Path(tmp).iterdir()], [".dhan_token_state.json"])
            self.assertEqual(json.loads(state_path.read_text(encoding="utf-8"))["access_token"], "durable-tok")

    def test_pre_mint_invalidation_failure_aborts_before_network_and_fails_closed(self):
        for fail_step in ("unlink", "fsync_dir"):
            with self.subTest(fail_step=fail_step), tempfile.TemporaryDirectory() as tmp:
                state_path = Path(tmp) / "token.json"
                old_expiry = (datetime.now() + timedelta(hours=5)).isoformat()
                state_path.write_text(
                    json.dumps({"access_token": "old-tok", "expiry": old_expiry}),
                    encoding="utf-8",
                )
                fake_requests = SimpleNamespace(post=MagicMock())
                fake_pyotp = SimpleNamespace(TOTP=lambda seed: SimpleNamespace(now=lambda: "123456"))

                patch_target = (
                    patch.object(dhan_broker.os, "unlink", side_effect=OSError("unlink EACCES"))
                    if fail_step == "unlink"
                    else patch.object(dhan_broker, "_fsync_dir", side_effect=OSError("pre-mint dir fsync EIO"))
                )
                with (patch.object(dhan_broker, "TOKEN_STATE_FILE", str(state_path)),
                      patch.dict(sys.modules, {"requests": fake_requests, "pyotp": fake_pyotp}),
                      patch.object(dhan_broker.time, "time", return_value=10.0),
                      patch.object(dhan_broker.time, "sleep"),
                      patch_target):
                    tm = dhan_broker.DhanTokenManager(
                        client_id="cid", pin="1234", totp="SECRET",
                        policy=RolePolicy(renew_token=True),
                    )
                    self.assertEqual(tm.access_token, "old-tok")
                    with self.assertRaises(OSError):
                        tm.renew_token()

                fake_requests.post.assert_not_called()
                self.assertIsNone(tm.access_token)
                self.assertIsNone(tm.token_expiry)

    def test_fsync_or_replace_failure_after_rotation_leaves_no_stale_token_or_restart_reuse(self):
        for fail_op in ("fsync", "replace"):
            with self.subTest(fail_op=fail_op), tempfile.TemporaryDirectory() as tmp:
                state_path = Path(tmp) / "token.json"
                old_expiry = (datetime.now() + timedelta(hours=5)).isoformat()
                state_path.write_text(
                    json.dumps({"access_token": "old-revoked-tok", "expiry": old_expiry}),
                    encoding="utf-8",
                )
                fake_requests = SimpleNamespace(
                    post=MagicMock(return_value=SimpleNamespace(
                        status_code=200,
                        json=lambda: {"accessToken": "new-rotated-tok"},
                    ))
                )
                fake_pyotp = SimpleNamespace(TOTP=lambda seed: SimpleNamespace(now=lambda: "123456"))

                real_fsync = os.fsync

                def _fail_fsync_after_mint(fd):
                    if fake_requests.post.call_count >= 1:
                        raise OSError("synthetic fsync EIO")
                    return real_fsync(fd)

                op_patch = (
                    patch.object(dhan_broker.os, "fsync", side_effect=_fail_fsync_after_mint)
                    if fail_op == "fsync"
                    else patch.object(dhan_broker.os, "replace", side_effect=OSError("synthetic replace EIO"))
                )
                with (patch.object(dhan_broker, "TOKEN_STATE_FILE", str(state_path)),
                      patch.dict(sys.modules, {"requests": fake_requests, "pyotp": fake_pyotp}),
                      patch.object(dhan_broker.time, "time", return_value=10.0),
                      patch.object(dhan_broker.time, "sleep"),
                      op_patch):
                    tm = dhan_broker.DhanTokenManager(
                        client_id="cid", pin="1234", totp="SECRET",
                        policy=RolePolicy(renew_token=True),
                    )
                    self.assertEqual(tm.access_token, "old-revoked-tok")
                    with self.assertRaisesRegex(OSError, f"synthetic {fail_op} EIO"):
                        tm.renew_token()

                self.assertEqual(fake_requests.post.call_count, 1)
                self.assertIsNone(tm.access_token)
                self.assertIsNone(tm.token_expiry)
                self.assertFalse(state_path.exists())
                self.assertEqual(
                    sorted(p.name for p in Path(tmp).iterdir()),
                    ["token.json.flock", "token.json.unverified"],
                )

                # Simulate restart: fresh manager must not resurrect any stale token
                with patch.object(dhan_broker, "TOKEN_STATE_FILE", str(state_path)):
                    restarted_ro = dhan_broker.DhanTokenManager(client_id="cid", policy=READ_ONLY)
                    self.assertIsNone(restarted_ro.access_token)
                    self.assertIsNone(restarted_ro.token_expiry)
                    with self.assertRaises(dhan_broker.CachedTokenUnavailable):
                        restarted_ro.get_token()

    def test_post_replace_dir_fsync_failure_raises_unverified_and_reconciles_memory_with_disk(self):
        with tempfile.TemporaryDirectory() as tmp:
            state_path = Path(tmp) / "token.json"
            old_expiry = (datetime.now() + timedelta(hours=5)).isoformat()
            state_path.write_text(json.dumps({"access_token": "old-tok", "expiry": old_expiry}), encoding="utf-8")

            fake_requests = SimpleNamespace(
                post=MagicMock(return_value=SimpleNamespace(
                    status_code=200,
                    json=lambda: {"accessToken": "fresh-after-dir-fsync-err"},
                ))
            )
            fake_pyotp = SimpleNamespace(TOTP=lambda seed: SimpleNamespace(now=lambda: "123456"))

            real_fsync_dir = dhan_broker._fsync_dir

            def _fail_post_replace_fsync_dir(directory):
                if fake_requests.post.call_count >= 1 and state_path.exists():
                    raise OSError("dir fsync EPERM")
                return real_fsync_dir(directory)

            with (patch.object(dhan_broker, "TOKEN_STATE_FILE", str(state_path)),
                  patch.dict(sys.modules, {"requests": fake_requests, "pyotp": fake_pyotp}),
                  patch.object(dhan_broker.time, "time", return_value=10.0),
                  patch.object(dhan_broker.time, "sleep"),
                  patch.object(dhan_broker, "_fsync_dir", side_effect=_fail_post_replace_fsync_dir),
                  self.assertLogs("dhan_broker", level="INFO") as logs):
                tm = dhan_broker.DhanTokenManager(
                    client_id="cid", pin="1234", totp="SECRET",
                    policy=RolePolicy(renew_token=True),
                )
                self.assertEqual(tm.access_token, "old-tok")
                with self.assertRaises(dhan_broker.TokenDurabilityUnverified) as ctx:
                    tm.renew_token()

            self.assertIsInstance(ctx.exception.__cause__, OSError)
            combined_logs = "\n".join(logs.output)
            self.assertNotIn("Token renewed successfully", combined_logs)
            self.assertIn("durability unverified", combined_logs.lower())
            # In-memory state is fail-closed (never stale old token, never unverified token)
            self.assertIsNone(tm.access_token)
            self.assertIsNone(tm.token_expiry)
            persisted = json.loads(state_path.read_text(encoding="utf-8"))
            self.assertEqual(persisted["access_token"], "fresh-after-dir-fsync-err")

    def test_durability_unverified_blocks_subsequent_get_token_until_verified_renewal(self):
        with tempfile.TemporaryDirectory() as tmp:
            state_path = Path(tmp) / "token.json"
            old_expiry = (datetime.now() + timedelta(hours=5)).isoformat()
            state_path.write_text(json.dumps({"access_token": "old-tok", "expiry": old_expiry}), encoding="utf-8")

            tokens = iter(["unverified-tok", "verified-tok"])
            fake_requests = SimpleNamespace(
                post=MagicMock(side_effect=lambda *a, **kw: SimpleNamespace(
                    status_code=200,
                    json=lambda tok=next(tokens): {"accessToken": tok},
                ))
            )
            fake_pyotp = SimpleNamespace(TOTP=lambda seed: SimpleNamespace(now=lambda: "123456"))

            real_fsync_dir = dhan_broker._fsync_dir
            fail_once = {"armed": True}

            def _fail_first_post_replace_fsync_dir(directory):
                if fail_once["armed"] and fake_requests.post.call_count == 1 and state_path.exists():
                    fail_once["armed"] = False
                    raise OSError("dir fsync EPERM")
                return real_fsync_dir(directory)

            with (patch.object(dhan_broker, "TOKEN_STATE_FILE", str(state_path)),
                  patch.dict(sys.modules, {"requests": fake_requests, "pyotp": fake_pyotp}),
                  patch.object(dhan_broker.time, "time", return_value=10.0),
                  patch.object(dhan_broker.time, "sleep"),
                  patch.object(dhan_broker, "_fsync_dir", side_effect=_fail_first_post_replace_fsync_dir)):
                tm = dhan_broker.DhanTokenManager(
                    client_id="cid", pin="1234", totp="SECRET",
                    policy=RolePolicy(renew_token=True),
                )
                with self.assertRaises(dhan_broker.TokenDurabilityUnverified):
                    tm.renew_token()

                # Subsequent get_token() MUST NOT return the unverified token (from memory or disk)
                with self.assertRaises(dhan_broker.TokenDurabilityUnverified):
                    tm.get_token()
                with self.assertRaises(dhan_broker.TokenDurabilityUnverified):
                    tm.get_token()
                self.assertEqual(fake_requests.post.call_count, 1)
                self.assertIsNone(tm.access_token)
                self.assertIsNone(tm.token_expiry)

                # Explicit renewal after fsync recovers clears the unverified latch
                self.assertEqual(tm.renew_token(), "verified-tok")
                self.assertEqual(tm.get_token(), "verified-tok")
                self.assertEqual(fake_requests.post.call_count, 2)

    def test_pre_mint_marker_failure_aborts_before_network_and_fails_closed(self):
        for fail_step in ("open", "fsync", "fsync_dir"):
            with self.subTest(fail_step=fail_step), tempfile.TemporaryDirectory() as tmp:
                state_path = Path(tmp) / "token.json"
                marker_path = Path(str(state_path) + ".unverified")
                old_expiry = (datetime.now() + timedelta(hours=5)).isoformat()
                state_path.write_text(
                    json.dumps({"access_token": "old-tok", "expiry": old_expiry}),
                    encoding="utf-8",
                )
                fake_requests = SimpleNamespace(post=MagicMock())
                fake_pyotp = SimpleNamespace(TOTP=lambda seed: SimpleNamespace(now=lambda: "123456"))

                real_open = os.open

                def _fail_marker_open(path, flags, mode=0o777):
                    if str(path) == str(marker_path):
                        raise OSError("marker open EACCES")
                    return real_open(path, flags, mode)

                if fail_step == "open":
                    op_patch = patch.object(dhan_broker.os, "open", side_effect=_fail_marker_open)
                elif fail_step == "fsync":
                    op_patch = patch.object(dhan_broker.os, "fsync", side_effect=OSError("marker fsync EIO"))
                else:
                    op_patch = patch.object(dhan_broker, "_fsync_dir", side_effect=OSError("marker dir fsync EIO"))

                with (patch.object(dhan_broker, "TOKEN_STATE_FILE", str(state_path)),
                      patch.dict(sys.modules, {"requests": fake_requests, "pyotp": fake_pyotp}),
                      patch.object(dhan_broker.time, "time", return_value=10.0),
                      patch.object(dhan_broker.time, "sleep"),
                      op_patch):
                    tm = dhan_broker.DhanTokenManager(
                        client_id="cid", pin="1234", totp="SECRET",
                        policy=RolePolicy(renew_token=True),
                    )
                    self.assertEqual(tm.access_token, "old-tok")
                    with self.assertRaises(OSError):
                        tm.renew_token()

                fake_requests.post.assert_not_called()
                self.assertIsNone(tm.access_token)
                self.assertIsNone(tm.token_expiry)
                if fail_step in ("fsync", "fsync_dir"):
                    self.assertTrue(marker_path.exists())
                    with patch.object(dhan_broker, "TOKEN_STATE_FILE", str(state_path)):
                        fresh_ro = dhan_broker.DhanTokenManager(client_id="cid", policy=READ_ONLY)
                        self.assertIsNone(fresh_ro.access_token)
                        with self.assertRaises(dhan_broker.TokenDurabilityUnverified):
                            fresh_ro.get_token()

    def test_post_replace_dir_fsync_failure_persists_marker_and_blocks_restart_and_read_only_until_renew(self):
        with tempfile.TemporaryDirectory() as tmp:
            state_path = Path(tmp) / "token.json"
            marker_path = Path(str(state_path) + ".unverified")
            old_expiry = (datetime.now() + timedelta(hours=5)).isoformat()
            state_path.write_text(
                json.dumps({"access_token": "old-tok", "expiry": old_expiry}),
                encoding="utf-8",
            )

            tokens = iter(["unverified-restart-tok", "recovered-durable-tok"])
            fake_requests = SimpleNamespace(
                post=MagicMock(side_effect=lambda *a, **kw: SimpleNamespace(
                    status_code=200,
                    json=lambda tok=next(tokens): {"accessToken": tok},
                ))
            )
            fake_pyotp = SimpleNamespace(TOTP=lambda seed: SimpleNamespace(now=lambda: "123456"))

            real_fsync_dir = dhan_broker._fsync_dir
            fail_post_replace = {"armed": True}

            def _fail_post_replace_fsync(directory):
                if fail_post_replace["armed"] and fake_requests.post.call_count == 1 and state_path.exists():
                    fail_post_replace["armed"] = False
                    raise OSError("post-replace dir fsync EIO")
                return real_fsync_dir(directory)

            with (patch.object(dhan_broker, "TOKEN_STATE_FILE", str(state_path)),
                  patch.dict(sys.modules, {"requests": fake_requests, "pyotp": fake_pyotp}),
                  patch.object(dhan_broker.time, "time", return_value=10.0),
                  patch.object(dhan_broker.time, "sleep"),
                  patch.object(dhan_broker, "_fsync_dir", side_effect=_fail_post_replace_fsync)):
                tm = dhan_broker.DhanTokenManager(
                    client_id="CID-SECRET", pin="948271", totp="BASE32SEED",
                    policy=RolePolicy(renew_token=True),
                )
                with self.assertRaises(dhan_broker.TokenDurabilityUnverified):
                    tm.renew_token()

                # Marker must remain on disk with 0o600 permissions and zero secrets
                self.assertTrue(marker_path.exists())
                self.assertEqual(stat.S_IMODE(os.stat(marker_path).st_mode), 0o600)
                marker_text = marker_path.read_text(encoding="utf-8")
                for secret in ("CID-SECRET", "948271", "BASE32SEED", "unverified-restart-tok", "old-tok"):
                    self.assertNotIn(secret, marker_text)

                # Fresh manager after simulated restart MUST reject unverified disk token
                fresh_rw = dhan_broker.DhanTokenManager(
                    client_id="CID-SECRET", pin="948271", totp="BASE32SEED",
                    policy=RolePolicy(renew_token=True),
                )
                self.assertIsNone(fresh_rw.access_token)
                self.assertIsNone(fresh_rw.token_expiry)
                with self.assertRaises(dhan_broker.TokenDurabilityUnverified):
                    fresh_rw.get_token()
                self.assertEqual(fake_requests.post.call_count, 1)

                # Fresh READ_ONLY manager MUST reject marker with zero filesystem writes
                snapshot_before = sorted(p.name for p in Path(tmp).iterdir())
                fresh_ro = dhan_broker.DhanTokenManager(
                    client_id="CID-SECRET", pin="948271", totp="BASE32SEED",
                    policy=READ_ONLY,
                )
                self.assertIsNone(fresh_ro.access_token)
                with self.assertRaises(dhan_broker.TokenDurabilityUnverified):
                    fresh_ro.get_token()
                with self.assertRaises(dhan_broker.CachedTokenUnavailable):
                    fresh_ro.renew_token()
                self.assertEqual(sorted(p.name for p in Path(tmp).iterdir()), snapshot_before)

                # Explicit renewed mint recovers, removes marker, and restores usability
                self.assertEqual(fresh_rw.renew_token(), "recovered-durable-tok")
                self.assertFalse(marker_path.exists())
                self.assertEqual(fresh_rw.get_token(), "recovered-durable-tok")
                self.assertEqual(fake_requests.post.call_count, 2)

                recovered_ro = dhan_broker.DhanTokenManager(client_id="CID-SECRET", policy=READ_ONLY)
                self.assertEqual(recovered_ro.get_token(), "recovered-durable-tok")

    def test_marker_cleanup_failure_fails_closed_for_unlink_and_post_unlink_dir_fsync(self):
        for fail_op in ("unlink", "post_unlink_fsync_dir"):
            with self.subTest(fail_op=fail_op), tempfile.TemporaryDirectory() as tmp:
                state_path = Path(tmp) / "token.json"
                marker_path = Path(str(state_path) + ".unverified")
                tokens = iter(["cleanup-fail-tok", "cleanup-recovered-tok"])
                fake_requests = SimpleNamespace(
                    post=MagicMock(side_effect=lambda *a, **kw: SimpleNamespace(
                        status_code=200,
                        json=lambda tok=next(tokens): {"accessToken": tok},
                    ))
                )
                fake_pyotp = SimpleNamespace(TOTP=lambda seed: SimpleNamespace(now=lambda: "123456"))

                real_unlink = os.unlink
                real_fsync_dir = dhan_broker._fsync_dir
                state = {"failed_once": False, "marker_unlinked": False}

                def _maybe_fail_unlink(path):
                    if str(path) == str(marker_path):
                        if fail_op == "unlink" and not state["failed_once"]:
                            state["failed_once"] = True
                            raise OSError("marker unlink EACCES")
                        state["marker_unlinked"] = True
                    return real_unlink(path)

                def _maybe_fail_fsync_dir(directory):
                    if fail_op == "post_unlink_fsync_dir" and state["marker_unlinked"] and not state["failed_once"]:
                        state["failed_once"] = True
                        raise OSError("post-unlink dir fsync EIO")
                    return real_fsync_dir(directory)

                with (patch.object(dhan_broker, "TOKEN_STATE_FILE", str(state_path)),
                      patch.dict(sys.modules, {"requests": fake_requests, "pyotp": fake_pyotp}),
                      patch.object(dhan_broker.time, "time", return_value=10.0),
                      patch.object(dhan_broker.time, "sleep"),
                      patch.object(dhan_broker.os, "unlink", side_effect=_maybe_fail_unlink),
                      patch.object(dhan_broker, "_fsync_dir", side_effect=_maybe_fail_fsync_dir)):
                    tm = dhan_broker.DhanTokenManager(
                        client_id="cid", pin="1234", totp="SECRET",
                        policy=RolePolicy(renew_token=True),
                    )
                    with self.assertRaises(dhan_broker.TokenDurabilityUnverified):
                        tm.renew_token()

                    self.assertIsNone(tm.access_token)
                    self.assertIsNone(tm.token_expiry)
                    with self.assertRaises(dhan_broker.TokenDurabilityUnverified):
                        tm.get_token()

                    if fail_op == "unlink":
                        self.assertTrue(marker_path.exists())
                        fresh_ro = dhan_broker.DhanTokenManager(client_id="cid", policy=READ_ONLY)
                        with self.assertRaises(dhan_broker.TokenDurabilityUnverified):
                            fresh_ro.get_token()

                    # Explicit renewal after transient error clears latch and marker
                    self.assertEqual(tm.renew_token(), "cleanup-recovered-tok")
                    self.assertFalse(marker_path.exists())
                    self.assertEqual(tm.get_token(), "cleanup-recovered-tok")

    # ─── (4) Distinct .flock path, rollback safety, contention & two-process ───

    def test_distinct_flock_path_does_not_wedge_rollback_o_excl_lock(self):
        with tempfile.TemporaryDirectory() as tmp:
            state_path = Path(tmp) / "token.json"
            fake_requests = SimpleNamespace(
                post=MagicMock(return_value=SimpleNamespace(
                    status_code=200,
                    json=lambda: {"accessToken": "tok-flock", "dhanClientName": "T", "dhanClientId": "cid"},
                ))
            )
            fake_pyotp = SimpleNamespace(TOTP=lambda seed: SimpleNamespace(now=lambda: "123456"))

            with (patch.object(dhan_broker, "TOKEN_STATE_FILE", str(state_path)),
                  patch.dict(sys.modules, {"requests": fake_requests, "pyotp": fake_pyotp}),
                  patch.object(dhan_broker.time, "time", return_value=10.0),
                  patch.object(dhan_broker.time, "sleep")):
                tm = dhan_broker.DhanTokenManager(
                    client_id="cid", pin="1234", totp="SECRET",
                    policy=RolePolicy(renew_token=True),
                )
                self.assertEqual(tm.get_token(), "tok-flock")

            flock_path = Path(str(state_path) + ".flock")
            legacy_lock_path = Path(str(state_path) + ".lock")
            self.assertTrue(flock_path.exists())
            self.assertFalse(legacy_lock_path.exists())

            # Rollback's old O_EXCL lock on .lock must succeed without FileExistsError
            legacy_fd = os.open(str(legacy_lock_path), os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
            os.close(legacy_fd)

    def test_forced_renew_under_lock_contention_denies_stale_token(self):
        with tempfile.TemporaryDirectory() as tmp:
            state_path = Path(tmp) / "token.json"
            future = (datetime.now(timezone.utc) + timedelta(hours=5)).isoformat()
            state_path.write_text(json.dumps({"access_token": "stale-revoked-tok", "expiry": future}), encoding="utf-8")

            flock_path = Path(str(state_path) + ".flock")
            holder_fd = os.open(str(flock_path), os.O_CREAT | os.O_RDWR, 0o600)
            fake_requests = SimpleNamespace(post=MagicMock())
            fake_pyotp = SimpleNamespace(TOTP=lambda seed: SimpleNamespace(now=lambda: "123456"))
            try:
                verified_exit._flock_exclusive(holder_fd, nonblocking=True)
                with (patch.object(dhan_broker, "TOKEN_STATE_FILE", str(state_path)),
                      patch.dict(sys.modules, {"requests": fake_requests, "pyotp": fake_pyotp}),
                      patch.object(dhan_broker.time, "sleep")):
                    tm = dhan_broker.DhanTokenManager(
                        client_id="cid", pin="1234", totp="SECRET",
                        policy=RolePolicy(renew_token=True),
                    )
                    self.assertEqual(tm.access_token, "stale-revoked-tok")
                    with self.assertRaises(dhan_broker.CachedTokenUnavailable):
                        tm.renew_token()
                    fake_requests.post.assert_not_called()
            finally:
                os.close(holder_fd)

    def test_forced_renew_lock_contention_latches_fail_closed_for_subsequent_get_token_until_explicit_renew(self):
        with tempfile.TemporaryDirectory() as tmp:
            state_path = Path(tmp) / "token.json"
            future = (datetime.now(timezone.utc) + timedelta(hours=5)).isoformat()
            state_path.write_text(
                json.dumps({"access_token": "stale-revoked-tok", "expiry": future}),
                encoding="utf-8",
            )

            flock_path = Path(str(state_path) + ".flock")
            holder_fd = os.open(str(flock_path), os.O_CREAT | os.O_RDWR, 0o600)
            fake_requests = SimpleNamespace(
                post=MagicMock(return_value=SimpleNamespace(
                    status_code=200,
                    json=lambda: {"accessToken": "fresh-after-contention"},
                ))
            )
            fake_pyotp = SimpleNamespace(TOTP=lambda seed: SimpleNamespace(now=lambda: "123456"))
            try:
                verified_exit._flock_exclusive(holder_fd, nonblocking=True)
                with (patch.object(dhan_broker, "TOKEN_STATE_FILE", str(state_path)),
                      patch.dict(sys.modules, {"requests": fake_requests, "pyotp": fake_pyotp}),
                      patch.object(dhan_broker.time, "time", return_value=10.0),
                      patch.object(dhan_broker.time, "sleep")):
                    tm = dhan_broker.DhanTokenManager(
                        client_id="cid", pin="1234", totp="SECRET",
                        policy=RolePolicy(renew_token=True),
                    )
                    self.assertEqual(tm.access_token, "stale-revoked-tok")
                    with self.assertRaises(dhan_broker.CachedTokenUnavailable):
                        tm.renew_token()
                    self.assertIsNone(tm.access_token)
                    self.assertIsNone(tm.token_expiry)
                    fake_requests.post.assert_not_called()

                    # Release lock while old potentially-revoked cache is still on disk
                    os.close(holder_fd)
                    holder_fd = None

                    # Subsequent get_token() MUST stay denied (neither memory nor old disk cache)
                    with self.assertRaises(dhan_broker.CachedTokenUnavailable):
                        tm.get_token()
                    with self.assertRaises(dhan_broker.CachedTokenUnavailable):
                        tm.get_token()
                    self.assertIsNone(tm.access_token)
                    self.assertIsNone(tm.token_expiry)
                    fake_requests.post.assert_not_called()

                    # Explicit successful renew_token() recovers and restores get_token()
                    self.assertEqual(tm.renew_token(), "fresh-after-contention")
                    self.assertEqual(tm.get_token(), "fresh-after-contention")
                    self.assertEqual(fake_requests.post.call_count, 1)
            finally:
                if holder_fd is not None:
                    os.close(holder_fd)

    def test_two_process_real_flock_contention_and_forced_renew_denial(self):
        with tempfile.TemporaryDirectory() as tmp:
            state_path = Path(tmp) / "token.json"
            flock_path = Path(str(state_path) + ".flock")
            future = (datetime.now(timezone.utc) + timedelta(hours=5)).isoformat()
            state_path.write_text(json.dumps({"access_token": "stale-tok", "expiry": future}), encoding="utf-8")

            # Fork a real second OS process so it inherits seccomp and audit hooks while
            # opening .flock fresh after fork (distinct open file description for OS flock).
            p2c_r, p2c_w = os.pipe()
            c2p_r, c2p_w = os.pipe()
            pid = os.fork()
            if pid == 0:
                os.close(p2c_w)
                os.close(c2p_r)
                fd = None
                try:
                    with (os.fdopen(p2c_r, "r", encoding="utf-8") as child_in,
                          os.fdopen(c2p_w, "w", encoding="utf-8") as child_out):
                        try:
                            fd = os.open(str(flock_path), os.O_CREAT | os.O_RDWR, 0o600)
                            verified_exit._flock_exclusive(fd, nonblocking=True)
                            child_out.write(f"READY {os.getpid()}\n")
                            child_out.flush()
                            cmd = child_in.readline().strip()
                            if cmd == "WRITE_FRESH":
                                with open(str(state_path), "w", encoding="utf-8") as f:
                                    json.dump({"access_token": "child-fresh-tok", "expiry": future}, f)
                                child_out.write("WRITTEN\n")
                                child_out.flush()
                        except BaseException as exc:
                            child_out.write(f"ERROR {type(exc).__name__}: {exc}\n")
                            child_out.flush()
                            os._exit(1)
                except BaseException:
                    os._exit(1)
                finally:
                    if fd is not None:
                        try:
                            os.close(fd)
                        except OSError:
                            pass
                os._exit(0)

            os.close(p2c_r)
            os.close(c2p_w)
            status = None
            try:
                with (os.fdopen(p2c_w, "w", encoding="utf-8") as parent_out,
                      os.fdopen(c2p_r, "r", encoding="utf-8") as parent_in):
                    ready_line = parent_in.readline().strip()
                    self.assertTrue(ready_line.startswith("READY "), ready_line)
                    child_pid = int(ready_line.split()[1])
                    self.assertEqual(child_pid, pid)
                    self.assertNotEqual(child_pid, os.getpid())

                    fake_requests = SimpleNamespace(post=MagicMock())
                    fake_pyotp = SimpleNamespace(TOTP=lambda seed: SimpleNamespace(now=lambda: "123456"))

                    # 1. Forced renew while child holds real flock MUST deny stale token
                    with (patch.object(dhan_broker, "TOKEN_STATE_FILE", str(state_path)),
                          patch.dict(sys.modules, {"requests": fake_requests, "pyotp": fake_pyotp}),
                          patch.object(dhan_broker.time, "sleep")):
                        tm_force = dhan_broker.DhanTokenManager(
                            client_id="cid", pin="1234", totp="SECRET",
                            policy=RolePolicy(renew_token=True),
                        )
                        with self.assertRaises(dhan_broker.CachedTokenUnavailable):
                            tm_force.renew_token()
                        fake_requests.post.assert_not_called()

                    # 2. Non-forced get_token when uncached: during contention sleep, child writes fresh token
                    state_path.unlink()

                    def _release_child(_secs):
                        parent_out.write("WRITE_FRESH\n")
                        parent_out.flush()
                        self.assertEqual(parent_in.readline().strip(), "WRITTEN")

                    with (patch.object(dhan_broker, "TOKEN_STATE_FILE", str(state_path)),
                          patch.dict(sys.modules, {"requests": fake_requests, "pyotp": fake_pyotp}),
                          patch.object(dhan_broker.time, "sleep", side_effect=_release_child)):
                        tm_wait = dhan_broker.DhanTokenManager(
                            client_id="cid", pin="1234", totp="SECRET",
                            policy=RolePolicy(renew_token=True),
                        )
                        self.assertEqual(tm_wait.get_token(), "child-fresh-tok")
                        fake_requests.post.assert_not_called()
            finally:
                _, status = os.waitpid(pid, 0)
            self.assertTrue(os.WIFEXITED(status) and os.WEXITSTATUS(status) == 0, f"child status={status}")

    def test_offline_harness_rejects_arbitrary_python_c_and_fork_inherits_sandbox(self):
        packaged_offline = REPO_ROOT / "offline.py"
        offline_path = packaged_offline if packaged_offline.is_file() else REPO_ROOT / "release" / "offline.py"
        self.assertTrue(offline_path.is_file(), f"Missing offline harness at {offline_path}")

        source = offline_path.read_text(encoding="utf-8")
        # User's b514961 harness denies all python subprocesses outright (only /bin/sleep 0.05 is allowed).
        self.assertIn('if event in {"subprocess.Popen", "os.system", "os.exec", "os.posix_spawn"}:', source)
        self.assertNotIn("_allowed_test_python", source)

        # Inside the packaged isolated runner, verify live enforcement in both parent and forked child.
        if packaged_offline.is_file() and sys.flags.isolated and sys.flags.no_site:
            with self.assertRaisesRegex(PermissionError, "External process denied"):
                subprocess.Popen([sys.executable, "-c", "print('arbitrary')"])
            with self.assertRaisesRegex(PermissionError, "External process denied"):
                subprocess.Popen([sys.executable, "-I", "-B", "-S", "-c", "open('/tmp/x', 'w')"])

            c2p_r, c2p_w = os.pipe()
            pid = os.fork()
            if pid == 0:
                os.close(c2p_r)
                results = {}
                try:
                    socket.socket()
                    results["seccomp_socket"] = "UNEXPECTED_ALLOW"
                except PermissionError:
                    results["seccomp_socket"] = "DENIED"
                try:
                    subprocess.Popen([sys.executable, "-c", "print('arbitrary')"])
                    results["audit_popen"] = "UNEXPECTED_ALLOW"
                except PermissionError:
                    results["audit_popen"] = "DENIED"
                try:
                    open("/opt/data/forbidden_sandbox_probe", "r", encoding="utf-8")
                    results["audit_fs"] = "UNEXPECTED_ALLOW"
                except PermissionError:
                    results["audit_fs"] = "DENIED"
                try:
                    os.write(c2p_w, json.dumps(results).encode("utf-8"))
                finally:
                    os.close(c2p_w)
                os._exit(0)

            os.close(c2p_w)
            try:
                with os.fdopen(c2p_r, "r", encoding="utf-8") as reader:
                    child_results = json.loads(reader.read())
            finally:
                _, status = os.waitpid(pid, 0)
            self.assertTrue(os.WIFEXITED(status) and os.WEXITSTATUS(status) == 0, f"child status={status}")
            self.assertEqual(
                child_results,
                {"seccomp_socket": "DENIED", "audit_popen": "DENIED", "audit_fs": "DENIED"},
            )

    # ─── (5) READ_ONLY preserves no token/cache/lock writes ───────────

    def test_read_only_never_writes_token_cache_or_lock_files(self):
        with tempfile.TemporaryDirectory() as tmp:
            state_path = Path(tmp) / "token.json"
            with patch.object(dhan_broker, "TOKEN_STATE_FILE", str(state_path)):
                tm = dhan_broker.DhanTokenManager(
                    client_id="cid", pin="1234", totp="SECRET", policy=READ_ONLY
                )
                with self.assertRaises(dhan_broker.CachedTokenUnavailable):
                    tm.get_token()
                with self.assertRaises(dhan_broker.CachedTokenUnavailable):
                    tm.renew_token()
            self.assertEqual(list(Path(tmp).iterdir()), [])

            # Even with an expired token file on disk, READ_ONLY must not create .flock/.lock/temp
            past = (datetime.now(timezone.utc) - timedelta(hours=1)).isoformat()
            original = json.dumps({"access_token": "expired-ro", "expiry": past})
            state_path.write_text(original, encoding="utf-8")
            with patch.object(dhan_broker, "TOKEN_STATE_FILE", str(state_path)):
                tm2 = dhan_broker.DhanTokenManager(
                    client_id="cid", pin="1234", totp="SECRET", policy=READ_ONLY
                )
                with self.assertRaises(dhan_broker.CachedTokenUnavailable):
                    tm2.get_token()
                with self.assertRaises(dhan_broker.CachedTokenUnavailable):
                    tm2.renew_token()
                with self.assertRaises(dhan_broker.CachedTokenUnavailable):
                    tm2._invalidate_state()
                with self.assertRaises(dhan_broker.CachedTokenUnavailable):
                    tm2._write_durability_marker()
                with self.assertRaises(dhan_broker.CachedTokenUnavailable):
                    tm2._clear_durability_marker()
            self.assertEqual([p.name for p in Path(tmp).iterdir()], ["token.json"])
            self.assertEqual(state_path.read_text(encoding="utf-8"), original)

    # ─── (6) Packaged pyotp dependency & TOTP API contract ────────────

    def test_pyotp_import_and_totp_api_used_by_token_manager(self):
        import pyotp

        seed = "JBSWY3DPEHPK3PXP"
        totp = pyotp.TOTP(seed)
        code = totp.now()
        self.assertIsInstance(code, str)
        self.assertEqual(len(code), 6)
        self.assertTrue(code.isdigit())
        self.assertTrue(totp.verify(code, valid_window=1))

        # Exercise DhanTokenManager._renew_token using real pyotp (only requests mocked).
        captured_params = []

        def _fake_post(url, params=None, timeout=None):
            captured_params.append(dict(params or {}))
            payload = {
                "accessToken": "minted-with-real-pyotp",
                "expiryTime": "2026-12-05T10:00:00",
            }
            return SimpleNamespace(status_code=200, text=json.dumps(payload), json=lambda: payload)

        fake_requests = SimpleNamespace(post=_fake_post)
        with tempfile.TemporaryDirectory() as tmp:
            state_path = Path(tmp) / "token.json"
            with (patch.object(dhan_broker, "TOKEN_STATE_FILE", str(state_path)),
                  patch.dict(sys.modules, {"requests": fake_requests}),
                  patch.object(dhan_broker.time, "time", return_value=10.0),
                  patch.object(dhan_broker.time, "sleep")):
                tm = dhan_broker.DhanTokenManager(
                    client_id="cid-real-totp",
                    pin="123456",
                    totp=seed,
                    policy=RolePolicy(renew_token=True),
                )
                token = tm.get_token()

        self.assertEqual(token, "minted-with-real-pyotp")
        self.assertEqual(len(captured_params), 1)
        sent_totp = captured_params[0]["totp"]
        self.assertIsInstance(sent_totp, str)
        self.assertEqual(len(sent_totp), 6)
        self.assertTrue(sent_totp.isdigit())
        self.assertTrue(totp.verify(sent_totp, valid_window=1))


if __name__ == "__main__":
    unittest.main()
