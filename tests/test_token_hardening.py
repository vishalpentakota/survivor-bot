"""Token-hardening regression tests for DhanTokenManager and SurvivorDhanClient."""

from datetime import datetime, timedelta, timezone
import errno
import json
import multiprocessing
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import traceback
from types import SimpleNamespace
import unittest
from unittest.mock import MagicMock, patch

REPO_ROOT = Path(__file__).resolve().parents[1]
APP_DIR = REPO_ROOT / "app"
if str(APP_DIR) not in sys.path:
    sys.path.insert(0, str(APP_DIR))

from cloud_guard import RolePolicy
import dhan_broker
import survivor_engine as se
import verified_exit


def _fake_dhanhq_module():
    contexts = []
    clients = []

    class FakeDhanContext:
        def __init__(self, client_id, token):
            self.client_id = client_id
            self.token = token
            contexts.append((client_id, token))

    class FakeDhanHQ:
        def __init__(self, ctx):
            self.ctx = ctx
            clients.append(ctx)

        def quote_data(self, *args, **kwargs):
            return {"status": "success", "data": {}}

    mod = SimpleNamespace(DhanContext=FakeDhanContext, dhanhq=FakeDhanHQ)
    return mod, contexts, clients


def _hold_flock_and_wait(lock_path_str, ready_event, release_event):
    """Forked helper that acquires the token .flock and waits to be killed mid-renewal."""
    fd = os.open(lock_path_str, os.O_CREAT | os.O_RDWR, 0o600)
    verified_exit._flock_exclusive(fd, nonblocking=True)
    ready_event.set()
    release_event.wait(30)
    os.close(fd)


class TokenHardeningTests(unittest.TestCase):
    def test_failed_logins_recover_on_next_client_for_tick_flatten_and_premarket(self):
        roles = [
            ("tick", RolePolicy.resolve("tick", enabled=True, live=True, repair=False)),
            ("flatten", RolePolicy.resolve("flatten", enabled=True, live=True, repair=False)),
            ("premarket", RolePolicy.resolve("premarket", enabled=True, live=True, repair=True)),
        ]
        for role_name, policy in roles:
            with self.subTest(role=role_name), tempfile.TemporaryDirectory() as tmp:
                state_path = Path(tmp) / ".dhan_token_state.json"
                # 3 failed SurvivorDhanClient attempts (3 retries each = 9 failures), then recovery
                responses = [
                    SimpleNamespace(status_code=503, json=lambda: {"message": "service unavailable"})
                    for _ in range(9)
                ] + [
                    SimpleNamespace(status_code=200, json=lambda r=role_name: {
                        "accessToken": f"recovered-token-{r}",
                        "dhanClientName": "Hidden Name",
                        "dhanClientId": "cid-1",
                    }),
                ]
                fake_requests = SimpleNamespace(post=MagicMock(side_effect=responses))
                fake_pyotp = SimpleNamespace(TOTP=lambda seed: SimpleNamespace(now=lambda: "123456"))
                fake_dhanhq, contexts, _ = _fake_dhanhq_module()

                with (patch.object(dhan_broker, "TOKEN_STATE_FILE", str(state_path)),
                      patch.dict(os.environ, {"DHAN_CLIENT_ID": "cid-1", "DHAN_PIN": "1234", "DHAN_TOTP": "SEED"}),
                      patch.dict(sys.modules, {"requests": fake_requests, "pyotp": fake_pyotp, "dhanhq": fake_dhanhq}),
                      patch.object(dhan_broker.time, "time", return_value=10.0),
                      patch.object(dhan_broker.time, "sleep")):
                    for _ in range(3):
                        with self.assertRaisesRegex(Exception, "Token renewal failed after 3 attempts"):
                            se.SurvivorDhanClient(policy=policy)

                    # No persistent lockout marker file should exist after failed logins
                    files_after_failures = {p.name for p in Path(tmp).iterdir()}
                    self.assertFalse(any("unverified" in name for name in files_after_failures))
                    self.assertFalse(state_path.exists())

                    # Once Dhan is back, a new SurvivorDhanClient connects immediately
                    client = se.SurvivorDhanClient(policy=policy)

                self.assertEqual(client.tm.access_token, f"recovered-token-{role_name}")
                self.assertIsNotNone(client.tm.token_expiry)
                self.assertIsNone(client.tm.token_expiry.tzinfo)
                self.assertGreater(client.tm.token_expiry - datetime.now(), timedelta(hours=22))
                self.assertEqual(contexts, [("cid-1", f"recovered-token-{role_name}")])
                self.assertEqual(fake_requests.post.call_count, 10)

    def test_forced_renewal_failure_preserves_5h_cached_token_for_next_process(self):
        with tempfile.TemporaryDirectory() as tmp:
            state_path = Path(tmp) / ".dhan_token_state.json"
            expiry_5h = datetime.now() + timedelta(hours=5)
            original_payload = json.dumps({
                "access_token": "valid-5h-cached-token",
                "expiry": expiry_5h.isoformat(),
            })
            state_path.write_text(original_payload, encoding="utf-8")

            fake_requests = SimpleNamespace(
                post=MagicMock(side_effect=ConnectionError("network outage"))
            )
            fake_pyotp = SimpleNamespace(TOTP=lambda seed: SimpleNamespace(now=lambda: "123456"))
            fake_dhanhq, contexts, _ = _fake_dhanhq_module()

            with (patch.object(dhan_broker, "TOKEN_STATE_FILE", str(state_path)),
                  patch.dict(os.environ, {"DHAN_CLIENT_ID": "cid-5h", "DHAN_PIN": "1234", "DHAN_TOTP": "SEED"}),
                  patch.dict(sys.modules, {"requests": fake_requests, "pyotp": fake_pyotp, "dhanhq": fake_dhanhq}),
                  patch.object(dhan_broker.time, "time", return_value=10.0),
                  patch.object(dhan_broker.time, "sleep")):
                tm_first = dhan_broker.DhanTokenManager(
                    client_id="cid-5h", pin="1234", totp="SEED",
                    policy=RolePolicy(renew_token=True),
                )
                with self.assertRaisesRegex(Exception, "Token renewal failed after 3 attempts: ConnectionError"):
                    tm_first.renew_token()

                # Cache file on disk must remain untouched
                self.assertTrue(state_path.exists())
                self.assertEqual(state_path.read_text(encoding="utf-8"), original_payload)
                self.assertEqual(tm_first.get_token(), "valid-5h-cached-token")

                # Next process loads and uses the 5h cached token without contacting Dhan
                fake_requests.post.reset_mock()
                next_client = se.SurvivorDhanClient(
                    policy=RolePolicy.resolve("tick", enabled=True, live=True, repair=False)
                )

            self.assertEqual(next_client.tm.access_token, "valid-5h-cached-token")
            self.assertEqual(contexts, [("cid-5h", "valid-5h-cached-token")])
            fake_requests.post.assert_not_called()

    def test_killed_process_mid_renewal_does_not_block_next_process(self):
        with tempfile.TemporaryDirectory() as tmp:
            state_path = Path(tmp) / ".dhan_token_state.json"
            lock_path = Path(str(state_path) + ".flock")

            if "fork" in multiprocessing.get_all_start_methods():
                ctx = multiprocessing.get_context("fork")
                ready, release = ctx.Event(), ctx.Event()
                holder = ctx.Process(
                    target=_hold_flock_and_wait,
                    args=(str(lock_path), ready, release),
                )
                holder.start()
                try:
                    self.assertTrue(ready.wait(5), "Child failed to acquire .flock")
                    holder.kill()  # SIGKILL mid-renewal
                    holder.join(5)
                finally:
                    if holder.is_alive():
                        holder.kill()
                        holder.join()
                self.assertNotEqual(holder.exitcode, 0)
            else:
                helper = (
                    f"import os, sys, time; sys.path.insert(0, {str(APP_DIR)!r}); "
                    "import verified_exit; "
                    f"fd = os.open({str(lock_path)!r}, os.O_CREAT | os.O_RDWR, 0o600); "
                    "verified_exit._flock_exclusive(fd, nonblocking=True); "
                    "print('READY', flush=True); "
                    "time.sleep(30)"
                )
                child = subprocess.Popen(
                    [sys.executable, "-c", helper],
                    stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
                )
                try:
                    self.assertEqual(child.stdout.readline().strip(), "READY")
                    child.kill()
                    child.wait(timeout=5)
                finally:
                    if child.poll() is None:
                        child.kill()
                        child.wait()
                self.assertNotEqual(child.returncode, 0)

            # Next process must immediately acquire .flock without 3s contention sleep and renew cleanly
            fake_requests = SimpleNamespace(
                post=MagicMock(return_value=SimpleNamespace(
                    status_code=200,
                    json=lambda: {"accessToken": "tok-after-sigkill"},
                ))
            )
            fake_pyotp = SimpleNamespace(TOTP=lambda seed: SimpleNamespace(now=lambda: "123456"))
            sleeps = []

            with (patch.object(dhan_broker, "TOKEN_STATE_FILE", str(state_path)),
                  patch.dict(sys.modules, {"requests": fake_requests, "pyotp": fake_pyotp}),
                  patch.object(dhan_broker.time, "time", return_value=10.0),
                  patch.object(dhan_broker.time, "sleep", side_effect=sleeps.append)):
                tm = dhan_broker.DhanTokenManager(
                    client_id="cid", pin="1234", totp="SEED",
                    policy=RolePolicy(renew_token=True),
                )
                token = tm.get_token()

            self.assertEqual(token, "tok-after-sigkill")
            self.assertEqual(sleeps, [])
            self.assertEqual(json.loads(state_path.read_text(encoding="utf-8"))["access_token"], "tok-after-sigkill")

    def test_save_failure_on_write_and_replace_clears_stale_cache_and_recovers(self):
        for failure_stage in ("write", "replace"):
            with self.subTest(stage=failure_stage), tempfile.TemporaryDirectory() as tmp:
                state_path = Path(tmp) / ".dhan_token_state.json"
                state_path.write_text(
                    json.dumps({
                        "access_token": "stale-prior-token",
                        "expiry": (datetime.now() + timedelta(hours=5)).isoformat(),
                    }),
                    encoding="utf-8",
                )

                responses = [
                    SimpleNamespace(status_code=200, json=lambda: {"accessToken": "issued-unsaved-tok"}),
                    SimpleNamespace(status_code=200, json=lambda: {"accessToken": f"recovered-{failure_stage}"}),
                ]
                fake_requests = SimpleNamespace(post=MagicMock(side_effect=responses))
                fake_pyotp = SimpleNamespace(TOTP=lambda seed: SimpleNamespace(now=lambda: "123456"))

                if failure_stage == "write":
                    real_fsync = os.fsync
                    calls = {"n": 0}
                    def _flaky_fsync(fd):
                        calls["n"] += 1
                        if calls["n"] == 1:
                            raise OSError(errno.ENOSPC, "no space left")
                        return real_fsync(fd)
                    fail_patch = patch.object(dhan_broker.os, "fsync", side_effect=_flaky_fsync)
                else:
                    real_replace = os.replace
                    calls = {"n": 0}
                    def _flaky_replace(src, dst):
                        calls["n"] += 1
                        if calls["n"] == 1:
                            raise OSError(errno.EIO, "replace I/O error")
                        return real_replace(src, dst)
                    fail_patch = patch.object(dhan_broker.os, "replace", side_effect=_flaky_replace)

                with (patch.object(dhan_broker, "TOKEN_STATE_FILE", str(state_path)),
                      patch.dict(sys.modules, {"requests": fake_requests, "pyotp": fake_pyotp}),
                      patch.object(dhan_broker.time, "time", return_value=10.0),
                      patch.object(dhan_broker.time, "sleep"),
                      fail_patch):
                    tm1 = dhan_broker.DhanTokenManager(
                        client_id="cid", pin="1234", totp="SEED",
                        policy=RolePolicy(renew_token=True),
                    )
                    with self.assertRaises(OSError):
                        tm1.renew_token()

                    # Old cache removed best-effort; in-memory token cleared; no stray temp/marker files
                    self.assertFalse(state_path.exists())
                    self.assertIsNone(tm1.access_token)
                    self.assertIsNone(tm1.token_expiry)
                    remaining = {p.name for p in Path(tmp).iterdir()}
                    self.assertEqual(remaining, {".dhan_token_state.json.flock"})

                    # Next process logs in again and saves cleanly
                    tm2 = dhan_broker.DhanTokenManager(
                        client_id="cid", pin="1234", totp="SEED",
                        policy=RolePolicy(renew_token=True),
                    )
                    token = tm2.get_token()

                self.assertEqual(token, f"recovered-{failure_stage}")
                self.assertEqual(fake_requests.post.call_count, 2)
                self.assertEqual(
                    json.loads(state_path.read_text(encoding="utf-8"))["access_token"],
                    f"recovered-{failure_stage}",
                )

    def test_dir_fsync_failure_after_replace_logs_warning_and_uses_new_token(self):
        with tempfile.TemporaryDirectory() as tmp:
            state_path = Path(tmp) / ".dhan_token_state.json"
            state_path.write_text(
                json.dumps({
                    "access_token": "old-tok",
                    "expiry": (datetime.now() + timedelta(hours=5)).isoformat(),
                }),
                encoding="utf-8",
            )
            fake_requests = SimpleNamespace(
                post=MagicMock(return_value=SimpleNamespace(
                    status_code=200,
                    json=lambda: {"accessToken": "fresh-tok-dir-fsync-warn"},
                ))
            )
            fake_pyotp = SimpleNamespace(TOTP=lambda seed: SimpleNamespace(now=lambda: "123456"))

            with (patch.object(dhan_broker, "TOKEN_STATE_FILE", str(state_path)),
                  patch.object(dhan_broker, "_fsync_dir", side_effect=OSError(errno.EINVAL, "dir fsync unsupported")),
                  patch.dict(sys.modules, {"requests": fake_requests, "pyotp": fake_pyotp}),
                  patch.object(dhan_broker.time, "time", return_value=10.0),
                  patch.object(dhan_broker.time, "sleep"),
                  self.assertLogs("dhan_broker", level="WARNING") as logs):
                tm = dhan_broker.DhanTokenManager(
                    client_id="cid", pin="1234", totp="SEED",
                    policy=RolePolicy(renew_token=True),
                )
                token = tm.renew_token()

            self.assertEqual(token, "fresh-tok-dir-fsync-warn")
            self.assertEqual(tm.access_token, "fresh-tok-dir-fsync-warn")
            self.assertTrue(any("directory fsync failed" in msg and "OSError" in msg for msg in logs.output))
            self.assertFalse(any("fresh-tok-dir-fsync-warn" in msg for msg in logs.output))

            # Next process loads and uses the saved new token directly
            with patch.object(dhan_broker, "TOKEN_STATE_FILE", str(state_path)):
                tm_next = dhan_broker.DhanTokenManager(client_id="cid")
                self.assertEqual(tm_next.get_token(), "fresh-tok-dir-fsync-warn")

    def test_malformed_caches_treated_as_no_token_and_tz_aware_expiry_normalized(self):
        future_iso = (datetime.now() + timedelta(hours=6)).isoformat()
        malformed_payloads = [
            ("list_json", b"[]"),
            ("int_json", b"123"),
            ("str_json", b'"not-a-dict"'),
            ("null_json", b"null"),
            ("bool_json", b"true"),
            ("null_token", json.dumps({"access_token": None, "expiry": future_iso}).encode()),
            ("empty_token", json.dumps({"access_token": "", "expiry": future_iso}).encode()),
            ("blank_token", json.dumps({"access_token": "   ", "expiry": future_iso}).encode()),
            ("int_token", json.dumps({"access_token": 12345, "expiry": future_iso}).encode()),
            ("bool_token", json.dumps({"access_token": True, "expiry": future_iso}).encode()),
            ("null_expiry", json.dumps({"access_token": "tok", "expiry": None}).encode()),
            ("missing_expiry", json.dumps({"access_token": "tok"}).encode()),
            ("int_expiry", json.dumps({"access_token": "tok", "expiry": 1700000000}).encode()),
            ("blank_expiry", json.dumps({"access_token": "tok", "expiry": "   "}).encode()),
            ("invalid_expiry", json.dumps({"access_token": "tok", "expiry": "not-a-date"}).encode()),
            ("corrupt_json", b"{broken"),
            ("invalid_utf8", b"\xff\xfe\x00"),
        ]
        for label, raw in malformed_payloads:
            with self.subTest(case=label), tempfile.TemporaryDirectory() as tmp:
                state_path = Path(tmp) / ".dhan_token_state.json"
                state_path.write_bytes(raw)
                with patch.object(dhan_broker, "TOKEN_STATE_FILE", str(state_path)):
                    tm = dhan_broker.DhanTokenManager(client_id="cid")
                self.assertIsNone(tm.access_token)
                self.assertIsNone(tm.token_expiry)

        # Timezone-aware expiry loads valid token AND normalizes token_expiry to naive-local
        ist = timezone(timedelta(hours=5, minutes=30))
        for label, aware_dt in (
            ("ist", datetime.now(ist) + timedelta(hours=10)),
            ("utc", datetime.now(timezone.utc) + timedelta(hours=10)),
        ):
            with self.subTest(tz=label), tempfile.TemporaryDirectory() as tmp:
                state_path = Path(tmp) / ".dhan_token_state.json"
                state_path.write_text(
                    json.dumps({"access_token": f"aware-{label}", "expiry": aware_dt.isoformat()}),
                    encoding="utf-8",
                )
                with patch.object(dhan_broker, "TOKEN_STATE_FILE", str(state_path)):
                    tm = dhan_broker.DhanTokenManager(client_id="cid")
                    self.assertEqual(tm.get_token(), f"aware-{label}")
                self.assertIsNotNone(tm.token_expiry)
                self.assertIsNone(tm.token_expiry.tzinfo)
                # Premarket subtracts naive datetime.now() from token_expiry
                remaining = tm.token_expiry - datetime.now()
                self.assertGreater(remaining, timedelta(hours=9))
                self.assertLess(remaining, timedelta(hours=11))

    def test_no_credentials_account_details_or_response_body_in_logs_or_exceptions(self):
        secret_pin = "987654"
        secret_totp = "112233"
        secret_name = "SENSITIVE_CLIENT_FULLNAME"
        secret_cid = "9988776655"
        secret_body = "RAW_RESPONSE_BODY_SENTINEL"

        with tempfile.TemporaryDirectory() as tmp:
            state_path = Path(tmp) / ".dhan_token_state.json"
            fake_pyotp = SimpleNamespace(TOTP=lambda seed: SimpleNamespace(now=lambda: secret_totp))

            # 1. Success log must NOT include dhanClientName, dhanClientId, token, pin, totp, or extra body
            ok_requests = SimpleNamespace(
                post=MagicMock(return_value=SimpleNamespace(
                    status_code=200,
                    json=lambda: {
                        "accessToken": "SECRET_ACCESS_TOKEN_VAL",
                        "dhanClientName": secret_name,
                        "dhanClientId": secret_cid,
                        "extra": secret_body,
                    },
                ))
            )
            with (patch.object(dhan_broker, "TOKEN_STATE_FILE", str(state_path)),
                  patch.dict(sys.modules, {"requests": ok_requests, "pyotp": fake_pyotp}),
                  patch.object(dhan_broker.time, "time", return_value=10.0),
                  patch.object(dhan_broker.time, "sleep"),
                  self.assertLogs("dhan_broker", level="INFO") as ok_logs):
                tm = dhan_broker.DhanTokenManager(
                    client_id=secret_cid, pin=secret_pin, totp="SEED",
                    policy=RolePolicy(renew_token=True),
                )
                self.assertEqual(tm.get_token(), "SECRET_ACCESS_TOKEN_VAL")

            joined_ok = "\n".join(ok_logs.output)
            for forbidden in (secret_name, secret_cid, secret_pin, secret_totp, secret_body, "SECRET_ACCESS_TOKEN_VAL"):
                self.assertNotIn(forbidden, joined_ok)

            # 2. Failure paths must NOT leak credentials, account details, or ANY response body text
            failure_cases = [
                (
                    "network_exception",
                    MagicMock(side_effect=ConnectionError(
                        f"Failed https://auth.dhan.co/app/generateAccessToken?dhanClientId={secret_cid}&pin={secret_pin}&totp={secret_totp}"
                    )),
                    "ConnectionError",
                ),
                (
                    "non_json_502",
                    MagicMock(return_value=SimpleNamespace(
                        status_code=502,
                        text=f"<html>{secret_body} {secret_name} pin={secret_pin}</html>",
                        json=MagicMock(side_effect=ValueError(f"bad json {secret_body}")),
                    )),
                    "HTTP 502 non-JSON response",
                ),
                (
                    "non_dict_json",
                    MagicMock(return_value=SimpleNamespace(
                        status_code=200,
                        text=f'["{secret_body}"]',
                        json=lambda: [secret_body],
                    )),
                    "HTTP 200 unexpected payload type",
                ),
                (
                    "http_401_json",
                    MagicMock(return_value=SimpleNamespace(
                        status_code=401,
                        text=secret_body,
                        json=lambda: {"message": f"{secret_body} {secret_name} {secret_cid}"},
                    )),
                    "HTTP 401",
                ),
                (
                    "http_200_missing_token",
                    MagicMock(return_value=SimpleNamespace(
                        status_code=200,
                        text=secret_body,
                        json=lambda: {"message": f"{secret_body} {secret_name}"},
                    )),
                    "HTTP 200 missing access token",
                ),
            ]
            for label, post_mock, expected_suffix in failure_cases:
                with self.subTest(failure=label):
                    if state_path.exists():
                        state_path.unlink()
                    with (patch.object(dhan_broker, "TOKEN_STATE_FILE", str(state_path)),
                          patch.dict(sys.modules, {"requests": SimpleNamespace(post=post_mock), "pyotp": fake_pyotp}),
                          patch.object(dhan_broker.time, "time", return_value=10.0),
                          patch.object(dhan_broker.time, "sleep"),
                          self.assertLogs("dhan_broker", level="WARNING") as err_logs):
                        tm = dhan_broker.DhanTokenManager(
                            client_id=secret_cid, pin=secret_pin, totp="SEED",
                            policy=RolePolicy(renew_token=True),
                        )
                        with self.assertRaises(Exception) as exc_ctx:
                            tm.get_token()

                    self.assertIsNone(exc_ctx.exception.__cause__)
                    self.assertIsNone(exc_ctx.exception.__context__)
                    self.assertEqual(
                        str(exc_ctx.exception),
                        f"Token renewal failed after 3 attempts: {expected_suffix}",
                    )
                    combined = (
                        "\n".join(err_logs.output) + "\n"
                        + str(exc_ctx.exception) + "\n"
                        + "".join(traceback.format_exception(exc_ctx.exception))
                    )
                    for forbidden in (secret_pin, secret_totp, secret_name, secret_cid, secret_body, "pin=", "totp="):
                        self.assertNotIn(forbidden, combined)

    def test_leftover_legacy_dot_lock_does_not_block_and_is_not_deleted(self):
        with tempfile.TemporaryDirectory() as tmp:
            state_path = Path(tmp) / ".dhan_token_state.json"
            legacy_lock = Path(str(state_path) + ".lock")
            flock_path = Path(str(state_path) + ".flock")
            legacy_lock.write_text("legacy-o-excl-sentinel", encoding="utf-8")

            fake_requests = SimpleNamespace(
                post=MagicMock(return_value=SimpleNamespace(
                    status_code=200,
                    json=lambda: {"accessToken": "tok-with-legacy-lock-present"},
                ))
            )
            fake_pyotp = SimpleNamespace(TOTP=lambda seed: SimpleNamespace(now=lambda: "123456"))
            sleeps = []

            with (patch.object(dhan_broker, "TOKEN_STATE_FILE", str(state_path)),
                  patch.dict(sys.modules, {"requests": fake_requests, "pyotp": fake_pyotp}),
                  patch.object(dhan_broker.time, "time", return_value=10.0),
                  patch.object(dhan_broker.time, "sleep", side_effect=sleeps.append)):
                tm = dhan_broker.DhanTokenManager(
                    client_id="cid", pin="1234", totp="SEED",
                    policy=RolePolicy(renew_token=True),
                )
                token = tm.get_token()

            self.assertEqual(token, "tok-with-legacy-lock-present")
            self.assertEqual(sleeps, [])
            self.assertTrue(flock_path.exists())
            self.assertTrue(legacy_lock.exists())
            self.assertEqual(legacy_lock.read_text(encoding="utf-8"), "legacy-o-excl-sentinel")


if __name__ == "__main__":
    unittest.main()
