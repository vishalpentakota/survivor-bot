"""
Dhan Broker Integration
Handles authentication (with auto-renewal for 24h tokens),
order placement, position management, and market data.
"""

import os
import re
import json
import time
import logging
import tempfile
from datetime import datetime, timedelta
from cloud_guard import READ_ONLY, RolePolicy
from verified_exit import _flock_exclusive, _fsync_dir

logger = logging.getLogger("dhan_broker")

# ─── Credentials ────────────────────────────────────────────────────
# Set these as environment variables or in a .env file
# NEVER commit real credentials to version control.
DHAN_CLIENT_ID = os.environ.get("DHAN_CLIENT_ID", "")
DHAN_ACCESS_TOKEN = os.environ.get("DHAN_ACCESS_TOKEN", "")
DHAN_PIN = os.environ.get("DHAN_PIN", "")
DHAN_TOTP = os.environ.get("DHAN_TOTP", "")
DHAN_APP_ID = os.environ.get("DHAN_APP_ID", "")
DHAN_APP_SECRET = os.environ.get("DHAN_APP_SECRET", "")

# State file to persist token across runs
TOKEN_STATE_FILE = os.path.join(os.path.dirname(__file__), ".dhan_token_state.json")


def _now_matching(reference: datetime) -> datetime:
    """Return current time matching the timezone awareness of reference."""
    if reference is not None and reference.tzinfo is not None:
        return datetime.now(reference.tzinfo)
    return datetime.now()


def _sanitize_auth_text(text: str, *secrets: str) -> str:
    """Strip query strings, credential params, and literal secrets before logging/raising."""
    cleaned = str(text or "").replace("\r", " ").replace("\n", " ")
    cleaned = re.sub(r"\?[^\s\"'<>]*", "?<redacted>", cleaned)
    cleaned = re.sub(
        r"(?i)\b(pin|totp|access_?token|app_?secret)\s*([=:])\s*[^\s&,\"'}\]<>]+",
        r"\1\2<redacted>",
        cleaned,
    )
    for secret in secrets:
        if secret:
            cleaned = cleaned.replace(str(secret), "<redacted>")
    return cleaned[:160]


class CachedTokenUnavailable(RuntimeError):
    """A read-only connection requires an unexpired cached token."""


class DhanTokenManager:
    """
    Manages Dhan access tokens with automatic renewal.
    The free API token expires every 24 hours.
    """

    def __init__(self, client_id: str = "", pin: str = "", totp: str = "",
                 app_id: str = "", app_secret: str = "", *, policy: RolePolicy = READ_ONLY):
        # Read from os.environ at runtime (not import-time constants)
        # so that load_env_file() works correctly before token generation.
        self.client_id = client_id or os.environ.get("DHAN_CLIENT_ID", DHAN_CLIENT_ID)
        self.pin = pin or os.environ.get("DHAN_PIN", DHAN_PIN)
        self.totp = totp or os.environ.get("DHAN_TOTP", DHAN_TOTP)
        self.app_id = app_id or os.environ.get("DHAN_APP_ID", DHAN_APP_ID)
        self.app_secret = app_secret or os.environ.get("DHAN_APP_SECRET", DHAN_APP_SECRET)
        self._policy = policy
        self.access_token = None
        self.token_expiry = None

        # Try to load cached token
        self._load_state()

    @property
    def allow_renewal(self):
        return self._policy.renew_token

    def _load_state(self):
        """Load cached token if still valid."""
        self.access_token = None
        self.token_expiry = None
        if os.path.exists(TOKEN_STATE_FILE):
            try:
                with open(TOKEN_STATE_FILE, 'r') as f:
                    state = json.load(f)
                # Support both camelCase (Dhan API) and snake_case (our format)
                self.access_token = state.get("access_token") or state.get("accessToken")
                self.token_expiry = datetime.fromisoformat(state.get("expiry", "2000-01-01"))
                renewal_margin = timedelta(hours=1) if self.allow_renewal else timedelta()
                if _now_matching(self.token_expiry) >= self.token_expiry - renewal_margin:
                    logger.info("Cached token is too close to expiry for this connection.")
                    self.access_token = None
            except (json.JSONDecodeError, ValueError, KeyError, TypeError):
                self.access_token = None

    def _save_state(self, *, replacement=None):
        """Durably persist token state to disk with fsync + atomic replace."""
        self._require_renewal()
        access_token, expiry = replacement if replacement is not None else (self.access_token, self.token_expiry)
        state = {
            "access_token": access_token,
            "expiry": expiry.isoformat() if expiry else None,
        }
        directory = os.path.dirname(os.path.abspath(TOKEN_STATE_FILE))
        with tempfile.NamedTemporaryFile(mode="w", dir=directory, delete=False) as f:
            temporary_path = f.name
            try:
                json.dump(state, f, indent=2)
                f.flush()
                fd = f.fileno()
                real_fd = isinstance(fd, int)
                if real_fd:
                    os.fsync(fd)
                    if os.name != "nt":
                        os.chmod(temporary_path, 0o600)
                f.close()
                os.replace(temporary_path, TOKEN_STATE_FILE)
                if real_fd:
                    _fsync_dir(directory)
            finally:
                if os.path.exists(temporary_path):
                    os.unlink(temporary_path)

    def get_token(self) -> str:
        """
        Get a valid access token. Renew when required and permitted.
        Returns the token string.
        """
        if self.access_token and self.token_expiry and _now_matching(self.token_expiry) < self.token_expiry:
            return self.access_token

        return self._refresh_token(force=False)

    def _require_renewal(self):
        if not self.allow_renewal:
            raise CachedTokenUnavailable("No valid cached Dhan token for this read-only connection.")

    def renew_token(self) -> str:
        """Request a fresh token even when the current token is still usable."""
        return self._refresh_token(force=True)

    def _refresh_token(self, *, force: bool) -> str:
        self._require_renewal()
        lock_file = TOKEN_STATE_FILE + ".lock"
        # Stable-inode flock: kernel releases ownership automatically on close or SIGKILL.
        fd = os.open(lock_file, os.O_CREAT | os.O_RDWR, 0o600)
        try:
            try:
                _flock_exclusive(fd, nonblocking=True)
            except BlockingIOError:
                os.close(fd)
                fd = None
                time.sleep(3)
                self._load_state()
                if self.access_token:
                    return self.access_token
                raise CachedTokenUnavailable("Token renewal is locked and no usable cached token is available.")

            if not force:
                self._load_state()
                if self.access_token:
                    return self.access_token
            return self._renew_token()
        finally:
            if fd is not None:
                os.close(fd)

    def _renew_token(self) -> str:
        """Generate a new token using PIN + TOTP flow."""
        self._require_renewal()
        try:
            import requests
            import pyotp

            if self.pin and self.totp:
                url = "https://auth.dhan.co/app/generateAccessToken"
                last_err_msg = ""

                # Retry up to 3 times across TOTP 30s window boundaries or Dhan 2-min rate-limit cooldowns
                for attempt in range(3):
                    # Wait away from the exact 30s TOTP boundary if <2s remaining
                    rem_in_window = 30 - (int(time.time()) % 30)
                    if rem_in_window <= 2:
                        time.sleep(rem_in_window + 1)

                    totp_code = pyotp.TOTP(self.totp).now()
                    params = {
                        "dhanClientId": self.client_id,
                        "pin": self.pin,
                        "totp": totp_code,
                    }
                    try:
                        response = requests.post(url, params=params, timeout=15)
                    except Exception as exc:
                        # Never log str(exc): requests/urllib3 embeds the full URL including pin & totp query params.
                        last_err_msg = type(exc).__name__
                        if attempt < 2:
                            logger.warning("Token renewal attempt %d/3 failed (%s); waiting 15s...", attempt + 1, last_err_msg)
                            time.sleep(15)
                        continue

                    try:
                        token_data = response.json()
                    except ValueError:
                        snippet = _sanitize_auth_text(
                            (getattr(response, "text", "") or "")[:120],
                            self.pin, self.totp, totp_code, self.app_secret,
                        )
                        last_err_msg = f"HTTP {response.status_code} non-JSON response" + (f" ({snippet})" if snippet else "")
                        if attempt < 2:
                            logger.warning("Token renewal attempt %d/3 %s; waiting 15s...", attempt + 1, last_err_msg)
                            time.sleep(15)
                        continue

                    if not isinstance(token_data, dict):
                        last_err_msg = f"HTTP {response.status_code} unexpected payload type"
                        if attempt < 2:
                            logger.warning("Token renewal attempt %d/3 %s; waiting 15s...", attempt + 1, last_err_msg)
                            time.sleep(15)
                        continue

                    if response.status_code == 200:
                        access_token = token_data.get("accessToken") or token_data.get("access_token")
                        if access_token:
                            expiry = datetime.now() + timedelta(hours=23)
                            self._save_state(replacement=(access_token, expiry))
                            self.access_token, self.token_expiry = access_token, expiry
                            logger.info(f"Token renewed successfully. Expires: {self.token_expiry}")
                            logger.info(f"Account: {token_data.get('dhanClientName', 'N/A')} ({token_data.get('dhanClientId', 'N/A')})")
                            return self.access_token
                        else:
                            raw_msg = token_data.get("message") or f"HTTP {response.status_code} missing access token"
                            last_err_msg = _sanitize_auth_text(raw_msg, self.pin, self.totp, totp_code, self.app_secret)
                            if attempt < 2:
                                logger.warning("Token renewal attempt %d/3 returned no token (%s); waiting 15s...", attempt + 1, last_err_msg)
                                time.sleep(15)
                    else:
                        raw_msg = token_data.get("message") or f"HTTP {response.status_code}"
                        last_err_msg = _sanitize_auth_text(raw_msg, self.pin, self.totp, totp_code, self.app_secret)
                        if attempt < 2:
                            logger.warning("Token renewal attempt %d/3 HTTP %s (%s); waiting 15s...", attempt + 1, response.status_code, last_err_msg)
                            time.sleep(15)

                raise Exception(f"Token renewal failed after 3 attempts: {last_err_msg}") from None

            elif self.app_id and self.app_secret:
                from dhanhq import DhanLogin
                dhan_login = DhanLogin(self.client_id)
                logger.warning("OAuth flow requires manual browser login. Use PIN+TOTP for automation.")
                consent_id = dhan_login.generate_login_session(self.app_id, self.app_secret)
                raise Exception(
                    "OAuth flow: Complete browser login and provide token_id manually. "
                    f"Consent ID: {consent_id}"
                )
            else:
                raise Exception(
                    "No credentials configured. Set DHAN_PIN and DHAN_TOTP "
                    "environment variables for automated token renewal."
                )

        except ImportError as e:
            raise Exception(f"Required package not installed: {e}. Run: pip install requests pyotp")

    def get_dhan_context(self):
        """Return a DhanContext object for use with dhanhq classes."""
        from dhanhq import DhanContext
        token = self.get_token()
        return DhanContext(self.client_id, token)


def load_env_file(env_path: str = None, *, exclude=()):
    """Read .env values and load keys outside exclude into the environment."""
    if env_path is None:
        env_path = os.path.join(os.path.dirname(__file__), ".env")

    if not os.path.exists(env_path):
        return {}

    values = {}
    with open(env_path, 'r') as f:
        for line in f:
            line = line.strip()
            if line and not line.startswith('#') and '=' in line:
                key, value = line.split('=', 1)
                values[key.strip()] = value.strip().strip('"').strip("'")
    for key, value in values.items():
        if key not in exclude:
            os.environ[key] = value
    return values
