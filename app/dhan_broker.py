"""
Dhan Broker Integration
Handles authentication (with auto-renewal for 24h tokens),
order placement, position management, and market data.
"""

import os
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


def _durability_marker_path() -> str:
    """Path to the fail-closed pre-mint durability marker alongside TOKEN_STATE_FILE.

    Rollback caveat: the unchanged deployed rollback app/dhan_broker.py does NOT
    read or interpret this `.unverified` marker and would load an unverified
    TOKEN_STATE_FILE if present. Therefore, full automatic rollback is NOT safe
    in a failure scenario that leaves `.unverified` on disk; operators MUST stop
    all processes (quiescent rollback) and manually recover/verify the token
    cache (or remove both `.unverified` and TOKEN_STATE_FILE) before rollback.
    """
    return TOKEN_STATE_FILE + ".unverified"


def _durability_marker_exists() -> bool:
    """Return True iff the fail-closed durability marker exists on disk."""
    return os.path.lexists(_durability_marker_path()) is True


def _now_matching(reference: datetime) -> datetime:
    """Return current time matching the timezone awareness of reference."""
    if reference is not None and reference.tzinfo is not None:
        return datetime.now(reference.tzinfo)
    return datetime.now()


class CachedTokenUnavailable(RuntimeError):
    """A read-only connection requires an unexpired cached token."""


class TokenDurabilityUnverified(CachedTokenUnavailable):
    """Token cache durability is unverified (marker present or fsync/cleanup failed)."""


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
        self._durability_unverified = False
        self._forced_renewal_required = False

        # Try to load cached token
        self._load_state()

    @property
    def allow_renewal(self):
        return self._policy.renew_token

    def _load_state(self):
        """Load cached token if still valid and no fail-closed durability marker exists."""
        self.access_token = None
        self.token_expiry = None
        if _durability_marker_exists():
            self._durability_unverified = True
            logger.warning("Token durability marker present on disk; rejecting cached token.")
            return
        if os.path.exists(TOKEN_STATE_FILE):
            try:
                with open(TOKEN_STATE_FILE, 'r') as f:
                    state = json.load(f)
                if not isinstance(state, dict):
                    return
                # Support both camelCase (Dhan API) and snake_case (our format)
                token = state.get("access_token") or state.get("accessToken")
                expiry_raw = state.get("expiry")
                if not isinstance(token, str) or not token or not isinstance(expiry_raw, str):
                    return
                expiry = datetime.fromisoformat(expiry_raw)
                renewal_margin = timedelta(hours=1) if self.allow_renewal else timedelta()
                if _now_matching(expiry) >= expiry - renewal_margin:
                    logger.info("Cached token is too close to expiry for this connection.")
                    return
                self.access_token = token
                self.token_expiry = (
                    expiry.astimezone().replace(tzinfo=None) if expiry.tzinfo is not None else expiry
                )
            except (json.JSONDecodeError, ValueError, KeyError, TypeError, AttributeError):
                self.access_token = None
                self.token_expiry = None

    def _write_durability_marker(self):
        """Durably persist a fail-closed marker before invalidating/minting a token.

        If any subsequent step (invalidation, mint, save, post-replace dir-fsync,
        or marker cleanup) fails or crashes, the durable marker forces any fresh
        manager (including READ_ONLY) to reject the cache until an explicit
        renew_token() completes end-to-end.
        """
        self._require_renewal()
        self.access_token = None
        self.token_expiry = None
        self._durability_unverified = True
        marker_path = _durability_marker_path()
        directory = os.path.dirname(os.path.abspath(TOKEN_STATE_FILE))
        fd = os.open(marker_path, os.O_CREAT | os.O_WRONLY | os.O_TRUNC, 0o600)
        try:
            os.write(fd, b'{"status":"unverified"}\n')
            os.fsync(fd)
        finally:
            os.close(fd)
        if os.name != "nt":
            os.chmod(marker_path, 0o600)
        _fsync_dir(directory)

    def _clear_durability_marker(self):
        """Remove the durability marker and fsync its directory after token durability is confirmed."""
        self._require_renewal()
        marker_path = _durability_marker_path()
        directory = os.path.dirname(os.path.abspath(TOKEN_STATE_FILE))
        try:
            removed = False
            try:
                os.unlink(marker_path)
                removed = True
            except FileNotFoundError:
                removed = False
            if removed:
                _fsync_dir(directory)
        except OSError as exc:
            self.access_token = None
            self.token_expiry = None
            self._durability_unverified = True
            logger.warning(
                f"Token saved on disk but durability marker cleanup failed ({type(exc).__name__}); "
                "durability unverified."
            )
            raise TokenDurabilityUnverified(
                f"Token saved on disk but durability marker cleanup failed ({type(exc).__name__}); "
                "durability unverified."
            ) from exc
        self._durability_unverified = False

    def _invalidate_state(self):
        """Fail-closed pre-mint invalidation: clear memory and durably remove any cached token."""
        self._require_renewal()
        self.access_token = None
        self.token_expiry = None
        removed = False
        try:
            os.unlink(TOKEN_STATE_FILE)
            removed = True
        except FileNotFoundError:
            removed = False
        if removed:
            directory = os.path.dirname(os.path.abspath(TOKEN_STATE_FILE))
            _fsync_dir(directory)

    def _save_state(self, *, replacement=None):
        """Durably persist token state to disk with fsync + atomic replace."""
        self._require_renewal()
        access_token, expiry = replacement if replacement is not None else (self.access_token, self.token_expiry)
        state = {
            "access_token": access_token,
            "expiry": expiry.isoformat() if expiry else None,
        }
        directory = os.path.dirname(os.path.abspath(TOKEN_STATE_FILE))
        temporary_path = None
        real_fd = False
        try:
            with tempfile.NamedTemporaryFile(mode="w", dir=directory, delete=False) as f:
                temporary_path = f.name
                json.dump(state, f, indent=2)
                f.flush()
                fd = f.fileno()
                real_fd = isinstance(fd, int)
                if real_fd:
                    os.fsync(fd)
                    if os.name != "nt":
                        os.chmod(temporary_path, 0o600)
            os.replace(temporary_path, TOKEN_STATE_FILE)
        finally:
            if temporary_path and os.path.exists(temporary_path):
                os.unlink(temporary_path)

        if real_fd:
            try:
                _fsync_dir(directory)
            except OSError as exc:
                # Token file was fsync'd and atomically replaced on disk, but directory
                # fsync failed; clear in-memory state and latch fail-closed so subsequent
                # get_token() calls cannot return an unverified token from memory or disk.
                self.access_token = None
                self.token_expiry = None
                self._durability_unverified = True
                logger.warning(
                    f"Token replaced on disk but directory fsync failed ({type(exc).__name__}); "
                    "durability unverified."
                )
                raise TokenDurabilityUnverified(
                    f"Token replaced on disk but directory fsync failed ({type(exc).__name__}); "
                    "durability unverified."
                ) from exc
        if not _durability_marker_exists():
            self._durability_unverified = False

    def get_token(self) -> str:
        """
        Get a valid access token. Renew when required and permitted.
        Returns the token string.
        """
        if self._durability_unverified:
            self.access_token = None
            self.token_expiry = None
            raise TokenDurabilityUnverified(
                "Cached token durability is unverified; explicit renewal is required."
            )
        if self._forced_renewal_required:
            self.access_token = None
            self.token_expiry = None
            raise CachedTokenUnavailable(
                "Forced token renewal was blocked by lock contention; explicit renew_token() is required."
            )
        if self.access_token and self.token_expiry and _now_matching(self.token_expiry) < self.token_expiry:
            if _durability_marker_exists():
                self.access_token = None
                self.token_expiry = None
                self._durability_unverified = True
                raise TokenDurabilityUnverified(
                    "Cached token durability is unverified; explicit renewal is required."
                )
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
        # Use a distinct `.flock` path (never `.lock`) so the stable-inode lock file
        # never wedges a rollback to older versions that acquire `.lock` via O_EXCL.
        # Quiescent cutover / mixed-version hazard: older releases lock `.lock` while
        # this release locks `.flock`, so mixed-version processes do NOT mutually
        # exclude each other. Stop all old processes before starting new ones (and
        # vice versa on rollback).
        lock_file = TOKEN_STATE_FILE + ".flock"
        # Stable-inode flock: kernel releases ownership automatically on close or SIGKILL.
        fd = os.open(lock_file, os.O_CREAT | os.O_RDWR, 0o600)
        try:
            try:
                _flock_exclusive(fd, nonblocking=True)
            except BlockingIOError:
                os.close(fd)
                fd = None
                if force:
                    self.access_token = None
                    self.token_expiry = None
                    self._forced_renewal_required = True
                    raise CachedTokenUnavailable(
                        "Token renewal is locked; forced renewal cannot reuse a cached token."
                    )
                time.sleep(3)
                self._load_state()
                if self._durability_unverified:
                    raise TokenDurabilityUnverified(
                        "Cached token durability is unverified; explicit renewal is required."
                    )
                if self.access_token:
                    return self.access_token
                raise CachedTokenUnavailable("Token renewal is locked and no usable cached token is available.")

            if not force:
                self._load_state()
                if self._durability_unverified:
                    raise TokenDurabilityUnverified(
                        "Cached token durability is unverified; explicit renewal is required."
                    )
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
                # Durable fail-closed pre-mint protocol:
                # 1. Write & fsync `.unverified` marker + dir-fsync BEFORE any invalidation or network call.
                # 2. Durably invalidate any previously cached token before contacting Dhan.
                # 3. Mint new token, atomically persist & fsync new cache + dir-fsync.
                # 4. Remove `.unverified` marker + dir-fsync ONLY after token durability is confirmed.
                self._write_durability_marker()
                self._invalidate_state()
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
                        # Never log or raise str(exc): requests exceptions can embed the full URL with PIN/TOTP/clientId.
                        last_err_msg = type(exc).__name__
                        if attempt < 2:
                            logger.warning("Token renewal attempt %d/3 request error (%s); waiting 15s...", attempt + 1, last_err_msg)
                            time.sleep(15)
                        continue

                    try:
                        token_data = response.json()
                    except ValueError:
                        # Never log response.text: proxy/error bodies may echo credentials or sensitive tokens.
                        last_err_msg = f"HTTP {response.status_code} non-JSON response"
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
                            # Retain legacy naive-local persisted expiry format for rollback interoperability
                            # with unchanged deployed dhan_broker.py:73 and survivor_engine.py:2694.
                            expiry = datetime.now() + timedelta(hours=23)
                            self._save_state(replacement=(access_token, expiry))
                            self._clear_durability_marker()
                            self._forced_renewal_required = False
                            self.access_token, self.token_expiry = access_token, expiry
                            logger.info(f"Token renewed successfully. Expires: {self.token_expiry}")
                            return self.access_token
                        else:
                            # Never log unsanitized JSON message or full response dict.
                            last_err_msg = f"HTTP {response.status_code} missing access token"
                            if attempt < 2:
                                logger.warning("Token renewal attempt %d/3 %s; waiting 15s...", attempt + 1, last_err_msg)
                                time.sleep(15)
                    else:
                        # Never log unsanitized JSON message or full response dict.
                        last_err_msg = f"HTTP {response.status_code}"
                        if attempt < 2:
                            logger.warning("Token renewal attempt %d/3 %s; waiting 15s...", attempt + 1, last_err_msg)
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
