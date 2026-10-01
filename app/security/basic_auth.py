"""
Enterprise Session Authentication & Security Layer for LiveKit Dashboard.
Provides:
- Server-side session cookie management (HttpOnly, SameSite, Secure)
- Server-side IP rate limiting against brute-force / password guessing
- Constant-time credential verification against ADMIN_USERNAME & ADMIN_PASSWORD
- Backward-compatible HTTP Basic Auth support for API clients
- Route protection dependencies and middleware
"""

import base64
import logging
import os
import secrets
import time
import sqlite3
from typing import Dict, List, Optional, Tuple

from fastapi import HTTPException, Request, status
from fastapi.security import HTTPBasic, HTTPBasicCredentials

logger = logging.getLogger(__name__)

# Basic auth scheme with auto_error=False so it doesn't hijack browser with 401 popup
security = HTTPBasic(auto_error=False)

RATE_LIMIT_MAX_ATTEMPTS = 5
RATE_LIMIT_WINDOW_SECONDS = 300  # 5 minutes
SESSION_MAX_AGE_SECONDS = 86400  # 24 hours


class PersistentLoginLockout:
    """Persistent SQLite-backed rate limiter for failed login attempts.
    Survives container restarts, worker recycles, and crashes with WAL mode concurrency safety.
    """
    def __init__(self, db_path: Optional[str] = None):
        self.db_path = db_path or self._resolve_db_path()
        self._init_db()

    @staticmethod
    def _resolve_db_path() -> str:
        env_path = os.getenv("LOGIN_LOCKOUT_DB_PATH")
        if env_path:
            return env_path
        if os.path.exists("/app") and os.access("/app", os.W_OK):
            return "/app/login_lockout.db"
        if os.path.exists("/home/appuser") and os.access("/home/appuser", os.W_OK):
            return "/home/appuser/login_lockout.db"
        return os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "..", "login_lockout.db"))

    def _init_db(self) -> None:
        try:
            db_dir = os.path.dirname(os.path.abspath(self.db_path))
            if db_dir and not os.path.exists(db_dir):
                os.makedirs(db_dir, exist_ok=True)
            with sqlite3.connect(self.db_path, timeout=5.0, isolation_level=None) as conn:
                conn.execute("PRAGMA journal_mode = WAL;")
                conn.execute("PRAGMA synchronous = NORMAL;")
                conn.execute("PRAGMA busy_timeout = 5000;")
                conn.execute("""
                    CREATE TABLE IF NOT EXISTS failed_login_attempts (
                        id INTEGER PRIMARY KEY AUTOINCREMENT,
                        ip TEXT NOT NULL,
                        timestamp REAL NOT NULL
                    );
                """)
                conn.execute("""
                    CREATE INDEX IF NOT EXISTS idx_failed_logins_ip_ts 
                    ON failed_login_attempts (ip, timestamp);
                """)
        except Exception as e:
            logger.error(f"Failed to initialize persistent login lockout SQLite store: {e}")

    def check_rate_limit(self, client_ip: str) -> Tuple[bool, int]:
        now = time.time()
        cutoff = now - RATE_LIMIT_WINDOW_SECONDS
        try:
            with sqlite3.connect(self.db_path, timeout=5.0, isolation_level=None) as conn:
                conn.execute("PRAGMA busy_timeout = 5000;")
                conn.execute("DELETE FROM failed_login_attempts WHERE timestamp <= ?", (now - 2 * RATE_LIMIT_WINDOW_SECONDS,))
                cur = conn.execute(
                    "SELECT timestamp FROM failed_login_attempts WHERE ip = ? AND timestamp > ? ORDER BY timestamp ASC",
                    (client_ip, cutoff)
                )
                rows = cur.fetchall()
                attempts_count = len(rows)
                if attempts_count >= RATE_LIMIT_MAX_ATTEMPTS:
                    oldest_active = rows[0][0]
                    seconds_remaining = max(1, int(RATE_LIMIT_WINDOW_SECONDS - (now - oldest_active)))
                    return False, seconds_remaining
                return True, 0
        except Exception as e:
            logger.error(f"Error checking persistent rate limit for {client_ip}: {e}")
            return True, 0

    def record_failed_attempt(self, client_ip: str) -> None:
        now = time.time()
        try:
            with sqlite3.connect(self.db_path, timeout=5.0, isolation_level=None) as conn:
                conn.execute("PRAGMA busy_timeout = 5000;")
                conn.execute(
                    "INSERT INTO failed_login_attempts (ip, timestamp) VALUES (?, ?)",
                    (client_ip, now)
                )
                cur = conn.execute(
                    "SELECT COUNT(*) FROM failed_login_attempts WHERE ip = ? AND timestamp > ?",
                    (client_ip, now - RATE_LIMIT_WINDOW_SECONDS)
                )
                count = cur.fetchone()[0]
                logger.warning("Failed login attempt from IP %s (count: %d/%d, persistent)", client_ip, count, RATE_LIMIT_MAX_ATTEMPTS)
        except Exception as e:
            logger.error(f"Error recording failed login attempt for {client_ip}: {e}")

    def reset_rate_limit(self, client_ip: str) -> None:
        try:
            with sqlite3.connect(self.db_path, timeout=5.0, isolation_level=None) as conn:
                conn.execute("PRAGMA busy_timeout = 5000;")
                conn.execute("DELETE FROM failed_login_attempts WHERE ip = ?", (client_ip,))
        except Exception as e:
            logger.error(f"Error resetting persistent rate limit for {client_ip}: {e}")

    def get_active_attempts(self, client_ip: str) -> List[float]:
        now = time.time()
        cutoff = now - RATE_LIMIT_WINDOW_SECONDS
        try:
            with sqlite3.connect(self.db_path, timeout=5.0, isolation_level=None) as conn:
                cur = conn.execute(
                    "SELECT timestamp FROM failed_login_attempts WHERE ip = ? AND timestamp > ? ORDER BY timestamp ASC",
                    (client_ip, cutoff)
                )
                return [row[0] for row in cur.fetchall()]
        except Exception:
            return []

    def clear_all(self) -> None:
        try:
            with sqlite3.connect(self.db_path, timeout=5.0, isolation_level=None) as conn:
                conn.execute("PRAGMA busy_timeout = 5000;")
                conn.execute("DELETE FROM failed_login_attempts")
        except Exception as e:
            logger.error(f"Error clearing persistent rate limit: {e}")


lockout_store = PersistentLoginLockout()


class FailedLoginAttemptsProxy(dict):
    """Backward-compatible proxy mapping mimicking the original in-memory dictionary
    while backed by SQLite persistent storage.
    """
    def clear(self):
        super().clear()
        lockout_store.clear_all()

    def get(self, key, default=None):
        res = lockout_store.get_active_attempts(str(key))
        return res if res else default

    def __getitem__(self, key):
        return lockout_store.get_active_attempts(str(key))

    def __setitem__(self, key, value):
        super().__setitem__(key, value)

    def pop(self, key, default=None):
        lockout_store.reset_rate_limit(str(key))
        return super().pop(key, default)


_FAILED_LOGIN_ATTEMPTS = FailedLoginAttemptsProxy()


def get_client_ip(request: Request) -> str:
    """Extract real client IP considering forward headers."""
    forwarded = request.headers.get("x-forwarded-for")
    if forwarded:
        return forwarded.split(",")[0].strip()
    real_ip = request.headers.get("x-real-ip")
    if real_ip:
        return real_ip.strip()
    return request.client.host if request.client else "unknown"


def check_rate_limit(client_ip: str) -> Tuple[bool, int]:
    """
    Checks if client IP has exceeded failed login attempts using persistent SQLite store.
    Returns (is_allowed, seconds_until_unlock).
    """
    return lockout_store.check_rate_limit(client_ip)


def record_failed_attempt(client_ip: str) -> None:
    """Records a failed authentication attempt persistently."""
    lockout_store.record_failed_attempt(client_ip)


def reset_rate_limit(client_ip: str) -> None:
    """Clears failed login attempts for an IP persistently upon successful authentication."""
    lockout_store.reset_rate_limit(client_ip)


def verify_username_password(username: str, password: str) -> bool:
    """
    Verify username and password against environment variables
    using constant-time comparison to prevent timing attacks.
    """
    correct_username = os.environ.get("ADMIN_USERNAME", "admin")
    correct_password = os.environ.get("ADMIN_PASSWORD", "changeme")

    username_correct = secrets.compare_digest(
        username.strip().encode("utf8"),
        correct_username.strip().encode("utf8"),
    )
    password_correct = secrets.compare_digest(
        password.encode("utf8"),
        correct_password.encode("utf8"),
    )

    return username_correct and password_correct


def verify_credentials(credentials: Optional[HTTPBasicCredentials]) -> bool:
    """Verify HTTPBasicCredentials for API backward compatibility."""
    if not credentials:
        return False
    return verify_username_password(credentials.username, credentials.password)


def is_authenticated(request: Request) -> bool:
    """Checks whether the request has an active, valid session."""
    if "session" not in request.scope:
        return False
    session = request.scope.get("session")
    if not session or not isinstance(session, dict):
        return False

    auth_val = session.get("authenticated")
    if not auth_val:
        return False

    # Check session expiration
    auth_time = session.get("authenticated_at", 0)
    if time.time() - auth_time > SESSION_MAX_AGE_SECONDS:
        session.clear()
        return False

    return True


def login_user(request: Request, username: str) -> None:
    """Establishes an authenticated session."""
    if "session" in request.scope:
        session = request.scope["session"]
        session["authenticated"] = True
        session["user"] = username
        session["authenticated_at"] = time.time()


def logout_user(request: Request) -> None:
    """Destroys the current authenticated session."""
    if "session" in request.scope:
        request.scope["session"].clear()


def get_current_user(request: Request) -> Optional[str]:
    """Get currently authenticated username from session or Authorization header."""
    # 1. Check session
    if "session" in request.scope and is_authenticated(request):
        return request.scope["session"].get("user", "admin")

    # 2. Check Authorization header
    auth_header = request.headers.get("Authorization", "")
    if auth_header.startswith("Basic "):
        try:
            encoded = auth_header.replace("Basic ", "").strip()
            decoded = base64.b64decode(encoded).decode("utf-8")
            username, pwd = decoded.split(":", 1)
            if verify_username_password(username, pwd):
                return username
        except Exception:
            pass

    return None


async def requires_admin(request: Request) -> str:
    """
    Dependency that enforces admin authentication.
    Accepts valid session cookie or valid HTTP Basic auth.
    """
    user = get_current_user(request)
    if user:
        return user

    accept_header = request.headers.get("Accept", "").lower()
    if "text/html" in accept_header and request.method == "GET":
        next_path = request.url.path
        raise HTTPException(
            status_code=status.HTTP_307_TEMPORARY_REDIRECT,
            headers={"Location": f"/login?next={next_path}"},
        )

    raise HTTPException(
        status_code=status.HTTP_401_UNAUTHORIZED,
        detail="Authentication required",
        headers={"WWW-Authenticate": "Basic"},
    )
