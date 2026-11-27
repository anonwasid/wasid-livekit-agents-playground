"""Isolated Multi-Key Gemini Transcription Pool (Redis-backed with In-Memory Fallback).

Discovers dedicated `GEMINI_TRANSCRIBE_*` API keys first, falling back to
`GEMINI_API_KEY*` variables only when no dedicated keys are configured.
Never reads `GOOGLE_API_KEY` to avoid `google-genai` precedence warnings, and
strictly isolates Redis state under the `wasid:tx_pool:` prefix.
"""

from __future__ import annotations

import logging
import os
import re
import string
import threading
import time
import uuid
from dataclasses import dataclass
from typing import Any, Dict, Iterable, List, Optional, Set, Tuple

logger = logging.getLogger("wasid.services.tx_key_pool")

TX_POOL_PREFIX = "wasid:tx_pool:"
DEFAULT_MAX_ACTIVE_TX_PER_SLOT = 2
LEASE_TTL_SECONDS = 600.0
DEFAULT_COOLDOWN_429_SECONDS = 25.0
DEFAULT_COOLDOWN_RPD_SECONDS = 86400.0
DEFAULT_COOLDOWN_TRANSIENT_SECONDS = 5.0


@dataclass(frozen=True)
class TxKeySlot:
    """Single Gemini API key slot without leaking secret material in repr/logs."""

    slot_id: str
    api_key: str
    source_env: str
    index: int

    def __repr__(self) -> str:
        return f"TxKeySlot(slot_id={self.slot_id!r}, source_env={self.source_env!r}, index={self.index})"

    __str__ = __repr__


@dataclass(frozen=True)
class TxLease:
    """Active lease token binding a request to one `(slot_id, model)`."""

    lease_id: str
    slot_id: str
    api_key: str
    model: str
    acquired_at: float

    def __repr__(self) -> str:
        return f"TxLease(lease_id={self.lease_id!r}, slot_id={self.slot_id!r}, model={self.model!r})"

    __str__ = __repr__


def _split_key_list(raw: str) -> List[str]:
    if not raw:
        return []
    parts = re.split(r"[,;\s]+", raw.strip())
    return [p.strip().strip("\"'") for p in parts if p and p.strip().strip("\"'")]


def discover_transcription_keys() -> List[Tuple[str, str]]:
    """Discover and deduplicate Gemini API keys for transcription without touching GOOGLE_API_KEY."""
    dedicated: List[Tuple[str, str]] = []
    seen: Set[str] = set()

    def _add(val: str, src: str, target: List[Tuple[str, str]]) -> None:
        cleaned = (val or "").strip().strip("\"'")
        if cleaned and cleaned not in seen:
            seen.add(cleaned)
            target.append((cleaned, src))

    # 1. Dedicated GEMINI_TRANSCRIBE_* keys
    list_raw = os.getenv("GEMINI_TRANSCRIBE_API_KEYS", "")
    for item in _split_key_list(list_raw):
        _add(item, "GEMINI_TRANSCRIBE_API_KEYS", dedicated)

    dedicated_names = (
        [f"GEMINI_TRANSCRIBE_API_KEY_{i:02d}" for i in range(1, 21)]
        + [f"GEMINI_TRANSCRIBE_API_KEY_{i}" for i in range(1, 21)]
        + [f"GEMINI_TRANSCRIBE_API_KEY_{c}" for c in string.ascii_uppercase]
        + ["GEMINI_TRANSCRIBE_API_KEY"]
    )
    for name in dedicated_names:
        val = os.getenv(name, "")
        if val:
            _add(val, name, dedicated)

    if dedicated:
        return dedicated

    # 2. Fallback to GEMINI_API_KEY* when no dedicated transcription keys exist
    fallback: List[Tuple[str, str]] = []
    for item in _split_key_list(os.getenv("GEMINI_API_KEYS", "")):
        _add(item, "GEMINI_API_KEYS", fallback)

    fallback_names = (
        [f"GEMINI_API_KEY_{i:02d}" for i in range(1, 21)]
        + [f"GEMINI_API_KEY_{i}" for i in range(1, 21)]
        + [f"GEMINI_API_KEY_{c}" for c in string.ascii_uppercase]
        + ["GEMINI_API_KEY"]
    )
    for name in fallback_names:
        val = os.getenv(name, "")
        if val:
            _add(val, name, fallback)

    return fallback


def classify_gemini_error(exc: Any = None, status_code: Optional[int] = None, message: str = "") -> Tuple[str, Optional[float]]:
    """Classify Gemini error into ('unhealthy' | 'cooldown' | 'transient' | 'ok', duration_seconds)."""
    code = status_code
    if code is None and exc is not None:
        code = getattr(exc, "code", getattr(exc, "status_code", None))
        try:
            code = int(code) if code is not None else None
        except (TypeError, ValueError):
            code = None

    msg = f"{message or ''} {str(exc) if exc is not None else ''}".lower()

    # Permanent key errors -> global unhealthy
    if code in (401, 403) or any(
        tok in msg for tok in ("api_key_invalid", "api key not valid", "permission_denied", "api key expired")
    ):
        return ("unhealthy", None)

    # Rate limits & quota exhaustion
    is_rate = (
        code == 429
        or "resource_exhausted" in msg
        or "quota" in msg
        or "rate limit" in msg
        or "too many requests" in msg
    )
    if is_rate:
        if any(tok in msg for tok in ("per day", "per_day", "perday", "daily", "rpd", "requests per day")):
            return ("cooldown", DEFAULT_COOLDOWN_RPD_SECONDS)
        return ("cooldown", DEFAULT_COOLDOWN_429_SECONDS)

    if code in (500, 502, 503, 504) or any(tok in msg for tok in ("timeout", "timed out", "temporarily unavailable", "connection")):
        return ("transient", DEFAULT_COOLDOWN_TRANSIENT_SECONDS)

    return ("transient", DEFAULT_COOLDOWN_TRANSIENT_SECONDS)


class TxKeyPool:
    """Thread-safe / async-safe lease pool for Gemini transcription keys."""

    def __init__(self, redis_url: Optional[str] = None, max_active_per_slot: Optional[int] = None) -> None:
        self._lock = threading.RLock()
        self._explicit_redis_url = redis_url
        self._explicit_max_active = max_active_per_slot
        self._slots: List[TxKeySlot] = []
        self._slot_map: Dict[str, TxKeySlot] = {}
        self._redis_client: Any = None
        self._redis_failed_until: float = 0.0

        # In-memory fallback structures
        self._mem_leases: Dict[str, Dict[str, float]] = {}  # slot_id -> {lease_id: expires_at}
        self._mem_cooldowns: Dict[Tuple[str, str], float] = {}  # (slot_id, model) -> expires_at
        self._mem_unhealthy: Set[str] = set()
        self._rr_cursor: Dict[str, int] = {}

        self.reload_from_env()

    @property
    def max_active_per_slot(self) -> int:
        if self._explicit_max_active is not None:
            return max(1, int(self._explicit_max_active))
        raw = os.getenv("MAX_ACTIVE_TX_PER_SLOT", os.getenv("TX_MAX_ACTIVE_PER_SLOT", str(DEFAULT_MAX_ACTIVE_TX_PER_SLOT)))
        try:
            return max(1, int(raw))
        except (TypeError, ValueError):
            return DEFAULT_MAX_ACTIVE_TX_PER_SLOT

    @property
    def slots(self) -> List[TxKeySlot]:
        with self._lock:
            return list(self._slots)

    def reload_from_env(self) -> None:
        """Reload discovered keys and reset transient in-memory state."""
        with self._lock:
            pairs = discover_transcription_keys()
            self._slots = [
                TxKeySlot(slot_id=f"TxSlot-{idx:02d}", api_key=key, source_env=src, index=idx - 1)
                for idx, (key, src) in enumerate(pairs, start=1)
            ]
            self._slot_map = {s.slot_id: s for s in self._slots}
            self._mem_leases = {s.slot_id: {} for s in self._slots}
            self._mem_cooldowns.clear()
            self._mem_unhealthy.clear()
            self._rr_cursor.clear()
            self._redis_client = None
            self._redis_failed_until = 0.0

    def _get_redis(self) -> Any:
        now = time.time()
        if now < self._redis_failed_until:
            return None
        url = self._explicit_redis_url
        if url is None:
            url = (os.getenv("TX_POOL_REDIS_URL") or os.getenv("REDIS_URL") or "").strip()
        if not url:
            return None
        if self._redis_client is not None:
            return self._redis_client
        try:
            import redis  # type: ignore

            client = redis.Redis.from_url(
                url,
                decode_responses=True,
                socket_timeout=1.5,
                socket_connect_timeout=1.5,
            )
            client.ping()
            self._redis_client = client
            return client
        except Exception as e:
            logger.debug("TxKeyPool Redis unavailable (%s); falling back to in-memory pool", e)
            self._redis_client = None
            self._redis_failed_until = now + 30.0
            return None

    def _redis_active_count(self, r: Any, slot_id: str, now: float) -> int:
        key = f"{TX_POOL_PREFIX}leases:{slot_id}"
        entries = r.hgetall(key) or {}
        expired: List[str] = []
        active = 0
        for lid, exp_str in entries.items():
            try:
                if float(exp_str) <= now:
                    expired.append(lid)
                else:
                    active += 1
            except (TypeError, ValueError):
                expired.append(lid)
        if expired:
            r.hdel(key, *expired)
        return active

    def _mem_prune_slot(self, slot_id: str, now: float) -> int:
        leases = self._mem_leases.setdefault(slot_id, {})
        expired = [lid for lid, exp in leases.items() if exp <= now]
        for lid in expired:
            leases.pop(lid, None)
        return len(leases)

    def acquire(
        self,
        model: str,
        exclude_slots: Optional[Iterable[str]] = None,
        allow_cooldown_fallback: bool = False,
    ) -> Optional[TxLease]:
        """Acquire the least-loaded healthy slot lease for `model` with round-robin tie breaking."""
        excluded = set(exclude_slots or ())
        with self._lock:
            if not self._slots:
                return None

            now = time.time()
            n_slots = len(self._slots)
            cursor = self._rr_cursor.get(model, 0) % n_slots
            cap = self.max_active_per_slot
            r = self._get_redis()

            candidates: List[Tuple[int, int, int, TxKeySlot]] = []
            cooldown_candidates: List[Tuple[float, int, int, TxKeySlot]] = []

            if r is not None:
                try:
                    for s in self._slots:
                        if s.slot_id in excluded:
                            continue
                        if r.exists(f"{TX_POOL_PREFIX}unhealthy:{s.slot_id}"):
                            continue
                        active = self._redis_active_count(r, s.slot_id, now)
                        if active >= cap:
                            continue
                        rr_dist = (s.index - cursor) % n_slots
                        cd_ttl = r.ttl(f"{TX_POOL_PREFIX}cooldown:{s.slot_id}:{model}")
                        if cd_ttl and cd_ttl > 0:
                            cooldown_candidates.append((float(cd_ttl), active, rr_dist, s))
                        else:
                            candidates.append((active, rr_dist, s.index, s))

                    chosen: Optional[TxKeySlot] = None
                    if candidates:
                        candidates.sort(key=lambda item: (item[0], item[1], item[2]))
                        chosen = candidates[0][3]
                    elif allow_cooldown_fallback and cooldown_candidates:
                        cooldown_candidates.sort(key=lambda item: (item[0], item[1], item[2]))
                        chosen = cooldown_candidates[0][3]

                    if chosen is None:
                        return None

                    lease_id = f"txl_{uuid.uuid4().hex[:12]}"
                    expires_at = now + LEASE_TTL_SECONDS
                    lkey = f"{TX_POOL_PREFIX}leases:{chosen.slot_id}"
                    r.hset(lkey, lease_id, str(expires_at))
                    r.expire(lkey, int(LEASE_TTL_SECONDS) + 60)
                    next_cursor = (chosen.index + 1) % n_slots
                    self._rr_cursor[model] = next_cursor
                    r.set(f"{TX_POOL_PREFIX}rr_cursor:{model}", str(next_cursor), ex=86400)
                    return TxLease(
                        lease_id=lease_id,
                        slot_id=chosen.slot_id,
                        api_key=chosen.api_key,
                        model=model,
                        acquired_at=now,
                    )
                except Exception as e:
                    logger.debug("TxKeyPool Redis acquire error (%s); failing over to memory", e)
                    self._redis_client = None
                    self._redis_failed_until = now + 30.0

            # In-memory fallback
            candidates.clear()
            cooldown_candidates.clear()
            for s in self._slots:
                if s.slot_id in excluded or s.slot_id in self._mem_unhealthy:
                    continue
                active = self._mem_prune_slot(s.slot_id, now)
                if active >= cap:
                    continue
                rr_dist = (s.index - cursor) % n_slots
                cd_exp = self._mem_cooldowns.get((s.slot_id, model), 0.0)
                if cd_exp > now:
                    cooldown_candidates.append((cd_exp - now, active, rr_dist, s))
                else:
                    self._mem_cooldowns.pop((s.slot_id, model), None)
                    candidates.append((active, rr_dist, s.index, s))

            chosen_mem: Optional[TxKeySlot] = None
            if candidates:
                candidates.sort(key=lambda item: (item[0], item[1], item[2]))
                chosen_mem = candidates[0][3]
            elif allow_cooldown_fallback and cooldown_candidates:
                cooldown_candidates.sort(key=lambda item: (item[0], item[1], item[2]))
                chosen_mem = cooldown_candidates[0][3]

            if chosen_mem is None:
                return None

            lease_id = f"txl_{uuid.uuid4().hex[:12]}"
            self._mem_leases.setdefault(chosen_mem.slot_id, {})[lease_id] = now + LEASE_TTL_SECONDS
            self._rr_cursor[model] = (chosen_mem.index + 1) % n_slots
            return TxLease(
                lease_id=lease_id,
                slot_id=chosen_mem.slot_id,
                api_key=chosen_mem.api_key,
                model=model,
                acquired_at=now,
            )

    def release(self, lease: Optional[TxLease]) -> None:
        if lease is None:
            return
        with self._lock:
            self._mem_leases.get(lease.slot_id, {}).pop(lease.lease_id, None)
            r = self._get_redis()
            if r is not None:
                try:
                    r.hdel(f"{TX_POOL_PREFIX}leases:{lease.slot_id}", lease.lease_id)
                except Exception:
                    pass

    def mark_cooldown(self, slot_id: str, model: str, seconds: float) -> None:
        if seconds <= 0:
            return
        with self._lock:
            now = time.time()
            self._mem_cooldowns[(slot_id, model)] = now + seconds
            r = self._get_redis()
            if r is not None:
                try:
                    r.setex(f"{TX_POOL_PREFIX}cooldown:{slot_id}:{model}", max(1, int(round(seconds))), "1")
                except Exception:
                    pass

    def mark_unhealthy(self, slot_id: str, reason: str = "") -> None:
        logger.warning("Marking transcription key slot %s globally unhealthy for 3600s (%s)", slot_id, reason[:120])
        with self._lock:
            self._mem_unhealthy.add(slot_id)
            r = self._get_redis()
            if r is not None:
                try:
                    r.set(f"{TX_POOL_PREFIX}unhealthy:{slot_id}", reason[:120] or "1", ex=3600)
                except Exception:
                    pass

    def report_error(
        self,
        lease: Optional[TxLease],
        exc: Any = None,
        status_code: Optional[int] = None,
        message: str = "",
    ) -> str:
        """Apply appropriate cooldown or unhealthy status based on error classification and release lease."""
        kind, duration = classify_gemini_error(exc=exc, status_code=status_code, message=message)
        if lease is not None:
            if kind == "unhealthy":
                self.mark_unhealthy(lease.slot_id, reason=f"status={status_code or getattr(exc, 'code', 'auth')}")
            elif duration:
                self.mark_cooldown(lease.slot_id, lease.model, duration)
            self.release(lease)
        return kind

    def get_status(self) -> Dict[str, Any]:
        """Return pool telemetry with zero secret values."""
        with self._lock:
            now = time.time()
            r = self._get_redis()
            backend = "redis" if r is not None else "memory"
            slots_info = []
            for s in self._slots:
                active = self._mem_prune_slot(s.slot_id, now)
                unhealthy = s.slot_id in self._mem_unhealthy
                if r is not None:
                    try:
                        active = self._redis_active_count(r, s.slot_id, now)
                        unhealthy = bool(r.exists(f"{TX_POOL_PREFIX}unhealthy:{s.slot_id}"))
                    except Exception:
                        backend = "memory"
                slots_info.append(
                    {
                        "slot_id": s.slot_id,
                        "source_env": s.source_env,
                        "active_leases": active,
                        "max_active": self.max_active_per_slot,
                        "unhealthy": unhealthy,
                    }
                )
            return {
                "backend": backend,
                "prefix": TX_POOL_PREFIX,
                "slot_count": len(self._slots),
                "max_active_per_slot": self.max_active_per_slot,
                "slots": slots_info,
            }


tx_key_pool = TxKeyPool()
