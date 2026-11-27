"""Durable Redis Post-Call Transcription Queue with Dynamic Concurrency & DLQ.

Uses Redis lists strictly under the `wasid:tx_queue:` namespace:
  - `wasid:tx_queue:pending`
  - `wasid:tx_queue:processing`
  - `wasid:tx_dlq`

Automatically falls back to an in-process `asyncio.Queue` when Redis is unset or
unreachable (e.g., local unit tests). Concurrency scales dynamically with the
number of discovered Gemini keys in `tx_key_pool`.
"""

from __future__ import annotations

import asyncio
import json
import logging
import os
import time
from typing import Any, Dict, List, Optional, Tuple

from app.services.db import telephony_db
from app.services.transcribe_gemini import _redact_sensitive, gemini_transcribe
from app.services.tx_key_pool import TxKeyPool, tx_key_pool

logger = logging.getLogger("wasid.services.tx_queue")

TX_QUEUE_PENDING_KEY = "wasid:tx_queue:pending"
TX_QUEUE_PROCESSING_KEY = "wasid:tx_queue:processing"
TX_QUEUE_DLQ_KEY = "wasid:tx_dlq"

RETRY_BACKOFF_SECONDS: Tuple[float, ...] = (5.0, 15.0, 45.0)
DEFAULT_MAX_ATTEMPTS = 3


def resolve_worker_concurrency(key_pool: Optional[TxKeyPool] = None) -> int:
    """Resolve transcription worker concurrency from MAX_CONCURRENT_TRANSCRIPTIONS.

    - Unset / `"auto"` / `"0"`: `min(16, max(2, len(pool.slots) * 2))` (7 keys -> 14 workers)
    - Positive integer: explicit override honored (`max(1, int(raw))`)
    """
    pool = key_pool or tx_key_pool
    raw = (os.getenv("MAX_CONCURRENT_TRANSCRIPTIONS") or "").strip().lower()
    if raw and raw not in ("auto", "0"):
        try:
            val = int(raw)
            if val > 0:
                return val
        except ValueError:
            pass
    return min(16, max(2, len(pool.slots) * 2))


class TranscriptionQueue:
    """Durable background queue coordinating multi-worker Gemini transcription jobs."""

    def __init__(
        self,
        *,
        redis_url: Optional[str] = None,
        key_pool: Optional[TxKeyPool] = None,
        backoff_seconds: Tuple[float, ...] = RETRY_BACKOFF_SECONDS,
        max_attempts: int = DEFAULT_MAX_ATTEMPTS,
    ) -> None:
        self._explicit_redis_url = redis_url
        self._key_pool = key_pool
        self.backoff_seconds = backoff_seconds
        self.max_attempts = max(1, int(max_attempts))

        self._redis_client: Any = None
        self._redis_failed_until: float = 0.0
        self._mem_queue: Optional[asyncio.Queue[str]] = None
        self._wake_event: Optional[asyncio.Event] = None
        self._mem_dlq: List[Dict[str, Any]] = []
        self._workers: List[asyncio.Task] = []
        self._retry_tasks: set[asyncio.Task] = set()
        self._running: bool = False

    def _get_wake_event(self) -> Optional[asyncio.Event]:
        try:
            asyncio.get_running_loop()
        except RuntimeError:
            return None
        if self._wake_event is None:
            self._wake_event = asyncio.Event()
        return self._wake_event

    def _notify_workers(self) -> None:
        ev = self._get_wake_event()
        if ev is not None:
            ev.set()

    @property
    def key_pool(self) -> TxKeyPool:
        return self._key_pool or tx_key_pool

    @property
    def is_running(self) -> bool:
        return self._running

    @property
    def mem_dlq(self) -> List[Dict[str, Any]]:
        return list(self._mem_dlq)

    def _get_mem_queue(self) -> asyncio.Queue[str]:
        if self._mem_queue is None:
            self._mem_queue = asyncio.Queue()
        return self._mem_queue

    def _get_redis(self) -> Any:
        now = time.time()
        if now < self._redis_failed_until:
            return None
        url = self._explicit_redis_url
        if url is None:
            url = (
                os.getenv("TX_QUEUE_REDIS_URL")
                or os.getenv("TX_POOL_REDIS_URL")
                or os.getenv("REDIS_URL")
                or ""
            ).strip()
        if not url:
            return None
        if self._redis_client is not None:
            return self._redis_client
        try:
            import redis  # type: ignore

            client = redis.Redis.from_url(
                url,
                decode_responses=True,
                socket_timeout=2.0,
                socket_connect_timeout=1.5,
            )
            client.ping()
            self._redis_client = client
            return client
        except Exception as e:
            logger.debug("TxQueue Redis unavailable (%s); falling back to asyncio.Queue", e)
            self._redis_client = None
            self._redis_failed_until = now + 30.0
            return None

    def backoff_delay_for_attempt(self, attempt: int) -> float:
        idx = max(0, min(attempt - 1, len(self.backoff_seconds) - 1))
        return float(self.backoff_seconds[idx])

    def _push_pending_payload(self, raw_payload: str) -> None:
        r = self._get_redis()
        if r is not None:
            try:
                r.lpush(TX_QUEUE_PENDING_KEY, raw_payload)
                self._notify_workers()
                return
            except Exception as e:
                logger.warning("Redis lpush failed (%s); queueing in-memory", e)
                self._redis_client = None
                self._redis_failed_until = time.time() + 30.0
        self._get_mem_queue().put_nowait(raw_payload)
        self._notify_workers()

    def _push_dlq_payload(self, item: Dict[str, Any]) -> None:
        raw = json.dumps(item)
        r = self._get_redis()
        if r is not None:
            try:
                r.lpush(TX_QUEUE_DLQ_KEY, raw)
                return
            except Exception as e:
                logger.warning("Redis DLQ push failed (%s); storing in-memory DLQ", e)
                self._redis_client = None
        self._mem_dlq.append(item)

    def _recover_stranded_processing(self) -> int:
        r = self._get_redis()
        if r is None:
            return 0
        moved = 0
        try:
            while r.rpoplpush(TX_QUEUE_PROCESSING_KEY, TX_QUEUE_PENDING_KEY) is not None:
                moved += 1
        except Exception as e:
            logger.debug("Stranded processing recovery skipped: %s", e)
        if moved:
            logger.info("Recovered %d stranded transcription job(s) from processing -> pending", moved)
        return moved

    async def enqueue_transcription(self, recording_id: str, force: bool = False) -> bool:
        """Atomically claim `recording_id` in PostgreSQL and push onto durable queue."""
        claimed = await telephony_db.claim_recording_for_transcription(recording_id, force=force)
        if not claimed:
            logger.debug("Skipping duplicate/already-claimed transcription enqueue for %s", recording_id)
            return False

        payload = json.dumps(
            {
                "recording_id": recording_id,
                "attempt": 1,
                "enqueued_at": time.time(),
            }
        )
        self._push_pending_payload(payload)
        logger.info("Enqueued transcription job for %s (force=%s)", recording_id, force)
        return True

    async def _pop_next_job(self) -> Optional[Tuple[str, bool]]:
        """Return `(raw_payload, from_redis)` or `None` when idle."""
        r = self._get_redis()
        if r is not None:
            try:
                raw = await asyncio.to_thread(r.rpoplpush, TX_QUEUE_PENDING_KEY, TX_QUEUE_PROCESSING_KEY)
                if raw is not None:
                    return (raw, True)
            except Exception as e:
                logger.debug("Redis pop failed (%s); checking memory queue", e)
                self._redis_client = None
                self._redis_failed_until = time.time() + 30.0

        q = self._get_mem_queue()
        if not q.empty():
            return (q.get_nowait(), False)
        return None

    def _ack_processing(self, raw_payload: str, from_redis: bool) -> None:
        if not from_redis:
            try:
                self._get_mem_queue().task_done()
            except ValueError:
                pass
            return
        r = self._get_redis()
        if r is not None:
            try:
                r.lrem(TX_QUEUE_PROCESSING_KEY, 1, raw_payload)
            except Exception as e:
                logger.debug("Failed to ack processing payload from Redis: %s", e)

    async def _schedule_retry(self, payload: Dict[str, Any], delay: float) -> None:
        try:
            if delay > 0:
                await asyncio.sleep(delay)
            if not self._running and delay > 0:
                # Re-push immediately on graceful shutdown so job stays durable in Redis
                self._push_pending_payload(json.dumps(payload))
                return
            self._push_pending_payload(json.dumps(payload))
        except asyncio.CancelledError:
            self._push_pending_payload(json.dumps(payload))

    async def _process_raw_job(self, raw_payload: str, from_redis: bool) -> None:
        try:
            payload = json.loads(raw_payload)
        except Exception:
            logger.error("Discarding malformed transcription queue payload")
            self._ack_processing(raw_payload, from_redis)
            return

        recording_id = str(payload.get("recording_id") or "").strip()
        attempt = int(payload.get("attempt") or 1)
        if not recording_id:
            self._ack_processing(raw_payload, from_redis)
            return

        try:
            await gemini_transcribe.transcribe_recording(
                recording_id,
                already_claimed=True,
                raise_on_error=True,
            )
            self._ack_processing(raw_payload, from_redis)
        except Exception as exc:
            safe_err = _redact_sensitive(str(exc))[:300]
            self._ack_processing(raw_payload, from_redis)

            if attempt < self.max_attempts:
                delay = self.backoff_delay_for_attempt(attempt)
                next_payload = {
                    "recording_id": recording_id,
                    "attempt": attempt + 1,
                    "last_error": safe_err,
                    "enqueued_at": time.time(),
                }
                logger.warning(
                    "Transcription job %s failed (attempt %d/%d); retrying in %.1fs: %s",
                    recording_id,
                    attempt,
                    self.max_attempts,
                    delay,
                    safe_err,
                )
                task = asyncio.create_task(self._schedule_retry(next_payload, delay))
                self._retry_tasks.add(task)
                task.add_done_callback(self._retry_tasks.discard)
            else:
                logger.error(
                    "Transcription job %s exhausted %d attempts -> DLQ: %s",
                    recording_id,
                    self.max_attempts,
                    safe_err,
                )
                await telephony_db.update_recording_transcription(
                    recording_id,
                    "",
                    status="failed",
                    error_message=safe_err,
                )
                self._push_dlq_payload(
                    {
                        "recording_id": recording_id,
                        "attempts": attempt,
                        "error": safe_err,
                        "failed_at": time.time(),
                    }
                )

    async def process_one(self) -> bool:
        """Process a single queued job if available. Returns True if a job ran."""
        popped = await self._pop_next_job()
        if popped is None:
            return False
        raw_payload, from_redis = popped
        await self._process_raw_job(raw_payload, from_redis)
        return True

    async def _worker_loop(self, worker_idx: int) -> None:
        logger.debug("Transcription worker #%d started", worker_idx)
        while self._running:
            try:
                ev = self._get_wake_event()
                if ev is not None:
                    ev.clear()
                worked = await self.process_one()
                if not worked and self._running:
                    if ev is not None:
                        try:
                            await asyncio.wait_for(ev.wait(), timeout=1.0)
                        except asyncio.TimeoutError:
                            pass
                    else:
                        await asyncio.sleep(1.0)
            except asyncio.CancelledError:
                break
            except Exception as e:
                logger.exception("Transcription worker #%d unexpected error: %s", worker_idx, e)
                await asyncio.sleep(1.0)
        logger.debug("Transcription worker #%d stopped", worker_idx)

    async def start(self) -> int:
        """Start scaled worker pool and recover any stranded processing jobs."""
        if self._running:
            return len(self._workers)
        self._running = True
        self._recover_stranded_processing()
        worker_count = resolve_worker_concurrency(self.key_pool)
        self._workers = [
            asyncio.create_task(self._worker_loop(i), name=f"tx-worker-{i}")
            for i in range(worker_count)
        ]
        logger.info(
            "Started TranscriptionQueue with %d worker(s) (%d Gemini key slot(s) configured)",
            worker_count,
            len(self.key_pool.slots),
        )
        return worker_count

    async def stop(self) -> None:
        """Gracefully cancel worker and pending retry tasks."""
        self._running = False
        self._notify_workers()
        tasks = list(self._workers) + list(self._retry_tasks)
        for t in tasks:
            t.cancel()
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)
        self._workers.clear()
        self._retry_tasks.clear()
        self._wake_event = None
        if self._mem_queue is not None and self._mem_queue.empty():
            self._mem_queue = None


tx_queue = TranscriptionQueue()


async def enqueue_transcription(recording_id: str, force: bool = False) -> bool:
    """Convenience helper to atomically claim and enqueue a transcription job."""
    return await tx_queue.enqueue_transcription(recording_id, force=force)
