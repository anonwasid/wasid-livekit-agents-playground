"""Comprehensive Phase 4 unit & integration tests:
- 7-key Redis/memory TxKeyPool discovery, slot cap, cooldowns, 401 quarantine, 3-tier failover
- v1beta VERBATIM_DIARIZED part parsing & SMART mode zero-media signed R2 URI flow
- Dynamic worker concurrency & durable Redis/asyncio queue retries + DLQ + atomic claim
- Tenant-prefixed R2 keys, accurate customer DID resolution, EGRESS_RECORDING_FORMAT toggle
- Split retention (30d audio / 180d transcript) + 410 Gone
- Strict tenant/phone isolation in DB queries + /api/v1/egress/* & /api/v1/transcriptions auth & BOLA
"""

from __future__ import annotations

import asyncio
import json
import types
import uuid
from datetime import datetime, timedelta, timezone
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from fastapi.testclient import TestClient
from livekit import api
from sqlalchemy import text

from app.main import app
from app.routes import webhooks
from app.services.db import CANONICAL_HQ_TENANT_ID, CallRecordingRecord, telephony_db
from app.services.storage_r2 import StorageR2Service, storage_r2
from app.services.transcribe_gemini import (
    GeminiTranscriptionService,
    TranscriptionFailedError,
    extract_transcript_from_response,
)
from app.services.tx_key_pool import (
    DEFAULT_COOLDOWN_429_SECONDS,
    DEFAULT_COOLDOWN_RPD_SECONDS,
    LEASE_TTL_SECONDS,
    TxKeyPool,
)
from app.services.tx_queue import TranscriptionQueue, resolve_worker_concurrency


def _clear_gemini_env(monkeypatch):
    for name in (
        "GOOGLE_API_KEY",
        "GEMINI_API_KEY",
        "GEMINI_API_KEYS",
        "GEMINI_TRANSCRIBE_API_KEY",
        "GEMINI_TRANSCRIBE_API_KEYS",
        "MAX_CONCURRENT_TRANSCRIPTIONS",
        "MAX_ACTIVE_TX_PER_SLOT",
        "TX_MAX_ACTIVE_PER_SLOT",
        "TX_POOL_REDIS_URL",
        "TX_QUEUE_REDIS_URL",
        "REDIS_URL",
    ):
        monkeypatch.delenv(name, raising=False)
    for prefix in ("GEMINI_API_KEY_", "GEMINI_TRANSCRIBE_API_KEY_"):
        for i in range(1, 21):
            monkeypatch.delenv(f"{prefix}{i:02d}", raising=False)
            monkeypatch.delenv(f"{prefix}{i}", raising=False)
        for ch in "ABCDEFGHIJKLMNOPQRSTUVWXYZ":
            monkeypatch.delenv(f"{prefix}{ch}", raising=False)


class _FakeRedis:
    """Minimal in-memory Redis mock enforcing strict namespace inspection."""

    def __init__(self):
        self.kv = {}
        self.ttls = {}
        self.hashes = {}
        self.lists = {}

    def ping(self):
        return True

    def exists(self, key):
        return 1 if key in self.kv else 0

    def set(self, key, val, ex=None):
        self.kv[key] = str(val)
        if ex is not None:
            self.ttls[key] = int(ex)
        return True

    def setex(self, key, time_s, val):
        self.kv[key] = str(val)
        self.ttls[key] = int(time_s)
        return True

    def ttl(self, key):
        if key not in self.kv:
            return -2
        return self.ttls.get(key, -1)

    def hgetall(self, key):
        return dict(self.hashes.get(key, {}))

    def hset(self, key, field, val):
        self.hashes.setdefault(key, {})[field] = str(val)
        return 1

    def hdel(self, key, *fields):
        h = self.hashes.get(key, {})
        removed = 0
        for f in fields:
            if f in h:
                del h[f]
                removed += 1
        return removed

    def expire(self, key, seconds):
        self.ttls[key] = int(seconds)
        return True

    def lpush(self, key, val):
        self.lists.setdefault(key, []).insert(0, val)
        return len(self.lists[key])

    def rpoplpush(self, src, dst):
        s_list = self.lists.get(src, [])
        if not s_list:
            return None
        val = s_list.pop()
        self.lists.setdefault(dst, []).insert(0, val)
        return val

    def lrem(self, key, count, val):
        lst = self.lists.get(key, [])
        if val in lst:
            lst.remove(val)
            return 1
        return 0


def test_tx_key_pool_7_key_discovery_dedupe_and_google_key_ignored(monkeypatch):
    _clear_gemini_env(monkeypatch)
    monkeypatch.setenv("GOOGLE_API_KEY", "SHOULD_NEVER_BE_DISCOVERED")
    monkeypatch.setenv("GEMINI_API_KEYS", "k1, k2 ; k2")
    monkeypatch.setenv("GEMINI_API_KEY_03", "k3")
    monkeypatch.setenv("GEMINI_API_KEY_4", "k4")
    monkeypatch.setenv("GEMINI_API_KEY_B", "k5")
    monkeypatch.setenv("GEMINI_API_KEY_06", "k6")
    monkeypatch.setenv("GEMINI_API_KEY", "k7")

    pool = TxKeyPool()
    assert len(pool.slots) == 7
    assert [s.slot_id for s in pool.slots] == [f"TxSlot-{i:02d}" for i in range(1, 8)]
    discovered = [s.api_key for s in pool.slots]
    assert discovered == ["k1", "k2", "k3", "k6", "k4", "k5", "k7"]
    assert "SHOULD_NEVER_BE_DISCOVERED" not in discovered
    assert "k1" not in repr(pool.slots[0])
    assert "k1" not in json.dumps(pool.get_status())

    # Dedicated GEMINI_TRANSCRIBE_* overrides standard GEMINI_API_KEY* completely
    monkeypatch.setenv("GEMINI_TRANSCRIBE_API_KEYS", "tk1,tk2")
    monkeypatch.setenv("GEMINI_TRANSCRIBE_API_KEY_03", "tk3")
    pool.reload_from_env()
    assert len(pool.slots) == 3
    assert [s.api_key for s in pool.slots] == ["tk1", "tk2", "tk3"]


def test_tx_key_pool_slot_cap_cooldown_quarantine_and_stale_pruning(monkeypatch):
    _clear_gemini_env(monkeypatch)
    monkeypatch.setenv("GEMINI_TRANSCRIBE_API_KEYS", ",".join(f"key_{i}" for i in range(1, 8)))
    fake_redis = _FakeRedis()
    pool = TxKeyPool()
    pool._get_redis = lambda: fake_redis

    # 7 keys * max 2 per slot = 14 concurrent leases; 15th returns None
    leases = []
    for _ in range(14):
        lease = pool.acquire("gemini-3.5-transcribe")
        assert lease is not None
        leases.append(lease)
    assert pool.acquire("gemini-3.5-transcribe") is None

    # All keys stayed isolated strictly under wasid:tx_pool: (never wasid:gemini_pool:)
    all_keys = list(fake_redis.kv.keys()) + list(fake_redis.hashes.keys())
    assert all(k.startswith("wasid:tx_pool:") for k in all_keys)
    assert not any("gemini_pool" in k for k in all_keys)

    # Report 429 cooldown (25s) vs daily RPD (86400s) vs 401/403 unhealthy quarantine
    l0, l1, l2 = leases[0], leases[1], leases[2]
    pool.report_error(l0, status_code=429, message="RATE_LIMIT_EXCEEDED")
    assert fake_redis.ttls[f"wasid:tx_pool:cooldown:{l0.slot_id}:gemini-3.5-transcribe"] == int(DEFAULT_COOLDOWN_429_SECONDS)

    pool.report_error(l1, status_code=429, message="Quota exceeded: requests per day (RPD)")
    assert fake_redis.ttls[f"wasid:tx_pool:cooldown:{l1.slot_id}:gemini-3.5-transcribe"] == int(DEFAULT_COOLDOWN_RPD_SECONDS)

    pool.report_error(l2, status_code=403, message="API_KEY_INVALID")
    assert fake_redis.exists(f"wasid:tx_pool:unhealthy:{l2.slot_id}") == 1
    assert fake_redis.ttls[f"wasid:tx_pool:unhealthy:{l2.slot_id}"] == 3600
    assert pool.acquire("gemini-3.1-flash-lite", exclude_slots=[s.slot_id for s in pool.slots if s.slot_id != l2.slot_id]) is None

    # Model-specific cooldown on l0 allows same slot on next tier model
    reacquired_t2 = pool.acquire("gemini-3.1-flash-lite", exclude_slots=[s.slot_id for s in pool.slots if s.slot_id != l0.slot_id])
    assert reacquired_t2 is not None and reacquired_t2.slot_id == l0.slot_id
    pool.release(reacquired_t2)

    # Stale lease pruning after LEASE_TTL_SECONDS
    stale_slot = leases[3].slot_id
    fake_redis.hashes[f"wasid:tx_pool:leases:{stale_slot}"]["expired_id"] = str(0.0)
    active_after_prune = pool._redis_active_count(fake_redis, stale_slot, now=1000.0 + LEASE_TTL_SECONDS)
    assert "expired_id" not in fake_redis.hashes[f"wasid:tx_pool:leases:{stale_slot}"]
    assert active_after_prune == 2


@pytest.mark.asyncio
async def test_gemini_3_tier_failover_and_v1beta_part_parsing(monkeypatch):
    _clear_gemini_env(monkeypatch)
    monkeypatch.setenv("GEMINI_TRANSCRIBE_API_KEYS", "key_a,key_b")
    monkeypatch.setenv("GEMINI_TRANSCRIBE_MODE", "VERBATIM_DIARIZED")
    pool = TxKeyPool()
    svc = GeminiTranscriptionService(key_pool=pool)

    fake_r2 = StorageR2Service(
        endpoint="https://0b3856e3bc0d783e76a90f2d54c3d2c9.r2.cloudflarestorage.com",
        access_key="ak",
        secret_key="sk",
        bucket="n8n-production-backups",
    )

    calls = []

    async def fake_invoke(*, api_key, api_version, model, presigned_url, mime_type, mode_label, is_transcribe_model):
        calls.append((model, api_version, api_key, mode_label, is_transcribe_model, mime_type))
        if model == "gemini-3.5-transcribe":
            raise RuntimeError("429 RESOURCE_EXHAUSTED")
        if model == "gemini-3.1-flash-lite" and api_key == "key_a":
            raise RuntimeError("429 RESOURCE_EXHAUSTED")
        return "[Speaker 1]: नमस्ते\n[Speaker 2]: हाँ बोलिए"

    svc._invoke_gemini = fake_invoke  # type: ignore[method-assign]
    with patch("app.services.transcribe_gemini.storage_r2", fake_r2):
        res = await svc.transcribe_r2_uri("recordings/CUST1/2026/11/27/inbound/rec_1.mp3")

    assert res.model == "gemini-3.1-flash-lite"
    assert res.text.startswith("[Speaker 1]: नमस्ते")
    # Exhausted BOTH healthy slots on Tier 1 (v1beta) before advancing to Tier 2 (v1)
    assert [c[0] for c in calls[:2]] == ["gemini-3.5-transcribe", "gemini-3.5-transcribe"]
    assert all(c[1] == "v1beta" for c in calls[:2])
    assert {c[2] for c in calls[:2]} == {"key_a", "key_b"}
    assert [c[0] for c in calls[2:]] == ["gemini-3.1-flash-lite", "gemini-3.1-flash-lite"]
    assert all(c[1] == "v1" for c in calls[2:])

    # Verify SMART mode fallback & v1beta diarized part extraction
    fake_resp = types.SimpleNamespace(
        candidates=[
            types.SimpleNamespace(
                content=types.SimpleNamespace(
                    parts=[
                        types.SimpleNamespace(text="hello", audio_transcription={"speaker_label": "spk:0", "text": "Hello?"}),
                        types.SimpleNamespace(text="more", audio_transcription={"speaker_label": "spk:0", "text": "How are you?"}),
                        types.SimpleNamespace(text="reply", audio_transcription={"speaker_label": "spk:1", "text": "Doing great."}),
                    ]
                )
            )
        ],
        text="fallback ignored",
    )
    diarized_txt = extract_transcript_from_response(fake_resp, diarized=True)
    assert diarized_txt == "[Speaker 1]: Hello? How are you?\n[Speaker 2]: Doing great."

    smart_resp = types.SimpleNamespace(
        candidates=[
            types.SimpleNamespace(
                content=types.SimpleNamespace(
                    parts=[types.SimpleNamespace(text="- Bullet clean summary", audio_transcription={"text": "- Bullet clean summary"})]
                )
            )
        ],
        text="- Bullet clean summary",
    )
    assert extract_transcript_from_response(smart_resp, diarized=False) == "- Bullet clean summary"


def test_dynamic_worker_concurrency_scaling(monkeypatch):
    _clear_gemini_env(monkeypatch)
    monkeypatch.setenv("GEMINI_TRANSCRIBE_API_KEYS", "k1")
    assert resolve_worker_concurrency(TxKeyPool()) == 2

    monkeypatch.setenv("GEMINI_TRANSCRIBE_API_KEYS", ",".join(f"k{i}" for i in range(1, 8)))
    assert resolve_worker_concurrency(TxKeyPool()) == 14

    monkeypatch.setenv("GEMINI_TRANSCRIBE_API_KEYS", ",".join(f"k{i}" for i in range(1, 11)))
    assert resolve_worker_concurrency(TxKeyPool()) == 16

    monkeypatch.setenv("MAX_CONCURRENT_TRANSCRIPTIONS", "5")
    assert resolve_worker_concurrency(TxKeyPool()) == 5


@pytest.mark.asyncio
async def test_tx_queue_atomic_claim_backoff_and_dlq(monkeypatch):
    _clear_gemini_env(monkeypatch)
    rec_id = f"rec_q_{uuid.uuid4().hex[:8]}"
    await telephony_db.create_recording(
        recording_id=rec_id,
        room_name=f"sip-in-q-{uuid.uuid4().hex[:6]}",
        status="completed",
        storage_object_key=f"recordings/CUST1/2026/11/27/inbound/{rec_id}.mp3",
    )

    fake_redis = _FakeRedis()
    q = TranscriptionQueue(backoff_seconds=(0.01, 0.02, 0.04), max_attempts=3)
    q._get_redis = lambda: fake_redis

    # Concurrent double enqueue -> only 1 succeeds via atomic DB claim
    c1, c2 = await asyncio.gather(q.enqueue_transcription(rec_id), q.enqueue_transcription(rec_id))
    assert {c1, c2} == {True, False}
    assert len(fake_redis.lists["wasid:tx_queue:pending"]) == 1

    # Verify default backoff schedule values match 5s, 15s, 45s on fresh instance
    default_q = TranscriptionQueue()
    assert (
        default_q.backoff_delay_for_attempt(1),
        default_q.backoff_delay_for_attempt(2),
        default_q.backoff_delay_for_attempt(3),
    ) == (5.0, 15.0, 45.0)

    # Simulate 3 consecutive failures -> moves to wasid:tx_dlq and marks PG failed
    q._running = True
    with patch("app.services.tx_queue.gemini_transcribe.transcribe_recording", new=AsyncMock(side_effect=TranscriptionFailedError("quota exhausted?X-Amz-Signature=SECRET"))):
        for _ in range(3):
            processed = await q.process_one()
            assert processed is True
            await asyncio.sleep(0.05)

    dlq_items = fake_redis.lists.get("wasid:tx_dlq", [])
    assert len(dlq_items) == 1
    dlq_obj = json.loads(dlq_items[0])
    assert dlq_obj["recording_id"] == rec_id
    assert dlq_obj["attempts"] == 3
    assert "SECRET" not in dlq_obj["error"]
    assert fake_redis.lists.get("wasid:tx_queue:processing", []) == []

    rec = await telephony_db.get_recording(rec_id)
    assert rec["transcription_status"] == "failed"
    assert rec["error_message"] is not None
    assert "SECRET" not in rec["error_message"]


@pytest.mark.asyncio
async def test_tenant_prefixed_r2_path_accurate_did_and_mp3_toggle(monkeypatch):
    tenant_did = "+918012345678"
    tenant_id = f"TCUST_{uuid.uuid4().hex[:6]}"
    room_name = f"sip-in-_919988776655_{uuid.uuid4().hex[:6]}"

    await telephony_db.init_db()
    sessionmaker = telephony_db.get_sessionmaker()
    async with sessionmaker() as session:
        async with session.begin():
            await session.execute(
                text(
                    "CREATE TABLE IF NOT EXISTS customer_subscriptions ("
                    "id TEXT PRIMARY KEY, tenant_id TEXT NOT NULL, sku TEXT NOT NULL, status TEXT NOT NULL, current_period_end TIMESTAMP NULL)"
                )
            )
            await session.execute(
                text(
                    "INSERT INTO customer_subscriptions (id, tenant_id, sku, status, current_period_end) "
                    "VALUES (:id, :tid, 'ADDON_RECORDING', 'active', NULL)"
                ),
                {"id": uuid.uuid4().hex, "tid": tenant_id},
            )

    await telephony_db.record_call_start(
        call_id=f"call_{uuid.uuid4().hex[:8]}",
        room_name=room_name,
        direction="inbound",
        caller_did="+919988776655",
        callee_did=tenant_did,
        agent_id="wasid-customer-master",
        tenant_id=tenant_id,
    )

    monkeypatch.setenv("EGRESS_RECORDING_FORMAT", "mp3")
    lk = MagicMock()
    lk.start_room_composite_egress = AsyncMock(return_value=MagicMock(egress_id="EG_mp3_1"))

    rec_id = await webhooks.auto_start_room_recording(room_name, lk)
    assert rec_id is not None
    kwargs = lk.start_room_composite_egress.call_args.kwargs
    assert kwargs["file_type"] == api.EncodedFileType.MP3
    assert kwargs["output_filename"].startswith(f"recordings/{tenant_id}/")
    assert kwargs["output_filename"].endswith(".mp3")

    rec = await telephony_db.get_recording(rec_id)
    assert rec["did_number"] == tenant_did
    assert rec["callee_number"] == tenant_did
    assert rec["tenant_id"] == tenant_id


@pytest.mark.asyncio
async def test_split_retention_30d_audio_and_180d_transcript_and_410_gone(auth_headers):
    rec_35d = f"rec_35d_{uuid.uuid4().hex[:8]}"
    rec_190d = f"rec_190d_{uuid.uuid4().hex[:8]}"
    now = datetime.now(timezone.utc)

    await telephony_db.init_db()
    sessionmaker = telephony_db.get_sessionmaker()
    async with sessionmaker() as session:
        async with session.begin():
            session.add(
                CallRecordingRecord(
                    recording_id=rec_35d,
                    room_name=f"sip-in-35d-{uuid.uuid4().hex[:6]}",
                    direction="inbound",
                    tenant_id="TENANT_SPLIT",
                    status="completed",
                    media_status="available",
                    storage_object_key=f"recordings/TENANT_SPLIT/2026/10/01/inbound/{rec_35d}.ogg",
                    started_at=now - timedelta(days=35),
                    file_size_bytes=2048,
                    transcription="Preserved transcript past 30d audio expiry",
                    transcription_status="completed",
                )
            )
            session.add(
                CallRecordingRecord(
                    recording_id=rec_190d,
                    room_name=f"sip-in-190d-{uuid.uuid4().hex[:6]}",
                    direction="inbound",
                    tenant_id="TENANT_SPLIT",
                    status="completed",
                    media_status="expired",
                    storage_object_key=None,
                    started_at=now - timedelta(days=190),
                    file_size_bytes=4096,
                    transcription="Should be cleared after 180d",
                    transcription_status="completed",
                )
            )

    deleted_r2 = []
    with patch.object(storage_r2, "delete_object", new=AsyncMock(side_effect=lambda k: deleted_r2.append(k) or True)), \
         patch.object(StorageR2Service, "is_configured", new_callable=lambda: property(lambda self: True)):
        res = await telephony_db.prune_expired_recordings(audio_days=30, transcript_days=180)

    assert res["audio_expired_count"] >= 1
    assert res["transcript_expired_count"] >= 1
    # Sibling .mp3 deletion fixed: deletes both foo.ogg and foo.mp3
    assert f"recordings/TENANT_SPLIT/2026/10/01/inbound/{rec_35d}.ogg" in deleted_r2
    assert f"recordings/TENANT_SPLIT/2026/10/01/inbound/{rec_35d}.mp3" in deleted_r2

    r35 = await telephony_db.get_recording(rec_35d)
    assert r35["media_status"] == "expired"
    assert r35["storage_object_key"] is None
    assert r35["status"] == "completed"
    assert r35["transcription"] == "Preserved transcript past 30d audio expiry"

    # Transcript remains queryable after 30d audio expiration
    tx_rows = await telephony_db.query_transcriptions(tenant_id="TENANT_SPLIT", recording_id=rec_35d)
    assert len(tx_rows) == 1

    # 180d expired record clears transcript & marks deleted
    r190 = await telephony_db.get_recording(rec_190d)
    assert r190["transcription"] is None
    assert r190["transcription_status"] == "expired"
    assert r190["status"] == "deleted"

    # Expired audio returns 410 Gone on /stream and /download
    with TestClient(app, raise_server_exceptions=False) as client:
        assert client.get(f"/egress/{rec_35d}/stream", headers=auth_headers, follow_redirects=False).status_code == 410
        assert client.get(f"/egress/{rec_35d}/download", headers=auth_headers, follow_redirects=False).status_code == 410
        assert client.get(f"/api/v1/egress/{rec_35d}/download", headers=auth_headers, follow_redirects=False).status_code == 410
        assert client.get(f"/api/v1/egress/{rec_35d}/download-url", headers=auth_headers).status_code == 410


@pytest.mark.asyncio
async def test_strict_tenant_isolation_and_api_auth_and_stream_redirect(monkeypatch, auth_headers):
    t1 = f"CUST_{uuid.uuid4().hex[:6]}"
    t1_prefix_super = f"{t1}_EXTRA"
    rec_t1 = f"rec_t1_{uuid.uuid4().hex[:8]}"
    rec_t1_sub = f"rec_t1sub_{uuid.uuid4().hex[:8]}"
    rec_hq = f"rec_hq_{uuid.uuid4().hex[:8]}"
    room_hq = f"sip-in-hqiso-{uuid.uuid4().hex[:6]}"

    await telephony_db.create_recording(
        recording_id=rec_t1,
        room_name=f"sip-in-t1-{uuid.uuid4().hex[:6]}",
        tenant_id=t1,
        caller_number="+919900001111",
        status="completed",
        storage_object_key=f"recordings/{t1}/2026/11/27/inbound/{rec_t1}.mp3",
    )
    await telephony_db.update_recording_transcription(rec_t1, "Tenant 1 transcript", status="completed")

    await telephony_db.create_recording(
        recording_id=rec_t1_sub,
        room_name=f"sip-in-sub-{uuid.uuid4().hex[:6]}",
        tenant_id=t1_prefix_super,
        caller_number="+919900002222",
        status="completed",
    )
    await telephony_db.update_recording_transcription(rec_t1_sub, "Substring tenant transcript", status="completed")

    await telephony_db.create_recording(
        recording_id=rec_hq,
        room_name=room_hq,
        tenant_id=CANONICAL_HQ_TENANT_ID,
        caller_number="+919900003333",
        status="completed",
    )
    await telephony_db.update_recording_transcription(rec_hq, "HQ private transcript", status="completed")

    # DB query isolation: strict equality (CUST_x does NOT match CUST_x_EXTRA and never sees HQ even on room_name match)
    t1_list = await telephony_db.query_transcriptions(tenant_id=t1)
    assert [r["recording_id"] for r in t1_list] == [rec_t1]
    assert await telephony_db.query_transcriptions(tenant_id=t1, room_name=room_hq) == []
    assert [r["recording_id"] for r in await telephony_db.list_recordings(tenant_id=t1)] == [rec_t1]

    # API auth (401 without creds), X-Internal-Service-Key (200 same tenant / 403 cross-tenant), /stream 307 redirect
    monkeypatch.setenv("INTERNAL_SERVICE_KEY", "test-internal-svc-secret")
    fake_r2 = StorageR2Service(
        endpoint="https://0b3856e3bc0d783e76a90f2d54c3d2c9.r2.cloudflarestorage.com",
        access_key="ak",
        secret_key="sk",
        bucket="n8n-production-backups",
    )
    with patch("app.routes.egress.storage_r2", fake_r2):
        with TestClient(app, raise_server_exceptions=False) as client:
            # 401 without auth
            assert client.get(f"/api/v1/egress/{rec_t1}/download", follow_redirects=False).status_code == 401
            assert client.get(f"/api/v1/egress/{rec_t1}/download-url").status_code == 401
            assert client.get("/api/v1/transcriptions?tenant_id=ADMIN").status_code == 401

            # Cross-tenant X-Tenant-Id rejected (403)
            bad_headers = {"X-Internal-Service-Key": "test-internal-svc-secret", "X-Tenant-Id": t1_prefix_super}
            assert client.get(f"/api/v1/egress/{rec_t1}/download", headers=bad_headers, follow_redirects=False).status_code == 403
            assert client.get(f"/api/v1/egress/{rec_t1}/download-url", headers=bad_headers).status_code == 403
            assert client.get(f"/api/v1/transcriptions?tenant_id={t1}", headers=bad_headers).status_code == 403

            # Non-admin without X-Tenant-Id rejected on single recording & unscoped transcriptions (403)
            no_tid_headers = {"X-Internal-Service-Key": "test-internal-svc-secret"}
            assert client.get(f"/api/v1/egress/{rec_t1}/download-url", headers=no_tid_headers).status_code == 403
            assert client.get("/api/v1/transcriptions", headers=no_tid_headers).status_code == 403

            # Matching X-Internal-Service-Key + X-Tenant-Id succeeds
            ok_headers = {"X-Internal-Service-Key": "test-internal-svc-secret", "X-Tenant-Id": t1}
            r_tx = client.get("/api/v1/transcriptions", headers=ok_headers)
            assert r_tx.status_code == 200
            assert [r["recording_id"] for r in r_tx.json()["transcriptions"]] == [rec_t1]

            r_dl_url = client.get(f"/api/v1/egress/{rec_t1}/download-url", headers=ok_headers)
            assert r_dl_url.status_code == 200
            assert "X-Amz-Signature=" in r_dl_url.json()["download_url"]

            # Zero-proxy /egress/{id}/stream returns 307 redirect to inline presigned R2 URL
            r_stream = client.get(f"/egress/{rec_t1}/stream", headers=auth_headers, follow_redirects=False)
            assert r_stream.status_code == 307
            loc = r_stream.headers["location"]
            assert "response-content-disposition=inline" in loc
            assert "response-content-type=audio%2Fmpeg" in loc


def test_rpm_429_not_misclassified_as_daily_rpd_and_health_csp_allows_r2_media():
    from app.services.tx_key_pool import classify_gemini_error

    kind, dur = classify_gemini_error(
        status_code=429,
        message="generate_content_free_tier_requests per minute",
    )
    assert (kind, dur) == ("cooldown", 25.0)

    with TestClient(app, raise_server_exceptions=False) as client:
        r = client.get("/health")
        assert r.status_code == 200
        csp = r.headers.get("Content-Security-Policy", "")
        assert "media-src 'self' https://*.r2.cloudflarestorage.com" in csp


@pytest.mark.asyncio
async def test_init_db_rerun_preserves_custom_tenant_did():
    custom_tid = f"TCUST_{uuid.uuid4().hex[:6]}"
    custom_did = "+919999000111"
    custom_caller = "+918888777666"
    rec_id = f"rec_keep_did_{uuid.uuid4().hex[:8]}"

    await telephony_db.init_db()
    await telephony_db.create_recording(
        recording_id=rec_id,
        room_name=f"sip-in-customdid-{uuid.uuid4().hex[:6]}",
        direction="inbound",
        caller_number=custom_caller,
        callee_number=custom_did,
        did_number=custom_did,
        tenant_id=custom_tid,
        status="completed",
    )

    # Re-run init_db backfill logic
    telephony_db._initialized = False
    await telephony_db.init_db()

    rec = await telephony_db.get_recording(rec_id)
    assert rec is not None
    assert rec["tenant_id"] == custom_tid
    assert rec["did_number"] == custom_did
    assert rec["callee_number"] == custom_did
    assert rec["caller_number"] == custom_caller

