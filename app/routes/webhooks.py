"""LiveKit Webhook Receiver for Automated Telephony Call Recording.

Listens for:
  - room_started / participant_joined: Auto-starts 2-way mixed OGG audio
    recording to Cloudflare R2 strictly for entitled tenants.
  - egress_ended: Finalizes recording metadata (duration, file size, status).
  - room_finished: Reconciles call lifecycles.
"""

import asyncio
import datetime
import logging
import os
import re
import time
import uuid
from collections import OrderedDict
from contextlib import asynccontextmanager
from typing import AsyncIterator, Dict, Optional, Tuple

from fastapi import APIRouter, Header, HTTPException, Request, Response
from livekit import api

from app.services.db import CANONICAL_HQ_TENANT_ID, HQ_DID_NUMBER, normalize_hq_tenant_id, telephony_db
from app.services.livekit import LiveKitClient, get_livekit_client
from app.services.storage_r2 import storage_r2

logger = logging.getLogger(__name__)

router = APIRouter()

# Cache WebhookReceiver keyed by (api_key, api_secret) so env rotations work deterministically
_receiver: Optional[api.WebhookReceiver] = None
_receiver_creds: Optional[Tuple[str, str]] = None

# Bounded TTL webhook event.id deduplication cache (prevents retried webhooks duplicating Egress/jobs)
_WEBHOOK_DEDUPE_MAX = 4096
_WEBHOOK_DEDUPE_TTL_S = 600.0
_PROCESSED_WEBHOOK_IDS: "OrderedDict[str, float]" = OrderedDict()

# Reference-counted per-room lock map (evicts entry when refcount drops to 0)
_ROOM_RECORDING_LOCKS: Dict[str, Tuple[asyncio.Lock, int]] = {}


def _is_duplicate_webhook_event(event_id: str) -> bool:
    """Return True if non-empty event_id was already processed within TTL; otherwise record it."""
    if not event_id:
        return False
    now = time.monotonic()
    cutoff = now - _WEBHOOK_DEDUPE_TTL_S
    while _PROCESSED_WEBHOOK_IDS:
        oldest_id, oldest_ts = next(iter(_PROCESSED_WEBHOOK_IDS.items()))
        if oldest_ts >= cutoff:
            break
        _PROCESSED_WEBHOOK_IDS.pop(oldest_id, None)

    if event_id in _PROCESSED_WEBHOOK_IDS:
        return True

    _PROCESSED_WEBHOOK_IDS[event_id] = now
    while len(_PROCESSED_WEBHOOK_IDS) > _WEBHOOK_DEDUPE_MAX:
        _PROCESSED_WEBHOOK_IDS.popitem(last=False)
    return False


@asynccontextmanager
async def _room_recording_lock(room_name: str) -> AsyncIterator[None]:
    """Serialize auto_start_room_recording per room without retaining idle Lock objects."""
    entry = _ROOM_RECORDING_LOCKS.get(room_name)
    if entry is None:
        lock = asyncio.Lock()
        refcount = 1
    else:
        lock, refcount = entry
        refcount += 1
    _ROOM_RECORDING_LOCKS[room_name] = (lock, refcount)
    try:
        async with lock:
            yield
    finally:
        current = _ROOM_RECORDING_LOCKS.get(room_name)
        if current is not None:
            cur_lock, cur_ref = current
            new_ref = cur_ref - 1
            if new_ref <= 0:
                _ROOM_RECORDING_LOCKS.pop(room_name, None)
            else:
                _ROOM_RECORDING_LOCKS[room_name] = (cur_lock, new_ref)


def get_webhook_receiver() -> api.WebhookReceiver:
    global _receiver, _receiver_creds
    api_key = os.getenv("LIVEKIT_API_KEY", "").strip()
    api_secret = os.getenv("LIVEKIT_API_SECRET", "").strip()
    if not api_key or not api_secret:
        raise RuntimeError("LIVEKIT_API_KEY or LIVEKIT_API_SECRET not configured")
    creds = (api_key, api_secret)
    if _receiver is None or _receiver_creds != creds:
        verifier = api.TokenVerifier(api_key, api_secret)
        _receiver = api.WebhookReceiver(verifier)
        _receiver_creds = creds
    return _receiver


@router.post("/api/webhooks/livekit")
async def livekit_webhook(
    request: Request,
    authorization: Optional[str] = Header(None),
):
    """Receive and process signature-verified webhooks from LiveKit Server."""
    if not authorization or not authorization.strip():
        logger.warning("Rejected LiveKit webhook: missing Authorization header")
        raise HTTPException(status_code=401, detail="Missing webhook authorization header")

    body_bytes = await request.body()
    body_str = body_bytes.decode("utf-8")

    try:
        receiver = get_webhook_receiver()
        event = receiver.receive(body_str, authorization)
    except Exception as e:
        logger.warning("Rejected LiveKit webhook with invalid signature: %s", e)
        raise HTTPException(status_code=401, detail="Invalid webhook signature")

    return await process_verified_event(event)


def extract_call_numbers(room_name: str, is_inbound: bool) -> Tuple[str, str, str]:
    """Extract (caller_number, callee_number, did_number) accurately from room name."""
    did = "+918065355408"
    caller = ""
    callee = ""

    # Support patterns like:
    # sip-in-_918009128306_McDm7ArZ6mqj
    # sip-in-_+918065355408_RnDLfPfnVHqv
    # call-out-+919876543210-1789420114
    # sip-out-1726000000-ef8169
    match = re.search(r'(?:sip-in|call-out|sip-out)[-_]+(?:\+)?(\d{10,15})', room_name)
    if match:
        extracted = match.group(1)
        phone = f"+{extracted}"
        if is_inbound:
            caller = phone
            callee = did
        else:
            caller = did
            callee = phone
    else:
        # Fallback split
        parts = room_name.replace("-", "_").split("_")
        for part in parts:
            clean = part.lstrip("+")
            if clean.isdigit() and len(clean) >= 10:
                phone = f"+{clean}"
                if is_inbound:
                    caller = phone
                    callee = did
                else:
                    caller = did
                    callee = phone
                break

    if not caller:
        caller = "Inbound Caller" if is_inbound else did
    if not callee:
        callee = did if is_inbound else "Outbound Recipient"

    return caller, callee, did


async def _resolve_room_call_context(
    room_name: str,
    is_inbound: bool,
) -> Tuple[str, str, str, str, Optional[str]]:
    """Resolve (caller, callee, did, canonical_tenant_id, call_id) for a telephony room."""
    caller, callee, did = extract_call_numbers(room_name, is_inbound)
    raw_tenant: Optional[str] = None
    call_id: Optional[str] = None

    try:
        call_ctx = await telephony_db.get_call_context(room_name)
        if call_ctx.get("found"):
            call_id = call_ctx.get("call_id")
            raw_tenant = call_ctx.get("tenant_id")
            ctx_caller = (call_ctx.get("caller_did") or "").strip()
            ctx_callee = (call_ctx.get("callee_did") or "").strip()
            if is_inbound:
                if ctx_caller:
                    caller = ctx_caller
                if ctx_callee:
                    callee = ctx_callee
                    did = ctx_callee
            else:
                if ctx_caller:
                    caller = ctx_caller
                    did = ctx_caller
                if ctx_callee:
                    callee = ctx_callee
    except Exception as ctx_err:
        logger.debug("Could not resolve call context for %s: %s", room_name, ctx_err)

    tenant_id = normalize_hq_tenant_id(raw_tenant, did)
    if tenant_id == CANONICAL_HQ_TENANT_ID and did and did != HQ_DID_NUMBER:
        try:
            routing = await telephony_db.get_did_routing(did)
            if routing and routing.get("tenant_id"):
                tenant_id = normalize_hq_tenant_id(routing.get("tenant_id"), did)
        except Exception:
            tenant_id = CANONICAL_HQ_TENANT_ID

    return caller, callee, did, tenant_id, call_id


def _resolve_egress_format() -> Tuple[str, api.EncodedFileType]:
    """Return `(file_ext, EncodedFileType)` from `EGRESS_RECORDING_FORMAT` (default `'ogg'`)."""
    fmt = (os.getenv("EGRESS_RECORDING_FORMAT", "ogg") or "ogg").strip().lower()
    if fmt == "mp3":
        return "mp3", api.EncodedFileType.MP3
    return "ogg", api.EncodedFileType.OGG


def _safe_tenant_path_segment(tenant_id: Optional[str]) -> str:
    cleaned = re.sub(r"[^a-zA-Z0-9_-]", "_", (tenant_id or CANONICAL_HQ_TENANT_ID).strip())
    return cleaned or CANONICAL_HQ_TENANT_ID


async def auto_start_room_recording(room_name: str, lk: LiveKitClient) -> Optional[str]:
    """Start 2-way mixed audio-only RoomComposite Egress to tenant-prefixed R2 path."""
    is_inbound = room_name.startswith("sip-in-")
    is_outbound = room_name.startswith("call-out-") or room_name.startswith("sip-out-")
    if not (is_inbound or is_outbound):
        return None

    async with _room_recording_lock(room_name):
        # Check if a recording already exists or is active for this room
        existing = await telephony_db.get_recording_by_room(room_name)
        if existing and existing.get("status") in ("recording", "completed"):
            logger.debug("Recording already exists for room %s (id: %s)", room_name, existing.get("recording_id"))
            return existing.get("recording_id")

        # Resolve numbers, canonical tenant ID (TAAX454779732 for HQ), and call_id
        caller, callee, did, tenant_id, call_id = await _resolve_room_call_context(room_name, is_inbound)

        # Gate strictly on tenant recording entitlement (ADDON_RECORDING or RECORD_ADMIN_CALLS=true)
        if not await telephony_db.is_recording_entitled(tenant_id):
            logger.debug("Skipping auto-recording for room %s (tenant=%s not entitled)", room_name, tenant_id)
            return None

        direction = "inbound" if is_inbound else "outbound"
        now = datetime.datetime.now(datetime.timezone.utc)
        date_path = now.strftime("%Y/%m/%d")
        call_rand = uuid.uuid4().hex[:8]
        rec_id = f"rec_{now.strftime('%Y%m%d')}_{direction}_{call_rand}"
        ext, egress_file_type = _resolve_egress_format()
        safe_tid = _safe_tenant_path_segment(tenant_id)
        object_key = f"recordings/{safe_tid}/{date_path}/{direction}/{rec_id}.{ext}"

        # 1. Create recording record in PostgreSQL
        await telephony_db.create_recording(
            recording_id=rec_id,
            call_id=call_id,
            room_name=room_name,
            direction=direction,
            caller_number=caller,
            callee_number=callee,
            did_number=did,
            tenant_id=tenant_id,
            agent_id="wasid-ai-automation-master",
            status="recording",
            storage_bucket=storage_r2.bucket,
            storage_object_key=object_key,
        )
        logger.info("Created call recording record %s for room %s (call_id: %s, tenant: %s)", rec_id, room_name, call_id, tenant_id)

        # For inbound calls, ensure calls table has an entry with correct caller vs callee numbers
        if is_inbound:
            try:
                await telephony_db.record_call_start(
                    call_id=rec_id,
                    room_name=room_name,
                    direction="inbound",
                    caller_did=caller,
                    callee_did=did,
                    agent_id="wasid-ai-automation-master",
                    tenant_id=tenant_id,
                    metadata={"room_name": room_name, "inbound": True}
                )
            except Exception as cie:
                logger.debug("Could not record inbound call start in calls table: %s", cie)

        # 2. Trigger 2-way mixed audio-only RoomComposite Egress (empty layout, no custom_base_url)
        try:
            egress_res = await lk.start_room_composite_egress(
                room_name=room_name,
                output_filename=object_key,
                layout="",
                audio_only=True,
                video_only=False,
                s3_bucket=storage_r2.bucket,
                s3_endpoint=storage_r2.endpoint,
                s3_access_key=storage_r2.access_key,
                s3_secret=storage_r2.secret_key,
                s3_region=storage_r2.region,
                file_type=egress_file_type,
            )
            egress_id = getattr(egress_res, "egress_id", "") or ""
            logger.info("Successfully started 2-way audio Egress %s for room %s -> R2: %s (%s)", egress_id, room_name, object_key, ext)

            # Update record with egress_id
            if egress_id:
                await telephony_db.update_recording(rec_id, egress_id=egress_id)
            return rec_id
        except Exception as e:
            logger.error("Failed to start egress recording for room %s: %s", room_name, e)
            await telephony_db.update_recording(
                rec_id,
                status="failed",
                error_message=str(e),
            )
            return rec_id


async def _background_transcribe(recording_id: str):
    """Enqueue completed recording onto durable Redis multi-key transcription queue."""
    try:
        from app.services.tx_queue import enqueue_transcription
        await enqueue_transcription(recording_id)
    except Exception as e:
        logger.warning("Failed to enqueue transcription for %s: %s", recording_id, e)


async def process_verified_event(event) -> Response:
    """Handle verified LiveKit webhook events."""
    event_id = str(getattr(event, "id", "") or "").strip()
    if _is_duplicate_webhook_event(event_id):
        logger.debug("Skipping duplicate LiveKit webhook event_id=%s", event_id)
        return Response(status_code=200, content="OK")

    try:
        event_name = getattr(event, "event", "") or ""
        logger.info("Processing LiveKit webhook event: %s", event_name)

        if event_name == "participant_joined":
            participant = getattr(event, "participant", None)
            identity = str(getattr(participant, "identity", "") or "")
            if identity.startswith("EG_"):
                logger.debug("Skipping LiveKit Egress bot participant_joined (identity=%s)", identity)
                return Response(status_code=200, content="OK")

        lk = get_livekit_client()

        if event_name in ("room_started", "participant_joined"):
            room = getattr(event, "room", None)
            rname = getattr(room, "name", "") if room else ""
            if rname:
                await auto_start_room_recording(rname, lk)

        elif event_name == "egress_ended":
            info = getattr(event, "egress_info", None)
            if info:
                egress_id = getattr(info, "egress_id", "")
                rname = getattr(info, "room_name", "")
                status_num = getattr(info, "status", 0)
                # EGRESS_COMPLETE = 3
                is_complete = status_num == api.EgressStatus.EGRESS_COMPLETE or "COMPLETE" in str(status_num)
                status_str = "completed" if is_complete else "failed"

                duration_secs = 0
                if getattr(info, "started_at", 0) and getattr(info, "ended_at", 0):
                    duration_secs = int((info.ended_at - info.started_at) / 1e9)

                file_size = 0
                file_key = None
                file_results = getattr(info, "file_results", [])
                if file_results:
                    f0 = file_results[0]
                    file_size = getattr(f0, "size", 0)
                    file_key = getattr(f0, "filename", None)

                rec = None
                if egress_id:
                    rec = await telephony_db.get_recording_by_egress_id(egress_id)
                if not rec and rname:
                    rec = await telephony_db.get_recording_by_room(rname)

                if rec:
                    rec_id = rec["recording_id"]
                    await telephony_db.update_recording(
                        recording_id=rec_id,
                        status=status_str,
                        duration_seconds=duration_secs,
                        file_size_bytes=file_size,
                        storage_object_key=file_key,
                        error_message=getattr(info, "error", None),
                    )
                    logger.info("Finalized recording %s (egress %s): status=%s, duration=%ds, size=%d bytes",
                                rec_id, egress_id, status_str, duration_secs, file_size)
                    if status_str == "completed" and file_key:
                        await _background_transcribe(rec_id)

                # Synchronize calls table lifecycle and duration
                if rname:
                    try:
                        await telephony_db.record_call_end(
                            call_id=rname,
                            duration_seconds=duration_secs,
                            status=status_str,
                        )
                    except Exception as ce:
                        logger.debug("Failed to record call end on egress_ended: %s", ce)

        elif event_name == "room_finished":
            room = getattr(event, "room", None)
            rname = getattr(room, "name", "") if room else ""
            if rname:
                dur = 0
                if hasattr(room, "duration") and getattr(room, "duration", 0):
                    dur = int(getattr(room, "duration", 0))
                try:
                    await telephony_db.record_call_end(
                        call_id=rname,
                        duration_seconds=dur,
                        status="completed",
                    )
                    logger.info("Recorded call completion for finished room '%s' (duration: %ds)", rname, dur)
                except Exception as ce:
                    logger.debug("Failed to record call end on room_finished: %s", ce)

        return Response(status_code=200, content="OK")
    except Exception:
        if event_id:
            _PROCESSED_WEBHOOK_IDS.pop(event_id, None)
        raise
