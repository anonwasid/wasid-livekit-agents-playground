"""Background Recording Supervisor for LiveKit Telephony Calls.

Runs continuously inside the FastAPI lifespan to guarantee:
  1. Any active telephone room (inbound `sip-in-` or outbound `call-out-`) has an active egress job.
  2. Any completed calls are reconciled even if a webhook event was delayed or lost.
"""

import asyncio
import logging
import time
from typing import Optional

from app.services.db import telephony_db
from app.services.livekit import LiveKitClient, get_livekit_client
from app.routes.webhooks import auto_start_room_recording

logger = logging.getLogger(__name__)

_supervisor_task: Optional[asyncio.Task] = None
_running: bool = False
_last_retention_run: float = 0.0
RETENTION_INTERVAL_SECONDS = 6 * 3600


async def _run_guarded_retention(now: Optional[float] = None) -> None:
    global _last_retention_run
    if not _running:
        return
    ts = now if now is not None else time.monotonic()
    if _last_retention_run and (ts - _last_retention_run) < RETENTION_INTERVAL_SECONDS:
        return
    _last_retention_run = ts
    try:
        res = await telephony_db.prune_expired_recordings()
        if res.get("deleted_count", 0) > 0:
            logger.info(
                "Guarded retention pruned %d audio and %d transcript record(s) (%d bytes freed)",
                res.get("audio_expired_count", 0),
                res.get("transcript_expired_count", 0),
                res.get("freed_bytes", 0),
            )
    except asyncio.CancelledError:
        raise
    except Exception as e:
        if _running:
            logger.warning("Guarded retention pruning error: %s", e)


async def _supervise_recordings_loop():
    """Continuous polling loop to reconcile call recordings with LiveKit rooms."""
    global _running, _last_retention_run
    _running = True
    # Preserve startup grace period so short-lived CLI/test lifespans do not contend with SQLite startup
    if _last_retention_run == 0.0:
        _last_retention_run = time.monotonic() - RETENTION_INTERVAL_SECONDS + 10.0
    logger.info("Starting LiveKit Recording Supervisor background worker...")

    while _running:
        try:
            await _run_guarded_retention()
            if not _running:
                break
            lk = get_livekit_client()
            rooms, _ = await lk.list_all_rooms()
            active_room_names = {getattr(r, "name", "") for r in rooms}

            # 1. Check for any unrecorded SIP calls (entitlement-gated inside auto_start_room_recording)
            for rname in active_room_names:
                if rname.startswith("sip-in-") or rname.startswith("call-out-") or rname.startswith("sip-out-"):
                    existing = await telephony_db.get_recording_by_room(rname)
                    if not existing or existing.get("status") not in ("recording", "completed"):
                        rec_id = await auto_start_room_recording(rname, lk)
                        if rec_id:
                            logger.info(
                                "Supervisor started 2-way audio recording %s for room %s",
                                rec_id,
                                rname,
                            )

            # 2. Check for finalized recordings whose rooms have closed
            active_recs = await telephony_db.list_recordings(status="recording", limit=100)
            if active_recs:
                all_egress = await lk.list_egress(active=False)
                egress_by_id = {getattr(e, "egress_id", ""): e for e in all_egress}

                for rec in active_recs:
                    rname = rec.get("room_name", "")
                    egress_id = rec.get("egress_id", "")

                    # If room has closed
                    if rname not in active_room_names:
                        # Reconcile via LiveKit egress status if available
                        ejob = egress_by_id.get(egress_id)
                        if ejob:
                            status_val = str(getattr(ejob, "status", ""))
                            is_done = "COMPLETE" in status_val or getattr(ejob, "status", 0) == 3
                            duration = 0
                            if getattr(ejob, "started_at", 0) and getattr(ejob, "ended_at", 0):
                                duration = int((ejob.ended_at - ejob.started_at) / 1e9)

                            file_size = 0
                            file_key = None
                            file_results = getattr(ejob, "file_results", [])
                            if file_results:
                                file_size = getattr(file_results[0], "size", 0)
                                file_key = getattr(file_results[0], "filename", None)

                            await telephony_db.update_recording(
                                recording_id=rec["recording_id"],
                                status="completed" if is_done else "failed",
                                duration_seconds=duration,
                                file_size_bytes=file_size,
                                storage_object_key=file_key,
                            )
                            logger.info("Supervisor finalized closed call recording %s (%s)", rec["recording_id"], rname)
                            if is_done and file_key:
                                try:
                                    from app.services.tx_queue import enqueue_transcription
                                    await enqueue_transcription(rec["recording_id"])
                                except Exception as err:
                                    logger.debug("Supervisor auto-transcribe enqueue error: %s", err)


        except asyncio.CancelledError:
            break
        except Exception as e:
            if not _running:
                break
            logger.debug("Supervisor loop iteration encountered error: %s", e)

        if not _running:
            break
        # Poll every 10 seconds
        try:
            await asyncio.sleep(10)
        except asyncio.CancelledError:
            break


def start_recording_supervisor():
    """Start the recording supervisor background task."""
    global _supervisor_task
    if _supervisor_task is None or _supervisor_task.done():
        _supervisor_task = asyncio.create_task(_supervise_recordings_loop())


def stop_recording_supervisor():
    """Stop the recording supervisor background task."""
    global _running, _supervisor_task
    _running = False
    if _supervisor_task and not _supervisor_task.done():
        _supervisor_task.cancel()
