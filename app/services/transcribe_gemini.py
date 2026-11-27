"""Zero-Media Signed-R2-URL Gemini Call Transcription Service.

Generates short-lived (300s) AWS SigV4 presigned GET URLs for R2 audio objects
and passes them directly via `google.genai.types.Part.from_uri(...)` so zero
audio bytes traverse `lkdashboard` memory, disk, or FFmpeg.

Executes a strict 3-tier automatic multi-key + next-model failover chain via
`tx_key_pool`:
  - Tier 1: `gemini-3.5-transcribe` (`api_version="v1beta"`, `VERBATIM_DIARIZED` default or `SMART`)
  - Tier 2: `gemini-3.1-flash-lite` (`api_version="v1"`, verbatim original-script + speaker labels)
  - Tier 3: `gemini-3.5-flash-lite` (`api_version="v1"`, verbatim original-script + speaker labels)
"""

from __future__ import annotations

import asyncio
import logging
import os
import re
from dataclasses import dataclass
from typing import Any, Dict, List, Optional, Tuple

from app.services.db import telephony_db
from app.services.storage_r2 import storage_r2
from app.services.tx_key_pool import TxKeyPool, TxLease, tx_key_pool

logger = logging.getLogger("wasid.services.transcribe_gemini")

TIER_1_MODEL = "gemini-3.5-transcribe"
TIER_2_MODEL = "gemini-3.1-flash-lite"
TIER_3_MODEL = "gemini-3.5-flash-lite"

PRESIGNED_URL_TTL_SECONDS = 300

FLASH_LITE_VERBATIM_PROMPT = (
    "Transcribe this phone call verbatim with accurate speaker labels formatted as "
    "`[Speaker 1]: ...` and `[Speaker 2]: ...` on separate lines. "
    "ALWAYS write every spoken language in its original native script "
    "(e.g., Devanagari script for Hindi, native script for Marathi/Tamil/Telugu/Bengali/Gujarati/Arabic, "
    "English alphabet for English) — NEVER transliterate Hindi or other Indic speech into Latin/Romanized letters. "
    "Preserve exact meaning without summarizing. If there is no speech, reply with `[No speech detected in call recording]`."
)

_EXT_MIME_MAP: Dict[str, str] = {
    ".mp3": "audio/mpeg",
    ".ogg": "audio/ogg",
    ".oga": "audio/ogg",
    ".opus": "audio/ogg",
    ".m4a": "audio/mp4",
    ".mp4": "audio/mp4",
    ".wav": "audio/wav",
    ".webm": "audio/webm",
}


class TranscriptionFailedError(RuntimeError):
    """Raised when all healthy slots across all transcription tiers fail."""


@dataclass(frozen=True)
class TranscriptionResult:
    """Structured transcription result with non-secret attribution metadata."""

    text: str
    model: str
    slot_id: str
    mode: str


def _redact_sensitive(text: str) -> str:
    """Strip any presigned query parameters or API keys from error strings."""
    cleaned = re.sub(r"\?[^\s\"']*X-Amz-[^\s\"']*", "?<REDACTED>", text or "")
    cleaned = re.sub(r"(AIza[0-9A-Za-z_-]{10,})", "<REDACTED_KEY>", cleaned)
    return cleaned


def infer_audio_mime_type(object_key: str) -> str:
    """Infer IANA audio MIME type from storage object key."""
    lower = (object_key or "").strip().lower()
    for ext, mime in _EXT_MIME_MAP.items():
        if lower.endswith(ext):
            return mime
    return "audio/mpeg"


def _normalize_speaker_label(raw_label: Optional[str], mapping: Dict[str, str]) -> str:
    label = (raw_label or "").strip()
    if not label:
        return "Speaker 1"
    if label in mapping:
        return mapping[label]
    match = re.match(r"^spk:(\d+)$", label, flags=re.IGNORECASE)
    if match:
        friendly = f"Speaker {int(match.group(1)) + 1}"
    else:
        friendly = f"Speaker {len(mapping) + 1}"
    mapping[label] = friendly
    return friendly


def extract_transcript_from_response(response: Any, diarized: bool = False) -> str:
    """Parse `google-genai` response parts cleanly, formatting diarized speaker turns when present."""
    if response is None:
        return ""

    candidates = getattr(response, "candidates", None) or []
    parts: List[Any] = []
    if candidates:
        content = getattr(candidates[0], "content", None)
        parts = getattr(content, "parts", None) or []

    if parts:
        speaker_map: Dict[str, str] = {}
        turns: List[Tuple[Optional[str], str]] = []
        plain_chunks: List[str] = []

        for part in parts:
            at = getattr(part, "audio_transcription", None)
            if at is not None:
                seg_text = (
                    at.get("text") if isinstance(at, dict) else getattr(at, "text", None)
                ) or getattr(part, "text", None) or ""
                seg_text = str(seg_text).strip()
                raw_spk = at.get("speaker_label") if isinstance(at, dict) else getattr(at, "speaker_label", None)
                if seg_text:
                    if diarized or raw_spk is not None:
                        spk = _normalize_speaker_label(raw_spk, speaker_map)
                        if turns and turns[-1][0] == spk:
                            turns[-1] = (spk, f"{turns[-1][1]} {seg_text}".strip())
                        else:
                            turns.append((spk, seg_text))
                    else:
                        plain_chunks.append(seg_text)
                continue

            pt_text = (getattr(part, "text", None) or "").strip()
            if pt_text:
                plain_chunks.append(pt_text)

        if turns:
            return "\n".join(f"[{spk}]: {txt}" for spk, txt in turns if txt).strip()
        if plain_chunks:
            return " ".join(plain_chunks).strip() if not any("\n" in c for c in plain_chunks) else "\n".join(plain_chunks).strip()

    raw_text = (getattr(response, "text", None) or "").strip()
    return raw_text


class GeminiTranscriptionService:
    """Zero-media Gemini 3.5 Transcribe / Flash-Lite R2-URI transcription engine."""

    def __init__(self, key_pool: Optional[TxKeyPool] = None) -> None:
        self._pool = key_pool

    @property
    def pool(self) -> TxKeyPool:
        return self._pool or tx_key_pool

    @property
    def mode(self) -> str:
        raw = (os.getenv("GEMINI_TRANSCRIBE_MODE", "VERBATIM_DIARIZED") or "VERBATIM_DIARIZED").strip().upper()
        if raw in ("SMART", "VERBATIM_DIARIZED", "VERBATIM"):
            return raw
        return "VERBATIM_DIARIZED"

    @property
    def tier1_model(self) -> str:
        override = (os.getenv("GEMINI_TRANSCRIBE_MODEL") or "").strip()
        if override:
            # Strip legacy "models/" prefix or stale "-live" suffix if leftover in env
            clean = override.removeprefix("models/")
            if clean == "gemini-3.5-transcribe-live":
                return TIER_1_MODEL
            return clean
        return TIER_1_MODEL

    def is_configured(self) -> bool:
        """Return True if at least one transcription API key slot is available."""
        return len(self.pool.slots) > 0

    def _build_tier_specs(self) -> List[Tuple[str, str, str, bool]]:
        """Return ordered `(model, api_version, mode_label, is_transcribe_model)` failover tiers."""
        return [
            (self.tier1_model, "v1beta", self.mode, True),
            (TIER_2_MODEL, "v1", "FLASH_LITE_VERBATIM", False),
            (TIER_3_MODEL, "v1", "FLASH_LITE_VERBATIM", False),
        ]

    async def _invoke_gemini(
        self,
        *,
        api_key: str,
        api_version: str,
        model: str,
        presigned_url: str,
        mime_type: str,
        mode_label: str,
        is_transcribe_model: bool,
    ) -> str:
        """Execute a single `generate_content` call off the event loop via `Part.from_uri`."""
        from google import genai
        from google.genai import types

        part = types.Part.from_uri(file_uri=presigned_url, mime_type=mime_type)
        diarized = False

        if is_transcribe_model:
            if mode_label == "SMART":
                cfg = types.GenerateContentConfig(
                    audio_transcription_config=types.AudioTranscriptionConfig(mode="SMART")
                )
            elif mode_label == "VERBATIM":
                cfg = types.GenerateContentConfig(
                    audio_transcription_config=types.AudioTranscriptionConfig(mode="VERBATIM")
                )
            else:
                diarized = True
                cfg = types.GenerateContentConfig(
                    audio_transcription_config=types.AudioTranscriptionConfig(
                        mode="VERBATIM",
                        diarization=True,
                    )
                )
            contents: List[Any] = [part]
        else:
            cfg = types.GenerateContentConfig(temperature=0.0)
            contents = [FLASH_LITE_VERBATIM_PROMPT, part]

        def _sync_call() -> str:
            client = genai.Client(
                api_key=api_key,
                http_options=types.HttpOptions(api_version=api_version),
            )
            resp = client.models.generate_content(
                model=model,
                contents=contents,
                config=cfg,
            )
            return extract_transcript_from_response(resp, diarized=diarized)

        return await asyncio.to_thread(_sync_call)

    async def transcribe_r2_uri(
        self,
        object_key: str,
        mime_type: Optional[str] = None,
    ) -> TranscriptionResult:
        """Generate a 300s R2 presigned URL and fail over across all slots & 3 model tiers."""
        if not storage_r2.is_configured:
            raise TranscriptionFailedError("Cloudflare R2 storage is not configured")

        resolved_mime = mime_type or infer_audio_mime_type(object_key)
        presigned_url = storage_r2.generate_presigned_url(
            object_key,
            expires_in=PRESIGNED_URL_TTL_SECONDS,
            download=False,
            http_method="GET",
        )
        if not presigned_url:
            raise TranscriptionFailedError(f"Failed to generate presigned R2 URL for {object_key}")

        if not self.pool.slots:
            raise TranscriptionFailedError("No Gemini transcription API keys configured in TxKeyPool")

        tiers = self._build_tier_specs()
        errors: List[str] = []

        for model, api_version, mode_label, is_tx in tiers:
            tried_slots: set[str] = set()
            max_slot_attempts = len(self.pool.slots)

            for _ in range(max_slot_attempts):
                lease: Optional[TxLease] = self.pool.acquire(
                    model=model,
                    exclude_slots=tried_slots,
                    allow_cooldown_fallback=False,
                )
                if lease is None:
                    break
                tried_slots.add(lease.slot_id)

                try:
                    logger.info(
                        "Submitting R2 URI transcription (key=%s, mime=%s, model=%s, api=%s, slot=%s, mode=%s)",
                        object_key,
                        resolved_mime,
                        model,
                        api_version,
                        lease.slot_id,
                        mode_label,
                    )
                    transcript = await self._invoke_gemini(
                        api_key=lease.api_key,
                        api_version=api_version,
                        model=model,
                        presigned_url=presigned_url,
                        mime_type=resolved_mime,
                        mode_label=mode_label,
                        is_transcribe_model=is_tx,
                    )
                    self.pool.release(lease)

                    final_text = (transcript or "").strip() or "[No speech detected in call recording]"
                    logger.info(
                        "Transcription succeeded (model=%s, slot=%s, chars=%d)",
                        model,
                        lease.slot_id,
                        len(final_text),
                    )
                    return TranscriptionResult(
                        text=final_text,
                        model=model,
                        slot_id=lease.slot_id,
                        mode=mode_label,
                    )
                except Exception as exc:
                    kind = self.pool.report_error(lease, exc=exc)
                    safe_err = _redact_sensitive(str(exc))[:180]
                    errors.append(f"{model}@{lease.slot_id}({kind}): {safe_err}")
                    logger.warning(
                        "Transcription attempt failed (model=%s, slot=%s, class=%s): %s",
                        model,
                        lease.slot_id,
                        kind,
                        safe_err,
                    )

        raise TranscriptionFailedError(
            "All healthy keys and failover models exhausted: " + "; ".join(errors[-6:])
        )

    async def transcribe_recording(
        self,
        recording_id: str,
        force: bool = False,
        already_claimed: bool = False,
        raise_on_error: bool = False,
    ) -> Optional[str]:
        """Transcribe a recording via R2 presigned URI and persist result to PostgreSQL."""
        try:
            rec = await telephony_db.get_recording(recording_id)
            if not rec:
                logger.warning("Recording %s not found in database", recording_id)
                return None

            if rec.get("transcription") and not force and not already_claimed:
                logger.debug("Recording %s already has transcription", recording_id)
                return rec.get("transcription")

            object_key = rec.get("storage_object_key")
            if not object_key:
                msg = f"No R2 storage_object_key available for recording {recording_id}"
                logger.error(msg)
                if raise_on_error:
                    raise TranscriptionFailedError(msg)
                await telephony_db.update_recording_transcription(recording_id, "", status="failed")
                return None

            if not already_claimed:
                await telephony_db.update_recording_transcription(recording_id, "", status="transcribing")

            result = await self.transcribe_r2_uri(object_key=object_key)
            await telephony_db.update_recording_transcription(
                recording_id,
                result.text,
                status="completed",
            )
            logger.info(
                "Persisted transcription for %s (model=%s, slot=%s, chars=%d)",
                recording_id,
                result.model,
                result.slot_id,
                len(result.text),
            )
            return result.text

        except Exception as exc:
            safe_err = _redact_sensitive(str(exc))[:300]
            if raise_on_error:
                raise
            logger.exception("Unhandled error in transcribe_recording for %s: %s", recording_id, safe_err)
            try:
                await telephony_db.update_recording_transcription(recording_id, "", status="failed")
            except Exception:
                pass
            return None


gemini_transcribe = GeminiTranscriptionService()
