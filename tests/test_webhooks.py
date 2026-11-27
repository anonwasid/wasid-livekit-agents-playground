"""Unit tests for LiveKit Webhook Handler, Fail-Closed Auth, Entitlements, and 2-Way Audio Egress."""

import base64
import hashlib
import uuid
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from fastapi.testclient import TestClient
from livekit import api
from sqlalchemy import text

from app.main import app
from app.routes.webhooks import auto_start_room_recording
from app.services.db import CANONICAL_HQ_TENANT_ID, telephony_db
from app.services.livekit import LiveKitClient


async def _ensure_customer_subscriptions_table():
    await telephony_db.init_db()
    sessionmaker = telephony_db.get_sessionmaker()
    async with sessionmaker() as session:
        async with session.begin():
            await session.execute(
                text(
                    "CREATE TABLE IF NOT EXISTS customer_subscriptions ("
                    "id TEXT PRIMARY KEY, "
                    "tenant_id TEXT NOT NULL, "
                    "sku TEXT NOT NULL, "
                    "status TEXT NOT NULL, "
                    "current_period_end TIMESTAMP NULL"
                    ")"
                )
            )


def _mock_lk_for_room_composite(egress_id: str = "EG_room_mix_123"):
    lk = MagicMock()
    lk.start_room_composite_egress = AsyncMock(return_value=MagicMock(egress_id=egress_id))
    lk.start_track_composite_egress = AsyncMock(
        side_effect=AssertionError("TrackCompositeEgress only captures 1 track; must use 2-way RoomComposite audio_only")
    )
    return lk


def test_webhook_rejects_missing_or_invalid_signature():
    payload = b'{"event":"room_started","room":{"name":"sip-in-+918065355408_unauth"}}'
    with TestClient(app, raise_server_exceptions=False) as client:
        # Missing Authorization header -> 401
        r_missing = client.post("/api/webhooks/livekit", content=payload)
        assert r_missing.status_code == 401

        # Invalid/forged JWT Authorization header -> 401
        r_invalid = client.post(
            "/api/webhooks/livekit",
            content=payload,
            headers={"Authorization": "Bearer invalid.jwt.signature"},
        )
        assert r_invalid.status_code == 401


@pytest.mark.asyncio
async def test_non_entitled_tenant_and_hq_default_skip_egress(monkeypatch):
    # 1. HQ defaults to RECORD_ADMIN_CALLS=false -> zero Egress
    monkeypatch.delenv("RECORD_ADMIN_CALLS", raising=False)
    lk_hq = _mock_lk_for_room_composite()
    room_hq = f"sip-in-+918065355408_{uuid.uuid4().hex[:6]}"
    rec_hq = await auto_start_room_recording(room_hq, lk_hq)
    assert rec_hq is None
    lk_hq.start_room_composite_egress.assert_not_awaited()
    lk_hq.start_track_composite_egress.assert_not_awaited()
    assert await telephony_db.get_recording_by_room(room_hq) is None

    # 2. Customer tenant without ADDON_RECORDING -> zero Egress
    await _ensure_customer_subscriptions_table()
    customer_did = "+918099887766"
    customer_tid = f"TCUST_{uuid.uuid4().hex[:8]}"
    await telephony_db.upsert_did_routing(
        did=customer_did,
        agent_id="wasid-customer-master",
        tenant_id=customer_tid,
        tenant_name="Non-Entitled Tenant",
    )
    room_cust = f"sip-in-_918009128306_{uuid.uuid4().hex[:6]}"
    await telephony_db.record_call_start(
        call_id=f"call_{uuid.uuid4().hex[:8]}",
        room_name=room_cust,
        direction="inbound",
        caller_did="+918009128306",
        callee_did=customer_did,
        agent_id="wasid-customer-master",
        tenant_id=customer_tid,
    )
    lk_cust = _mock_lk_for_room_composite()
    rec_cust = await auto_start_room_recording(room_cust, lk_cust)
    assert rec_cust is None
    lk_cust.start_room_composite_egress.assert_not_awaited()
    lk_cust.start_track_composite_egress.assert_not_awaited()
    assert await telephony_db.get_recording_by_room(room_cust) is None


@pytest.mark.asyncio
async def test_entitled_tenant_triggers_two_way_ogg_audio_egress():
    await _ensure_customer_subscriptions_table()
    entitled_tid = f"TENT_{uuid.uuid4().hex[:8]}"
    sessionmaker = telephony_db.get_sessionmaker()
    async with sessionmaker() as session:
        async with session.begin():
            await session.execute(
                text(
                    "INSERT INTO customer_subscriptions (id, tenant_id, sku, status, current_period_end) "
                    "VALUES (:id, :tid, 'ADDON_RECORDING', 'active', NULL)"
                ),
                {"id": uuid.uuid4().hex, "tid": entitled_tid},
            )

    room_name = f"sip-in-_918009128306_{uuid.uuid4().hex[:6]}"
    await telephony_db.record_call_start(
        call_id=f"call_{uuid.uuid4().hex[:8]}",
        room_name=room_name,
        direction="inbound",
        caller_did="+918009128306",
        callee_did="+918011223344",
        agent_id="wasid-customer-master",
        tenant_id=entitled_tid,
    )
    lk = _mock_lk_for_room_composite(egress_id="EG_entitled_123")

    rec_id = await auto_start_room_recording(room_name, lk)
    assert rec_id is not None
    lk.start_track_composite_egress.assert_not_awaited()
    lk.start_room_composite_egress.assert_awaited_once()
    kwargs = lk.start_room_composite_egress.call_args.kwargs
    assert kwargs["room_name"] == room_name
    assert kwargs["audio_only"] is True
    assert kwargs["video_only"] is False
    assert kwargs["layout"] == ""
    assert "custom_base_url" not in kwargs
    assert kwargs["file_type"] == api.EncodedFileType.OGG
    assert kwargs["output_filename"].endswith(".ogg")

    rec = await telephony_db.get_recording(rec_id)
    assert rec is not None
    assert rec["tenant_id"] == entitled_tid
    assert rec["egress_id"] == "EG_entitled_123"
    assert rec["storage_object_key"].endswith(".ogg")


@pytest.mark.asyncio
async def test_hq_did_attributes_to_canonical_taax_and_uses_ogg_when_enabled(monkeypatch):
    monkeypatch.setenv("RECORD_ADMIN_CALLS", "true")
    lk = _mock_lk_for_room_composite(egress_id="EG_hq_test_123")
    room_name = f"sip-in-+918065355408_{uuid.uuid4().hex[:6]}"

    rec_id = await auto_start_room_recording(room_name, lk)
    assert rec_id is not None
    assert rec_id.startswith("rec_")
    assert "inbound" in rec_id

    lk.start_track_composite_egress.assert_not_awaited()
    lk.start_room_composite_egress.assert_awaited_once()
    call_args = lk.start_room_composite_egress.call_args.kwargs
    assert call_args["room_name"] == room_name
    assert call_args["audio_only"] is True
    assert call_args["layout"] == ""
    assert "custom_base_url" not in call_args
    assert call_args["file_type"] == api.EncodedFileType.OGG
    assert call_args["output_filename"].endswith(".ogg")

    rec = await telephony_db.get_recording(rec_id)
    assert rec is not None
    assert rec["room_name"] == room_name
    assert rec["direction"] == "inbound"
    assert rec["did_number"] == "+918065355408"
    assert rec["tenant_id"] == CANONICAL_HQ_TENANT_ID
    assert rec["egress_id"] == "EG_hq_test_123"

    # Backward read compatibility for HQ queries (TAAX454779732 & legacy ADMIN)
    assert any(r["recording_id"] == rec_id for r in await telephony_db.list_recordings(tenant_id="ADMIN"))
    assert any(r["recording_id"] == rec_id for r in await telephony_db.list_recordings(tenant_id=CANONICAL_HQ_TENANT_ID))


@pytest.mark.asyncio
async def test_auto_start_outbound_call_recording(monkeypatch):
    monkeypatch.setenv("RECORD_ADMIN_CALLS", "true")
    lk = _mock_lk_for_room_composite(egress_id="EG_outbound_test_456")
    room_name = f"sip-out-1726000000-{uuid.uuid4().hex[:6]}"

    rec_id = await auto_start_room_recording(room_name, lk)
    assert rec_id is not None
    assert "outbound" in rec_id

    lk.start_room_composite_egress.assert_awaited_once()
    call_args = lk.start_room_composite_egress.call_args.kwargs
    assert call_args["audio_only"] is True
    assert call_args["layout"] == ""
    assert call_args["file_type"] == api.EncodedFileType.OGG
    rec = await telephony_db.get_recording(rec_id)
    assert rec is not None
    assert rec["direction"] == "outbound"
    assert rec["tenant_id"] == CANONICAL_HQ_TENANT_ID


@pytest.mark.asyncio
async def test_livekit_client_room_composite_uses_ogg_without_layout():
    client = LiveKitClient()
    fake_api = MagicMock()
    fake_api.egress.start_room_composite_egress = AsyncMock(return_value=MagicMock(egress_id="EG_pb_check"))
    client._get_api = AsyncMock(return_value=fake_api)

    res = await client.start_room_composite_egress(
        room_name="sip-in-test",
        output_filename="recordings/test.ogg",
        layout="",
        audio_only=True,
        video_only=False,
        s3_bucket="bucket",
        s3_endpoint="https://r2.example.com",
        s3_access_key="ak",
        s3_secret="sk",
        file_type=api.EncodedFileType.OGG,
    )
    assert res.egress_id == "EG_pb_check"
    req = fake_api.egress.start_room_composite_egress.call_args.args[0]
    assert isinstance(req, api.RoomCompositeEgressRequest)
    assert req.room_name == "sip-in-test"
    assert req.audio_only is True
    assert req.layout == ""
    assert req.custom_base_url == ""
    assert req.file_outputs[0].file_type == api.EncodedFileType.OGG
    assert req.file_outputs[0].filepath == "recordings/test.ogg"


@pytest.mark.asyncio
async def test_verified_webhook_accepts_valid_jwt():
    payload = '{"event":"room_finished","room":{"name":"sip-in-verified-123","duration":5}}'
    sha_b64 = base64.b64encode(hashlib.sha256(payload.encode()).digest()).decode()
    token = (
        api.AccessToken("test-key", "test-secret")
        .with_grants(api.VideoGrants(room_admin=True))
        .with_sha256(sha_b64)
        .to_jwt()
    )
    with patch("app.routes.webhooks.telephony_db.record_call_end", new=AsyncMock(return_value=None)) as mock_end:
        with TestClient(app, raise_server_exceptions=False) as client:
            resp = client.post(
                "/api/webhooks/livekit",
                content=payload.encode(),
                headers={"Authorization": token},
            )
        assert resp.status_code == 200
        mock_end.assert_awaited_once()


@pytest.mark.asyncio
async def test_auto_start_skips_non_phone_rooms():
    lk = _mock_lk_for_room_composite()
    rec_id = await auto_start_room_recording("regular-web-conference-123", lk)
    assert rec_id is None
    lk.start_room_composite_egress.assert_not_awaited()


def test_extract_call_numbers_comprehensive():
    from app.routes.webhooks import extract_call_numbers
    
    # Inbound call with underscore prefix
    caller, callee, did = extract_call_numbers("sip-in-_918009128306_McDm7ArZ6mqj", is_inbound=True)
    assert caller == "+918009128306"
    assert callee == "+918065355408"
    assert did == "+918065355408"

    # Inbound call with plus prefix
    caller, callee, did = extract_call_numbers("sip-in-_+918065355408_RnDLfPfnVHqv", is_inbound=True)
    assert caller == "+918065355408"
    assert callee == "+918065355408"

    # Outbound call
    caller, callee, did = extract_call_numbers("call-out-1726000000-ef8169", is_inbound=False)
    assert caller == "+918065355408"
    assert callee == "+1726000000"

    # Outbound SIP call
    caller, callee, did = extract_call_numbers("sip-out-+919876543210-abc", is_inbound=False)
    assert caller == "+918065355408"
    assert callee == "+919876543210"


@pytest.mark.asyncio
async def test_mp3_download_redirects_with_mp3_extension(client, auth_headers):
    from unittest.mock import patch
    from app.services.storage_r2 import storage_r2

    # Create test recording in database
    rec_id = f"rec_test_mp3_{uuid.uuid4().hex[:8]}"
    await telephony_db.create_recording(
        recording_id=rec_id,
        room_name="sip-in-_918009128306_test",
        direction="inbound",
        caller_number="+918009128306",
        callee_number="+918065355408",
        did_number="+918065355408",
        status="completed",
        storage_bucket="n8n-production-backups",
        storage_object_key=f"recordings/2026/09/15/inbound/{rec_id}.mp3",
    )

    with patch.object(storage_r2, "generate_presigned_url", return_value="https://r2.test/download.mp3"):
        r = client.get(f"/egress/{rec_id}/download", headers=auth_headers, follow_redirects=False)
        assert r.status_code == 307
        loc = r.headers.get("location", "")
        assert ".mp3" in loc


@pytest.mark.asyncio
async def test_concurrent_room_started_and_participant_joined_starts_single_egress(monkeypatch):
    import asyncio
    from app.routes import webhooks as wh

    monkeypatch.setenv("RECORD_ADMIN_CALLS", "true")
    wh._PROCESSED_WEBHOOK_IDS.clear()
    wh._ROOM_RECORDING_LOCKS.clear()

    room_name = f"sip-in-+918065355408_{uuid.uuid4().hex[:8]}"
    lk = _mock_lk_for_room_composite(egress_id="EG_concurrent_once")

    ev_room = MagicMock(id=f"EV_{uuid.uuid4().hex[:8]}", event="room_started", room=MagicMock(name=room_name))
    ev_room.room.name = room_name
    ev_part = MagicMock(
        id=f"EV_{uuid.uuid4().hex[:8]}",
        event="participant_joined",
        room=MagicMock(name=room_name),
        participant=MagicMock(identity="sip_+918009128306"),
    )
    ev_part.room.name = room_name

    orig_create = telephony_db.create_recording
    create_spy = AsyncMock(side_effect=orig_create)

    with patch("app.routes.webhooks.get_livekit_client", return_value=lk), \
         patch.object(telephony_db, "create_recording", create_spy):
        r1, r2 = await asyncio.gather(
            wh.process_verified_event(ev_room),
            wh.process_verified_event(ev_part),
        )

    assert r1.status_code == 200
    assert r2.status_code == 200
    create_spy.assert_awaited_once()
    lk.start_room_composite_egress.assert_awaited_once()
    assert wh._ROOM_RECORDING_LOCKS == {}


@pytest.mark.asyncio
async def test_duplicate_egress_ended_event_id_runs_once():
    from app.routes import webhooks as wh

    wh._PROCESSED_WEBHOOK_IDS.clear()
    rec_id = f"rec_dedupe_{uuid.uuid4().hex[:8]}"
    egress_id = f"EG_dedupe_{uuid.uuid4().hex[:8]}"
    room_name = f"sip-in-+918065355408_{uuid.uuid4().hex[:8]}"
    await telephony_db.create_recording(
        recording_id=rec_id,
        room_name=room_name,
        egress_id=egress_id,
        direction="inbound",
        caller_number="+918009128306",
        callee_number="+918065355408",
        did_number="+918065355408",
        status="recording",
    )

    f0 = MagicMock(size=12345, filename="recordings/2026/11/27/inbound/dedupe.ogg")
    egress_info = MagicMock(
        egress_id=egress_id,
        room_name=room_name,
        status=api.EgressStatus.EGRESS_COMPLETE,
        started_at=1_000_000_000,
        ended_at=10_000_000_000,
        file_results=[f0],
        error=None,
    )
    ev = MagicMock(id=f"EV_DUP_{uuid.uuid4().hex[:8]}", event="egress_ended", egress_info=egress_info)

    with patch("app.routes.webhooks.get_livekit_client", return_value=MagicMock()), \
         patch.object(telephony_db, "update_recording", new=AsyncMock(return_value={})) as mock_upd, \
         patch.object(telephony_db, "record_call_end", new=AsyncMock(return_value=None)), \
         patch("app.routes.webhooks._background_convert_mp3", new=AsyncMock(return_value=None)) as mock_mp3, \
         patch("app.routes.webhooks._background_transcribe", new=AsyncMock(return_value=None)) as mock_tx:
        r1 = await wh.process_verified_event(ev)
        r2 = await wh.process_verified_event(ev)
        import asyncio
        await asyncio.sleep(0)

    assert r1.status_code == 200
    assert r2.status_code == 200
    mock_upd.assert_awaited_once()
    mock_mp3.assert_awaited_once_with(rec_id, "recordings/2026/11/27/inbound/dedupe.ogg")
    mock_tx.assert_awaited_once_with(rec_id)


@pytest.mark.asyncio
async def test_egress_bot_participant_joined_skips_auto_recording():
    from app.routes import webhooks as wh

    wh._PROCESSED_WEBHOOK_IDS.clear()
    room_mock = MagicMock()
    room_mock.name = "sip-in-+918065355408_egressbot"
    ev = MagicMock(
        id=f"EV_EG_{uuid.uuid4().hex[:8]}",
        event="participant_joined",
        room=room_mock,
        participant=MagicMock(identity="EG_abc123"),
    )

    with patch("app.routes.webhooks.auto_start_room_recording", new=AsyncMock(return_value=None)) as mock_auto:
        resp = await wh.process_verified_event(ev)

    assert resp.status_code == 200
    mock_auto.assert_not_awaited()


@pytest.mark.asyncio
async def test_transient_exception_evicts_event_id_and_allows_retry():
    from app.routes import webhooks as wh

    wh._PROCESSED_WEBHOOK_IDS.clear()
    ev_id = f"EV_RETRY_{uuid.uuid4().hex[:8]}"
    room_mock = MagicMock()
    room_mock.name = "sip-in-+918065355408_retrytest"
    ev = MagicMock(id=ev_id, event="room_started", room=room_mock)

    with patch("app.routes.webhooks.get_livekit_client", return_value=MagicMock()), \
         patch(
             "app.routes.webhooks.auto_start_room_recording",
             new=AsyncMock(side_effect=[RuntimeError("transient DB error"), "rec_retry_ok"]),
         ) as mock_auto:
        with pytest.raises(RuntimeError, match="transient DB error"):
            await wh.process_verified_event(ev)

        assert ev_id not in wh._PROCESSED_WEBHOOK_IDS
        resp = await wh.process_verified_event(ev)

    assert resp.status_code == 200
    assert ev_id in wh._PROCESSED_WEBHOOK_IDS
    assert mock_auto.await_count == 2



