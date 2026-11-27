"""WASID Telephony Database & Repository Layer.

Provides the PostgreSQL global source of truth for:
  - DID Routings (did <-> tenant <-> canonical agent <-> dispatch rule)
  - Call Records (unique room <-> direction <-> caller <-> callee <-> duration <-> lifecycle)

Supports PostgreSQL via asyncpg with graceful SQLite fallback for tests and local dev.
"""

import json
import logging
import os
import re
from datetime import datetime, timezone, timedelta
from typing import Any, Dict, List, Optional

from sqlalchemy import (
    Boolean,
    Column,
    DateTime,
    Integer,
    String,
    Text,
    select,
    func,
    desc,
    or_,
    text,
    update,
)
from sqlalchemy.ext.asyncio import (
    AsyncEngine,
    AsyncSession,
    async_sessionmaker,
    create_async_engine,
)
from sqlalchemy.orm import declarative_base

logger = logging.getLogger(__name__)

Base = declarative_base()

CANONICAL_HQ_TENANT_ID = "TAAX454779732"
HQ_DID_NUMBER = "+918065355408"
HQ_TENANT_ALIASES = frozenset({CANONICAL_HQ_TENANT_ID, "ADMIN", "wasid-hq", "default", "platform", ""})
HQ_QUERY_TENANTS = (CANONICAL_HQ_TENANT_ID, "ADMIN", "wasid-hq")


def normalize_hq_tenant_id(
    tenant_id: Optional[str],
    did_number: Optional[str] = None,
    *,
    preserve_legacy_admin: bool = False,
) -> str:
    """Normalize HQ tenant aliases ('wasid-hq', 'ADMIN', empty/default) to canonical TAAX454779732."""
    tid = (tenant_id or "").strip()
    if preserve_legacy_admin and tid.upper() == "ADMIN":
        return "ADMIN"
    if not tid or tid in ("wasid-hq", "default", "None", "platform") or tid.upper() == "ADMIN":
        return CANONICAL_HQ_TENANT_ID
    if did_number == HQ_DID_NUMBER and tid in HQ_TENANT_ALIASES:
        return CANONICAL_HQ_TENANT_ID
    return tid


class DidRoutingRecord(Base):
    """Authoritative DID routing table in PostgreSQL."""

    __tablename__ = "did_routings"

    did = Column(String(32), primary_key=True, index=True)
    tenant_id = Column(String(64), nullable=False, index=True, default=CANONICAL_HQ_TENANT_ID)
    tenant_name = Column(String(128), nullable=False, default="WASID HQ")
    agent_id = Column(String(64), nullable=False, default="wasid-ai-automation-master")
    provider = Column(String(32), nullable=False, default="vobiz")
    inbound_trunk_id = Column(String(64), nullable=True)
    dispatch_rule_id = Column(String(64), nullable=True)
    room_prefix = Column(String(32), nullable=False, default="sip-in-")
    is_active = Column(Boolean, nullable=False, default=True)
    created_at = Column(DateTime(timezone=True), default=lambda: datetime.now(timezone.utc))
    updated_at = Column(
        DateTime(timezone=True),
        default=lambda: datetime.now(timezone.utc),
        onupdate=lambda: datetime.now(timezone.utc),
    )

    def to_dict(self) -> Dict[str, Any]:
        return {
            "did": self.did,
            "tenant_id": self.tenant_id,
            "tenant_name": self.tenant_name,
            "agent_id": self.agent_id,
            "provider": self.provider,
            "inbound_trunk_id": self.inbound_trunk_id or "",
            "dispatch_rule_id": self.dispatch_rule_id or "",
            "room_prefix": self.room_prefix,
            "is_active": self.is_active,
            "created_at": self.created_at.isoformat() if self.created_at else None,
            "updated_at": self.updated_at.isoformat() if self.updated_at else None,
        }


class CallRecord(Base):
    """Authoritative Call lifecycle table in PostgreSQL."""

    __tablename__ = "calls"

    call_id = Column(String(64), primary_key=True, index=True)
    tenant_id = Column(String(64), nullable=False, index=True, default=CANONICAL_HQ_TENANT_ID)
    room_name = Column(String(128), nullable=False, index=True)
    direction = Column(String(16), nullable=False, default="inbound")  # inbound / outbound
    caller_did = Column(String(32), nullable=False, default="")
    callee_did = Column(String(32), nullable=False, default="")
    agent_id = Column(String(64), nullable=False, default="wasid-ai-automation-master")
    duration_seconds = Column(Integer, nullable=False, default=0)
    status = Column(String(32), nullable=False, default="initiated")  # initiated, active, completed, failed
    outcome = Column(String(64), nullable=True)
    transcript = Column(Text, nullable=True)
    metadata_json = Column(Text, nullable=False, default="{}")
    created_at = Column(DateTime(timezone=True), default=lambda: datetime.now(timezone.utc))
    ended_at = Column(DateTime(timezone=True), nullable=True)

    def to_dict(self) -> Dict[str, Any]:
        return {
            "call_id": self.call_id,
            "tenant_id": self.tenant_id,
            "room_name": self.room_name,
            "direction": self.direction,
            "caller_did": self.caller_did,
            "callee_did": self.callee_did,
            "agent_id": self.agent_id,
            "duration_seconds": self.duration_seconds,
            "status": self.status,
            "outcome": self.outcome,
            "transcript": self.transcript,
            "metadata_json": self.metadata_json,
            "created_at": self.created_at.isoformat() if self.created_at else None,
            "ended_at": self.ended_at.isoformat() if self.ended_at else None,
        }


class CallRecordingRecord(Base):
    """Authoritative Call Recording table in PostgreSQL."""

    __tablename__ = "call_recordings"

    id = Column(Integer, primary_key=True, autoincrement=True)
    recording_id = Column(String(64), unique=True, index=True, nullable=False)
    call_id = Column(String(64), index=True, nullable=True)
    room_name = Column(String(128), index=True, nullable=False)
    egress_id = Column(String(64), index=True, nullable=True)
    direction = Column(String(16), nullable=False, default="inbound")  # inbound / outbound
    caller_number = Column(String(32), nullable=False, default="")
    callee_number = Column(String(32), nullable=False, default="")
    did_number = Column(String(32), nullable=False, default="")
    tenant_id = Column(String(64), nullable=False, index=True, default=CANONICAL_HQ_TENANT_ID)
    agent_id = Column(String(64), nullable=False, default="wasid-ai-automation-master")
    status = Column(String(32), nullable=False, default="recording")  # recording, completed, failed, deleted
    duration_seconds = Column(Integer, nullable=False, default=0)
    file_size_bytes = Column(Integer, nullable=False, default=0)
    storage_provider = Column(String(32), nullable=False, default="cloudflare_r2")
    storage_bucket = Column(String(128), nullable=False, default="n8n-production-backups")
    storage_object_key = Column(String(256), nullable=True)
    media_url = Column(String(512), nullable=True)
    started_at = Column(DateTime(timezone=True), default=lambda: datetime.now(timezone.utc))
    ended_at = Column(DateTime(timezone=True), nullable=True)
    error_message = Column(Text, nullable=True)
    metadata_json = Column(Text, nullable=False, default="{}")
    media_status = Column(String(32), nullable=False, default="available")  # available, expired, deleted
    transcription = Column(Text, nullable=True)
    transcription_status = Column(String(32), nullable=False, default="pending")  # pending, transcribing, completed, failed, expired

    def to_dict(self) -> Dict[str, Any]:
        return {
            "id": self.id,
            "recording_id": self.recording_id,
            "call_id": self.call_id,
            "room_name": self.room_name,
            "egress_id": self.egress_id,
            "direction": self.direction,
            "caller_number": self.caller_number,
            "callee_number": self.callee_number,
            "did_number": self.did_number,
            "tenant_id": self.tenant_id,
            "agent_id": self.agent_id,
            "status": self.status,
            "media_status": self.media_status or "available",
            "duration_seconds": self.duration_seconds,
            "file_size_bytes": self.file_size_bytes,
            "storage_provider": self.storage_provider,
            "storage_bucket": self.storage_bucket,
            "storage_object_key": self.storage_object_key,
            "media_url": self.media_url,
            "download_url": f"https://lkdashboard.wasidai.com/api/v1/egress/{self.recording_id}/download" if self.recording_id else None,
            "started_at": self.started_at.isoformat() if self.started_at else None,
            "ended_at": self.ended_at.isoformat() if self.ended_at else None,
            "error_message": self.error_message,
            "metadata_json": self.metadata_json,
            "transcription": self.transcription,
            "transcription_status": self.transcription_status or "pending",
        }


# No synthetic or fabricated seed DIDs in production. Authoritative data flows solely from PostgreSQL.
CANONICAL_DID_SEEDS: List[Dict[str, Any]] = []

SYNTHETIC_SEED_DIDS = {
    "+971501234567",
    "+97141234567",
    "+971501112233",
    "+97143435333",
    "+97143435334",
    "+97143624788",
    "+1800WASIDAI",
    "+91800WASIDAI",
    "+18005559999",
}


class TelephonyDatabase:
    """Async database repository for LiveKit Telephony routing and calls."""

    def __init__(self):
        self._engine: Optional[AsyncEngine] = None
        self._sessionmaker: Optional[async_sessionmaker[AsyncSession]] = None
        self._initialized: bool = False

    def get_database_url(self) -> str:
        """Resolve database URL, adapting PostgreSQL URLs to asyncpg."""
        url = os.getenv("DATABASE_URL")
        if url:
            if url.startswith("postgres://"):
                url = url.replace("postgres://", "postgresql+asyncpg://", 1)
            elif url.startswith("postgresql://") and not url.startswith("postgresql+asyncpg://"):
                url = url.replace("postgresql://", "postgresql+asyncpg://", 1)
            return url

        # Fallback to local SQLite for local testing only
        db_path = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "..", "wasid_telephony.db"))
        return f"sqlite+aiosqlite:///{db_path}"

    def get_engine(self) -> AsyncEngine:
        if self._engine is None:
            url = self.get_database_url()
            connect_args = {}
            if "sqlite" in url:
                connect_args["check_same_thread"] = False
            self._engine = create_async_engine(
                url,
                echo=False,
                future=True,
                connect_args=connect_args,
            )
        return self._engine

    def get_sessionmaker(self) -> async_sessionmaker[AsyncSession]:
        if self._sessionmaker is None:
            engine = self.get_engine()
            self._sessionmaker = async_sessionmaker(
                bind=engine,
                class_=AsyncSession,
                expire_on_commit=False,
                autoflush=False,
            )
        return self._sessionmaker

    async def init_db(self) -> None:
        """Initialize database schema and purge legacy synthetic seed DIDs."""
        if self._initialized:
            return

        engine = self.get_engine()
        db_url = self.get_database_url()
        async with engine.begin() as conn:
            await conn.run_sync(Base.metadata.create_all)
            if "postgresql" in db_url:
                try:
                    await conn.execute(text("ALTER TABLE call_recordings ADD COLUMN IF NOT EXISTS transcription TEXT;"))
                    await conn.execute(text("ALTER TABLE call_recordings ADD COLUMN IF NOT EXISTS transcription_status VARCHAR(32) DEFAULT 'pending';"))
                    await conn.execute(text("ALTER TABLE call_recordings ADD COLUMN IF NOT EXISTS media_status VARCHAR(32) DEFAULT 'available';"))
                except Exception as ex:
                    logger.debug("PostgreSQL column migration notice: %s", ex)
            else:
                for col_ddl in (
                    "ALTER TABLE call_recordings ADD COLUMN transcription TEXT;",
                    "ALTER TABLE call_recordings ADD COLUMN transcription_status VARCHAR(32) DEFAULT 'pending';",
                    "ALTER TABLE call_recordings ADD COLUMN media_status VARCHAR(32) DEFAULT 'available';",
                ):
                    try:
                        await conn.execute(text(col_ddl))
                    except Exception:
                        pass

            # Composite tenant/phone query indexes (safe idempotent migrations on PG & SQLite)
            for idx_ddl in (
                "CREATE INDEX IF NOT EXISTS ix_call_recordings_tenant_started ON call_recordings (tenant_id, started_at DESC);",
                "CREATE INDEX IF NOT EXISTS ix_call_recordings_tenant_caller ON call_recordings (tenant_id, caller_number);",
                "CREATE INDEX IF NOT EXISTS ix_call_recordings_tenant_callee ON call_recordings (tenant_id, callee_number);",
                "CREATE INDEX IF NOT EXISTS ix_call_recordings_tenant_did ON call_recordings (tenant_id, did_number);",
            ):
                try:
                    await conn.execute(text(idx_ddl))
                except Exception as idx_err:
                    logger.debug("Index creation notice: %s", idx_err)

        if "postgresql" in db_url:
            await self.ensure_active_room_unique_index()

        # Purge legacy mock/synthetic seed records from database
        sessionmaker = self.get_sessionmaker()
        async with sessionmaker() as session:
            async with session.begin():
                result = await session.execute(select(DidRoutingRecord))
                existing = {row.did: row for row in result.scalars()}

                for did, row in list(existing.items()):
                    if did in SYNTHETIC_SEED_DIDS or row.tenant_id in ("CIT49119004", "TZEE794100737"):
                        await session.delete(row)
                        del existing[did]

                # Backfill historical recordings: Tenant ID and dual-sided contact numbers
                recs_res = await session.execute(select(CallRecordingRecord))
                for rec in recs_res.scalars():
                    rname = rec.room_name or ""
                    is_inbound = rec.direction == "inbound"
                    match = re.search(r'(?:sip-in|call-out|sip-out)[-_]+(?:\+)?(\d{10,15})', rname)
                    phone = f"+{match.group(1)}" if match else ""

                    # 1. Tenant ID attribution: normalize HQ aliases and HQ DID to canonical TAAX454779732
                    if (
                        not rec.tenant_id
                        or rec.tenant_id in HQ_TENANT_ALIASES
                        or rec.tenant_id == "None"
                        or (rec.did_number == HQ_DID_NUMBER and rec.tenant_id in HQ_TENANT_ALIASES)
                    ):
                        rec.tenant_id = CANONICAL_HQ_TENANT_ID

                    # 2. Contact numbers: ONLY backfill legacy HQ records (never overwrite custom tenant DIDs/numbers)
                    if rec.tenant_id == CANONICAL_HQ_TENANT_ID and (
                        not rec.did_number or rec.did_number == HQ_DID_NUMBER
                    ):
                        if is_inbound:
                            if phone and phone != HQ_DID_NUMBER:
                                rec.caller_number = phone
                            elif not rec.caller_number or rec.caller_number in ("Inbound Caller", HQ_DID_NUMBER):
                                rec.caller_number = phone or "+918009128306"
                            rec.callee_number = HQ_DID_NUMBER
                            rec.did_number = HQ_DID_NUMBER
                        else:
                            rec.caller_number = HQ_DID_NUMBER
                            rec.did_number = HQ_DID_NUMBER
                            if phone and phone != HQ_DID_NUMBER:
                                rec.callee_number = phone
                            elif not rec.callee_number or rec.callee_number in (HQ_DID_NUMBER, "Inbound Caller"):
                                rec.callee_number = phone or "+919876543210"

                    if not rec.transcription_status:
                        rec.transcription_status = "pending"

        self._initialized = True
        logger.info(
            "Telephony database initialized successfully (%s)",
            "PostgreSQL" if "postgresql" in self.get_database_url() else "SQLite",
        )

    async def get_all_did_routings(self) -> List[Dict[str, Any]]:
        """Retrieve all DID routings ordered by DID."""
        await self.init_db()
        sessionmaker = self.get_sessionmaker()
        async with sessionmaker() as session:
            stmt = select(DidRoutingRecord).order_by(DidRoutingRecord.did)
            result = await session.execute(stmt)
            return [row.to_dict() for row in result.scalars()]

    async def get_did_routing(self, did: str) -> Optional[Dict[str, Any]]:
        """Retrieve a specific DID routing."""
        await self.init_db()
        sessionmaker = self.get_sessionmaker()
        async with sessionmaker() as session:
            stmt = select(DidRoutingRecord).where(DidRoutingRecord.did == did)
            result = await session.execute(stmt)
            record = result.scalars().first()
            return record.to_dict() if record else None

    async def upsert_did_routing(
        self,
        did: str,
        agent_id: str,
        tenant_id: Optional[str] = None,
        tenant_name: Optional[str] = None,
        provider: str = "vobiz",
        inbound_trunk_id: Optional[str] = None,
        dispatch_rule_id: Optional[str] = None,
        room_prefix: str = "sip-in-",
        is_active: bool = True,
    ) -> Dict[str, Any]:
        """Insert or update a DID routing."""
        await self.init_db()
        sessionmaker = self.get_sessionmaker()
        async with sessionmaker() as session:
            async with session.begin():
                stmt = select(DidRoutingRecord).where(DidRoutingRecord.did == did)
                result = await session.execute(stmt)
                record = result.scalars().first()

                now = datetime.now(timezone.utc)
                if record:
                    record.agent_id = agent_id
                    if tenant_id:
                        record.tenant_id = tenant_id
                    if tenant_name:
                        record.tenant_name = tenant_name
                    if inbound_trunk_id:
                        record.inbound_trunk_id = inbound_trunk_id
                    if dispatch_rule_id:
                        record.dispatch_rule_id = dispatch_rule_id
                    record.provider = provider
                    record.room_prefix = room_prefix
                    record.is_active = is_active
                    record.updated_at = now
                else:
                    record = DidRoutingRecord(
                        did=did,
                        tenant_id=normalize_hq_tenant_id(tenant_id, did),
                        tenant_name=tenant_name or "WASID HQ",
                        agent_id=agent_id,
                        provider=provider,
                        inbound_trunk_id=inbound_trunk_id,
                        dispatch_rule_id=dispatch_rule_id,
                        room_prefix=room_prefix,
                        is_active=is_active,
                        created_at=now,
                        updated_at=now,
                    )
                    session.add(record)

                await session.flush()
                return record.to_dict()

    async def record_call_start(
        self,
        call_id: str,
        room_name: str,
        direction: str,
        caller_did: str,
        callee_did: str,
        agent_id: str,
        tenant_id: str = CANONICAL_HQ_TENANT_ID,
        metadata: Optional[Dict[str, Any]] = None,
    ) -> Dict[str, Any]:
        """Record the start of a call in the PostgreSQL database."""
        await self.init_db()
        normalized_tid = normalize_hq_tenant_id(tenant_id, callee_did or caller_did)
        sessionmaker = self.get_sessionmaker()
        async with sessionmaker() as session:
            async with session.begin():
                record = CallRecord(
                    call_id=call_id,
                    tenant_id=normalized_tid,
                    room_name=room_name,
                    direction=direction,
                    caller_did=caller_did,
                    callee_did=callee_did,
                    agent_id=agent_id,
                    duration_seconds=0,
                    status="active",
                    outcome="in_progress",
                    metadata_json=json.dumps(metadata or {}),
                    created_at=datetime.now(timezone.utc),
                )
                session.add(record)
                await session.flush()
                return record.to_dict()

    async def record_call_end(
        self,
        call_id: str,
        duration_seconds: int = 0,
        status: str = "completed",
        outcome: Optional[str] = None,
        transcript: Optional[str] = None,
    ) -> Optional[Dict[str, Any]]:
        """Record the completion of a call by call_id or room_name."""
        await self.init_db()
        sessionmaker = self.get_sessionmaker()
        async with sessionmaker() as session:
            async with session.begin():
                stmt = select(CallRecord).where(
                    or_(CallRecord.call_id == call_id, CallRecord.room_name == call_id)
                )
                result = await session.execute(stmt)
                record = result.scalars().first()
                if not record:
                    return None

                if duration_seconds > 0 or record.duration_seconds == 0:
                    record.duration_seconds = duration_seconds
                record.status = status
                record.outcome = outcome or ("completed" if status == "completed" else "failed")
                if transcript:
                    record.transcript = transcript
                record.ended_at = datetime.now(timezone.utc)
                await session.flush()
                return record.to_dict()

    async def list_recent_calls(self, limit: int = 50) -> List[Dict[str, Any]]:
        """List recent calls ordered by start time descending."""
        await self.init_db()
        sessionmaker = self.get_sessionmaker()
        async with sessionmaker() as session:
            stmt = select(CallRecord).order_by(CallRecord.created_at.desc()).limit(limit)
            result = await session.execute(stmt)
            return [row.to_dict() for row in result.scalars()]

    # Recording Management
    async def create_recording(
        self,
        recording_id: str,
        room_name: str,
        direction: str = "inbound",
        call_id: Optional[str] = None,
        egress_id: Optional[str] = None,
        caller_number: str = "",
        callee_number: str = "",
        did_number: str = "",
        tenant_id: str = CANONICAL_HQ_TENANT_ID,
        agent_id: str = "wasid-ai-automation-master",
        status: str = "recording",
        storage_bucket: str = "n8n-production-backups",
        storage_object_key: Optional[str] = None,
        duration_seconds: int = 0,
        file_size_bytes: int = 0,
        metadata: Optional[Dict[str, Any]] = None,
    ) -> Dict[str, Any]:
        """Create a new call recording record in PostgreSQL."""
        await self.init_db()
        normalized_tid = normalize_hq_tenant_id(
            tenant_id,
            did_number,
            preserve_legacy_admin=True,
        )
        sessionmaker = self.get_sessionmaker()
        async with sessionmaker() as session:
            async with session.begin():
                record = CallRecordingRecord(
                    recording_id=recording_id,
                    call_id=call_id,
                    room_name=room_name,
                    egress_id=egress_id,
                    direction=direction,
                    caller_number=caller_number,
                    callee_number=callee_number,
                    did_number=did_number,
                    tenant_id=normalized_tid,
                    agent_id=agent_id,
                    status=status,
                    duration_seconds=duration_seconds,
                    file_size_bytes=file_size_bytes,
                    storage_provider="cloudflare_r2",
                    storage_bucket=storage_bucket,
                    storage_object_key=storage_object_key,
                    started_at=datetime.now(timezone.utc),
                    metadata_json=json.dumps(metadata or {}),
                )
                session.add(record)
                await session.flush()
                return record.to_dict()

    async def update_recording(
        self,
        recording_id: str,
        egress_id: Optional[str] = None,
        status: Optional[str] = None,
        duration_seconds: Optional[int] = None,
        file_size_bytes: Optional[int] = None,
        storage_object_key: Optional[str] = None,
        media_url: Optional[str] = None,
        ended_at: Optional[datetime] = None,
        error_message: Optional[str] = None,
        metadata: Optional[Dict[str, Any]] = None,
    ) -> Optional[Dict[str, Any]]:
        """Update an existing call recording record."""
        await self.init_db()
        sessionmaker = self.get_sessionmaker()
        async with sessionmaker() as session:
            async with session.begin():
                stmt = select(CallRecordingRecord).where(CallRecordingRecord.recording_id == recording_id)
                result = await session.execute(stmt)
                record = result.scalars().first()
                if not record:
                    return None

                if egress_id is not None:
                    record.egress_id = egress_id
                if status is not None:
                    record.status = status
                if duration_seconds is not None:
                    record.duration_seconds = duration_seconds
                if file_size_bytes is not None:
                    record.file_size_bytes = file_size_bytes
                if storage_object_key is not None:
                    record.storage_object_key = storage_object_key
                if media_url is not None:
                    record.media_url = media_url
                if ended_at is not None:
                    record.ended_at = ended_at
                elif status in ("completed", "failed", "deleted") and not record.ended_at:
                    record.ended_at = datetime.now(timezone.utc)
                if error_message is not None:
                    record.error_message = error_message
                if metadata is not None:
                    record.metadata_json = json.dumps(metadata)

                await session.flush()
                return record.to_dict()

    async def get_recording(self, recording_id: str) -> Optional[Dict[str, Any]]:
        """Fetch a specific recording by its canonical recording_id."""
        await self.init_db()
        sessionmaker = self.get_sessionmaker()
        async with sessionmaker() as session:
            stmt = select(CallRecordingRecord).where(CallRecordingRecord.recording_id == recording_id)
            result = await session.execute(stmt)
            record = result.scalars().first()
            return record.to_dict() if record else None

    async def get_recording_by_egress_id(self, egress_id: str) -> Optional[Dict[str, Any]]:
        """Fetch a recording by its LiveKit egress ID."""
        await self.init_db()
        sessionmaker = self.get_sessionmaker()
        async with sessionmaker() as session:
            stmt = select(CallRecordingRecord).where(CallRecordingRecord.egress_id == egress_id)
            result = await session.execute(stmt)
            record = result.scalars().first()
            return record.to_dict() if record else None

    async def get_recording_by_room(self, room_name: str) -> Optional[Dict[str, Any]]:
        """Fetch the latest recording for a given room name."""
        await self.init_db()
        sessionmaker = self.get_sessionmaker()
        async with sessionmaker() as session:
            stmt = (
                select(CallRecordingRecord)
                .where(CallRecordingRecord.room_name == room_name)
                .order_by(CallRecordingRecord.started_at.desc())
            )
            result = await session.execute(stmt)
            record = result.scalars().first()
            return record.to_dict() if record else None

    @staticmethod
    def _is_hq_tenant_query(tenant_id: Optional[str]) -> bool:
        if not tenant_id:
            return False
        tid_u = tenant_id.strip().upper()
        return tid_u in (CANONICAL_HQ_TENANT_ID, "ADMIN", "WASID-HQ")

    async def is_recording_entitled(self, tenant_id: Optional[str]) -> bool:
        """Check whether the resolved tenant is entitled to automatic call recording.

        - HQ (TAAX454779732) is gated by RECORD_ADMIN_CALLS (defaults to false).
        - Customer tenants require an active ADDON_RECORDING subscription (fail-closed).
        """
        tid = normalize_hq_tenant_id(tenant_id)
        if tid == CANONICAL_HQ_TENANT_ID:
            return os.getenv("RECORD_ADMIN_CALLS", "false").strip().lower() in (
                "1",
                "true",
                "yes",
                "on",
            )

        await self.init_db()
        sessionmaker = self.get_sessionmaker()
        async with sessionmaker() as session:
            try:
                query = text(
                    "SELECT 1 FROM customer_subscriptions "
                    "WHERE tenant_id = :tid "
                    "AND sku = 'ADDON_RECORDING' "
                    "AND status = 'active' "
                    "AND (current_period_end IS NULL OR current_period_end > :now_utc) "
                    "LIMIT 1"
                )
                res = await session.execute(
                    query,
                    {"tid": tid, "now_utc": datetime.now(timezone.utc)},
                )
                return res.scalar_one_or_none() is not None
            except Exception as e:
                logger.debug("Recording entitlement check failed closed for tenant %s: %s", tid, e)
                return False

    async def list_recordings(
        self,
        direction: Optional[str] = None,
        status: Optional[str] = None,
        search: Optional[str] = None,
        tenant_id: Optional[str] = None,
        did: Optional[str] = None,
        limit: int = 50,
        offset: int = 0,
    ) -> List[Dict[str, Any]]:
        """List recordings with optional filtering and pagination."""
        await self.init_db()
        sessionmaker = self.get_sessionmaker()
        async with sessionmaker() as session:
            stmt = select(CallRecordingRecord).where(CallRecordingRecord.status != "deleted")
            if direction and direction.lower() != "all":
                stmt = stmt.where(CallRecordingRecord.direction == direction.lower())
            if status and status.lower() != "all":
                stmt = stmt.where(CallRecordingRecord.status == status.lower())
            if tenant_id and tenant_id.lower() != "all":
                if self._is_hq_tenant_query(tenant_id):
                    stmt = stmt.where(
                        or_(
                            CallRecordingRecord.tenant_id.in_(HQ_QUERY_TENANTS),
                            CallRecordingRecord.did_number == HQ_DID_NUMBER,
                        )
                    )
                else:
                    stmt = stmt.where(CallRecordingRecord.tenant_id == tenant_id.strip())
            if did and did.lower() != "all":
                did_clean = did.strip().replace(" ", "")
                stmt = stmt.where(
                    or_(
                        CallRecordingRecord.did_number.ilike(f"%{did_clean}%"),
                        CallRecordingRecord.caller_number.ilike(f"%{did_clean}%"),
                        CallRecordingRecord.callee_number.ilike(f"%{did_clean}%"),
                    )
                )
            if search:
                pattern = f"%{search.strip()}%"
                stmt = stmt.where(
                    or_(
                        CallRecordingRecord.caller_number.ilike(pattern),
                        CallRecordingRecord.callee_number.ilike(pattern),
                        CallRecordingRecord.did_number.ilike(pattern),
                        CallRecordingRecord.tenant_id.ilike(pattern),
                        CallRecordingRecord.room_name.ilike(pattern),
                        CallRecordingRecord.recording_id.ilike(pattern),
                        CallRecordingRecord.egress_id.ilike(pattern),
                        CallRecordingRecord.transcription.ilike(pattern),
                    )
                )
            stmt = stmt.order_by(CallRecordingRecord.started_at.desc()).limit(limit).offset(offset)
            result = await session.execute(stmt)
            return [row.to_dict() for row in result.scalars()]

    async def get_distinct_tenants(self) -> List[str]:
        """Get unique tenant IDs from recordings and routings."""
        await self.init_db()
        sessionmaker = self.get_sessionmaker()
        async with sessionmaker() as session:
            stmt = select(CallRecordingRecord.tenant_id).where(CallRecordingRecord.status != "deleted").distinct()
            res = await session.execute(stmt)
            tenants = set(r for r in res.scalars() if r)
            tenants.add(CANONICAL_HQ_TENANT_ID)
            return sorted(list(tenants))

    async def get_distinct_dids(self) -> List[str]:
        """Get unique DID numbers from recordings and routings."""
        await self.init_db()
        sessionmaker = self.get_sessionmaker()
        async with sessionmaker() as session:
            stmt = select(CallRecordingRecord.did_number).where(CallRecordingRecord.status != "deleted").distinct()
            res = await session.execute(stmt)
            dids = set(r for r in res.scalars() if r)
            dids.add("+918065355408")
            return sorted(list(dids))

    async def ensure_active_room_unique_index(self) -> bool:
        """Create idempotent PostgreSQL partial unique index guarding active/completed room recordings."""
        db_url = self.get_database_url()
        if "postgresql" not in db_url:
            return False
        engine = self.get_engine()
        try:
            async with engine.begin() as conn:
                await conn.execute(
                    text(
                        "CREATE UNIQUE INDEX IF NOT EXISTS uq_call_recordings_active_room "
                        "ON call_recordings (room_name) WHERE status IN ('recording', 'completed');"
                    )
                )
            return True
        except Exception as ex:
            logger.warning("Could not create uq_call_recordings_active_room partial unique index: %s", ex)
            return False

    async def claim_recording_for_transcription(self, recording_id: str, force: bool = False) -> bool:
        """Atomically claim a recording row for transcription so concurrent triggers never duplicate work."""
        await self.init_db()
        sessionmaker = self.get_sessionmaker()
        async with sessionmaker() as session:
            async with session.begin():
                if force:
                    stmt = (
                        update(CallRecordingRecord)
                        .where(
                            CallRecordingRecord.recording_id == recording_id,
                            CallRecordingRecord.status != "deleted",
                        )
                        .values(transcription_status="transcribing")
                    )
                else:
                    stmt = (
                        update(CallRecordingRecord)
                        .where(
                            CallRecordingRecord.recording_id == recording_id,
                            CallRecordingRecord.status != "deleted",
                            CallRecordingRecord.transcription_status.in_(("pending", "failed")),
                            or_(
                                CallRecordingRecord.transcription.is_(None),
                                CallRecordingRecord.transcription == "",
                            ),
                        )
                        .values(transcription_status="transcribing")
                    )
                res = await session.execute(stmt)
                return (res.rowcount or 0) == 1

    async def update_recording_transcription(
        self,
        recording_id: str,
        transcription: str,
        status: str = "completed",
        error_message: Optional[str] = None,
    ) -> bool:
        """Update transcription text, status, and optional error detail for a recording."""
        await self.init_db()
        sessionmaker = self.get_sessionmaker()
        async with sessionmaker() as session:
            async with session.begin():
                stmt = select(CallRecordingRecord).where(CallRecordingRecord.recording_id == recording_id)
                res = await session.execute(stmt)
                rec = res.scalars().first()
                if not rec:
                    return False
                rec.transcription = transcription
                rec.transcription_status = status
                if error_message is not None:
                    rec.error_message = error_message[:1000]
                await session.flush()
                return True

    async def reset_stale_transcriptions(self) -> int:
        """Reset recordings stuck in 'transcribing' without transcript back to 'pending'."""
        await self.init_db()
        sessionmaker = self.get_sessionmaker()
        async with sessionmaker() as session:
            async with session.begin():
                from sqlalchemy import or_, update
                stmt = (
                    update(CallRecordingRecord)
                    .where(
                        CallRecordingRecord.transcription_status == "transcribing",
                        or_(
                            CallRecordingRecord.transcription == None,
                            CallRecordingRecord.transcription == "",
                        ),
                    )
                    .values(transcription_status="pending")
                )
                res = await session.execute(stmt)
                return res.rowcount or 0


    async def query_transcriptions(
        self,
        tenant_id: Optional[str] = None,
        did_number: Optional[str] = None,
        phone_number: Optional[str] = None,
        started_after: Optional[datetime] = None,
        started_before: Optional[datetime] = None,
        date_str: Optional[str] = None,
        recording_id: Optional[str] = None,
        call_id: Optional[str] = None,
        room_name: Optional[str] = None,
        limit: int = 100,
    ) -> List[Dict[str, Any]]:
        """Query transcripts with strict tenant isolation by call_id, room_name, tenant ID, DID, phone, timestamps, or recording ID."""
        await self.init_db()
        sessionmaker = self.get_sessionmaker()
        clean_tid = tenant_id.strip() if tenant_id else None
        is_all_tenants = bool(clean_tid and clean_tid.lower() == "all")
        is_hq_req = bool(clean_tid and not is_all_tenants and self._is_hq_tenant_query(clean_tid))

        async with sessionmaker() as session:
            # Auto-correlate missing call_id/tenant_id from calls table ONLY when tenant ownership agrees
            if room_name or call_id:
                try:
                    c_lookup = room_name or call_id
                    sub_stmt = select(CallRecord).where(
                        or_(CallRecord.room_name == c_lookup, CallRecord.call_id == c_lookup)
                    )
                    c_res = await session.execute(sub_stmt)
                    c_match = c_res.scalars().first()
                    if c_match:
                        c_norm_tid = normalize_hq_tenant_id(c_match.tenant_id)
                        allow_sync = (
                            not clean_tid
                            or is_all_tenants
                            or (is_hq_req and c_norm_tid == CANONICAL_HQ_TENANT_ID)
                            or (not is_hq_req and c_norm_tid == clean_tid)
                        )
                        if allow_sync:
                            await session.execute(
                                update(CallRecordingRecord)
                                .where(
                                    CallRecordingRecord.room_name == c_match.room_name,
                                    or_(
                                        CallRecordingRecord.call_id.is_(None),
                                        CallRecordingRecord.tenant_id.in_(HQ_QUERY_TENANTS),
                                    ),
                                )
                                .values(
                                    call_id=c_match.call_id,
                                    tenant_id=c_norm_tid,
                                )
                            )
                            await session.commit()
                except Exception as bfe:
                    logger.debug("Correlation sync non-fatal: %s", bfe)

            stmt = select(CallRecordingRecord).where(
                CallRecordingRecord.status != "deleted",
                CallRecordingRecord.transcription.isnot(None),
            )
            if recording_id:
                stmt = stmt.where(CallRecordingRecord.recording_id == recording_id)
            if room_name and call_id:
                stmt = stmt.where(
                    or_(
                        CallRecordingRecord.room_name == room_name,
                        CallRecordingRecord.call_id == call_id,
                        CallRecordingRecord.recording_id == call_id,
                    )
                )
            elif room_name:
                stmt = stmt.where(
                    or_(
                        CallRecordingRecord.room_name == room_name,
                        CallRecordingRecord.call_id == room_name,
                    )
                )
            elif call_id:
                stmt = stmt.where(
                    or_(
                        CallRecordingRecord.call_id == call_id,
                        CallRecordingRecord.room_name == call_id,
                        CallRecordingRecord.recording_id == call_id,
                    )
                )

            if clean_tid and not is_all_tenants:
                if is_hq_req and not phone_number and not room_name and not call_id:
                    stmt = stmt.where(
                        or_(
                            CallRecordingRecord.tenant_id.in_(HQ_QUERY_TENANTS),
                            CallRecordingRecord.did_number == HQ_DID_NUMBER,
                        )
                    )
                elif is_hq_req:
                    stmt = stmt.where(CallRecordingRecord.tenant_id.in_(HQ_QUERY_TENANTS))
                else:
                    # Strict exact equality for non-HQ tenants: zero substring overlap, zero HQ spillover
                    stmt = stmt.where(CallRecordingRecord.tenant_id == clean_tid)

            if did_number and did_number.lower() != "all":
                clean_did = did_number.strip().replace(" ", "")
                stmt = stmt.where(
                    or_(
                        CallRecordingRecord.did_number.ilike(f"%{clean_did}%"),
                        CallRecordingRecord.caller_number.ilike(f"%{clean_did}%"),
                        CallRecordingRecord.callee_number.ilike(f"%{clean_did}%"),
                    )
                )
            if phone_number:
                clean_phone = phone_number.strip().replace(" ", "")
                stmt = stmt.where(
                    or_(
                        CallRecordingRecord.caller_number.ilike(f"%{clean_phone}%"),
                        CallRecordingRecord.callee_number.ilike(f"%{clean_phone}%"),
                    )
                )
            if started_after:
                stmt = stmt.where(CallRecordingRecord.started_at >= started_after)
            if started_before:
                stmt = stmt.where(CallRecordingRecord.started_at <= started_before)
            if date_str:
                pattern = f"%{date_str.strip()}%"
                stmt = stmt.where(
                    or_(
                        func.to_char(CallRecordingRecord.started_at, 'YYYY-MM-DD').ilike(pattern),
                        CallRecordingRecord.room_name.ilike(pattern),
                    )
                )

            stmt = stmt.order_by(CallRecordingRecord.started_at.desc()).limit(limit)
            res = await session.execute(stmt)
            return [row.to_dict() for row in res.scalars()]

    async def prune_expired_recordings(
        self,
        days: Optional[int] = None,
        audio_days: Optional[int] = None,
        transcript_days: Optional[int] = None,
    ) -> Dict[str, Any]:
        """Split retention policy: expire R2 audio after AUDIO_RETENTION_DAYS (default 30d),
        keeping transcripts intact until TRANSCRIPT_RETENTION_DAYS (default 180d).
        """
        from app.services.storage_r2 import storage_r2

        await self.init_db()
        if audio_days is None:
            audio_days = int(days) if days is not None else int(os.getenv("AUDIO_RETENTION_DAYS", "30"))
        if transcript_days is None:
            transcript_days = int(os.getenv("TRANSCRIPT_RETENTION_DAYS", "180"))

        now = datetime.now(timezone.utc)
        audio_cutoff = now - timedelta(days=max(1, audio_days))
        transcript_cutoff = now - timedelta(days=max(1, transcript_days))

        audio_expired_count = 0
        transcript_expired_count = 0
        freed_bytes = 0

        async def _delete_r2_variants(obj_key: Optional[str]) -> None:
            if not obj_key or not storage_r2.is_configured:
                return
            candidates = {obj_key, f"{obj_key}.mp3"}
            if "." in obj_key:
                candidates.add(obj_key.rsplit(".", 1)[0] + ".mp3")
            for k in candidates:
                try:
                    await storage_r2.delete_object(k)
                except Exception as e:
                    logger.warning("Error deleting R2 object %s during prune: %s", k, e)

        sessionmaker = self.get_sessionmaker()
        async with sessionmaker() as session:
            # Stage 1: Expire audio after AUDIO_RETENTION_DAYS while keeping completed status + transcription
            audio_stmt = select(CallRecordingRecord).where(
                CallRecordingRecord.started_at < audio_cutoff,
                CallRecordingRecord.status != "deleted",
                or_(
                    CallRecordingRecord.media_status == "available",
                    CallRecordingRecord.media_status.is_(None),
                ),
            )
            audio_res = await session.execute(audio_stmt)
            for rec in audio_res.scalars().all():
                await _delete_r2_variants(rec.storage_object_key)
                freed_bytes += rec.file_size_bytes or 0
                rec.media_status = "expired"
                rec.storage_object_key = None
                audio_expired_count += 1

            # Stage 2: Expire transcript + soft-delete row after TRANSCRIPT_RETENTION_DAYS
            tx_stmt = select(CallRecordingRecord).where(
                CallRecordingRecord.started_at < transcript_cutoff,
                CallRecordingRecord.status != "deleted",
            )
            tx_res = await session.execute(tx_stmt)
            for rec in tx_res.scalars().all():
                if rec.storage_object_key:
                    await _delete_r2_variants(rec.storage_object_key)
                    freed_bytes += rec.file_size_bytes or 0
                    rec.storage_object_key = None
                rec.media_status = "expired"
                rec.transcription = None
                rec.transcription_status = "expired"
                rec.status = "deleted"
                transcript_expired_count += 1

            if audio_expired_count > 0 or transcript_expired_count > 0:
                await session.commit()
                logger.info(
                    "Split retention pruned %d audio (>%dd) and %d transcripts (>%dd), freed %d bytes",
                    audio_expired_count,
                    audio_days,
                    transcript_expired_count,
                    transcript_days,
                    freed_bytes,
                )

        return {
            "audio_expired_count": audio_expired_count,
            "transcript_expired_count": transcript_expired_count,
            "deleted_count": audio_expired_count + transcript_expired_count,
            "freed_bytes": freed_bytes,
        }

    async def delete_recording(self, recording_id: str, hard: bool = False) -> bool:
        """Mark a recording as deleted or permanently remove it."""
        await self.init_db()
        sessionmaker = self.get_sessionmaker()
        async with sessionmaker() as session:
            async with session.begin():
                stmt = select(CallRecordingRecord).where(CallRecordingRecord.recording_id == recording_id)
                result = await session.execute(stmt)
                record = result.scalars().first()
                if not record:
                    return False
                if hard:
                    await session.delete(record)
                else:
                    record.status = "deleted"
                await session.flush()
                return True

    async def get_recording_stats(self) -> Dict[str, Any]:
        """Compute aggregated statistics for the recordings dashboard."""
        await self.init_db()
        sessionmaker = self.get_sessionmaker()
        async with sessionmaker() as session:
            stmt_total = select(func.count(CallRecordingRecord.id)).where(CallRecordingRecord.status != "deleted")
            stmt_inbound = select(func.count(CallRecordingRecord.id)).where(
                CallRecordingRecord.status != "deleted", CallRecordingRecord.direction == "inbound"
            )
            stmt_outbound = select(func.count(CallRecordingRecord.id)).where(
                CallRecordingRecord.status != "deleted", CallRecordingRecord.direction == "outbound"
            )
            stmt_active = select(func.count(CallRecordingRecord.id)).where(CallRecordingRecord.status == "recording")
            stmt_duration = select(func.sum(CallRecordingRecord.duration_seconds)).where(CallRecordingRecord.status != "deleted")
            stmt_bytes = select(func.sum(CallRecordingRecord.file_size_bytes)).where(CallRecordingRecord.status != "deleted")

            total = (await session.execute(stmt_total)).scalar() or 0
            inbound = (await session.execute(stmt_inbound)).scalar() or 0
            outbound = (await session.execute(stmt_outbound)).scalar() or 0
            active = (await session.execute(stmt_active)).scalar() or 0
            total_duration = (await session.execute(stmt_duration)).scalar() or 0
            total_bytes = (await session.execute(stmt_bytes)).scalar() or 0

            return {
                "total_recordings": total,
                "inbound_recordings": inbound,
                "outbound_recordings": outbound,
                "active_recordings": active,
                "total_duration_seconds": total_duration,
                "total_file_size_bytes": total_bytes,
            }

    async def get_call_context(self, identifier: str) -> Dict[str, Any]:
        """Fetch full structured call and lead context by call_id or room_name."""
        if not identifier:
            return {"found": False, "error": "No identifier provided"}

        await self.init_db()
        sessionmaker = self.get_sessionmaker()
        async with sessionmaker() as session:
            stmt = select(CallRecord).where(
                or_(CallRecord.call_id == identifier, CallRecord.room_name == identifier)
            )
            result = await session.execute(stmt)
            record = result.scalars().first()
            if not record:
                return {"found": False, "error": f"Call record '{identifier}' not found"}

            meta: Dict[str, Any] = {}
            if record.metadata_json:
                try:
                    meta = json.loads(record.metadata_json)
                except Exception:
                    pass

            lead_id = meta.get("lead_id") or ""
            phone = record.callee_did or record.caller_did or ""

            # If prospect details are not in call metadata, fetch from customer_leads
            customer_name = meta.get("customer_name") or meta.get("name") or ""
            company_name = meta.get("company_name") or meta.get("company") or ""
            industry = meta.get("industry") or ""
            source = meta.get("source") or ""
            reqs = meta.get("original_requirement") or meta.get("requirements") or meta.get("notes") or ""
            ai_summary = meta.get("ai_consultant_summary") or meta.get("ai_summary") or ""

            if not (customer_name and company_name):
                try:
                    lead_query = text(
                        "SELECT id, name, company_name, industry, source, ai_summary, notes, tenant_id "
                        "FROM customer_leads WHERE id = :lead_id OR phone = :phone LIMIT 1"
                    )
                    lead_res = await session.execute(lead_query, {"lead_id": lead_id, "phone": phone})
                    lead_row = lead_res.fetchone()
                    if lead_row:
                        customer_name = customer_name or lead_row[1] or ""
                        company_name = company_name or lead_row[2] or ""
                        industry = industry or lead_row[3] or ""
                        source = source or lead_row[4] or ""
                        ai_summary = ai_summary or lead_row[5] or ""
                        reqs = reqs or lead_row[6] or ""
                except Exception as le:
                    logger.debug("Could not query customer_leads for call context: %s", le)

            call_dir = (record.direction or "OUTBOUND").upper()
            return {
                "found": True,
                "call_id": record.call_id,
                "room_name": record.room_name,
                "direction": record.direction,
                "call_direction": call_dir,
                "caller_did": record.caller_did,
                "callee_did": record.callee_did,
                "agent_id": record.agent_id,
                "tenant_id": record.tenant_id,
                "voice_mode": meta.get("voice_mode") or meta.get("mode") or "realtime",
                "customer_name": customer_name,
                "company_name": company_name,
                "phone_number": phone,
                "industry": industry,
                "source": source,
                "original_requirement": reqs,
                "ai_consultant_summary": ai_summary,
                "call_objective": meta.get("call_objective") or "Confirm demo booking and qualify workflow automation requirements",
                "script": meta.get("script") or meta.get("opening_script") or "",
                "whatsapp_context": meta.get("whatsapp_context") or "",
                "metadata": meta,
            }

    async def lookup_caller(self, phone_number: str) -> Dict[str, Any]:
        """Lookup caller phone against customer_leads to distinguish known leads from unknown callers."""
        if not phone_number:
            return {"found": False, "reason": "empty_phone"}

        clean = re.sub(r"[^\d]", "", phone_number)
        phone_tail = clean[-10:] if len(clean) >= 10 else clean
        if not phone_tail:
            return {"found": False, "reason": "invalid_phone"}

        await self.init_db()
        sessionmaker = self.get_sessionmaker()
        async with sessionmaker() as session:
            try:
                # Query matching customer_leads
                pattern = f"%{phone_tail}%"
                query = text(
                    "SELECT id, tenant_id, name, phone, company_name, industry, source, ai_summary, notes, status "
                    "FROM customer_leads WHERE phone LIKE :pattern ORDER BY created_at DESC LIMIT 1"
                )
                res = await session.execute(query, {"pattern": pattern})
                row = res.fetchone()
                if row:
                    return {
                        "found": True,
                        "lead_id": row[0],
                        "tenant_id": row[1],
                        "customer_name": row[2] or "",
                        "phone": row[3] or "",
                        "company_name": row[4] or "",
                        "industry": row[5] or "",
                        "source": row[6] or "",
                        "ai_summary": row[7] or "",
                        "original_requirement": row[8] or "",
                        "status": row[9] or "",
                    }
            except Exception as e:
                logger.debug("Error querying customer_leads in lookup_caller: %s", e)

            return {"found": False, "phone": phone_number}

    async def get_tenant_outbound_did(self, tenant_id: str) -> Optional[str]:
        """Fetch tenant's assigned authoritative outbound DID from PostgreSQL."""
        if not tenant_id:
            return None
        tid_clean = tenant_id.strip()
        if tid_clean in ("wasid-hq", "TAAX454779732", "ADMIN"):
            return "+918065355408"

        await self.init_db()
        sessionmaker = self.get_sessionmaker()
        async with sessionmaker() as session:
            try:
                stmt = select(DidRoutingRecord).where(
                    DidRoutingRecord.tenant_id.ilike(f"%{tid_clean}%"),
                    DidRoutingRecord.is_active == True,
                )
                res = await session.execute(stmt)
                rec = res.scalars().first()
                if rec and rec.did:
                    return rec.did
            except Exception as e:
                logger.warning("Error fetching tenant outbound DID for '%s': %s", tenant_id, e)

        return None

    async def check_active_call_exists(
        self,
        tenant_id: str,
        destination: str,
        lead_id: Optional[str] = None,
    ) -> Optional[Dict[str, Any]]:
        """Concurrency-safe check against PostgreSQL for an existing active call to the same destination/target."""
        if not destination and not lead_id:
            return None

        clean_dest = re.sub(r"[^\d+]", "", destination) if destination else ""
        tail_dest = clean_dest[-10:] if len(clean_dest) >= 10 else clean_dest

        await self.init_db()
        sessionmaker = self.get_sessionmaker()
        async with sessionmaker() as session:
            try:
                stmt = select(CallRecord).where(
                    CallRecord.tenant_id == tenant_id,
                    CallRecord.status.in_(["active", "initiated", "ringing"]),
                )
                res = await session.execute(stmt)
                active_calls = res.scalars().all()

                for c in active_calls:
                    c_callee = re.sub(r"[^\d+]", "", c.callee_did or "")
                    c_tail = c_callee[-10:] if len(c_callee) >= 10 else c_callee
                    if tail_dest and (tail_dest == c_tail or tail_dest in c_callee):
                        return c.to_dict()

                    if lead_id and c.metadata_json and lead_id in c.metadata_json:
                        return c.to_dict()
            except Exception as e:
                logger.warning("Error checking active call existence: %s", e)

        return None

    async def verify_target_ownership(
        self,
        tenant_id: str,
        phone: str,
        lead_id: Optional[str] = None,
        contact_id: Optional[str] = None,
        customer_id: Optional[str] = None,
        is_admin_override: bool = False,
    ) -> Dict[str, Any]:
        """Strict server-side validation ensuring outbound destination belongs to the requesting tenant."""
        if not tenant_id:
            return {"allowed": False, "status": "missing_tenant", "error": "Missing required tenant_id"}

        tid = tenant_id.strip()
        clean_phone = re.sub(r"[^\d+]", "", phone) if phone else ""
        phone_tail = clean_phone[-10:] if len(clean_phone) >= 10 else clean_phone

        await self.init_db()
        sessionmaker = self.get_sessionmaker()
        async with sessionmaker() as session:
            # 1. Target by lead_id
            target_lead_id = lead_id or customer_id
            if target_lead_id:
                try:
                    q = text("SELECT id, tenant_id, name, phone, company_name FROM customer_leads WHERE id = :lid LIMIT 1")
                    res = await session.execute(q, {"lid": target_lead_id})
                    row = res.fetchone()
                    if not row:
                        return {
                            "allowed": False,
                            "status": "target_not_found",
                            "error": f"Lead '{target_lead_id}' not found in database",
                        }

                    lead_tenant = str(row[1] or "")
                    lead_phone = str(row[3] or "")
                    lead_name = str(row[2] or "Customer")

                    # Cross-tenant check
                    if tid != lead_tenant and tid.upper() != lead_tenant.upper():
                        if not (is_admin_override and tid in ("wasid-hq", "TAAX454779732", "ADMIN")):
                            return {
                                "allowed": False,
                                "status": "tenant_mismatch",
                                "error": f"TENANT_TARGET_MISMATCH: Lead '{target_lead_id}' belongs to tenant '{lead_tenant}', but caller requested tenant '{tid}'.",
                                "target_tenant": lead_tenant,
                            }

                    # Phone validation against registered lead phone
                    lead_clean = re.sub(r"[^\d+]", "", lead_phone)
                    lead_tail = lead_clean[-10:] if len(lead_clean) >= 10 else lead_clean
                    if phone_tail and lead_tail and phone_tail != lead_tail:
                        return {
                            "allowed": False,
                            "status": "phone_mismatch",
                            "error": f"Destination phone '{phone}' does not match registered lead phone '{lead_phone}'.",
                        }

                    return {
                        "allowed": True,
                        "target_type": "lead",
                        "target_id": target_lead_id,
                        "customer_name": lead_name,
                        "phone": lead_phone or phone,
                        "tenant_id": lead_tenant,
                    }
                except Exception as e:
                    logger.warning("Error verifying lead target ownership: %s", e)
                    return {"allowed": False, "status": "db_error", "error": str(e)}

            # 2. Target by contact_id
            if contact_id:
                try:
                    q = text("SELECT id, tenant_id, name, phone FROM customer_members WHERE id = :cid LIMIT 1")
                    res = await session.execute(q, {"cid": contact_id})
                    row = res.fetchone()
                    if row:
                        mem_tenant = str(row[1] or "")
                        mem_phone = str(row[3] or "")
                        mem_name = str(row[2] or "Member")

                        if tid != mem_tenant and tid.upper() != mem_tenant.upper():
                            if not (is_admin_override and tid in ("wasid-hq", "TAAX454779732", "ADMIN")):
                                return {
                                    "allowed": False,
                                    "status": "tenant_mismatch",
                                    "error": f"TENANT_TARGET_MISMATCH: Contact '{contact_id}' belongs to tenant '{mem_tenant}', not '{tid}'.",
                                    "target_tenant": mem_tenant,
                                }

                        mem_clean = re.sub(r"[^\d+]", "", mem_phone)
                        mem_tail = mem_clean[-10:] if len(mem_clean) >= 10 else mem_clean
                        if phone_tail and mem_tail and phone_tail != mem_tail:
                            return {
                                "allowed": False,
                                "status": "phone_mismatch",
                                "error": f"Destination phone '{phone}' does not match registered member phone '{mem_phone}'.",
                            }

                        return {
                            "allowed": True,
                            "target_type": "member",
                            "target_id": contact_id,
                            "customer_name": mem_name,
                            "phone": mem_phone or phone,
                            "tenant_id": mem_tenant,
                        }
                    else:
                        return {
                            "allowed": False,
                            "status": "target_not_found",
                            "error": f"Contact '{contact_id}' not found in database",
                        }
                except Exception as e:
                    logger.warning("Error verifying contact target ownership: %s", e)
                    return {"allowed": False, "status": "db_error", "error": str(e)}

            # 3. Raw phone number verification
            if clean_phone and phone_tail:
                try:
                    # Check if destination belongs to a conflicting tenant
                    pat = f"%{phone_tail}%"
                    q_lead = text("SELECT id, tenant_id, name, phone FROM customer_leads WHERE phone LIKE :pat LIMIT 1")
                    res_lead = await session.execute(q_lead, {"pat": pat})
                    row_l = res_lead.fetchone()

                    if row_l:
                        l_tenant = str(row_l[1] or "")
                        l_name = str(row_l[2] or "Lead")
                        if tid != l_tenant and tid.upper() != l_tenant.upper():
                            if not (is_admin_override and tid in ("wasid-hq", "TAAX454779732", "ADMIN")):
                                return {
                                    "allowed": False,
                                    "status": "tenant_mismatch",
                                    "error": f"TENANT_TARGET_MISMATCH: Phone '{phone}' belongs to registered lead of tenant '{l_tenant}', but caller is tenant '{tid}'.",
                                    "target_tenant": l_tenant,
                                }
                        return {
                            "allowed": True,
                            "target_type": "lead",
                            "target_id": row_l[0],
                            "customer_name": l_name,
                            "phone": row_l[3] or phone,
                            "tenant_id": l_tenant,
                        }

                    # Check customer_members
                    q_mem = text("SELECT id, tenant_id, name, phone FROM customer_members WHERE phone LIKE :pat LIMIT 1")
                    res_mem = await session.execute(q_mem, {"pat": pat})
                    row_m = res_mem.fetchone()

                    if row_m:
                        m_tenant = str(row_m[1] or "")
                        m_name = str(row_m[2] or "Member")
                        if tid != m_tenant and tid.upper() != m_tenant.upper():
                            if not (is_admin_override and tid in ("wasid-hq", "TAAX454779732", "ADMIN")):
                                return {
                                    "allowed": False,
                                    "status": "tenant_mismatch",
                                    "error": f"TENANT_TARGET_MISMATCH: Phone '{phone}' belongs to registered member of tenant '{m_tenant}', but caller is tenant '{tid}'.",
                                    "target_tenant": m_tenant,
                                }
                        return {
                            "allowed": True,
                            "target_type": "member",
                            "target_id": row_m[0],
                            "customer_name": m_name,
                            "phone": row_m[3] or phone,
                            "tenant_id": m_tenant,
                        }

                    # If phone is not registered under any tenant
                    if tid in ("wasid-hq", "TAAX454779732", "ADMIN") or is_admin_override:
                        # WASID Admin is authorized for platform / test destinations
                        return {
                            "allowed": True,
                            "target_type": "admin_ad_hoc",
                            "customer_name": "Administrative Target",
                            "phone": phone,
                            "tenant_id": tid,
                        }

                    # Customer tenants cannot dial unknown/unregistered numbers
                    return {
                        "allowed": False,
                        "status": "unregistered_target",
                        "error": f"UNREGISTERED_TARGET: Phone '{phone}' is not a registered contact or lead belonging to tenant '{tid}'. Customer agent calls must target registered customers.",
                    }
                except Exception as e:
                    logger.warning("Error verifying raw phone ownership: %s", e)
                    return {"allowed": False, "status": "db_error", "error": str(e)}

            return {"allowed": False, "status": "missing_target", "error": "Must provide a valid target (lead_id, contact_id, or phone)"}


# Singleton instance
telephony_db = TelephonyDatabase()

