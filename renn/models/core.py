from __future__ import annotations

from datetime import datetime, timezone
from enum import Enum
from typing import Any, ClassVar
from uuid import UUID, uuid4

from sqlalchemy import Column, DateTime, Enum as SAEnum, JSON, String
from sqlmodel import Field, SQLModel


def utcnow() -> datetime:
    return datetime.now(timezone.utc)


class JobStatus(str, Enum):
    OPEN = "open"
    NEEDS_INFO = "needs_info"
    DRAFTED = "drafted"
    SENT = "sent"
    MERGED = "merged"


class EventDirection(str, Enum):
    INBOUND = "inbound"
    OUTBOUND = "outbound"


class DraftConfidenceLabel(str, Enum):
    HIGH = "high"
    MEDIUM = "medium"
    LOW = "low"


class DraftStatus(str, Enum):
    PENDING = "pending"
    APPROVED = "approved"
    REJECTED = "rejected"
    SUPERSEDED = "superseded"


class EventProcessingStage(str, Enum):
    RECEIVED = "received"
    TRANSLATED = "translated"
    INTERPRETED = "interpreted"
    DRAFTED = "drafted"
    APPROVED = "approved"
    SENT = "sent"


class EventProcessingStatus(str, Enum):
    PROCESSING = "processing"
    COMPLETE = "complete"
    FAILED = "failed"


class WorkspaceBase(SQLModel):
    name: str
    job_window_hours: int = 24


class Workspace(WorkspaceBase, table=True):
    __tablename__ = "workspaces"

    workspace_id: UUID = Field(default_factory=uuid4, primary_key=True)
    created_at: datetime = Field(
        default_factory=utcnow,
        sa_column=Column(DateTime(timezone=True), nullable=False),
    )


class WorkspaceCreate(WorkspaceBase):
    pass


class WorkspaceRead(WorkspaceBase):
    workspace_id: UUID
    created_at: datetime


class WorkspaceUpdate(SQLModel):
    name: str | None = None
    job_window_hours: int | None = None


class ContactBase(SQLModel):
    workspace_id: UUID = Field(foreign_key="workspaces.workspace_id")
    phone: str | None = None
    email: str | None = None
    whatsapp_id: str | None = None
    preferred_language: str = "en"
    style: str | None = None


class Contact(ContactBase, table=True):
    __tablename__ = "contacts"

    contact_id: UUID = Field(default_factory=uuid4, primary_key=True)
    created_at: datetime = Field(
        default_factory=utcnow,
        sa_column=Column(DateTime(timezone=True), nullable=False),
    )


class ContactCreate(ContactBase):
    pass


class ContactRead(ContactBase):
    contact_id: UUID
    created_at: datetime


class ContactUpdate(SQLModel):
    workspace_id: UUID | None = None
    phone: str | None = None
    email: str | None = None
    whatsapp_id: str | None = None
    preferred_language: str | None = None
    style: str | None = None


class ContactAliasBase(SQLModel):
    contact_id: UUID = Field(foreign_key="contacts.contact_id")
    channel: str
    identifier: str


class ContactAlias(ContactAliasBase, table=True):
    __tablename__ = "contact_aliases"

    alias_id: UUID = Field(default_factory=uuid4, primary_key=True)
    created_at: datetime = Field(
        default_factory=utcnow,
        sa_column=Column(DateTime(timezone=True), nullable=False),
    )


class ContactAliasCreate(ContactAliasBase):
    pass


class ContactAliasRead(ContactAliasBase):
    alias_id: UUID
    created_at: datetime


class ContactAliasUpdate(SQLModel):
    contact_id: UUID | None = None
    channel: str | None = None
    identifier: str | None = None


class ThreadBase(SQLModel):
    workspace_id: UUID = Field(foreign_key="workspaces.workspace_id")
    thread_key: str = Field(sa_column=Column(String, nullable=False, unique=True))
    channel: str
    primary_contact_id: UUID = Field(foreign_key="contacts.contact_id")


class Thread(ThreadBase, table=True):
    __tablename__ = "threads"

    thread_id: UUID = Field(default_factory=uuid4, primary_key=True)
    created_at: datetime = Field(
        default_factory=utcnow,
        sa_column=Column(DateTime(timezone=True), nullable=False),
    )


class ThreadCreate(ThreadBase):
    pass


class ThreadRead(ThreadBase):
    thread_id: UUID
    created_at: datetime


class ThreadUpdate(SQLModel):
    workspace_id: UUID | None = None
    thread_key: str | None = None
    channel: str | None = None
    primary_contact_id: UUID | None = None


class JobBase(SQLModel):
    workspace_id: UUID = Field(foreign_key="workspaces.workspace_id")
    thread_id: UUID = Field(foreign_key="threads.thread_id")
    status: JobStatus = Field(
        default=JobStatus.OPEN,
        sa_column=Column(
            SAEnum(JobStatus, native_enum=False, values_callable=lambda enum: [item.value for item in enum]),
            nullable=False,
        ),
    )
    title: str | None = None
    summary_json: dict[str, Any] | None = Field(default=None, sa_column=Column(JSON, nullable=True))
    merged_into: UUID | None = Field(default=None, foreign_key="jobs.job_id")
    last_activity_at: datetime = Field(
        default_factory=utcnow,
        sa_column=Column(DateTime(timezone=True), nullable=False),
    )


class Job(JobBase, table=True):
    __tablename__ = "jobs"

    job_id: UUID = Field(default_factory=uuid4, primary_key=True)
    created_at: datetime = Field(
        default_factory=utcnow,
        sa_column=Column(DateTime(timezone=True), nullable=False),
    )


class JobCreate(JobBase):
    pass


class JobRead(JobBase):
    job_id: UUID
    created_at: datetime


class JobUpdate(SQLModel):
    workspace_id: UUID | None = None
    thread_id: UUID | None = None
    status: JobStatus | None = None
    title: str | None = None
    summary_json: dict[str, Any] | None = None
    merged_into: UUID | None = None
    last_activity_at: datetime | None = None


class EventBase(SQLModel):
    workspace_id: UUID = Field(foreign_key="workspaces.workspace_id")
    thread_id: UUID = Field(foreign_key="threads.thread_id")
    contact_id: UUID = Field(foreign_key="contacts.contact_id")
    job_id: UUID | None = Field(default=None, foreign_key="jobs.job_id")
    direction: EventDirection = Field(
        sa_column=Column(
            SAEnum(EventDirection, native_enum=False, values_callable=lambda enum: [item.value for item in enum]),
            nullable=False,
        )
    )
    channel: str
    raw_text: str
    translated_text: str | None = None
    translation_confidence_low: bool = False
    provider_message_id: str | None = Field(default=None, sa_column=Column(String, unique=True, nullable=True))


class Event(EventBase, table=True):
    """Events are append-only. Never update a row."""

    __tablename__ = "events"

    event_id: UUID = Field(default_factory=uuid4, primary_key=True)
    created_at: datetime = Field(
        default_factory=utcnow,
        sa_column=Column(DateTime(timezone=True), nullable=False),
    )


class EventCreate(EventBase):
    pass


class EventRead(EventBase):
    event_id: UUID
    created_at: datetime


class EventUpdate(SQLModel):
    workspace_id: UUID | None = None
    thread_id: UUID | None = None
    contact_id: UUID | None = None
    job_id: UUID | None = None
    direction: EventDirection | None = None
    channel: str | None = None
    raw_text: str | None = None
    translated_text: str | None = None
    translation_confidence_low: bool | None = None
    provider_message_id: str | None = None


class DraftBase(SQLModel):
    job_id: UUID = Field(foreign_key="jobs.job_id")
    version: int = 1
    owner_summary: str
    customer_text: str
    approval_required: bool = True
    draft_confidence_label: DraftConfidenceLabel = Field(
        sa_column=Column(
            SAEnum(
                DraftConfidenceLabel,
                native_enum=False,
                values_callable=lambda enum: [item.value for item in enum],
            ),
            nullable=False,
        )
    )
    status: DraftStatus = Field(
        default=DraftStatus.PENDING,
        sa_column=Column(SAEnum(DraftStatus, native_enum=False, values_callable=lambda enum: [item.value for item in enum]), nullable=False),
    )


class Draft(DraftBase, table=True):
    __tablename__ = "drafts"

    draft_id: UUID = Field(default_factory=uuid4, primary_key=True)
    created_at: datetime = Field(
        default_factory=utcnow,
        sa_column=Column(DateTime(timezone=True), nullable=False),
    )


class DraftCreate(DraftBase):
    pass


class DraftRead(DraftBase):
    draft_id: UUID
    created_at: datetime


class DraftUpdate(SQLModel):
    job_id: UUID | None = None
    version: int | None = None
    owner_summary: str | None = None
    customer_text: str | None = None
    approval_required: bool | None = None
    draft_confidence_label: DraftConfidenceLabel | None = None
    status: DraftStatus | None = None


class EventProcessingBase(SQLModel):
    event_id: UUID = Field(foreign_key="events.event_id")
    stage: EventProcessingStage = Field(
        sa_column=Column(
            SAEnum(
                EventProcessingStage,
                native_enum=False,
                values_callable=lambda enum: [item.value for item in enum],
            ),
            nullable=False,
        )
    )
    status: EventProcessingStatus = Field(
        sa_column=Column(
            SAEnum(
                EventProcessingStatus,
                native_enum=False,
                values_callable=lambda enum: [item.value for item in enum],
            ),
            nullable=False,
        )
    )
    error_message: str | None = None
    duration_ms: int | None = None


class EventProcessing(EventProcessingBase, table=True):
    __tablename__ = "event_processing"

    STAGES: ClassVar[tuple[str, ...]] = (
        EventProcessingStage.RECEIVED.value,
        EventProcessingStage.TRANSLATED.value,
        EventProcessingStage.INTERPRETED.value,
        EventProcessingStage.DRAFTED.value,
        EventProcessingStage.APPROVED.value,
        EventProcessingStage.SENT.value,
    )

    id: UUID = Field(default_factory=uuid4, primary_key=True)
    created_at: datetime = Field(
        default_factory=utcnow,
        sa_column=Column(DateTime(timezone=True), nullable=False),
    )


class EventProcessingCreate(EventProcessingBase):
    pass


class EventProcessingRead(EventProcessingBase):
    id: UUID
    created_at: datetime


class EventProcessingUpdate(SQLModel):
    event_id: UUID | None = None
    stage: EventProcessingStage | None = None
    status: EventProcessingStatus | None = None
    error_message: str | None = None
    duration_ms: int | None = None


class OutboxStatus(str, Enum):
    FAILED = "failed"
    RETRYING = "retrying"
    SENT = "sent"
    DEAD = "dead"


class OutboxBase(SQLModel):
    job_id: UUID | None = Field(default=None, foreign_key="jobs.job_id")
    thread_id: UUID = Field(foreign_key="threads.thread_id")
    channel: str
    recipient: str
    message_text: str
    status: OutboxStatus = Field(
        default=OutboxStatus.FAILED,
        sa_column=Column(
            SAEnum(
                OutboxStatus,
                native_enum=False,
                values_callable=lambda enum: [item.value for item in enum],
            ),
            nullable=False,
        ),
    )
    retry_count: int = 0
    next_retry_at: datetime | None = Field(
        default=None,
        sa_column=Column(DateTime(timezone=True), nullable=True),
    )
    error_message: str | None = None


class Outbox(OutboxBase, table=True):
    __tablename__ = "outbox"

    outbox_id: UUID = Field(default_factory=uuid4, primary_key=True)
    created_at: datetime = Field(
        default_factory=utcnow,
        sa_column=Column(DateTime(timezone=True), nullable=False),
    )


class OutboxCreate(OutboxBase):
    pass


class OutboxRead(OutboxBase):
    outbox_id: UUID
    created_at: datetime


class OutboxUpdate(SQLModel):
    job_id: UUID | None = None
    thread_id: UUID | None = None
    channel: str | None = None
    recipient: str | None = None
    message_text: str | None = None
    status: OutboxStatus | None = None
    retry_count: int | None = None
    next_retry_at: datetime | None = None
    error_message: str | None = None
