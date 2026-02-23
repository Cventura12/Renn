"""initial schema

Revision ID: 001_initial_schema
Revises:
Create Date: 2026-02-23 00:00:00.000000
"""

from __future__ import annotations

from alembic import op
import sqlalchemy as sa
from sqlalchemy.dialects import postgresql

# revision identifiers, used by Alembic.
revision = "001_initial_schema"
down_revision = None
branch_labels = None
depends_on = None


job_status_enum = sa.Enum(
    "open",
    "needs_info",
    "drafted",
    "sent",
    "merged",
    name="jobstatus",
    native_enum=False,
)

event_direction_enum = sa.Enum(
    "inbound",
    "outbound",
    name="eventdirection",
    native_enum=False,
)

draft_confidence_enum = sa.Enum(
    "high",
    "medium",
    "low",
    name="draftconfidencelabel",
    native_enum=False,
)

draft_status_enum = sa.Enum(
    "pending",
    "approved",
    "rejected",
    "superseded",
    name="draftstatus",
    native_enum=False,
)

event_processing_stage_enum = sa.Enum(
    "received",
    "translated",
    "interpreted",
    "drafted",
    "approved",
    "sent",
    name="eventprocessingstage",
    native_enum=False,
)

event_processing_status_enum = sa.Enum(
    "processing",
    "complete",
    "failed",
    name="eventprocessingstatus",
    native_enum=False,
)


def upgrade() -> None:
    op.create_table(
        "workspaces",
        sa.Column("workspace_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("name", sa.String(), nullable=False),
        sa.Column("job_window_hours", sa.Integer(), nullable=False, server_default=sa.text("24")),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.text("CURRENT_TIMESTAMP")),
        sa.PrimaryKeyConstraint("workspace_id"),
    )

    op.create_table(
        "contacts",
        sa.Column("contact_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("workspace_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("phone", sa.String(), nullable=True),
        sa.Column("email", sa.String(), nullable=True),
        sa.Column("whatsapp_id", sa.String(), nullable=True),
        sa.Column("preferred_language", sa.String(), nullable=False, server_default=sa.text("'en'")),
        sa.Column("style", sa.String(), nullable=True),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.text("CURRENT_TIMESTAMP")),
        sa.ForeignKeyConstraint(["workspace_id"], ["workspaces.workspace_id"]),
        sa.PrimaryKeyConstraint("contact_id"),
    )

    op.create_table(
        "contact_aliases",
        sa.Column("alias_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("contact_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("channel", sa.String(), nullable=False),
        sa.Column("identifier", sa.String(), nullable=False),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.text("CURRENT_TIMESTAMP")),
        sa.ForeignKeyConstraint(["contact_id"], ["contacts.contact_id"]),
        sa.PrimaryKeyConstraint("alias_id"),
    )

    op.create_table(
        "threads",
        sa.Column("thread_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("workspace_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("thread_key", sa.String(), nullable=False),
        sa.Column("channel", sa.String(), nullable=False),
        sa.Column("primary_contact_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.text("CURRENT_TIMESTAMP")),
        sa.ForeignKeyConstraint(["workspace_id"], ["workspaces.workspace_id"]),
        sa.ForeignKeyConstraint(["primary_contact_id"], ["contacts.contact_id"]),
        sa.PrimaryKeyConstraint("thread_id"),
    )
    op.create_index("ix_threads_thread_key", "threads", ["thread_key"], unique=True)

    op.create_table(
        "jobs",
        sa.Column("job_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("workspace_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("thread_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("status", job_status_enum, nullable=False, server_default=sa.text("'open'")),
        sa.Column("title", sa.String(), nullable=True),
        sa.Column("summary_json", sa.JSON(), nullable=True),
        sa.Column("merged_into", postgresql.UUID(as_uuid=True), nullable=True),
        sa.Column("last_activity_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.text("CURRENT_TIMESTAMP")),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.text("CURRENT_TIMESTAMP")),
        sa.ForeignKeyConstraint(["workspace_id"], ["workspaces.workspace_id"]),
        sa.ForeignKeyConstraint(["thread_id"], ["threads.thread_id"]),
        sa.ForeignKeyConstraint(["merged_into"], ["jobs.job_id"]),
        sa.PrimaryKeyConstraint("job_id"),
    )
    op.create_index("ix_jobs_thread_status_activity", "jobs", ["thread_id", "status", "last_activity_at"], unique=False)

    op.create_table(
        "events",
        sa.Column("event_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("workspace_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("thread_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("contact_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("job_id", postgresql.UUID(as_uuid=True), nullable=True),
        sa.Column("direction", event_direction_enum, nullable=False),
        sa.Column("channel", sa.String(), nullable=False),
        sa.Column("raw_text", sa.String(), nullable=False),
        sa.Column("translated_text", sa.String(), nullable=True),
        sa.Column("translation_confidence_low", sa.Boolean(), nullable=False, server_default=sa.text("false")),
        sa.Column("provider_message_id", sa.String(), nullable=True),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.text("CURRENT_TIMESTAMP")),
        sa.ForeignKeyConstraint(["workspace_id"], ["workspaces.workspace_id"]),
        sa.ForeignKeyConstraint(["thread_id"], ["threads.thread_id"]),
        sa.ForeignKeyConstraint(["contact_id"], ["contacts.contact_id"]),
        sa.ForeignKeyConstraint(["job_id"], ["jobs.job_id"]),
        sa.PrimaryKeyConstraint("event_id"),
    )
    op.create_index("ix_events_provider_message_id", "events", ["provider_message_id"], unique=True)
    op.create_index("ix_events_thread_created_at", "events", ["thread_id", "created_at"], unique=False)

    op.create_table(
        "drafts",
        sa.Column("draft_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("job_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("version", sa.Integer(), nullable=False, server_default=sa.text("1")),
        sa.Column("owner_summary", sa.String(), nullable=False),
        sa.Column("customer_text", sa.String(), nullable=False),
        sa.Column("approval_required", sa.Boolean(), nullable=False, server_default=sa.text("true")),
        sa.Column("draft_confidence_label", draft_confidence_enum, nullable=False),
        sa.Column("status", draft_status_enum, nullable=False, server_default=sa.text("'pending'")),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.text("CURRENT_TIMESTAMP")),
        sa.ForeignKeyConstraint(["job_id"], ["jobs.job_id"]),
        sa.PrimaryKeyConstraint("draft_id"),
    )

    op.create_table(
        "event_processing",
        sa.Column("id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("event_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("stage", event_processing_stage_enum, nullable=False),
        sa.Column("status", event_processing_status_enum, nullable=False),
        sa.Column("error_message", sa.String(), nullable=True),
        sa.Column("duration_ms", sa.Integer(), nullable=True),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.text("CURRENT_TIMESTAMP")),
        sa.ForeignKeyConstraint(["event_id"], ["events.event_id"]),
        sa.PrimaryKeyConstraint("id"),
    )


def downgrade() -> None:
    op.drop_table("event_processing")
    op.drop_table("drafts")
    op.drop_index("ix_events_thread_created_at", table_name="events")
    op.drop_index("ix_events_provider_message_id", table_name="events")
    op.drop_table("events")
    op.drop_index("ix_jobs_thread_status_activity", table_name="jobs")
    op.drop_table("jobs")
    op.drop_index("ix_threads_thread_key", table_name="threads")
    op.drop_table("threads")
    op.drop_table("contact_aliases")
    op.drop_table("contacts")
    op.drop_table("workspaces")
