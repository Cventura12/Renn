from __future__ import annotations

import json
import logging
import re
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any, ClassVar
from uuid import UUID

from sqlmodel import select
from sqlmodel.ext.asyncio.session import AsyncSession

from renn.config import settings
from renn.models import (
    Contact,
    ContactAlias,
    Draft,
    DraftStatus,
    Event,
    EventDirection,
    EventProcessing,
    EventProcessingStage,
    EventProcessingStatus,
    Job,
    JobStatus,
    Thread,
)
from renn.services.outbound import OutboundService


LINK_PATTERN = re.compile(r"^LINK\s+(.+)$", flags=re.IGNORECASE)
MERGE_PATTERN = re.compile(r"^MERGE\s+(\S+)\s+(\S+)$", flags=re.IGNORECASE)
LINKEMAIL_PATTERN = re.compile(r"^LINKEMAIL\s+(.+)$", flags=re.IGNORECASE)
EMAIL_PATTERN = re.compile(r"^[^@\s]+@[^@\s]+\.[^@\s]+$")


def utcnow() -> datetime:
    return datetime.now(timezone.utc)


def _normalize_phone(value: str | None) -> str:
    if not value:
        return ""
    cleaned = value.strip().lower()
    if cleaned.startswith("whatsapp:"):
        cleaned = cleaned.split(":", 1)[1].strip()
    digits = "".join(ch for ch in cleaned if ch.isdigit())
    return digits or cleaned


class JsonFormatter(logging.Formatter):
    def format(self, record: logging.LogRecord) -> str:
        payload: dict[str, Any] = {
            "timestamp": utcnow().isoformat(),
            "level": record.levelname,
            "logger": record.name,
            "message": record.getMessage(),
        }
        event_data = getattr(record, "event_data", None)
        if isinstance(event_data, dict):
            payload.update(event_data)
        if record.exc_info:
            payload["exception"] = self.formatException(record.exc_info)
        return json.dumps(payload, default=str)


log = logging.getLogger("renn.services.commands")
if not log.handlers:
    handler = logging.StreamHandler()
    handler.setFormatter(JsonFormatter())
    log.addHandler(handler)
log.setLevel(logging.INFO)
log.propagate = False


@dataclass(slots=True)
class CommandResult:
    command_type: str
    success: bool
    message: str
    job_id: UUID | None


class CommandParser:
    next_inbound_for_thread: ClassVar[dict[UUID, bool]] = {}
    reinterpretation_queue: ClassVar[list[UUID]] = []

    def __init__(self) -> None:
        self.outbound = OutboundService()

    async def is_owner_message(self, event: Event, session: AsyncSession) -> bool:
        contact = (
            await session.exec(
                select(Contact).where(Contact.contact_id == event.contact_id).limit(1),
            )
        ).first()
        if contact is None:
            return False

        owner_phone = _normalize_phone(settings.OWNER_PHONE_NUMBER)
        return owner_phone in {
            _normalize_phone(contact.phone),
            _normalize_phone(contact.whatsapp_id),
        }

    async def parse_and_execute(self, event_id: UUID, session: AsyncSession) -> CommandResult:
        event = (await session.exec(select(Event).where(Event.event_id == event_id).limit(1))).first()
        if event is None:
            result = CommandResult(
                command_type="UNKNOWN",
                success=False,
                message="Event not found.",
                job_id=None,
            )
            self._log_command_result(result, event_id=event_id)
            return result

        raw_text = event.raw_text or ""
        normalized = " ".join(raw_text.strip().split())
        upper = normalized.upper()
        command_type = "UNKNOWN"
        result: CommandResult

        try:
            if upper == "1":
                command_type = "APPROVE"
                result = await self._handle_approve(event=event, session=session)
            elif upper == "2":
                command_type = "ASK_QUESTIONS"
                result = await self._handle_ask_questions(event=event, session=session)
            elif upper == "3":
                command_type = "REVISE"
                result = await self._handle_revise(event=event, session=session)
            elif upper == "NEW":
                command_type = "FORCE_NEW_JOB"
                result = await self._handle_force_new_job(event=event, session=session)
            elif (match := LINK_PATTERN.match(normalized)) is not None:
                command_type = "LINK_EVENT"
                result = await self._handle_link_event(event=event, job_ref=match.group(1), session=session)
            elif (match := MERGE_PATTERN.match(normalized)) is not None:
                command_type = "MERGE_JOBS"
                result = await self._handle_merge_jobs(
                    event=event,
                    job_ref_a=match.group(1),
                    job_ref_b=match.group(2),
                    session=session,
                )
            elif (match := LINKEMAIL_PATTERN.match(normalized)) is not None:
                command_type = "LINK_EMAIL"
                result = await self._handle_link_email(event=event, email_raw=match.group(1), session=session)
            else:
                reply = (
                    "Unknown command. Reply 1/2/3 to approve, NEW for new job, "
                    "LINK <id>, MERGE <a> <b>, LINKEMAIL <email>."
                )
                await self.outbound.send_to_owner(reply, session=session)
                log.warning(
                    "commands.unrecognized",
                    extra={"event_data": {"event_id": event.event_id, "unrecognized_command": raw_text}},
                )
                result = CommandResult(
                    command_type="UNKNOWN",
                    success=False,
                    message=reply,
                    job_id=None,
                )
        except Exception:
            await session.rollback()
            log.exception(
                "commands.parse_execute_error",
                extra={"event_data": {"event_id": event.event_id, "raw_text": raw_text}},
            )
            result = CommandResult(
                command_type=command_type,
                success=False,
                message="Command execution failed.",
                job_id=None,
            )

        if result.command_type == "UNKNOWN":
            final_result = result
        else:
            final_result = CommandResult(
                command_type=command_type,
                success=result.success,
                message=result.message,
                job_id=result.job_id,
            )
        self._log_command_result(final_result, event_id=event.event_id)
        return final_result

    async def _handle_approve(self, event: Event, session: AsyncSession) -> CommandResult:
        found = await self._get_pending_draft_job(workspace_id=event.workspace_id, session=session)
        if found is None:
            reply = "No pending draft found to approve."
            await self.outbound.send_to_owner(reply, session=session)
            return CommandResult(command_type="APPROVE", success=False, message=reply, job_id=None)

        job, draft = found
        sent = await self.outbound.send_to_customer(job_id=job.job_id, draft_id=draft.draft_id, session=session)
        if not sent:
            reply = self._format_owner_reply(job.job_id, "Send failed. It has been queued for retry.")
            await self.outbound.send_to_owner(reply, session=session)
            return CommandResult(command_type="APPROVE", success=False, message=reply, job_id=job.job_id)

        job.status = JobStatus.SENT
        job.last_activity_at = utcnow()
        session.add(job)
        await session.commit()
        reply = self._format_owner_reply(job.job_id, "Sent. ✓")
        await self.outbound.send_to_owner(reply, session=session)
        return CommandResult(command_type="APPROVE", success=True, message=reply, job_id=job.job_id)

    async def _handle_ask_questions(self, event: Event, session: AsyncSession) -> CommandResult:
        found = await self._get_pending_draft_job(workspace_id=event.workspace_id, session=session)
        if found is None:
            reply = "No pending draft found for follow-up."
            await self.outbound.send_to_owner(reply, session=session)
            return CommandResult(command_type="ASK_QUESTIONS", success=False, message=reply, job_id=None)

        job, draft = found
        sent = await self._send_custom_text_to_customer(job=job, message_text=draft.owner_summary, session=session)
        if not sent:
            reply = self._format_owner_reply(job.job_id, "Follow-up failed to send. Queued for retry.")
            await self.outbound.send_to_owner(reply, session=session)
            return CommandResult(command_type="ASK_QUESTIONS", success=False, message=reply, job_id=job.job_id)

        job.status = JobStatus.NEEDS_INFO
        job.last_activity_at = utcnow()
        session.add(job)
        await session.commit()
        reply = self._format_owner_reply(job.job_id, "Follow-up sent.")
        await self.outbound.send_to_owner(reply, session=session)
        return CommandResult(command_type="ASK_QUESTIONS", success=True, message=reply, job_id=job.job_id)

    async def _handle_revise(self, event: Event, session: AsyncSession) -> CommandResult:
        found = await self._get_pending_draft_job(workspace_id=event.workspace_id, session=session)
        if found is None:
            reply = "No pending draft found to revise."
            await self.outbound.send_to_owner(reply, session=session)
            return CommandResult(command_type="REVISE", success=False, message=reply, job_id=None)

        job, draft = found
        source_event = (
            await session.exec(
                select(Event)
                .where(Event.job_id == job.job_id)
                .where(Event.direction == EventDirection.INBOUND)
                .order_by(Event.created_at.desc())
                .limit(1),
            )
        ).first()
        source_event_id = source_event.event_id if source_event is not None else event.event_id

        draft.status = DraftStatus.SUPERSEDED
        job.status = JobStatus.DRAFTED
        job.last_activity_at = utcnow()
        session.add(draft)
        session.add(job)
        session.add(
            EventProcessing(
                event_id=source_event_id,
                stage=EventProcessingStage.DRAFTED,
                status=EventProcessingStatus.PROCESSING,
            ),
        )
        await session.commit()

        self.reinterpretation_queue.append(source_event_id)
        log.info(
            "commands.revision_enqueued",
            extra={"event_data": {"event_id": source_event_id, "job_id": job.job_id}},
        )
        reply = self._format_owner_reply(job.job_id, "Got it. Revising draft...")
        await self.outbound.send_to_owner(reply, session=session)
        return CommandResult(command_type="REVISE", success=True, message=reply, job_id=job.job_id)

    async def _handle_force_new_job(self, event: Event, session: AsyncSession) -> CommandResult:
        thread = (
            await session.exec(
                select(Thread).where(Thread.thread_id == event.thread_id).limit(1),
            )
        ).first()
        if thread is None:
            reply = "Cannot create a new job for this thread."
            await self.outbound.send_to_owner(reply, session=session)
            return CommandResult(command_type="FORCE_NEW_JOB", success=False, message=reply, job_id=None)

        job = Job(
            workspace_id=event.workspace_id,
            thread_id=thread.thread_id,
            status=JobStatus.OPEN,
            last_activity_at=utcnow(),
        )
        session.add(job)
        await session.commit()
        await session.refresh(job)

        self.next_inbound_for_thread[thread.thread_id] = True
        reply = self._format_owner_reply(job.job_id, "New Job Card ready. Next customer message starts fresh.")
        await self.outbound.send_to_owner(reply, session=session)
        return CommandResult(command_type="FORCE_NEW_JOB", success=True, message=reply, job_id=job.job_id)

    async def _handle_link_event(self, event: Event, job_ref: str, session: AsyncSession) -> CommandResult:
        target_job = await self._resolve_job_reference(job_ref=job_ref, workspace_id=event.workspace_id, session=session)
        if target_job is None:
            reply = "Could not find the target job for LINK."
            await self.outbound.send_to_owner(reply, session=session)
            return CommandResult(command_type="LINK_EVENT", success=False, message=reply, job_id=None)

        target_event = (
            await session.exec(
                select(Event)
                .where(Event.thread_id == event.thread_id)
                .where(Event.direction == EventDirection.INBOUND)
                .where(Event.job_id.is_not(None))
                .order_by(Event.created_at.desc())
                .limit(1),
            )
        ).first()
        if target_event is None or target_event.job_id is None:
            reply = self._format_owner_reply(target_job.job_id, "No linkable inbound event found.")
            await self.outbound.send_to_owner(reply, session=session)
            return CommandResult(command_type="LINK_EVENT", success=False, message=reply, job_id=target_job.job_id)

        old_job = (
            await session.exec(select(Job).where(Job.job_id == target_event.job_id).limit(1))
        ).first()
        target_event.job_id = target_job.job_id
        target_job.last_activity_at = utcnow()
        session.add(target_event)
        session.add(target_job)
        if old_job is not None:
            old_job.last_activity_at = utcnow()
            session.add(old_job)
        await session.commit()

        reply = self._format_owner_reply(target_job.job_id, f"Event linked to JOB#{target_job.job_id}.")
        await self.outbound.send_to_owner(reply, session=session)
        return CommandResult(command_type="LINK_EVENT", success=True, message=reply, job_id=target_job.job_id)

    async def _handle_merge_jobs(
        self,
        event: Event,
        job_ref_a: str,
        job_ref_b: str,
        session: AsyncSession,
    ) -> CommandResult:
        job_a = await self._resolve_job_reference(job_ref=job_ref_a, workspace_id=event.workspace_id, session=session)
        job_b = await self._resolve_job_reference(job_ref=job_ref_b, workspace_id=event.workspace_id, session=session)
        if job_a is None or job_b is None:
            known_job_id = job_a.job_id if job_a is not None else (job_b.job_id if job_b is not None else None)
            reply = self._format_owner_reply(known_job_id, "Could not find one or both jobs for MERGE.")
            await self.outbound.send_to_owner(reply, session=session)
            return CommandResult(command_type="MERGE_JOBS", success=False, message=reply, job_id=known_job_id)

        moved_events = (
            await session.exec(
                select(Event).where(Event.job_id == job_b.job_id),
            )
        ).all()
        for moved in moved_events:
            moved.job_id = job_a.job_id
            session.add(moved)

        job_b.status = JobStatus.MERGED
        job_b.merged_into = job_a.job_id
        job_a.last_activity_at = utcnow()
        session.add(job_a)
        session.add(job_b)
        await session.commit()

        reply = self._format_owner_reply(job_a.job_id, f"JOB#{job_b.job_id} merged into JOB#{job_a.job_id}.")
        await self.outbound.send_to_owner(reply, session=session)
        return CommandResult(command_type="MERGE_JOBS", success=True, message=reply, job_id=job_a.job_id)

    async def _handle_link_email(self, event: Event, email_raw: str, session: AsyncSession) -> CommandResult:
        email = email_raw.strip().lower()
        if not EMAIL_PATTERN.match(email):
            reply = "Invalid email address format for LINKEMAIL."
            await self.outbound.send_to_owner(reply, session=session)
            return CommandResult(command_type="LINK_EMAIL", success=False, message=reply, job_id=None)

        thread = (
            await session.exec(
                select(Thread).where(Thread.thread_id == event.thread_id).limit(1),
            )
        ).first()
        if thread is None:
            reply = "Could not find active thread for LINKEMAIL."
            await self.outbound.send_to_owner(reply, session=session)
            return CommandResult(command_type="LINK_EMAIL", success=False, message=reply, job_id=None)

        alias = (
            await session.exec(
                select(ContactAlias)
                .where(ContactAlias.contact_id == thread.primary_contact_id)
                .where(ContactAlias.channel == "email")
                .where(ContactAlias.identifier == email)
                .limit(1),
            )
        ).first()
        if alias is None:
            alias = ContactAlias(
                contact_id=thread.primary_contact_id,
                channel="email",
                identifier=email,
            )
            session.add(alias)
            await session.commit()
        reply = f"{email} linked to this contact."
        await self.outbound.send_to_owner(reply, session=session)
        return CommandResult(command_type="LINK_EMAIL", success=True, message=reply, job_id=None)

    async def _get_pending_draft_job(self, workspace_id: UUID, session: AsyncSession) -> tuple[Job, Draft] | None:
        drafted_jobs = (
            await session.exec(
                select(Job)
                .where(Job.workspace_id == workspace_id)
                .where(Job.status == JobStatus.DRAFTED)
                .order_by(Job.last_activity_at.desc()),
            )
        ).all()
        for job in drafted_jobs:
            pending_draft = (
                await session.exec(
                    select(Draft)
                    .where(Draft.job_id == job.job_id)
                    .where(Draft.status == DraftStatus.PENDING)
                    .order_by(Draft.created_at.desc())
                    .limit(1),
                )
            ).first()
            if pending_draft is not None:
                return job, pending_draft
        return None

    async def _resolve_job_reference(
        self,
        job_ref: str,
        workspace_id: UUID,
        session: AsyncSession,
    ) -> Job | None:
        normalized = job_ref.strip().upper().replace("[", "").replace("]", "")
        if normalized.startswith("JOB#"):
            normalized = normalized[4:].strip()

        try:
            job_uuid = UUID(normalized)
        except ValueError:
            job_uuid = None

        if job_uuid is not None:
            return (
                await session.exec(
                    select(Job)
                    .where(Job.workspace_id == workspace_id)
                    .where(Job.job_id == job_uuid)
                    .limit(1),
                )
            ).first()

        if normalized.isdigit():
            ordinal = int(normalized)
            if ordinal < 1:
                return None
            ordered_jobs = (
                await session.exec(
                    select(Job)
                    .where(Job.workspace_id == workspace_id)
                    .order_by(Job.created_at.asc()),
                )
            ).all()
            if ordinal <= len(ordered_jobs):
                return ordered_jobs[ordinal - 1]
        return None

    async def _send_custom_text_to_customer(self, job: Job, message_text: str, session: AsyncSession) -> bool:
        thread = (await session.exec(select(Thread).where(Thread.thread_id == job.thread_id).limit(1))).first()
        if thread is None:
            return False
        contact = (
            await session.exec(
                select(Contact).where(Contact.contact_id == thread.primary_contact_id).limit(1),
            )
        ).first()
        if contact is None:
            return False

        try:
            recipient = self.outbound._resolve_recipient(channel=thread.channel, contact=contact)
            provider_message_id = await self.outbound._send_message(
                channel=thread.channel,
                recipient=recipient,
                message_text=message_text,
                subject=job.title or "Renn follow-up",
            )
            outbound_event = Event(
                workspace_id=job.workspace_id,
                thread_id=thread.thread_id,
                contact_id=contact.contact_id,
                job_id=job.job_id,
                direction=EventDirection.OUTBOUND,
                channel=thread.channel,
                raw_text=message_text,
                translated_text=None,
                translation_confidence_low=False,
                provider_message_id=provider_message_id,
            )
            session.add(outbound_event)
            session.add(
                EventProcessing(
                    event_id=outbound_event.event_id,
                    stage=EventProcessingStage.SENT,
                    status=EventProcessingStatus.COMPLETE,
                ),
            )
            await session.commit()
            return True
        except Exception as exc:
            await session.rollback()
            try:
                await self.outbound._persist_failed_send(
                    session=session,
                    job=job,
                    thread=thread,
                    contact=contact,
                    channel=thread.channel,
                    recipient=self.outbound._fallback_recipient(contact),
                    message_text=message_text,
                    error_message=str(exc),
                )
            except Exception:
                await session.rollback()
            return False

    def _format_owner_reply(self, job_id: UUID | None, text: str) -> str:
        if job_id is None:
            return text
        return f"[JOB#{job_id}] {text}"

    def _log_command_result(self, result: CommandResult, event_id: UUID) -> None:
        log.info(
            "commands.executed",
            extra={
                "event_data": {
                    "event_id": event_id,
                    "command_type": result.command_type,
                    "job_id": result.job_id,
                    "success": result.success,
                }
            },
        )
