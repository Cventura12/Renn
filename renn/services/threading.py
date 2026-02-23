from __future__ import annotations

import json
import logging
import re
from datetime import datetime, timedelta, timezone
from typing import Any
from uuid import UUID

from sqlmodel import select
from sqlmodel.ext.asyncio.session import AsyncSession

from renn.models import (
    Event,
    EventDirection,
    EventProcessing,
    EventProcessingStage,
    EventProcessingStatus,
    Job,
    JobStatus,
    Thread,
    Workspace,
)


JOB_TOKEN_PATTERN = re.compile(r"\[JOB#(?P<job_id>[^\]]+)\]")


def utcnow() -> datetime:
    return datetime.now(timezone.utc)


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


log = logging.getLogger("renn.services.threading")
if not log.handlers:
    handler = logging.StreamHandler()
    handler.setFormatter(JsonFormatter())
    log.addHandler(handler)
log.setLevel(logging.INFO)
log.propagate = False


class ThreadingService:
    async def assign_job(self, event_id: UUID, session: AsyncSession) -> Job:
        event = (await session.exec(select(Event).where(Event.event_id == event_id).limit(1))).first()
        if event is None:
            raise ValueError(f"Event not found: {event_id}")

        thread = (await session.exec(select(Thread).where(Thread.thread_id == event.thread_id).limit(1))).first()
        if thread is None:
            raise ValueError(f"Thread not found for event: {event_id}")
        if thread.workspace_id is None:
            raise ValueError("Thread has no workspace")

        workspace = (
            await session.exec(select(Workspace).where(Workspace.workspace_id == thread.workspace_id).limit(1))
        ).first()
        if workspace is None:
            raise ValueError(f"Workspace not found for thread: {thread.thread_id}")

        now = utcnow()
        assigned_job: Job | None = None
        rule_applied: str = ""

        assigned_job = await self._rule_a_explicit_job_reference(event=event, thread=thread, session=session)
        if assigned_job is not None:
            rule_applied = "A"

        if assigned_job is None:
            assigned_job = await self._rule_b_active_job_window(
                thread=thread,
                workspace=workspace,
                now=now,
                event_id=event.event_id,
                session=session,
            )
            if assigned_job is not None:
                rule_applied = "B"

        if assigned_job is None:
            assigned_job = await self._rule_c_same_day_fallback(thread=thread, now=now, session=session)
            if assigned_job is not None:
                rule_applied = "C"

        if assigned_job is None:
            assigned_job = Job(
                workspace_id=thread.workspace_id,
                thread_id=thread.thread_id,
                status=JobStatus.OPEN,
                last_activity_at=now,
            )
            session.add(assigned_job)
            await session.flush()
            rule_applied = "D"

        assigned_job = await self.handle_customer_reply_after_sent(event_id=event.event_id, job=assigned_job, session=session)
        assigned_job.last_activity_at = now
        event.job_id = assigned_job.job_id
        session.add(assigned_job)
        session.add(event)
        session.add(
            EventProcessing(
                event_id=event.event_id,
                stage=EventProcessingStage.INTERPRETED,
                status=EventProcessingStatus.COMPLETE,
            ),
        )

        try:
            await session.commit()
            await session.refresh(assigned_job)
        except Exception:
            await session.rollback()
            log.exception(
                "threading.assign_commit_error",
                extra={
                    "event_data": {
                        "rule_applied": rule_applied,
                        "job_id": getattr(assigned_job, "job_id", None),
                        "event_id": event.event_id,
                        "thread_id": thread.thread_id,
                    }
                },
            )
            raise

        log.info(
            "threading.assigned",
            extra={
                "event_data": {
                    "rule_applied": rule_applied,
                    "job_id": assigned_job.job_id,
                    "event_id": event.event_id,
                    "thread_id": thread.thread_id,
                }
            },
        )
        return assigned_job

    async def handle_customer_reply_after_sent(self, event_id: UUID, job: Job, session: AsyncSession) -> Job:
        if job.status == JobStatus.SENT:
            job.status = JobStatus.NEEDS_INFO
            job.last_activity_at = utcnow()
            session.add(job)
            log.info(
                "threading.reopened_sent_job",
                extra={"event_data": {"event_id": event_id, "job_id": job.job_id, "thread_id": job.thread_id}},
            )
        return job

    async def get_active_job_for_thread(self, thread_id: UUID, session: AsyncSession) -> Job | None:
        return (
            await session.exec(
                select(Job)
                .where(Job.thread_id == thread_id)
                .where(Job.status.in_([JobStatus.OPEN, JobStatus.NEEDS_INFO, JobStatus.DRAFTED, JobStatus.SENT]))
                .order_by(Job.last_activity_at.desc())
                .limit(1),
            )
        ).first()

    async def _rule_a_explicit_job_reference(self, event: Event, thread: Thread, session: AsyncSession) -> Job | None:
        last_outbound = (
            await session.exec(
                select(Event)
                .where(Event.thread_id == thread.thread_id)
                .where(Event.direction == EventDirection.OUTBOUND)
                .order_by(Event.created_at.desc())
                .limit(1),
            )
        ).first()
        if last_outbound is None:
            return None

        delta = event.created_at - last_outbound.created_at
        if delta < timedelta(0) or delta > timedelta(minutes=30):
            return None

        token_match = JOB_TOKEN_PATTERN.search(last_outbound.raw_text or "")
        if token_match is None:
            return None

        token_job_id = self._parse_job_id_token(token_match.group("job_id"))
        if token_job_id is not None:
            token_job = (
                await session.exec(
                    select(Job)
                    .where(Job.job_id == token_job_id)
                    .where(Job.thread_id == thread.thread_id)
                    .limit(1),
                )
            ).first()
            if token_job is not None:
                return token_job

        if last_outbound.job_id is not None:
            fallback_job = (
                await session.exec(
                    select(Job)
                    .where(Job.job_id == last_outbound.job_id)
                    .where(Job.thread_id == thread.thread_id)
                    .limit(1),
                )
            ).first()
            if fallback_job is not None:
                return fallback_job

        return None

    async def _rule_b_active_job_window(
        self,
        thread: Thread,
        workspace: Workspace,
        now: datetime,
        event_id: UUID,
        session: AsyncSession,
    ) -> Job | None:
        window_start = now - timedelta(hours=workspace.job_window_hours)
        active_jobs = (
            await session.exec(
                select(Job)
                .where(Job.thread_id == thread.thread_id)
                .where(Job.status.in_([JobStatus.NEEDS_INFO, JobStatus.DRAFTED, JobStatus.SENT]))
                .where(Job.last_activity_at > window_start)
                .order_by(Job.last_activity_at.desc()),
            )
        ).all()
        if not active_jobs:
            return None

        if len(active_jobs) > 1:
            log.warning(
                "threading.rule_b_multiple_matches",
                extra={
                    "event_data": {
                        "rule_applied": "B",
                        "job_id": active_jobs[0].job_id,
                        "event_id": event_id,
                        "thread_id": thread.thread_id,
                        "candidate_count": len(active_jobs),
                    }
                },
            )
        return active_jobs[0]

    async def _rule_c_same_day_fallback(self, thread: Thread, now: datetime, session: AsyncSession) -> Job | None:
        day_start = now.replace(hour=0, minute=0, second=0, microsecond=0)
        next_day_start = day_start + timedelta(days=1)
        return (
            await session.exec(
                select(Job)
                .where(Job.thread_id == thread.thread_id)
                .where(Job.created_at >= day_start)
                .where(Job.created_at < next_day_start)
                .order_by(Job.created_at.desc())
                .limit(1),
            )
        ).first()

    def _parse_job_id_token(self, raw_job_id: str) -> UUID | None:
        try:
            return UUID(raw_job_id.strip())
        except ValueError:
            return None
