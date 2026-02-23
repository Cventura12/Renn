from __future__ import annotations

import asyncio
import json
import logging
from datetime import datetime, timedelta, timezone
from typing import Any
from uuid import UUID

from sendgrid import SendGridAPIClient
from sendgrid.helpers.mail import Mail
from sqlmodel import select
from sqlmodel.ext.asyncio.session import AsyncSession
from twilio.rest import Client

from renn.config import settings
from renn.models import (
    Contact,
    Draft,
    DraftStatus,
    Event,
    EventDirection,
    EventProcessing,
    EventProcessingStage,
    EventProcessingStatus,
    Job,
    Outbox,
    OutboxStatus,
    Thread,
)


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


log = logging.getLogger("renn.services.outbound")
if not log.handlers:
    handler = logging.StreamHandler()
    handler.setFormatter(JsonFormatter())
    log.addHandler(handler)
log.setLevel(logging.INFO)
log.propagate = False


class OutboundService:
    async def send_to_customer(self, job_id: UUID, draft_id: UUID, session: AsyncSession) -> bool:
        job: Job | None = None
        draft: Draft | None = None
        thread: Thread | None = None
        contact: Contact | None = None
        recipient: str = ""
        channel: str = ""
        customer_text: str = ""

        try:
            job = (await session.exec(select(Job).where(Job.job_id == job_id).limit(1))).first()
            draft = (await session.exec(select(Draft).where(Draft.draft_id == draft_id).limit(1))).first()
            if job is None or draft is None:
                raise ValueError("Job or draft not found")
            if draft.job_id != job.job_id:
                raise ValueError("Draft is not linked to the provided job")

            thread = (await session.exec(select(Thread).where(Thread.thread_id == job.thread_id).limit(1))).first()
            if thread is None:
                raise ValueError("Thread not found")

            contact = (
                await session.exec(
                    select(Contact).where(Contact.contact_id == thread.primary_contact_id).limit(1),
                )
            ).first()
            if contact is None:
                raise ValueError("Contact not found")

            customer_text = draft.customer_text
            channel = thread.channel
            recipient = self._resolve_recipient(channel=channel, contact=contact)

            provider_message_id = await self._send_message(
                channel=channel,
                recipient=recipient,
                message_text=customer_text,
                subject=job.title or "Renn update",
            )

            outbound_event = Event(
                workspace_id=job.workspace_id,
                thread_id=thread.thread_id,
                contact_id=contact.contact_id,
                job_id=job.job_id,
                direction=EventDirection.OUTBOUND,
                channel=channel,
                raw_text=customer_text,
                translated_text=None,
                translation_confidence_low=False,
                provider_message_id=provider_message_id,
            )
            session.add(outbound_event)

            draft.status = DraftStatus.APPROVED
            session.add(draft)

            session.add(
                EventProcessing(
                    event_id=outbound_event.event_id,
                    stage=EventProcessingStage.SENT,
                    status=EventProcessingStatus.COMPLETE,
                ),
            )
            await session.commit()
            log.info(
                "send_to_customer.success",
                extra={
                    "event_data": {
                        "job_id": job_id,
                        "draft_id": draft_id,
                        "event_id": outbound_event.event_id,
                        "provider_message_id": provider_message_id,
                        "channel": channel,
                    }
                },
            )
            return True
        except Exception as exc:
            await session.rollback()
            log.exception(
                "send_to_customer.error",
                extra={"event_data": {"job_id": job_id, "draft_id": draft_id, "channel": channel}},
            )

            try:
                await self._persist_failed_send(
                    session=session,
                    job=job,
                    thread=thread,
                    contact=contact,
                    channel=channel or (thread.channel if thread is not None else "sms"),
                    recipient=recipient or self._fallback_recipient(contact),
                    message_text=customer_text or (draft.customer_text if draft is not None else ""),
                    error_message=str(exc),
                )
            except Exception:
                await session.rollback()
                log.exception(
                    "send_to_customer.failed_persist_error",
                    extra={"event_data": {"job_id": job_id, "draft_id": draft_id}},
                )
            return False

    async def send_to_owner(self, message_text: str, session: AsyncSession) -> bool:
        try:
            sid = await self._send_via_twilio(channel="sms", recipient=settings.OWNER_PHONE_NUMBER, message_text=message_text)
            log.info("send_to_owner.success", extra={"event_data": {"provider_message_id": sid}})
            return True
        except Exception:
            log.exception("send_to_owner.error")
            return False

    async def retry_failed_outbox(self, session: AsyncSession) -> int:
        retried = 0
        now = utcnow()
        try:
            failed_rows = (
                await session.exec(
                    select(Outbox)
                    .where(Outbox.status == OutboxStatus.FAILED)
                    .where(Outbox.retry_count < 5)
                    .where((Outbox.next_retry_at.is_(None)) | (Outbox.next_retry_at <= now))
                    .order_by(Outbox.created_at),
                )
            ).all()
        except Exception:
            log.exception("retry_failed_outbox.query_error")
            return 0

        for row in failed_rows:
            retried += 1
            attempt_count = row.retry_count + 1
            backoff_minutes = 2**attempt_count
            try:
                row.status = OutboxStatus.RETRYING
                row.retry_count = attempt_count
                row.next_retry_at = now + timedelta(minutes=backoff_minutes)
                session.add(row)
                await session.commit()

                provider_message_id = await self._send_message(
                    channel=row.channel,
                    recipient=row.recipient,
                    message_text=row.message_text,
                    subject="Renn update",
                )

                row.status = OutboxStatus.SENT
                row.error_message = None
                row.next_retry_at = None
                session.add(row)

                thread = (await session.exec(select(Thread).where(Thread.thread_id == row.thread_id).limit(1))).first()
                contact = None
                if thread is not None:
                    contact = (
                        await session.exec(
                            select(Contact).where(Contact.contact_id == thread.primary_contact_id).limit(1),
                        )
                    ).first()

                if thread is not None and contact is not None:
                    outbound_event = Event(
                        workspace_id=thread.workspace_id,
                        thread_id=thread.thread_id,
                        contact_id=contact.contact_id,
                        job_id=row.job_id,
                        direction=EventDirection.OUTBOUND,
                        channel=row.channel,
                        raw_text=row.message_text,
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
                log.info(
                    "retry_failed_outbox.sent",
                    extra={
                        "event_data": {
                            "outbox_id": row.outbox_id,
                            "retry_count": row.retry_count,
                            "provider_message_id": provider_message_id,
                        }
                    },
                )
            except Exception as exc:
                await session.rollback()
                try:
                    persisted = (
                        await session.exec(select(Outbox).where(Outbox.outbox_id == row.outbox_id).limit(1))
                    ).first()
                    if persisted is None:
                        continue
                    persisted.retry_count = attempt_count
                    persisted.error_message = str(exc)[:4000]
                    if attempt_count >= 5:
                        persisted.status = OutboxStatus.DEAD
                        persisted.next_retry_at = None
                    else:
                        persisted.status = OutboxStatus.FAILED
                        persisted.next_retry_at = utcnow() + timedelta(minutes=2**attempt_count)
                    session.add(persisted)
                    await session.commit()
                except Exception:
                    await session.rollback()
                    log.exception(
                        "retry_failed_outbox.persist_error",
                        extra={"event_data": {"outbox_id": row.outbox_id}},
                    )
                log.exception(
                    "retry_failed_outbox.send_error",
                    extra={"event_data": {"outbox_id": row.outbox_id, "retry_count": attempt_count}},
                )
        return retried

    async def _persist_failed_send(
        self,
        session: AsyncSession,
        job: Job | None,
        thread: Thread | None,
        contact: Contact | None,
        channel: str,
        recipient: str,
        message_text: str,
        error_message: str,
    ) -> None:
        if thread is None or contact is None:
            log.error(
                "persist_failed_send.skipped",
                extra={"event_data": {"reason": "thread_or_contact_missing", "job_id": getattr(job, "job_id", None)}},
            )
            return

        failed_event = Event(
            workspace_id=thread.workspace_id,
            thread_id=thread.thread_id,
            contact_id=contact.contact_id,
            job_id=job.job_id if job is not None else None,
            direction=EventDirection.OUTBOUND,
            channel=channel,
            raw_text=message_text,
            translated_text=None,
            translation_confidence_low=False,
            provider_message_id=None,
        )
        session.add(failed_event)
        session.add(
            EventProcessing(
                event_id=failed_event.event_id,
                stage=EventProcessingStage.SENT,
                status=EventProcessingStatus.FAILED,
                error_message=error_message[:4000],
            ),
        )
        session.add(
            Outbox(
                job_id=job.job_id if job is not None else None,
                thread_id=thread.thread_id,
                channel=channel,
                recipient=recipient or self._fallback_recipient(contact),
                message_text=message_text,
                status=OutboxStatus.FAILED,
                retry_count=0,
                next_retry_at=utcnow() + timedelta(minutes=1),
                error_message=error_message[:4000],
            ),
        )
        await session.commit()
        log.info(
            "persist_failed_send.complete",
            extra={
                "event_data": {
                    "event_id": failed_event.event_id,
                    "thread_id": thread.thread_id,
                    "job_id": getattr(job, "job_id", None),
                }
            },
        )

    async def _send_message(self, channel: str, recipient: str, message_text: str, subject: str) -> str:
        if channel in {"sms", "whatsapp"}:
            return await self._send_via_twilio(channel=channel, recipient=recipient, message_text=message_text)
        if channel == "email":
            return await self._send_via_sendgrid(recipient=recipient, message_text=message_text, subject=subject)
        raise ValueError(f"Unsupported channel: {channel}")

    async def _send_via_twilio(self, channel: str, recipient: str, message_text: str) -> str:
        def _send() -> str:
            client = Client(settings.TWILIO_ACCOUNT_SID, settings.TWILIO_AUTH_TOKEN)
            to_value = recipient
            from_value = settings.TWILIO_PHONE_NUMBER
            if channel == "whatsapp":
                to_value = recipient if recipient.startswith("whatsapp:") else f"whatsapp:{recipient}"
                from_value = (
                    settings.TWILIO_PHONE_NUMBER
                    if settings.TWILIO_PHONE_NUMBER.startswith("whatsapp:")
                    else f"whatsapp:{settings.TWILIO_PHONE_NUMBER}"
                )
            message = client.messages.create(body=message_text, from_=from_value, to=to_value)
            return str(message.sid)

        return await asyncio.to_thread(_send)

    async def _send_via_sendgrid(self, recipient: str, message_text: str, subject: str) -> str:
        def _send() -> str:
            client = SendGridAPIClient(settings.SENDGRID_API_KEY)
            mail = Mail(
                from_email="noreply@renn.local",
                to_emails=recipient,
                subject=subject,
                plain_text_content=message_text,
            )
            response = client.send(mail)
            headers = getattr(response, "headers", {}) or {}
            message_id = (
                headers.get("X-Message-Id")
                or headers.get("X-Message-ID")
                or headers.get("x-message-id")
                or f"sendgrid-{response.status_code}-{int(utcnow().timestamp())}"
            )
            return str(message_id)

        return await asyncio.to_thread(_send)

    def _resolve_recipient(self, channel: str, contact: Contact) -> str:
        if channel == "sms":
            if not contact.phone:
                raise ValueError("Contact phone is required for SMS")
            return contact.phone
        if channel == "whatsapp":
            recipient = contact.whatsapp_id or contact.phone
            if not recipient:
                raise ValueError("Contact phone or whatsapp_id is required for WhatsApp")
            return recipient
        if channel == "email":
            if not contact.email:
                raise ValueError("Contact email is required for email channel")
            return contact.email
        raise ValueError(f"Unsupported channel: {channel}")

    def _fallback_recipient(self, contact: Contact | None) -> str:
        if contact is None:
            return settings.OWNER_PHONE_NUMBER
        return contact.phone or contact.whatsapp_id or contact.email or settings.OWNER_PHONE_NUMBER
