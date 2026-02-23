from __future__ import annotations

import asyncio
import json
import logging
import re
from datetime import datetime, timezone
from email.utils import parseaddr
from typing import Any
from uuid import UUID

from fastapi import APIRouter, BackgroundTasks, Depends, HTTPException, Request, Response
from sqlalchemy import text
from sqlmodel import select
from sqlmodel.ext.asyncio.session import AsyncSession
from twilio.request_validator import RequestValidator

from renn.config import settings
from renn.database import SessionFactory, get_session
from renn.models import (
    Contact,
    Event,
    EventDirection,
    EventProcessing,
    EventProcessingStage,
    EventProcessingStatus,
    Thread,
    Workspace,
)
from renn.workers.inbound import process_inbound_event


class JsonFormatter(logging.Formatter):
    def format(self, record: logging.LogRecord) -> str:
        payload: dict[str, Any] = {
            "timestamp": datetime.now(timezone.utc).isoformat(),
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


logger = logging.getLogger("renn.webhooks")
if not logger.handlers:
    handler = logging.StreamHandler()
    handler.setFormatter(JsonFormatter())
    logger.addHandler(handler)
logger.setLevel(logging.INFO)
logger.propagate = False

webhooks_router = APIRouter(tags=["webhooks"])
message_id_pattern = re.compile(r"^Message-ID:\s*(?P<message_id>[^\r\n]+)$", flags=re.IGNORECASE | re.MULTILINE)


def _log(message: str, **event_data: Any) -> None:
    logger.info(message, extra={"event_data": event_data})


def _log_exception(message: str, **event_data: Any) -> None:
    logger.exception(message, extra={"event_data": event_data})


def _empty_twiml_response() -> str:
    return '<?xml version="1.0" encoding="UTF-8"?><Response></Response>'


def _validate_twilio_signature(request: Request, form_data: dict[str, str]) -> bool:
    signature = request.headers.get("X-Twilio-Signature", "")
    validator = RequestValidator(settings.TWILIO_AUTH_TOKEN)
    return validator.validate(str(request.url), form_data, signature)


def _parse_twilio_sender(sender_raw: str) -> tuple[str, str]:
    normalized = sender_raw.strip()
    if normalized.lower().startswith("whatsapp:"):
        return "whatsapp", normalized.split(":", 1)[1].strip()
    return "sms", normalized


def _extract_message_id(headers_blob: str) -> str | None:
    match = message_id_pattern.search(headers_blob)
    if not match:
        return None
    message_id = match.group("message_id").strip()
    if message_id.startswith("<") and message_id.endswith(">"):
        return message_id[1:-1]
    return message_id


async def _get_or_create_workspace(session: AsyncSession) -> Workspace:
    workspace = (
        await session.exec(
            select(Workspace).order_by(Workspace.created_at).limit(1),
        )
    ).first()
    if workspace is not None:
        return workspace

    workspace = Workspace(name="Default Workspace")
    try:
        session.add(workspace)
        await session.commit()
        await session.refresh(workspace)
        _log("workspace.created", workspace_id=workspace.workspace_id)
        return workspace
    except Exception:
        await session.rollback()
        _log_exception("workspace.create_error")
        raise


async def _get_or_create_contact_by_phone(session: AsyncSession, workspace_id: UUID, phone: str) -> Contact:
    contact = (
        await session.exec(
            select(Contact)
            .where(Contact.workspace_id == workspace_id)
            .where(Contact.phone == phone)
            .limit(1),
        )
    ).first()
    if contact is not None:
        return contact

    contact = Contact(workspace_id=workspace_id, phone=phone)
    try:
        session.add(contact)
        await session.commit()
        await session.refresh(contact)
        _log("contact.created", contact_id=contact.contact_id, workspace_id=workspace_id, phone=phone)
        return contact
    except Exception:
        await session.rollback()
        _log_exception("contact.create_error", workspace_id=workspace_id, phone=phone)
        raise


async def _get_or_create_contact_by_email(session: AsyncSession, workspace_id: UUID, email: str) -> Contact:
    contact = (
        await session.exec(
            select(Contact)
            .where(Contact.workspace_id == workspace_id)
            .where(Contact.email == email)
            .limit(1),
        )
    ).first()
    if contact is not None:
        return contact

    contact = Contact(workspace_id=workspace_id, email=email)
    try:
        session.add(contact)
        await session.commit()
        await session.refresh(contact)
        _log("contact.created", contact_id=contact.contact_id, workspace_id=workspace_id, email=email)
        return contact
    except Exception:
        await session.rollback()
        _log_exception("contact.create_error", workspace_id=workspace_id, email=email)
        raise


async def _get_or_create_thread(
    session: AsyncSession,
    workspace_id: UUID,
    thread_key: str,
    channel: str,
    primary_contact_id: UUID,
) -> Thread:
    thread = (
        await session.exec(
            select(Thread)
            .where(Thread.workspace_id == workspace_id)
            .where(Thread.thread_key == thread_key)
            .limit(1),
        )
    ).first()
    if thread is not None:
        return thread

    thread = Thread(
        workspace_id=workspace_id,
        thread_key=thread_key,
        channel=channel,
        primary_contact_id=primary_contact_id,
    )
    try:
        session.add(thread)
        await session.commit()
        await session.refresh(thread)
        _log("thread.created", thread_id=thread.thread_id, workspace_id=workspace_id, thread_key=thread_key)
        return thread
    except Exception:
        await session.rollback()
        _log_exception("thread.create_error", workspace_id=workspace_id, thread_key=thread_key)
        raise


async def _find_event_by_provider_id(session: AsyncSession, provider_message_id: str) -> Event | None:
    return (
        await session.exec(
            select(Event).where(Event.provider_message_id == provider_message_id).limit(1),
        )
    ).first()


async def _record_event_processing_failure(
    session: AsyncSession,
    event_id: UUID,
    stage: EventProcessingStage,
    error_message: str,
) -> None:
    try:
        session.add(
            EventProcessing(
                event_id=event_id,
                stage=stage,
                status=EventProcessingStatus.FAILED,
                error_message=error_message[:4000],
            ),
        )
        await session.commit()
        _log("event_processing.failed_recorded", event_id=event_id, stage=stage.value)
    except Exception:
        await session.rollback()
        _log_exception("event_processing.failed_record_error", event_id=event_id, stage=stage.value)


async def _enqueue_inbound_pipeline(event_id: UUID) -> None:
    async with SessionFactory() as session:
        try:
            await process_inbound_event(event_id=event_id, session=session)
        except Exception as exc:
            await session.rollback()
            await _record_event_processing_failure(
                session=session,
                event_id=event_id,
                stage=EventProcessingStage.RECEIVED,
                error_message=f"background pipeline error: {exc}",
            )
            _log_exception("inbound_pipeline.error", event_id=event_id)


@webhooks_router.get("/health")
async def webhooks_health(session: AsyncSession = Depends(get_session)) -> dict[str, str]:
    timestamp = datetime.now(timezone.utc).isoformat()
    db_status = "ok"
    try:
        await asyncio.wait_for(session.exec(text("SELECT 1")), timeout=0.45)
    except Exception:
        db_status = "error"
    return {"status": "ok", "db": db_status, "timestamp": timestamp}


@webhooks_router.post("/webhooks/twilio")
async def twilio_inbound_webhook(
    request: Request,
    background_tasks: BackgroundTasks,
    session: AsyncSession = Depends(get_session),
) -> Response:
    form = await request.form()
    form_data = {key: str(value) for key, value in form.items()}
    twiml_response = _empty_twiml_response()

    if not _validate_twilio_signature(request, form_data):
        _log("twilio.signature_invalid", request_url=str(request.url))
        raise HTTPException(status_code=403, detail="Invalid Twilio signature")

    sender_raw = form_data.get("From", "").strip()
    body = form_data.get("Body", "")
    message_sid = form_data.get("MessageSid", "").strip()
    recipient_raw = form_data.get("To", "").strip()

    if not sender_raw or not message_sid:
        _log("twilio.payload_invalid", from_value=sender_raw, message_sid=message_sid)
        raise HTTPException(status_code=400, detail="Invalid Twilio payload")

    channel, sender_phone = _parse_twilio_sender(sender_raw)
    event_id: UUID | None = None

    _log(
        "twilio.inbound_received",
        provider_message_id=message_sid,
        channel=channel,
        sender=sender_phone,
        recipient=recipient_raw,
    )

    existing = await _find_event_by_provider_id(session, message_sid)
    if existing is not None:
        _log("twilio.idempotent_duplicate", provider_message_id=message_sid, event_id=existing.event_id)
        return Response(content=twiml_response, media_type="text/xml")

    try:
        workspace = await _get_or_create_workspace(session)
        contact = await _get_or_create_contact_by_phone(session, workspace.workspace_id, sender_phone)
        thread_key = f"{channel}:{sender_phone}"
        thread = await _get_or_create_thread(
            session=session,
            workspace_id=workspace.workspace_id,
            thread_key=thread_key,
            channel=channel,
            primary_contact_id=contact.contact_id,
        )

        event = Event(
            workspace_id=workspace.workspace_id,
            thread_id=thread.thread_id,
            contact_id=contact.contact_id,
            job_id=None,
            direction=EventDirection.INBOUND,
            channel=channel,
            raw_text=body,
            translated_text=None,
            translation_confidence_low=False,
            provider_message_id=message_sid,
        )
        session.add(event)
        await session.commit()
        await session.refresh(event)
        event_id = event.event_id
        _log("twilio.event_created", event_id=event.event_id, provider_message_id=message_sid)

        session.add(
            EventProcessing(
                event_id=event.event_id,
                stage=EventProcessingStage.RECEIVED,
                status=EventProcessingStatus.COMPLETE,
            ),
        )
        await session.commit()
        _log("twilio.event_processing_created", event_id=event.event_id, stage=EventProcessingStage.RECEIVED.value)

        background_tasks.add_task(_enqueue_inbound_pipeline, event.event_id)
        _log("twilio.background_enqueued", event_id=event.event_id)
    except Exception as exc:
        await session.rollback()
        if event_id is not None:
            await _record_event_processing_failure(
                session=session,
                event_id=event_id,
                stage=EventProcessingStage.RECEIVED,
                error_message=str(exc),
            )
        _log_exception("twilio.persist_error", provider_message_id=message_sid, event_id=event_id)
        raise HTTPException(status_code=500, detail="Failed to persist Twilio event") from exc

    return Response(content=twiml_response, media_type="text/xml")


@webhooks_router.post("/webhooks/email")
async def sendgrid_inbound_webhook(
    request: Request,
    background_tasks: BackgroundTasks,
    session: AsyncSession = Depends(get_session),
) -> Response:
    form = await request.form()
    sender_raw = str(form.get("from", "")).strip()
    body = str(form.get("text", ""))
    subject = str(form.get("subject", ""))
    headers_blob = str(form.get("headers", ""))

    message_id = _extract_message_id(headers_blob)
    if message_id is None:
        _log("email.message_id_missing")
        raise HTTPException(status_code=400, detail="Missing Message-ID in headers")

    _, sender_email = parseaddr(sender_raw)
    sender_email = sender_email.strip().lower()
    if not sender_email:
        _log("email.sender_invalid", from_value=sender_raw, provider_message_id=message_id)
        raise HTTPException(status_code=400, detail="Invalid sender email")

    _log("email.inbound_received", provider_message_id=message_id, sender=sender_email, subject=subject)

    existing = await _find_event_by_provider_id(session, message_id)
    if existing is not None:
        _log("email.idempotent_duplicate", provider_message_id=message_id, event_id=existing.event_id)
        return Response(status_code=200)

    event_id: UUID | None = None

    try:
        workspace = await _get_or_create_workspace(session)
        contact = await _get_or_create_contact_by_email(session, workspace.workspace_id, sender_email)
        thread_key = f"email:{sender_email}"
        thread = await _get_or_create_thread(
            session=session,
            workspace_id=workspace.workspace_id,
            thread_key=thread_key,
            channel="email",
            primary_contact_id=contact.contact_id,
        )

        event = Event(
            workspace_id=workspace.workspace_id,
            thread_id=thread.thread_id,
            contact_id=contact.contact_id,
            job_id=None,
            direction=EventDirection.INBOUND,
            channel="email",
            raw_text=body,
            translated_text=None,
            translation_confidence_low=False,
            provider_message_id=message_id,
        )
        session.add(event)
        await session.commit()
        await session.refresh(event)
        event_id = event.event_id
        _log("email.event_created", event_id=event.event_id, provider_message_id=message_id)

        session.add(
            EventProcessing(
                event_id=event.event_id,
                stage=EventProcessingStage.RECEIVED,
                status=EventProcessingStatus.COMPLETE,
            ),
        )
        await session.commit()
        _log("email.event_processing_created", event_id=event.event_id, stage=EventProcessingStage.RECEIVED.value)

        background_tasks.add_task(_enqueue_inbound_pipeline, event.event_id)
        _log("email.background_enqueued", event_id=event.event_id)
    except Exception as exc:
        await session.rollback()
        if event_id is not None:
            await _record_event_processing_failure(
                session=session,
                event_id=event_id,
                stage=EventProcessingStage.RECEIVED,
                error_message=str(exc),
            )
        _log_exception("email.persist_error", provider_message_id=message_id, event_id=event_id)
        raise HTTPException(status_code=500, detail="Failed to persist email event") from exc

    return Response(status_code=200)
