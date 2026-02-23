from __future__ import annotations

import json
import logging
from datetime import datetime, timezone
from typing import Any
from uuid import UUID

from openai import AsyncOpenAI
from pydantic import BaseModel, ValidationError
from sqlmodel import select
from sqlmodel.ext.asyncio.session import AsyncSession

from renn.config import settings
from renn.models import (
    Contact,
    Draft,
    DraftConfidenceLabel,
    DraftStatus,
    Event,
    EventProcessing,
    EventProcessingStage,
    EventProcessingStatus,
    Job,
    JobStatus,
    Thread,
)
from renn.services.interpreter import InterpretationResult
from renn.services.outbound import OutboundService


SYSTEM_PROMPT = """
You are a professional business communication assistant for a small service company.
Given a structured interpretation of a customer's message, generate two things:
1. A short internal summary for the business owner
2. A professional, warm, concise reply to send to the customer

Return only valid JSON:
{
  "owner_summary": "<2-3 lines: what the customer wants, what's missing, confidence>",
  "customer_text": "<the actual SMS/email reply to send the customer, max 160 chars for SMS, professional and warm>"
}

Rules for customer_text:
- Be warm but brief
- Do not mention AI or automation
- If missing_info is non-empty, ask for exactly those items — one question at a time
- If timeline_mentioned, acknowledge it
- Never discuss pricing unless risk_flags includes "pricing"
- Sound like a real person, not a template
"""


def utcnow() -> datetime:
    return datetime.now(timezone.utc)


class DraftOutput(BaseModel):
    owner_summary: str
    customer_text: str
    approval_required: bool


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


log = logging.getLogger("renn.services.draft_generator")
if not log.handlers:
    handler = logging.StreamHandler()
    handler.setFormatter(JsonFormatter())
    log.addHandler(handler)
log.setLevel(logging.INFO)
log.propagate = False

_openai_client: AsyncOpenAI | None = None


def get_openai_client() -> AsyncOpenAI:
    global _openai_client
    if _openai_client is None:
        _openai_client = AsyncOpenAI(api_key=settings.OPENAI_API_KEY)
    return _openai_client


class DraftGeneratorService:
    def __init__(self) -> None:
        self.client = get_openai_client()
        self.outbound = OutboundService()

    async def generate(
        self,
        interpretation: InterpretationResult,
        contact_style: str | None,
        channel: str | None = None,
    ) -> DraftOutput:
        approval_required = self._compute_approval_required(interpretation)
        payload = interpretation.model_dump()
        payload["contact_style"] = contact_style
        user_message = json.dumps(payload)

        fallback = DraftOutput(
            owner_summary=(
                f"{interpretation.raw_summary}\n"
                f"Missing: {', '.join(interpretation.missing_info) if interpretation.missing_info else 'none'}\n"
                f"Confidence: {interpretation.confidence_label.title()}"
            ),
            customer_text="Thanks for the message. I can help with that. Could you share a bit more detail?",
            approval_required=approval_required,
        )

        if not settings.OPENAI_API_KEY:
            return self._enforce_channel_length(self._with_policy(fallback, interpretation), channel=channel)

        for attempt in range(2):
            try:
                completion = await self.client.chat.completions.create(
                    model="gpt-4o",
                    temperature=0.3,
                    response_format={"type": "json_object"},
                    messages=[
                        {"role": "system", "content": SYSTEM_PROMPT},
                        {"role": "user", "content": user_message},
                    ],
                )
                content = completion.choices[0].message.content or "{}"
                parsed_json = json.loads(content)
                parsed_json.setdefault("approval_required", approval_required)
                output = DraftOutput.model_validate(parsed_json)
                output = self._with_policy(output, interpretation)
                output = self._enforce_channel_length(output, channel=channel)
                return output
            except (json.JSONDecodeError, ValidationError, KeyError, TypeError, IndexError) as exc:
                log.warning(
                    "draft_generator.parse_retry",
                    extra={"event_data": {"attempt": attempt + 1, "error": str(exc)}},
                )
                if attempt == 1:
                    return self._enforce_channel_length(self._with_policy(fallback, interpretation), channel=channel)
            except Exception as exc:
                log.exception(
                    "draft_generator.api_error",
                    extra={"event_data": {"attempt": attempt + 1, "error": str(exc)}},
                )
                if attempt == 1:
                    return self._enforce_channel_length(self._with_policy(fallback, interpretation), channel=channel)

        return self._enforce_channel_length(self._with_policy(fallback, interpretation), channel=channel)

    async def generate_and_store(
        self,
        event_id: UUID,
        job_id: UUID,
        interpretation: InterpretationResult,
        session: AsyncSession,
    ) -> Draft:
        job = (await session.exec(select(Job).where(Job.job_id == job_id).limit(1))).first()
        if job is None:
            raise ValueError(f"Job not found: {job_id}")

        event = (await session.exec(select(Event).where(Event.event_id == event_id).limit(1))).first()
        if event is None:
            raise ValueError(f"Event not found: {event_id}")

        thread = (await session.exec(select(Thread).where(Thread.thread_id == job.thread_id).limit(1))).first()
        if thread is None:
            raise ValueError(f"Thread not found: {job.thread_id}")

        contact = (
            await session.exec(
                select(Contact).where(Contact.contact_id == thread.primary_contact_id).limit(1),
            )
        ).first()
        contact_style = contact.style if contact is not None else None

        output = await self.generate(
            interpretation=interpretation,
            contact_style=contact_style,
            channel=thread.channel,
        )

        latest_draft = (
            await session.exec(
                select(Draft).where(Draft.job_id == job.job_id).order_by(Draft.version.desc()).limit(1),
            )
        ).first()
        next_version = 1 if latest_draft is None else latest_draft.version + 1

        confidence_label_enum = DraftConfidenceLabel(interpretation.confidence_label)
        draft = Draft(
            job_id=job.job_id,
            version=next_version,
            owner_summary=output.owner_summary,
            customer_text=output.customer_text,
            approval_required=output.approval_required,
            draft_confidence_label=confidence_label_enum,
            status=DraftStatus.PENDING,
        )
        session.add(draft)

        job.status = JobStatus.DRAFTED
        job.last_activity_at = utcnow()
        session.add(job)

        session.add(
            EventProcessing(
                event_id=event.event_id,
                stage=EventProcessingStage.DRAFTED,
                status=EventProcessingStatus.COMPLETE,
            ),
        )
        await session.commit()
        await session.refresh(draft)

        owner_message = self._format_owner_notification(
            job_id=job.job_id,
            owner_summary=output.owner_summary,
            confidence_label=interpretation.confidence_label,
            approval_required=output.approval_required,
        )
        await self.outbound.send_to_owner(owner_message, session=session)

        log.info(
            "draft_generator.stored",
            extra={
                "event_data": {
                    "draft_id": draft.draft_id,
                    "job_id": job.job_id,
                    "confidence_label": interpretation.confidence_label,
                    "approval_required": output.approval_required,
                    "version": draft.version,
                }
            },
        )
        return draft

    def _compute_approval_required(self, interpretation: InterpretationResult) -> bool:
        if interpretation.confidence_label in ("medium", "low"):
            return True
        if len(interpretation.risk_flags) > 0:
            return True
        return not (interpretation.confidence_label == "high" and len(interpretation.risk_flags) == 0)

    def _with_policy(self, output: DraftOutput, interpretation: InterpretationResult) -> DraftOutput:
        output.approval_required = self._compute_approval_required(interpretation)
        return output

    def _enforce_channel_length(self, output: DraftOutput, channel: str | None) -> DraftOutput:
        if channel == "sms" and len(output.customer_text) > 160:
            output.customer_text = output.customer_text[:160]
        return output

    def _format_owner_notification(
        self,
        job_id: UUID,
        owner_summary: str,
        confidence_label: str,
        approval_required: bool,
    ) -> str:
        confidence_text = confidence_label.title()
        if approval_required:
            return (
                f"[JOB#{job_id}] Draft ready:\n"
                f"{owner_summary}\n\n"
                f"Confidence: {confidence_text}\n"
                "1 = Send  2 = Ask Questions  3 = Revise"
            )
        return (
            f"[JOB#{job_id}] Draft ready:\n"
            f"{owner_summary}\n\n"
            f"Confidence: {confidence_text}\n"
            "Auto-sending in 10 min. Reply 3 to revise."
        )
