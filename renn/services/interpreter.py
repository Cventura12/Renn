from __future__ import annotations

import json
import logging
from datetime import datetime, timezone
from typing import Any, Literal
from uuid import UUID

from openai import AsyncOpenAI
from pydantic import BaseModel, Field, ValidationError, model_validator
from sqlmodel import select
from sqlmodel.ext.asyncio.session import AsyncSession

from renn.config import settings
from renn.models import Event, EventProcessing, EventProcessingStage, EventProcessingStatus, Job
from renn.services.outbound import OutboundService


SYSTEM_PROMPT = """
You are an operational interpreter for a small service business.
You receive customer messages (already translated to English) and extract
structured job intent. Return only valid JSON. Never add commentary.

Return a JSON object with this exact structure:
{
  "intent": "new_job_request" | "job_update" | "customer_question" | "unclear",
  "service_type": "<string or null>",
  "scope_details": {
    "room_count": <int or null>,
    "square_footage": <int or null>,
    "service_areas": ["<string>"],
    "materials_mentioned": ["<string>"],
    "timeline_mentioned": "<string or null>",
    "extra": {}
  },
  "missing_info": ["<what is missing: photos, room_count, address, timeline, etc.>"],
  "risk_flags": ["pricing" | "contract" | "refund" | "complaint" | "urgent"],
  "confidence": <float 0.0-1.0>,
  "raw_summary": "<one-sentence human-readable summary>"
}

Confidence rules:
- High (0.85+): clear intent, service type known, minimal missing info
- Medium (0.65-0.84): intent likely but some ambiguity or missing details
- Low (<0.65): unclear intent, too vague to act on reliably
"""


def utcnow() -> datetime:
    return datetime.now(timezone.utc)


class ScopeDetails(BaseModel):
    room_count: int | None = None
    square_footage: int | None = None
    service_areas: list[str] = Field(default_factory=list)
    materials_mentioned: list[str] = Field(default_factory=list)
    timeline_mentioned: str | None = None
    extra: dict[str, Any] = Field(default_factory=dict)


class InterpretationResult(BaseModel):
    intent: Literal["new_job_request", "job_update", "customer_question", "unclear"]
    service_type: str | None = None
    scope_details: ScopeDetails
    missing_info: list[str] = Field(default_factory=list)
    risk_flags: list[Literal["pricing", "contract", "refund", "complaint", "urgent"]] = Field(default_factory=list)
    confidence: float = Field(ge=0.0, le=1.0)
    confidence_label: Literal["high", "medium", "low"] = "low"
    raw_summary: str

    @model_validator(mode="after")
    def compute_confidence_label(self) -> "InterpretationResult":
        if self.confidence >= 0.85:
            self.confidence_label = "high"
        elif self.confidence >= 0.65:
            self.confidence_label = "medium"
        else:
            self.confidence_label = "low"
        return self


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


log = logging.getLogger("renn.services.interpreter")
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


class InterpreterService:
    def __init__(self) -> None:
        self.client = get_openai_client()
        self.outbound = OutboundService()

    async def interpret(self, translated_text: str) -> InterpretationResult:
        fallback = self._fallback_result()

        if not settings.OPENAI_API_KEY:
            self._log_interpretation(event_id=None, result=fallback, source="missing_api_key")
            return fallback

        for attempt in range(2):
            try:
                completion = await self.client.chat.completions.create(
                    model="gpt-4o",
                    temperature=0,
                    response_format={"type": "json_object"},
                    messages=[
                        {"role": "system", "content": SYSTEM_PROMPT},
                        {"role": "user", "content": translated_text},
                    ],
                )
                content = completion.choices[0].message.content or "{}"
                parsed = json.loads(content)
                result = InterpretationResult.model_validate(parsed)
                self._log_interpretation(event_id=None, result=result, source="llm")
                return result
            except (json.JSONDecodeError, ValidationError, KeyError, TypeError, IndexError) as exc:
                log.warning(
                    "interpreter.parse_retry",
                    extra={"event_data": {"attempt": attempt + 1, "error": str(exc)}},
                )
                if attempt == 1:
                    self._log_interpretation(event_id=None, result=fallback, source="fallback_parse_failure")
                    return fallback
            except Exception as exc:
                log.exception(
                    "interpreter.api_error",
                    extra={"event_data": {"attempt": attempt + 1, "error": str(exc)}},
                )
                if attempt == 1:
                    self._log_interpretation(event_id=None, result=fallback, source="fallback_api_error")
                    return fallback

        self._log_interpretation(event_id=None, result=fallback, source="fallback_unknown")
        return fallback

    async def interpret_and_store(self, event_id: UUID, job_id: UUID, session: AsyncSession) -> InterpretationResult:
        event = (await session.exec(select(Event).where(Event.event_id == event_id).limit(1))).first()
        if event is None:
            raise ValueError(f"Event not found: {event_id}")
        if not event.translated_text:
            raise ValueError(f"Event has no translated_text: {event_id}")

        job = (await session.exec(select(Job).where(Job.job_id == job_id).limit(1))).first()
        if job is None:
            raise ValueError(f"Job not found: {job_id}")

        result = await self.interpret(event.translated_text)
        job.summary_json = result.model_dump()
        if job.title is None:
            job.title = result.raw_summary
        session.add(job)
        session.add(
            EventProcessing(
                event_id=event.event_id,
                stage=EventProcessingStage.INTERPRETED,
                status=EventProcessingStatus.COMPLETE,
            ),
        )
        await session.commit()

        self._log_interpretation(event_id=event.event_id, result=result, source="stored")

        if result.intent == "unclear" or result.confidence_label == "low":
            await self.notify_owner_unclear(event_id=event.event_id, job_id=job.job_id, session=session)
            return result
        return result

    async def notify_owner_unclear(self, event_id: UUID, job_id: UUID, session: AsyncSession) -> None:
        message = (
            f"[JOB#{job_id}] I'm not sure what to do with this message.\n"
            "What should I treat it as?\n"
            "1 = New job request\n"
            "2 = Update existing job\n"
            "3 = Customer question\n"
            "Reply NEW to start a fresh Job Card."
        )
        sent = await self.outbound.send_to_owner(message, session=session)
        log.info(
            "interpreter.owner_notified_unclear",
            extra={"event_data": {"event_id": event_id, "job_id": job_id, "sent": sent}},
        )

    def _fallback_result(self) -> InterpretationResult:
        return InterpretationResult(
            intent="unclear",
            service_type=None,
            scope_details=ScopeDetails(),
            missing_info=[],
            risk_flags=[],
            confidence=0.0,
            confidence_label="low",
            raw_summary="Message intent is unclear.",
        )

    def _log_interpretation(
        self,
        event_id: UUID | None,
        result: InterpretationResult,
        source: str,
    ) -> None:
        log.info(
            "interpreter.result",
            extra={
                "event_data": {
                    "event_id": event_id,
                    "intent": result.intent,
                    "service_type": result.service_type,
                    "confidence": result.confidence,
                    "confidence_label": result.confidence_label,
                    "risk_flags": result.risk_flags,
                    "source": source,
                }
            },
        )
