from __future__ import annotations

import json
import logging
from datetime import datetime, timezone
from typing import Any
from uuid import UUID

from openai import AsyncOpenAI
from pydantic import BaseModel, Field, ValidationError
from sqlmodel import select
from sqlmodel.ext.asyncio.session import AsyncSession

from renn.config import settings
from renn.models import Event, EventProcessing, EventProcessingStage, EventProcessingStatus
from renn.services.outbound import OutboundService


SYSTEM_PROMPT = """
You are a translation engine for a business operations system.
You receive raw customer messages and return structured JSON only.
Never add commentary, explanations, or markdown formatting.
Return only a valid JSON object matching this schema:
{
  "detected_language": "<ISO 639-1 code>",
  "translated_text": "<English translation, or original if already English>",
  "confidence": <float 0.0-1.0>,
  "flag": null or "mixed_language" or "garbage" or "empty"
}
Rules:
- If text is already English, set translated_text = original text, confidence = 1.0
- If text is mixed language, translate and set flag = "mixed_language"
- If text appears corrupted or unreadable, set flag = "garbage", confidence = 0.0
- If text is empty or only whitespace, set flag = "empty", confidence = 0.0
"""


def utcnow() -> datetime:
    return datetime.now(timezone.utc)


class TranslationResult(BaseModel):
    detected_language: str
    translated_text: str
    confidence: float = Field(ge=0.0, le=1.0)
    flag: str | None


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


log = logging.getLogger("renn.services.translation")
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


class TranslationService:
    def __init__(self) -> None:
        self.client = get_openai_client()
        self.outbound = OutboundService()

    async def translate(self, raw_text: str, session: AsyncSession) -> TranslationResult:
        del session
        fallback = TranslationResult(
            detected_language="unknown",
            translated_text=raw_text,
            confidence=0.0,
            flag="garbage",
        )

        if not settings.OPENAI_API_KEY:
            self._log_translation_result(event_id=None, result=fallback, source="missing_api_key")
            return fallback

        for attempt in range(2):
            try:
                completion = await self.client.chat.completions.create(
                    model="gpt-4o-mini",
                    temperature=0,
                    response_format={"type": "json_object"},
                    messages=[
                        {"role": "system", "content": SYSTEM_PROMPT},
                        {"role": "user", "content": raw_text},
                    ],
                )
                content = completion.choices[0].message.content or "{}"
                parsed_json = json.loads(content)
                result = TranslationResult.model_validate(parsed_json)
                self._log_translation_result(event_id=None, result=result, source="llm")
                return result
            except (json.JSONDecodeError, ValidationError, TypeError, KeyError, IndexError) as exc:
                log.warning(
                    "translation.parse_retry",
                    extra={"event_data": {"attempt": attempt + 1, "error": str(exc)}},
                )
                if attempt == 1:
                    self._log_translation_result(event_id=None, result=fallback, source="fallback_parse_failure")
                    return fallback
            except Exception as exc:
                log.exception(
                    "translation.api_error",
                    extra={"event_data": {"attempt": attempt + 1, "error": str(exc)}},
                )
                if attempt == 1:
                    self._log_translation_result(event_id=None, result=fallback, source="fallback_api_error")
                    return fallback
        self._log_translation_result(event_id=None, result=fallback, source="fallback_unknown")
        return fallback

    async def translate_and_store(self, event_id: UUID, session: AsyncSession) -> TranslationResult:
        event = (await session.exec(select(Event).where(Event.event_id == event_id).limit(1))).first()
        if event is None:
            raise ValueError(f"Event not found: {event_id}")

        if event.translated_text is not None:
            existing_result = TranslationResult(
                detected_language="unknown",
                translated_text=event.translated_text,
                confidence=0.0 if event.translation_confidence_low else 1.0,
                flag=None,
            )
            self._log_translation_result(event_id=event_id, result=existing_result, source="idempotent")
            return existing_result

        result = await self.translate(raw_text=event.raw_text, session=session)

        event.translated_text = result.translated_text
        event.translation_confidence_low = result.confidence < 0.70 or result.flag is not None
        session.add(event)
        session.add(
            EventProcessing(
                event_id=event.event_id,
                stage=EventProcessingStage.TRANSLATED,
                status=EventProcessingStatus.COMPLETE,
            ),
        )
        await session.commit()

        self._log_translation_result(event_id=event.event_id, result=result, source="stored")

        if event.translation_confidence_low:
            await self.notify_owner_translation_failure(
                event_id=event.event_id,
                job_id=event.job_id,
                raw_text=event.raw_text,
                session=session,
            )
        return result

    async def notify_owner_translation_failure(
        self,
        event_id: UUID,
        job_id: UUID | None,
        raw_text: str,
        session: AsyncSession,
    ) -> None:
        truncated = raw_text.strip()
        if len(truncated) > 160:
            truncated = f"{truncated[:160]}..."

        job_ref = str(job_id) if job_id is not None else "unknown"
        message = (
            f"[JOB#{job_ref}] Translation confidence is low. Original message:\n"
            f"'{truncated}'\n\n"
            "1 = Use translation anyway\n"
            "2 = I'll respond manually\n"
            "3 = Try again"
        )
        sent = await self.outbound.send_to_owner(message, session=session)
        log.info(
            "translation.owner_notified",
            extra={"event_data": {"event_id": event_id, "job_id": job_id, "sent": sent}},
        )

    def _log_translation_result(self, event_id: UUID | None, result: TranslationResult, source: str) -> None:
        log.info(
            "translation.result",
            extra={
                "event_data": {
                    "event_id": event_id,
                    "detected_language": result.detected_language,
                    "confidence": result.confidence,
                    "flag": result.flag,
                    "source": source,
                }
            },
        )
