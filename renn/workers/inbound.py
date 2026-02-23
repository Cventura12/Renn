from __future__ import annotations

import json
import logging
from time import perf_counter
from datetime import datetime, timezone
from uuid import UUID

from sqlalchemy import func
from sqlmodel import select
from sqlmodel.ext.asyncio.session import AsyncSession

from renn.models import Event, EventProcessing, EventProcessingStage, EventProcessingStatus
from renn.services.commands import CommandParser
from renn.services.draft_generator import DraftGeneratorService
from renn.services.interpreter import InterpreterService
from renn.services.threading import ThreadingService
from renn.services.translation import TranslationService


def utcnow() -> datetime:
    return datetime.now(timezone.utc)


class JsonFormatter(logging.Formatter):
    def format(self, record: logging.LogRecord) -> str:
        payload = {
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


log = logging.getLogger("renn.workers.inbound")
if not log.handlers:
    handler = logging.StreamHandler()
    handler.setFormatter(JsonFormatter())
    log.addHandler(handler)
log.setLevel(logging.INFO)
log.propagate = False


async def _record_stage_failed(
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
    except Exception:
        await session.rollback()
        log.exception(
            "inbound.stage_failure_write_error",
            extra={"event_data": {"event_id": event_id, "stage": stage.value}},
        )


async def process_inbound_event(event_id: UUID, session: AsyncSession) -> None:
    """
    Orchestrates the full inbound pipeline:
    1. threading + job assignment  (Step 3)
    2. translation                 (Step 5)
    3. interpretation + drafting   (Step 6)
    Called by webhook as background task. Replace body with RQ job later.
    """
    start = perf_counter()
    event = (await session.exec(select(Event).where(Event.event_id == event_id).limit(1))).first()
    if event is None:
        log.error("inbound.event_not_found", extra={"event_data": {"event_id": event_id}})
        return

    command_parser = CommandParser()
    if await command_parser.is_owner_message(event=event, session=session):
        result = await command_parser.parse_and_execute(event_id=event_id, session=session)
        log.info(
            "inbound.owner_command_processed",
            extra={
                "event_data": {
                    "event_id": event_id,
                    "command_type": result.command_type,
                    "success": result.success,
                    "job_id": result.job_id,
                }
            },
        )
        return

    threading_service = ThreadingService()
    translation_service = TranslationService()
    interpreter_service = InterpreterService()
    draft_generator_service = DraftGeneratorService()

    try:
        job = await threading_service.assign_job(event_id=event_id, session=session)
        event = (await session.exec(select(Event).where(Event.event_id == event_id).limit(1))).first()
        if event is None:
            log.error("inbound.event_missing_after_assignment", extra={"event_data": {"event_id": event_id}})
            return

        existing_event_count_result = (
            await session.exec(
                select(func.count(Event.event_id)).where(Event.job_id == job.job_id).where(Event.event_id != event_id),
            )
        ).one()
        existing_event_count = (
            int(existing_event_count_result[0])
            if isinstance(existing_event_count_result, tuple)
            else int(existing_event_count_result)
        )
        assignment_type = "new_job_created" if existing_event_count == 0 else "attached_existing_job"

        log.info(
            "inbound.threading_complete",
            extra={
                "event_data": {
                    "event_id": event_id,
                    "thread_id": event.thread_id,
                    "job_id": job.job_id,
                    "assignment_type": assignment_type,
                }
            },
        )
    except Exception as exc:
        await session.rollback()
        await _record_stage_failed(
            session=session,
            event_id=event_id,
            stage=EventProcessingStage.INTERPRETED,
            error_message=f"threading failed: {exc}",
        )
        log.exception("inbound.threading_failed", extra={"event_data": {"event_id": event_id}})
        return

    try:
        translation_result = await translation_service.translate_and_store(event_id=event_id, session=session)
        if translation_result.flag in {"garbage", "empty"}:
            log.warning(
                "inbound.translation_terminal_flag",
                extra={
                    "event_data": {
                        "event_id": event_id,
                        "job_id": job.job_id,
                        "flag": translation_result.flag,
                        "detected_language": translation_result.detected_language,
                        "confidence": translation_result.confidence,
                    }
                },
            )
            return
    except Exception as exc:
        await session.rollback()
        await _record_stage_failed(
            session=session,
            event_id=event_id,
            stage=EventProcessingStage.TRANSLATED,
            error_message=f"translation failed: {exc}",
        )
        log.exception("inbound.translation_failed", extra={"event_data": {"event_id": event_id, "job_id": job.job_id}})
        return

    try:
        interpretation = await interpreter_service.interpret_and_store(
            event_id=event_id,
            job_id=job.job_id,
            session=session,
        )
        if interpretation.intent == "unclear":
            log.warning(
                "inbound.interpretation_unclear",
                extra={
                    "event_data": {
                        "event_id": event_id,
                        "job_id": job.job_id,
                        "confidence": interpretation.confidence,
                        "confidence_label": interpretation.confidence_label,
                    }
                },
            )
            return
    except Exception as exc:
        await session.rollback()
        await _record_stage_failed(
            session=session,
            event_id=event_id,
            stage=EventProcessingStage.INTERPRETED,
            error_message=f"interpretation failed: {exc}",
        )
        log.exception(
            "inbound.interpretation_failed",
            extra={"event_data": {"event_id": event_id, "job_id": job.job_id}},
        )
        return

    try:
        draft = await draft_generator_service.generate_and_store(
            event_id=event_id,
            job_id=job.job_id,
            interpretation=interpretation,
            session=session,
        )
    except Exception as exc:
        await session.rollback()
        await _record_stage_failed(
            session=session,
            event_id=event_id,
            stage=EventProcessingStage.DRAFTED,
            error_message=f"draft generation failed: {exc}",
        )
        log.exception(
            "inbound.draft_generation_failed",
            extra={"event_data": {"event_id": event_id, "job_id": job.job_id}},
        )
        return

    total_duration_ms = int((perf_counter() - start) * 1000)
    log.info(
        "inbound.pipeline_complete",
        extra={
            "event_data": {
                "event_id": event_id,
                "job_id": job.job_id,
                "draft_id": draft.draft_id,
                "total_duration_ms": total_duration_ms,
            }
        },
    )
