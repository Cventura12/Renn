from __future__ import annotations

import json
import logging
from datetime import datetime, timedelta, timezone
from typing import Any

from sqlmodel import select
from sqlmodel.ext.asyncio.session import AsyncSession

from renn.models import Event, EventProcessing, EventProcessingStatus
from renn.services.outbound import OutboundService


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


log = logging.getLogger("renn.workers.retry")
if not log.handlers:
    handler = logging.StreamHandler()
    handler.setFormatter(JsonFormatter())
    log.addHandler(handler)
log.setLevel(logging.INFO)
log.propagate = False


async def run_retry_worker(session: AsyncSession) -> int:
    """Meant to be called by a cron/scheduler every 10 minutes."""
    service = OutboundService()
    try:
        count = await service.retry_failed_outbox(session)
        log.info("retry_worker_complete", extra={"event_data": {"retried": count}})
        return count
    except Exception:
        log.exception("retry_worker_error")
        return 0


async def detect_stuck_events(session: AsyncSession) -> int:
    """
    Finds EventProcessing rows with status='processing'
    older than 5 minutes.
    For each stuck event:
      - Update status = 'failed', error_message = 'stuck_timeout'
      - Look up associated job_id via Event
      - Send owner alert message
    Returns count of stuck events found.
    """
    service = OutboundService()
    cutoff = utcnow() - timedelta(minutes=5)
    resolved = 0
    try:
        stuck_rows = (
            await session.exec(
                select(EventProcessing)
                .where(EventProcessing.status == EventProcessingStatus.PROCESSING)
                .where(EventProcessing.created_at < cutoff),
            )
        ).all()

        for row in stuck_rows:
            try:
                row.status = EventProcessingStatus.FAILED
                row.error_message = "stuck_timeout"
                session.add(row)
                await session.commit()

                event = (
                    await session.exec(
                        select(Event).where(Event.event_id == row.event_id).limit(1),
                    )
                ).first()
                job_id = event.job_id if event is not None else None
                job_ref = str(job_id) if job_id is not None else "unknown"
                alert_text = (
                    f"[JOB#{job_ref}] A message got stuck in processing.\n"
                    "Renn will retry. If urgent, check in manually."
                )
                sent = await service.send_to_owner(alert_text, session=session)
                resolved += 1
                log.info(
                    "stuck_event_alert",
                    extra={
                        "event_data": {
                            "event_id": row.event_id,
                            "job_id": job_id,
                            "stage": row.stage.value,
                            "alert_sent": sent,
                        }
                    },
                )
            except Exception:
                try:
                    await session.rollback()
                except Exception:
                    log.exception("detect_stuck_events.rollback_error")
                log.exception(
                    "detect_stuck_events.row_error",
                    extra={"event_data": {"event_id": row.event_id}},
                )
        return resolved
    except Exception:
        try:
            await session.rollback()
        except Exception:
            log.exception("detect_stuck_events.rollback_error")
        log.exception("detect_stuck_events.query_error")
        return 0


async def run_all_maintenance(session: AsyncSession) -> tuple[int, int]:
    """Entry point for cron. Runs both workers in sequence."""
    stuck = await detect_stuck_events(session)
    retried = await run_retry_worker(session)
    log.info(
        "maintenance_complete",
        extra={"event_data": {"stuck_resolved": stuck, "messages_retried": retried}},
    )
    return stuck, retried
