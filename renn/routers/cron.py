from __future__ import annotations

import hmac
import json
import logging
from datetime import datetime, timezone
from typing import Any

from fastapi import APIRouter, Depends, HTTPException, Request, status
from sqlmodel.ext.asyncio.session import AsyncSession

from renn.config import settings
from renn.database import get_session
from renn.workers.retry import run_all_maintenance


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


log = logging.getLogger("renn.routers.cron")
if not log.handlers:
    handler = logging.StreamHandler()
    handler.setFormatter(JsonFormatter())
    log.addHandler(handler)
log.setLevel(logging.INFO)
log.propagate = False


cron_router = APIRouter(prefix="/internal/cron", tags=["cron"])


async def verify_cron_secret(request: Request) -> None:
    authorization = request.headers.get("Authorization", "")
    expected_secret = settings.CRON_SECRET

    provided_token = ""
    if authorization.startswith("Bearer "):
        provided_token = authorization[len("Bearer ") :].strip()

    is_valid = bool(expected_secret) and hmac.compare_digest(provided_token, expected_secret)
    if not is_valid:
        raise HTTPException(status_code=status.HTTP_401_UNAUTHORIZED, detail="Unauthorized")


@cron_router.post("/maintenance")
async def cron_maintenance(
    _: None = Depends(verify_cron_secret),
    session: AsyncSession = Depends(get_session),
) -> dict[str, int]:
    stuck_resolved, messages_retried = await run_all_maintenance(session)
    log.info(
        "cron.maintenance",
        extra={
            "event_data": {
                "stuck_resolved": stuck_resolved,
                "messages_retried": messages_retried,
            }
        },
    )
    return {"stuck_resolved": stuck_resolved, "messages_retried": messages_retried}
