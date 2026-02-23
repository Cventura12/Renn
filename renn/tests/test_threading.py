from __future__ import annotations

from datetime import datetime, timedelta, timezone
from unittest.mock import AsyncMock, Mock
from uuid import UUID, uuid4

import pytest

import renn.services.threading as threading_module
from renn.models import Event, EventDirection, EventProcessing, EventProcessingStage, Job, JobStatus, Thread, Workspace
from renn.services.threading import ThreadingService


class FakeResult:
    def __init__(self, first_value=None, all_values=None) -> None:
        self._first_value = first_value
        self._all_values = all_values

    def first(self):
        return self._first_value

    def all(self):
        if self._all_values is not None:
            return self._all_values
        if self._first_value is None:
            return []
        return [self._first_value]


def make_session(exec_side_effect):
    session = Mock()
    session.exec = AsyncMock(side_effect=exec_side_effect)
    session.add = Mock()
    session.flush = AsyncMock()
    session.commit = AsyncMock()
    session.refresh = AsyncMock()
    session.rollback = AsyncMock()
    return session


def build_context(now: datetime, *, job_window_hours: int = 24) -> tuple[Workspace, Thread, Event, UUID]:
    workspace_id = uuid4()
    contact_id = uuid4()
    thread_id = uuid4()
    workspace = Workspace(
        workspace_id=workspace_id,
        name="Test Workspace",
        job_window_hours=job_window_hours,
        created_at=now - timedelta(days=1),
    )
    thread = Thread(
        thread_id=thread_id,
        workspace_id=workspace_id,
        thread_key="sms:+15555550123",
        channel="sms",
        primary_contact_id=contact_id,
        created_at=now - timedelta(hours=1),
    )
    event = Event(
        event_id=uuid4(),
        workspace_id=workspace_id,
        thread_id=thread_id,
        contact_id=contact_id,
        direction=EventDirection.INBOUND,
        channel="sms",
        raw_text="Need help with painting.",
        created_at=now,
    )
    return workspace, thread, event, contact_id


def build_job(
    *,
    workspace: Workspace,
    thread: Thread,
    status: JobStatus,
    now: datetime,
    created_delta: timedelta = timedelta(hours=2),
    activity_delta: timedelta = timedelta(minutes=15),
) -> Job:
    return Job(
        job_id=uuid4(),
        workspace_id=workspace.workspace_id,
        thread_id=thread.thread_id,
        status=status,
        created_at=now - created_delta,
        last_activity_at=now - activity_delta,
    )


def get_added_objects(session) -> list[object]:
    return [call.args[0] for call in session.add.call_args_list]


@pytest.mark.asyncio
async def test_rule_a_explicit_job_reference() -> None:
    now = datetime.now(timezone.utc)
    workspace, thread, event, contact_id = build_context(now)
    token_job = build_job(workspace=workspace, thread=thread, status=JobStatus.NEEDS_INFO, now=now)
    outbound = Event(
        event_id=uuid4(),
        workspace_id=workspace.workspace_id,
        thread_id=thread.thread_id,
        contact_id=contact_id,
        job_id=token_job.job_id,
        direction=EventDirection.OUTBOUND,
        channel="sms",
        raw_text=f"[JOB#{token_job.job_id}] Draft ready",
        created_at=now - timedelta(minutes=10),
    )

    session = make_session(
        [
            FakeResult(first_value=event),
            FakeResult(first_value=thread),
            FakeResult(first_value=workspace),
            FakeResult(first_value=outbound),
            FakeResult(first_value=token_job),
        ]
    )

    service = ThreadingService()
    assigned = await service.assign_job(event.event_id, session)

    assert assigned.job_id == token_job.job_id
    assert event.job_id == token_job.job_id
    session.flush.assert_not_awaited()
    assert any(
        isinstance(obj, EventProcessing) and obj.stage == EventProcessingStage.INTERPRETED
        for obj in get_added_objects(session)
    )


@pytest.mark.asyncio
async def test_rule_b_active_window() -> None:
    now = datetime.now(timezone.utc)
    workspace, thread, event, _ = build_context(now)
    active_job = build_job(
        workspace=workspace,
        thread=thread,
        status=JobStatus.NEEDS_INFO,
        now=now,
        activity_delta=timedelta(minutes=20),
    )

    session = make_session(
        [
            FakeResult(first_value=event),
            FakeResult(first_value=thread),
            FakeResult(first_value=workspace),
            FakeResult(first_value=None),
            FakeResult(all_values=[active_job]),
        ]
    )

    service = ThreadingService()
    assigned = await service.assign_job(event.event_id, session)

    assert assigned.job_id == active_job.job_id
    assert event.job_id == active_job.job_id
    session.flush.assert_not_awaited()


@pytest.mark.asyncio
async def test_rule_c_same_day_fallback() -> None:
    now = datetime.now(timezone.utc)
    workspace, thread, event, _ = build_context(now)
    same_day_job = build_job(
        workspace=workspace,
        thread=thread,
        status=JobStatus.OPEN,
        now=now,
        created_delta=timedelta(hours=1),
        activity_delta=timedelta(hours=1),
    )

    session = make_session(
        [
            FakeResult(first_value=event),
            FakeResult(first_value=thread),
            FakeResult(first_value=workspace),
            FakeResult(first_value=None),
            FakeResult(all_values=[]),
            FakeResult(first_value=same_day_job),
        ]
    )

    service = ThreadingService()
    assigned = await service.assign_job(event.event_id, session)

    assert assigned.job_id == same_day_job.job_id
    assert event.job_id == same_day_job.job_id
    session.flush.assert_not_awaited()


@pytest.mark.asyncio
async def test_rule_d_new_job() -> None:
    now = datetime.now(timezone.utc)
    workspace, thread, event, _ = build_context(now)

    session = make_session(
        [
            FakeResult(first_value=event),
            FakeResult(first_value=thread),
            FakeResult(first_value=workspace),
            FakeResult(first_value=None),
            FakeResult(all_values=[]),
            FakeResult(first_value=None),
        ]
    )

    service = ThreadingService()
    assigned = await service.assign_job(event.event_id, session)

    assert assigned.status == JobStatus.OPEN
    assert assigned.thread_id == thread.thread_id
    assert assigned.workspace_id == workspace.workspace_id
    assert event.job_id == assigned.job_id
    session.flush.assert_awaited_once()


@pytest.mark.asyncio
async def test_rule_b_respects_job_window_hours(monkeypatch) -> None:
    fixed_now = datetime(2026, 2, 23, 15, 0, tzinfo=timezone.utc)
    monkeypatch.setattr(threading_module, "utcnow", lambda: fixed_now)
    workspace, thread, event, _ = build_context(fixed_now, job_window_hours=1)

    captured_window_start: dict[str, datetime] = {}
    call_index = {"value": 0}

    async def exec_side_effect(statement):
        call_index["value"] += 1
        idx = call_index["value"]
        if idx == 1:
            return FakeResult(first_value=event)
        if idx == 2:
            return FakeResult(first_value=thread)
        if idx == 3:
            return FakeResult(first_value=workspace)
        if idx == 4:
            return FakeResult(first_value=None)
        if idx == 5:
            compiled = statement.compile()
            dt_params = [value for value in compiled.params.values() if isinstance(value, datetime)]
            assert dt_params, "Expected datetime parameter for active window query."
            captured_window_start["value"] = dt_params[0]
            return FakeResult(all_values=[])
        if idx == 6:
            return FakeResult(first_value=None)
        raise AssertionError(f"Unexpected exec call index: {idx}")

    session = make_session(exec_side_effect)
    service = ThreadingService()
    assigned = await service.assign_job(event.event_id, session)

    expected_window_start = fixed_now - timedelta(hours=workspace.job_window_hours)
    actual_window_start = captured_window_start["value"]
    assert abs((actual_window_start - expected_window_start).total_seconds()) < 1
    assert assigned.status == JobStatus.OPEN
    session.flush.assert_awaited_once()
