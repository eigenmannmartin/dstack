"""
The task queue: the task runs of a project get capacity in the order of their priority,
then of their submission. Dev environments and services are not queued.

A submitted job of a task waits in the queue instead of failing when there is no capacity,
while its `retry` covers `no-capacity`. See `JobSubmittedPipeline`.
"""

import json
import uuid
from datetime import datetime
from typing import Optional

from sqlalchemy import ColumnElement, and_, func, or_, select, update
from sqlalchemy.ext.asyncio import AsyncSession

from dstack._internal.core.models.runs import JobStatus, RunSpec, RunStatus
from dstack._internal.server.models import JobModel, RunModel

RUN_QUEUED_AT = func.coalesce(RunModel.next_triggered_at, RunModel.submitted_at)
"""When the run entered the queue: the last trigger time of a scheduled run, else its submission time."""

QUEUE_ORDER_BY = (RunModel.priority.desc(), RUN_QUEUED_AT.asc(), RunModel.id.asc())
"""The order of runs in the queue. Use it in queries that select from `RunModel`."""

_WAKE_WAITING_JOBS_LIMIT = 10
"""How many waiting jobs released capacity wakes up. The others try on their processing interval."""


def get_queue_key(
    run_id: uuid.UUID,
    priority: int,
    submitted_at: datetime,
    next_triggered_at: Optional[datetime],
) -> tuple[int, datetime, uuid.UUID]:
    """Returns the key of a run in `QUEUE_ORDER_BY` to compare runs in Python: lower is ahead."""
    return -priority, next_triggered_at or submitted_at, run_id


def is_queued_run_spec(run_spec: RunSpec) -> bool:
    """Returns whether runs with `run_spec` wait in the queue when there is no capacity."""
    return run_spec.configuration.type == "task"


def get_queued_run_status_filter(now: datetime) -> ColumnElement[bool]:
    """
    Selects the runs that are in the queue, if `is_queued_run_spec`: submitted runs
    and pending runs that wait to be resubmitted.
    """
    return or_(
        RunModel.status == RunStatus.SUBMITTED,
        and_(
            RunModel.status == RunStatus.PENDING,
            # Skip scheduled runs that wait for their next trigger time.
            or_(
                RunModel.resubmission_attempt > 0,
                RunModel.next_triggered_at.is_(None),
                RunModel.next_triggered_at <= now,
            ),
        ),
    )


async def wake_jobs_waiting_for_capacity(session: AsyncSession, project_id: uuid.UUID) -> None:
    """
    Makes the first jobs of the project that wait for capacity be processed again without waiting
    for their processing interval, e.g. when a job releases an instance.

    This is a write to jobs that the submitted jobs pipeline may be processing. It is ok:
    the worst case is a job processed one extra time. Make it in a separate transaction from
    changes to instances and fleets, which the submitted jobs pipeline locks after jobs.
    """
    res = await session.execute(
        select(JobModel.id)
        .join(RunModel, RunModel.id == JobModel.run_id)
        .where(
            JobModel.project_id == project_id,
            JobModel.status == JobStatus.SUBMITTED,
            JobModel.wait_reason.is_not(None),
            JobModel.skip_min_processing_interval == False,
        )
        .order_by(*QUEUE_ORDER_BY)
        .limit(_WAKE_WAITING_JOBS_LIMIT)
    )
    job_ids = sorted(res.scalars().all())
    if len(job_ids) == 0:
        return
    await session.execute(
        update(JobModel).where(JobModel.id.in_(job_ids)).values(skip_min_processing_interval=True)
    )


def load_held_instance_ids(value: Optional[str]) -> list[uuid.UUID]:
    """Parses `JobModel.held_instance_ids`."""
    if value is None:
        return []
    return [uuid.UUID(i) for i in json.loads(value)]


def dump_held_instance_ids(instance_ids: list[uuid.UUID]) -> str:
    """Serializes instance IDs for `JobModel.held_instance_ids`."""
    return json.dumps([str(i) for i in instance_ids])


async def get_held_instance_ids(
    session: AsyncSession,
    project_id: uuid.UUID,
    run_model: Optional[RunModel],
    priority: int,
) -> list[uuid.UUID]:
    """
    Returns the instances that the run cannot use because waiting jobs hold them after
    preempting runs on them (see `JobModel.held_instance_ids`): the instances held for runs
    ahead of the run in the queue and for runs of other projects.
    If the run is not submitted yet (`run_model` is `None`), the run of `priority` is behind
    the runs of the same or higher priority.
    """
    res = await session.execute(
        select(
            JobModel.held_instance_ids,
            RunModel.id,
            RunModel.project_id,
            RunModel.priority,
            RunModel.submitted_at,
            RunModel.next_triggered_at,
        )
        .join(RunModel, RunModel.id == JobModel.run_id)
        .where(
            JobModel.status == JobStatus.SUBMITTED,
            JobModel.instance_assigned == False,
            JobModel.held_instance_ids.is_not(None),
        )
    )
    held_instance_ids = []
    for row in res.all():
        if run_model is not None and row.id == run_model.id:
            continue
        if row.project_id == project_id:
            if run_model is None:
                if priority > row.priority:
                    continue
            elif get_queue_key(
                run_id=run_model.id,
                priority=run_model.priority,
                submitted_at=run_model.submitted_at,
                next_triggered_at=run_model.next_triggered_at,
            ) < get_queue_key(
                run_id=row.id,
                priority=row.priority,
                submitted_at=row.submitted_at,
                next_triggered_at=row.next_triggered_at,
            ):
                continue
        held_instance_ids.extend(load_held_instance_ids(row.held_instance_ids))
    return held_instance_ids
