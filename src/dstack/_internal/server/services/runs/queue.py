"""The task queue, see "Task queue" in `contributing/RUNS-AND-JOBS.md`."""

import json
import uuid
from datetime import datetime
from typing import Optional

from sqlalchemy import ColumnElement, and_, func, or_, select, update
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import raiseload

from dstack._internal.core.models.runs import JobStatus, RunSpec, RunStatus
from dstack._internal.server.models import JobModel, RunModel

RUN_QUEUED_AT = func.coalesce(RunModel.next_triggered_at, RunModel.submitted_at)

QUEUE_ORDER_BY = (RunModel.priority.desc(), RUN_QUEUED_AT.asc(), RunModel.id.asc())

_WAKE_WAITING_JOBS_LIMIT = 10
"""The other waiting jobs are re-checked on their processing interval."""


def get_queue_key(run_model: RunModel) -> tuple[int, datetime, uuid.UUID]:
    """Returns the key of a run in `QUEUE_ORDER_BY` to compare runs in Python: lower is ahead."""
    return -run_model.priority, run_model.next_triggered_at or run_model.submitted_at, run_model.id


def is_queued_run_spec(run_spec: RunSpec) -> bool:
    return run_spec.configuration.type == "task"


def get_queued_run_status_filter(now: datetime) -> ColumnElement[bool]:
    """Submitted runs and pending runs that wait to be resubmitted, of any run type."""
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
    Writes jobs that `JobSubmittedPipeline` may have locked: at worst, a job is processed again.
    Commit it apart from instance and fleet changes, which that pipeline locks after jobs.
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
    if value is None:
        return []
    return [uuid.UUID(i) for i in json.loads(value)]


def dump_held_instance_ids(instance_ids: list[uuid.UUID]) -> str:
    return json.dumps([str(i) for i in instance_ids])


async def get_held_instance_ids(
    session: AsyncSession,
    project_id: uuid.UUID,
    run_model: Optional[RunModel],
) -> list[uuid.UUID]:
    """
    Returns instances held for runs ahead of the run in the queue and for runs of other projects
    without a lower priority, or all held instances if the run is not submitted yet
    (`run_model` is `None`).
    """
    return filter_held_instance_ids(
        await load_holds(session), project_id=project_id, run_model=run_model
    )


async def load_holds(session: AsyncSession) -> list[tuple[RunModel, list[uuid.UUID]]]:
    """Returns the runs that hold instances, with the instances they hold."""
    res = await session.execute(
        select(JobModel.held_instance_ids, RunModel)
        .join(RunModel, RunModel.id == JobModel.run_id)
        .where(
            JobModel.status == JobStatus.SUBMITTED,
            JobModel.instance_assigned == False,
            JobModel.held_instance_ids.is_not(None),
        )
        .options(raiseload(RunModel.jobs))
    )
    return [(holder, load_held_instance_ids(held)) for held, holder in res.all()]


def filter_held_instance_ids(
    holds: list[tuple[RunModel, list[uuid.UUID]]],
    project_id: uuid.UUID,
    run_model: Optional[RunModel],
) -> list[uuid.UUID]:
    """Returns the instances of `holds` that `get_held_instance_ids()` returns."""
    held_instance_ids = []
    for holder, instance_ids in holds:
        if run_model is not None and (
            holder.id == run_model.id
            or (
                holder.project_id == project_id
                and get_queue_key(run_model) < get_queue_key(holder)
            )
            # As in `services/runs/priority.py`, a higher priority goes first in every project.
            or run_model.priority > holder.priority
        ):
            continue
        held_instance_ids.extend(instance_ids)
    return held_instance_ids
