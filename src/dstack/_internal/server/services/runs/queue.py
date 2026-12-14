"""
The run queue: the order in which the task runs of a project get capacity.

Each task run gets `RunModel.queue_position` on submission: after the active queued runs of the
project with the same or higher priority. The order can then be changed by moving runs, and a
priority change places the run again. Dev environments and services are not queued.

Positions are meaningful only among the active runs of a project. Every change renumbers the
active queued runs of the project from 0, so positions of finished runs are stale and must be
ignored. Running tasks keep their positions so that a retried run gets back to its place.

All changes are made under the project runs lock, which run submission also holds, so that
concurrent changes do not lose updates. Pipelines never write `queue_position`, so the changes
do not need pipeline locks.
"""

import uuid
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import dataclass
from typing import Optional

from sqlalchemy import func, select, update
from sqlalchemy.ext.asyncio import AsyncSession

from dstack._internal.core.errors import ResourceNotExistsError, ServerClientError
from dstack._internal.core.models.events import EventTargetType
from dstack._internal.core.models.runs import JobStatus, RunSpec, RunStatus
from dstack._internal.server.db import get_db, is_db_postgres, is_db_sqlite
from dstack._internal.server.models import JobModel, ProjectModel, RunModel, UserModel
from dstack._internal.server.services import events
from dstack._internal.server.services.locking import get_locker, string_to_lock_id

_WAKE_WAITING_JOBS_LIMIT = 10
"""How many waiting jobs released capacity wakes up. The others try on their processing interval."""


def is_queued_run_spec(run_spec: RunSpec) -> bool:
    """Returns whether runs with `run_spec` are queued."""
    return run_spec.configuration.type == "task"


def is_queued_run(run_model: RunModel) -> bool:
    """
    Returns whether the run is queued. Tasks submitted before the queue was introduced
    are not queued.
    """
    return run_model.queue_position is not None


def get_project_runs_lock_namespace(project_name: str) -> str:
    """
    Returns the namespace of the lock that serializes run submission and queue changes
    in the project.
    """
    return f"run_names_{project_name}"


@asynccontextmanager
async def lock_project_queue(session: AsyncSession, project: ProjectModel) -> AsyncIterator[None]:
    """
    Serializes queue changes in the project. Commit the changes before leaving the context.
    Must not be used while holding the project runs lock, e.g. in run submission.
    """
    namespace = get_project_runs_lock_namespace(project.name)
    if is_db_sqlite():
        # Start a new transaction to see the changes committed before the lock was taken.
        await session.commit()
    elif is_db_postgres():
        await session.execute(select(func.pg_advisory_xact_lock(string_to_lock_id(namespace))))
    lock, _ = get_locker(get_db().dialect_name).get_lockset(namespace)
    async with lock:
        yield


async def allocate_queue_position(
    session: AsyncSession,
    project_id: uuid.UUID,
    priority: int,
) -> int:
    """
    Makes room for a new run with `priority` after the active queued runs with the same
    or higher priority and returns its position. Must be called under the project runs lock.
    """
    queue = await _get_queue(session=session, project_id=project_id)
    index = _get_insertion_index(queue=queue, priority=priority)
    await _set_positions(session=session, queue=queue, skip_index=index)
    return index


async def move_run_in_queue(
    session: AsyncSession,
    user: UserModel,
    project: ProjectModel,
    run_name: str,
    before_run_name: Optional[str] = None,
    after_run_name: Optional[str] = None,
) -> None:
    """
    Places the run right before `before_run_name` or right after `after_run_name`
    and commits the change.
    """
    if before_run_name is not None and after_run_name is None:
        anchor_run_name = before_run_name
    elif after_run_name is not None and before_run_name is None:
        anchor_run_name = after_run_name
    else:
        raise ServerClientError("Specify exactly one of before_run_name and after_run_name")
    if anchor_run_name == run_name:
        raise ServerClientError("Cannot move a run relative to itself")
    async with lock_project_queue(session=session, project=project):
        queue = await _get_queue(session=session, project_id=project.id)
        entry = _pop_entry(queue=queue, run_name=run_name)
        anchor_index = _get_entry_index(queue=queue, run_name=anchor_run_name)
        index = anchor_index if before_run_name is not None else anchor_index + 1
        queue.insert(index, entry)
        await _set_positions(session=session, queue=queue)
        events.emit(
            session,
            (
                f"Run moved in the queue"
                f" {'before' if before_run_name is not None else 'after'} {anchor_run_name}"
            ),
            actor=events.UserActor.from_user(user),
            targets=[
                events.Target(
                    type=EventTargetType.RUN,
                    project_id=project.id,
                    id=entry.run_id,
                    name=entry.run_name,
                    run_id=entry.run_id,
                )
            ],
        )
        await session.commit()


async def requeue_run_by_priority(
    session: AsyncSession,
    project: ProjectModel,
    run_id: uuid.UUID,
) -> None:
    """
    Places the run again after the active queued runs with the same or higher priority,
    e.g. after its priority is changed, and commits the change.
    Does nothing if the run is no longer in the queue.
    """
    async with lock_project_queue(session=session, project=project):
        queue = await _get_queue(session=session, project_id=project.id)
        indices = [i for i, e in enumerate(queue) if e.run_id == run_id]
        if len(indices) == 0:
            await session.commit()
            return
        entry = queue.pop(indices[0])
        queue.insert(_get_insertion_index(queue=queue, priority=entry.priority), entry)
        await _set_positions(session=session, queue=queue)
        await session.commit()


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
        .order_by(RunModel.queue_position, JobModel.last_processed_at)
        .limit(_WAKE_WAITING_JOBS_LIMIT)
    )
    job_ids = sorted(res.scalars().all())
    if len(job_ids) == 0:
        return
    await session.execute(
        update(JobModel).where(JobModel.id.in_(job_ids)).values(skip_min_processing_interval=True)
    )


@dataclass
class _QueueEntry:
    run_id: uuid.UUID
    run_name: str
    priority: int
    position: int


async def _get_queue(session: AsyncSession, project_id: uuid.UUID) -> list[_QueueEntry]:
    """Returns the active queued runs of the project in the queue order."""
    res = await session.execute(
        select(RunModel.id, RunModel.run_name, RunModel.priority, RunModel.queue_position)
        .where(
            RunModel.project_id == project_id,
            RunModel.deleted == False,
            RunModel.queue_position.is_not(None),
            RunModel.status.not_in(RunStatus.finished_statuses()),
        )
        .order_by(RunModel.queue_position, RunModel.submitted_at, RunModel.id)
    )
    return [
        _QueueEntry(
            run_id=row.id,
            run_name=row.run_name,
            priority=row.priority or 0,
            position=row.queue_position,
        )
        for row in res.all()
    ]


def _get_insertion_index(queue: list[_QueueEntry], priority: int) -> int:
    index = 0
    for i, entry in enumerate(queue):
        if entry.priority >= priority:
            index = i + 1
    return index


def _pop_entry(queue: list[_QueueEntry], run_name: str) -> _QueueEntry:
    return queue.pop(_get_entry_index(queue=queue, run_name=run_name))


def _get_entry_index(queue: list[_QueueEntry], run_name: str) -> int:
    for i, entry in enumerate(queue):
        if entry.run_name == run_name:
            return i
    raise ResourceNotExistsError(f"Run {run_name} is not in the queue")


async def _set_positions(
    session: AsyncSession,
    queue: list[_QueueEntry],
    skip_index: Optional[int] = None,
) -> None:
    """
    Numbers the runs in `queue` from 0, leaving the position `skip_index` free,
    and updates the runs whose positions change.
    """
    updates = []
    position = 0
    for i, entry in enumerate(queue):
        if i == skip_index:
            position += 1
        if entry.position != position:
            updates.append({"id": entry.run_id, "queue_position": position})
            entry.position = position
        position += 1
    if len(updates) == 0:
        return
    # Update in the order of ids, as other writers lock runs, to avoid deadlocks.
    updates.sort(key=lambda u: u["id"])
    await session.execute(update(RunModel), updates)
