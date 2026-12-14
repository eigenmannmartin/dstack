"""
Evaluation of the run `retry` policy, shared by run processing, submitted job processing,
and the queue API.
"""

import uuid
from datetime import datetime, timedelta
from typing import Optional

from sqlalchemy import and_, func, select
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import load_only

from dstack._internal.core.models.profiles import RetryEvent
from dstack._internal.core.models.runs import Retry
from dstack._internal.server.db import get_session_ctx
from dstack._internal.server.models import JobModel, RunModel

# Exponentially increasing delays between resubmissions of pending runs.
# They prevent creation of too many job submissions for runs stuck in pending,
# e.g. when users set retry for a long period on errors.
_RESUBMISSION_DELAYS = [
    timedelta(seconds=15),
    timedelta(seconds=30),
    timedelta(minutes=1),
    timedelta(minutes=2),
    timedelta(minutes=5),
    timedelta(minutes=10),
]


def get_retry_started_at(
    retry: Optional[Retry],
    retry_event: Optional[RetryEvent],
    run_model: RunModel,
    last_provisioned_at: Optional[datetime],
) -> Optional[datetime]:
    """
    Returns when retrying the job for `retry_event` started, or `None` if the event is not retried.

    `no-capacity` for a job that has never been provisioned is retried from the run submission,
    or from the current trigger time for scheduled runs. Once the job has been provisioned,
    every event is retried from the time of the latest provisioned submission.
    """
    if retry is None or retry_event is None or retry_event not in retry.on_events:
        return None
    if last_provisioned_at is None and retry_event != RetryEvent.NO_CAPACITY:
        return None
    return get_waiting_since(run_model=run_model, last_provisioned_at=last_provisioned_at)


def get_waiting_since(run_model: RunModel, last_provisioned_at: Optional[datetime]) -> datetime:
    """
    Returns since when the run waits to start: since its job was provisioned last if it was,
    otherwise since the run was submitted or, for scheduled runs, triggered.
    """
    if last_provisioned_at is not None:
        return last_provisioned_at
    if run_model.next_triggered_at is not None:
        # Scheduled runs keep `next_triggered_at` pointing to the current trigger time while
        # retrying. Retryable failures go back to PENDING directly, and the terminating worker
        # advances `next_triggered_at` only when the current execution is over.
        return run_model.next_triggered_at
    return run_model.submitted_at


def get_capacity_wait_deadline(
    retry: Optional[Retry],
    run_model: RunModel,
    last_provisioned_at: Optional[datetime],
) -> Optional[datetime]:
    """
    Returns until when the run may wait for capacity, or `None` if `no-capacity` is not retried.
    """
    if retry is None:
        return None
    retry_started_at = get_retry_started_at(
        retry=retry,
        retry_event=RetryEvent.NO_CAPACITY,
        run_model=run_model,
        last_provisioned_at=last_provisioned_at,
    )
    if retry_started_at is None:
        return None
    return get_retry_deadline(retry, retry_started_at)


def get_retry_deadline(retry: Retry, retry_started_at: datetime) -> datetime:
    """Returns when the job stops being retried."""
    return retry_started_at + timedelta(seconds=retry.duration)


def is_retry_duration_exceeded(retry: Retry, retry_started_at: datetime, now: datetime) -> bool:
    return now > get_retry_deadline(retry, retry_started_at)


def get_resubmission_delay(resubmission_attempt: int) -> timedelta:
    """Returns how long a pending run waits before its `resubmission_attempt`-th resubmission."""
    if resubmission_attempt - 1 < len(_RESUBMISSION_DELAYS):
        return _RESUBMISSION_DELAYS[resubmission_attempt - 1]
    return _RESUBMISSION_DELAYS[-1]


async def load_last_provisioned_at(
    run_id: uuid.UUID,
    replica_num: int,
    job_num: int,
) -> Optional[datetime]:
    """
    Returns `last_processed_at` of the latest submission with provisioning data
    for a single (replica_num, job_num), or `None` if the job has never been provisioned.
    """
    async with get_session_ctx() as session:
        res = await session.execute(
            select(JobModel)
            .where(
                JobModel.run_id == run_id,
                JobModel.replica_num == replica_num,
                JobModel.job_num == job_num,
                JobModel.job_provisioning_data.is_not(None),
            )
            .order_by(JobModel.submission_num.desc())
            .limit(1)
            .options(load_only(JobModel.last_processed_at))
        )
        job_model = res.scalar_one_or_none()
    if job_model is None:
        return None
    return job_model.last_processed_at


async def get_master_jobs_last_provisioned_at(
    session: AsyncSession,
    run_ids: list[uuid.UUID],
) -> dict[uuid.UUID, datetime]:
    """
    Returns `last_processed_at` of the latest submission with provisioning data of the master job
    (replica 0, job 0) of each run, for the runs whose master job has been provisioned.
    """
    if len(run_ids) == 0:
        return {}
    latest = (
        select(
            JobModel.run_id,
            func.max(JobModel.submission_num).label("submission_num"),
        )
        .where(
            JobModel.run_id.in_(run_ids),
            JobModel.replica_num == 0,
            JobModel.job_num == 0,
            JobModel.job_provisioning_data.is_not(None),
        )
        .group_by(JobModel.run_id)
        .subquery()
    )
    res = await session.execute(
        select(JobModel.run_id, JobModel.last_processed_at)
        .join(
            latest,
            and_(
                JobModel.run_id == latest.c.run_id,
                JobModel.submission_num == latest.c.submission_num,
            ),
        )
        .where(JobModel.replica_num == 0, JobModel.job_num == 0)
    )
    return {row.run_id: row.last_processed_at for row in res.all()}
