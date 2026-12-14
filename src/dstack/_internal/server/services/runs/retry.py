"""
Evaluation of the run `retry` policy, shared by run processing and submitted job processing.
"""

import uuid
from datetime import datetime, timedelta
from typing import Optional

from sqlalchemy import select
from sqlalchemy.orm import load_only

from dstack._internal.core.models.profiles import RetryEvent
from dstack._internal.core.models.runs import Retry
from dstack._internal.server.db import get_session_ctx
from dstack._internal.server.models import JobModel, RunModel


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
    if last_provisioned_at is not None:
        return last_provisioned_at
    if retry_event != RetryEvent.NO_CAPACITY:
        return None
    if run_model.next_triggered_at is not None:
        # Scheduled runs keep `next_triggered_at` pointing to the current trigger time while
        # retrying. Retryable failures go back to PENDING directly, and the terminating worker
        # advances `next_triggered_at` only when the current execution is over.
        return run_model.next_triggered_at
    return run_model.submitted_at


def is_retry_duration_exceeded(retry: Retry, retry_started_at: datetime, now: datetime) -> bool:
    return now - retry_started_at > timedelta(seconds=retry.duration)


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
