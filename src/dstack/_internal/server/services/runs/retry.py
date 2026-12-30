"""The run `retry` policy, shared by run processing and submitted job processing."""

import uuid
from datetime import datetime
from typing import Optional

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import load_only

from dstack._internal.core.models.profiles import RetryEvent
from dstack._internal.core.models.runs import JobTerminationReason, Retry
from dstack._internal.server.db import get_session_ctx
from dstack._internal.server.models import JobModel, RunModel


def get_retry_started_at(
    retry: Retry,
    retry_event: Optional[RetryEvent],
    run_model: RunModel,
    last_provisioned_job_model: Optional[JobModel],
) -> Optional[datetime]:
    """Returns when retrying the job for `retry_event` started, or `None` if it is not retried."""
    if retry_event is None or retry_event not in retry.on_events:
        return None
    if last_provisioned_job_model is not None:
        return last_provisioned_job_model.last_processed_at
    if retry_event != RetryEvent.NO_CAPACITY:
        return None
    # Scheduled runs keep `next_triggered_at` pointing to the current trigger time while
    # retrying. Retryable failures go back to PENDING directly, and the terminating worker
    # advances `next_triggered_at` only when the current execution is over.
    return run_model.next_triggered_at or run_model.submitted_at


def is_back_in_queue_after_preemption(
    run_model: RunModel,
    last_provisioned_job_model: Optional[JobModel],
) -> bool:
    """For scheduled runs, only a preemption in the current execution counts."""
    if (
        last_provisioned_job_model is None
        or last_provisioned_job_model.termination_reason != JobTerminationReason.PREEMPTED
    ):
        return False
    execution_started_at = run_model.next_triggered_at or run_model.submitted_at
    return last_provisioned_job_model.submitted_at >= execution_started_at


async def load_last_provisioned_job_model(
    run_id: uuid.UUID,
    replica_num: int,
    job_num: int,
) -> Optional[JobModel]:
    async with get_session_ctx() as session:
        return await get_last_provisioned_job_model(
            session=session,
            run_id=run_id,
            replica_num=replica_num,
            job_num=job_num,
        )


async def get_last_provisioned_job_model(
    session: AsyncSession,
    run_id: uuid.UUID,
    replica_num: int,
    job_num: int,
) -> Optional[JobModel]:
    """The latest provisioned submission of the job, with only a few columns loaded."""
    res = await session.execute(
        select(JobModel)
        .where(
            JobModel.run_id == run_id,
            JobModel.replica_num == replica_num,
            JobModel.job_num == job_num,
            JobModel.job_provisioning_data.is_not(None),
            # A late stockout has provisioning data even though no VM was allocated.
            JobModel.termination_reason.is_distinct_from(
                JobTerminationReason.FAILED_TO_START_DUE_TO_NO_CAPACITY
            ),
        )
        .order_by(JobModel.submission_num.desc())
        .limit(1)
        .options(
            load_only(
                JobModel.submitted_at, JobModel.last_processed_at, JobModel.termination_reason
            )
        )
    )
    return res.scalar_one_or_none()
