from datetime import timedelta

import pytest
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from dstack._internal.server.models import JobModel
from dstack._internal.server.services.runs.queue import wake_jobs_waiting_for_capacity
from dstack._internal.server.testing.common import (
    create_job,
    create_project,
    create_repo,
    create_run,
    create_user,
)
from dstack._internal.utils.common import get_current_datetime


@pytest.mark.asyncio
@pytest.mark.parametrize("test_db", ["sqlite", "postgres"], indirect=True)
class TestWakeJobsWaitingForCapacity:
    async def test_wakes_first_waiting_jobs_by_priority_then_submission(
        self, test_db, session: AsyncSession
    ):
        user = await create_user(session=session)
        project = await create_project(session=session, owner=user)
        repo = await create_repo(session=session, project_id=project.id)
        now = get_current_datetime()
        runs = [(f"low-{i}", 0, now - timedelta(minutes=20 - i), True) for i in range(11)]
        runs += [
            ("high", 50, now, True),
            ("not-waiting", 100, now - timedelta(hours=1), False),
        ]
        job_names = {}
        for run_name, priority, submitted_at, waiting in runs:
            run = await create_run(
                session=session,
                project=project,
                repo=repo,
                user=user,
                run_name=run_name,
                priority=priority,
                submitted_at=submitted_at,
            )
            job = await create_job(
                session=session,
                run=run,
                wait_reason="Fleet is at capacity" if waiting else None,
            )
            job_names[job.id] = run_name

        await wake_jobs_waiting_for_capacity(session=session, project_id=project.id)
        await session.commit()

        res = await session.execute(
            select(JobModel.id).where(JobModel.skip_min_processing_interval == True)
        )
        assert {job_names[job_id] for job_id in res.scalars().all()} == {
            "high",
            *(f"low-{i}" for i in range(9)),
        }

    async def test_orders_scheduled_runs_by_trigger_time(self, test_db, session: AsyncSession):
        user = await create_user(session=session)
        project = await create_project(session=session, owner=user)
        repo = await create_repo(session=session, project_id=project.id)
        now = get_current_datetime()
        # A scheduled run created long ago enters the queue when it is triggered
        runs = [("scheduled", now - timedelta(days=30), now - timedelta(minutes=1))]
        runs += [(f"run-{i}", now - timedelta(minutes=20 - i), None) for i in range(10)]
        job_names = {}
        for run_name, submitted_at, next_triggered_at in runs:
            run = await create_run(
                session=session,
                project=project,
                repo=repo,
                user=user,
                run_name=run_name,
                submitted_at=submitted_at,
                next_triggered_at=next_triggered_at,
            )
            job = await create_job(session=session, run=run, wait_reason="Fleet is at capacity")
            job_names[job.id] = run_name

        await wake_jobs_waiting_for_capacity(session=session, project_id=project.id)
        await session.commit()

        res = await session.execute(
            select(JobModel.id).where(JobModel.skip_min_processing_interval == True)
        )
        assert {job_names[job_id] for job_id in res.scalars().all()} == {
            f"run-{i}" for i in range(10)
        }
