import json
import uuid
from datetime import datetime, timedelta

import pytest
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from dstack._internal.core.models.runs import JobStatus
from dstack._internal.server.models import JobModel, ProjectModel, RepoModel, UserModel
from dstack._internal.server.services.runs.queue import (
    get_held_instance_ids,
    wake_jobs_waiting_for_capacity,
)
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


@pytest.mark.asyncio
@pytest.mark.parametrize("test_db", ["sqlite", "postgres"], indirect=True)
class TestGetHeldInstanceIds:
    async def test_returns_instances_held_for_runs_ahead_and_for_other_projects(
        self, test_db, session: AsyncSession
    ):
        user = await create_user(session=session)
        project = await create_project(session=session, owner=user)
        repo = await create_repo(session=session, project_id=project.id)
        other_project = await create_project(session=session, name="other", owner=user)
        other_repo = await create_repo(session=session, project_id=other_project.id)
        now = get_current_datetime()
        run, held_by_run = await _create_holder(session, project, repo, user, "run", 10, now)
        held = {}
        for run_name, priority, submitted_at, status, instance_assigned in [
            ("higher-priority", 20, now + timedelta(minutes=1), JobStatus.SUBMITTED, False),
            ("submitted-earlier", 10, now - timedelta(minutes=1), JobStatus.SUBMITTED, False),
            ("submitted-later", 10, now + timedelta(minutes=1), JobStatus.SUBMITTED, False),
            ("lower-priority", 0, now - timedelta(minutes=1), JobStatus.SUBMITTED, False),
            ("assigned", 20, now, JobStatus.SUBMITTED, True),
            ("stopping", 20, now, JobStatus.TERMINATING, False),
        ]:
            _, held[run_name] = await _create_holder(
                session,
                project,
                repo,
                user,
                run_name,
                priority,
                submitted_at,
                status=status,
                instance_assigned=instance_assigned,
            )
        _, held["other-project"] = await _create_holder(
            session, other_project, other_repo, user, "other-project", 0, now
        )

        instance_ids = await get_held_instance_ids(
            session=session, project_id=project.id, run_model=run, priority=run.priority
        )

        assert held_by_run not in instance_ids
        assert sorted(instance_ids) == sorted(
            held[n] for n in ["higher-priority", "submitted-earlier", "other-project"]
        )

    async def test_new_run_is_behind_runs_of_same_or_higher_priority(
        self, test_db, session: AsyncSession
    ):
        user = await create_user(session=session)
        project = await create_project(session=session, owner=user)
        repo = await create_repo(session=session, project_id=project.id)
        now = get_current_datetime()
        held = {}
        for run_name, priority in [("lower", 0), ("same", 10), ("higher", 20)]:
            _, held[run_name] = await _create_holder(
                session, project, repo, user, run_name, priority, now
            )

        instance_ids = await get_held_instance_ids(
            session=session, project_id=project.id, run_model=None, priority=10
        )

        assert sorted(instance_ids) == sorted([held["same"], held["higher"]])


async def _create_holder(
    session: AsyncSession,
    project: ProjectModel,
    repo: RepoModel,
    user: UserModel,
    run_name: str,
    priority: int,
    submitted_at: datetime,
    status: JobStatus = JobStatus.SUBMITTED,
    instance_assigned: bool = False,
):
    """Creates a run with a job that holds a new instance ID, and returns them."""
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
        session=session, run=run, status=status, instance_assigned=instance_assigned
    )
    instance_id = uuid.uuid4()
    job.held_instance_ids = json.dumps([str(instance_id)])
    await session.commit()
    return run, instance_id
