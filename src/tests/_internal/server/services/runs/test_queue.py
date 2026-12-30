import json
import uuid
from datetime import timedelta

import pytest
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from dstack._internal.core.models.runs import JobStatus
from dstack._internal.server.models import JobModel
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


@pytest.mark.asyncio
@pytest.mark.parametrize("test_db", ["sqlite", "postgres"], indirect=True)
class TestGetHeldInstanceIds:
    async def test_returns_instances_held_for_runs_ahead_and_for_other_projects(
        self, test_db, session: AsyncSession
    ):
        user = await create_user(session=session)
        project = await create_project(session=session, owner=user)
        other_project = await create_project(session=session, name="other", owner=user)
        now = get_current_datetime()
        runs = {}
        held = {}
        for run_name, run_project, priority, submitted_at, status in [
            ("run", project, 10, now, JobStatus.SUBMITTED),
            ("higher-priority", project, 20, now + timedelta(minutes=1), JobStatus.SUBMITTED),
            ("submitted-earlier", project, 10, now - timedelta(minutes=1), JobStatus.SUBMITTED),
            ("submitted-later", project, 10, now + timedelta(minutes=1), JobStatus.SUBMITTED),
            ("lower-priority", project, 0, now - timedelta(minutes=1), JobStatus.SUBMITTED),
            ("stopping", project, 20, now, JobStatus.TERMINATING),
            ("other-project", other_project, 10, now + timedelta(minutes=1), JobStatus.SUBMITTED),
            ("other-project-lower-priority", other_project, 0, now, JobStatus.SUBMITTED),
        ]:
            repo = await create_repo(
                session=session, project_id=run_project.id, repo_name=run_name
            )
            runs[run_name] = await create_run(
                session=session,
                project=run_project,
                repo=repo,
                user=user,
                run_name=run_name,
                priority=priority,
                submitted_at=submitted_at,
            )
            job = await create_job(session=session, run=runs[run_name], status=status)
            held[run_name] = uuid.uuid4()
            job.held_instance_ids = json.dumps([str(held[run_name])])
        await session.commit()

        instance_ids = await get_held_instance_ids(
            session=session, project_id=project.id, run_model=runs["run"]
        )
        # A run that is not submitted yet cannot use any held instance.
        new_run_instance_ids = await get_held_instance_ids(
            session=session, project_id=project.id, run_model=None
        )

        assert sorted(instance_ids) == sorted(
            held[n] for n in ["higher-priority", "submitted-earlier", "other-project"]
        )
        assert sorted(new_run_instance_ids) == sorted(
            v for n, v in held.items() if n != "stopping"
        )
