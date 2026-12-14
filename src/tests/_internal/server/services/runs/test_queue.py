from typing import Optional

import pytest
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from dstack._internal.core.errors import ResourceNotExistsError, ServerClientError
from dstack._internal.core.models.configurations import (
    DevEnvironmentConfiguration,
    TaskConfiguration,
)
from dstack._internal.core.models.runs import ApplyRunPlanInput, RunStatus
from dstack._internal.core.models.users import GlobalRole, ProjectRole
from dstack._internal.server.models import ProjectModel, RepoModel, RunModel, UserModel
from dstack._internal.server.services import runs as runs_services
from dstack._internal.server.services.projects import add_project_member
from dstack._internal.server.services.runs.queue import move_run_in_queue
from dstack._internal.server.testing.common import (
    create_project,
    create_repo,
    create_run,
    create_user,
    get_run_spec,
)


class TestSubmitRunQueuePosition:
    @pytest.mark.asyncio
    @pytest.mark.parametrize("test_db", ["sqlite", "postgres"], indirect=True)
    async def test_places_tasks_after_runs_with_same_or_higher_priority(
        self, test_db, session: AsyncSession
    ):
        user, project, repo = await _create_project_with_repo(session)
        for run_name, priority in [
            ("low-1", 0),
            ("mid-1", 50),
            ("low-2", 0),
            ("high-1", 100),
            ("mid-2", 50),
        ]:
            await _apply_task(session, user, project, repo, run_name=run_name, priority=priority)

        assert await _get_queue(session, project) == [
            ("high-1", 0),
            ("mid-1", 1),
            ("mid-2", 2),
            ("low-1", 3),
            ("low-2", 4),
        ]

    @pytest.mark.asyncio
    @pytest.mark.parametrize("test_db", ["sqlite", "postgres"], indirect=True)
    async def test_does_not_queue_dev_environments(self, test_db, session: AsyncSession):
        user, project, repo = await _create_project_with_repo(session)
        run_spec = get_run_spec(
            repo_id=repo.name,
            run_name="dev",
            configuration=DevEnvironmentConfiguration(ide="vscode", priority=100),
        )
        await runs_services.apply_plan(
            session=session,
            user=user,
            project=project,
            plan=ApplyRunPlanInput(run_spec=run_spec, current_resource=None),
            force=False,
        )
        await _apply_task(session, user, project, repo, run_name="task", priority=0)

        res = await session.execute(select(RunModel.run_name, RunModel.queue_position))
        assert {row.run_name: row.queue_position for row in res.all()} == {"dev": None, "task": 0}

    @pytest.mark.asyncio
    @pytest.mark.parametrize("test_db", ["sqlite", "postgres"], indirect=True)
    async def test_ignores_finished_runs_and_renumbers(self, test_db, session: AsyncSession):
        user, project, repo = await _create_project_with_repo(session)
        await create_run(
            session=session,
            project=project,
            repo=repo,
            user=user,
            run_name="done",
            status=RunStatus.DONE,
            priority=100,
            queue_position=0,
        )
        await create_run(
            session=session,
            project=project,
            repo=repo,
            user=user,
            run_name="waiting",
            priority=0,
            queue_position=7,
        )
        await _apply_task(session, user, project, repo, run_name="new", priority=50)

        assert await _get_queue(session, project) == [("new", 0), ("waiting", 1)]


class TestMoveRunInQueue:
    @pytest.mark.asyncio
    @pytest.mark.parametrize("test_db", ["sqlite", "postgres"], indirect=True)
    @pytest.mark.parametrize(
        ("before", "after", "expected"),
        [
            pytest.param("run-a", None, ["run-c", "run-a", "run-b", "run-d"], id="before-first"),
            pytest.param(None, "run-d", ["run-a", "run-b", "run-d", "run-c"], id="after-last"),
            pytest.param(None, "run-a", ["run-a", "run-c", "run-b", "run-d"], id="after"),
            pytest.param("run-d", None, ["run-a", "run-b", "run-c", "run-d"], id="same-place"),
        ],
    )
    async def test_moves_run(
        self,
        test_db,
        session: AsyncSession,
        before: Optional[str],
        after: Optional[str],
        expected: list[str],
    ):
        user, project, repo = await _create_project_with_repo(session)
        for run_name in ["run-a", "run-b", "run-c", "run-d"]:
            await _apply_task(session, user, project, repo, run_name=run_name, priority=0)

        await move_run_in_queue(
            session=session,
            user=user,
            project=project,
            run_name="run-c",
            before_run_name=before,
            after_run_name=after,
        )

        assert await _get_queue(session, project) == [(n, i) for i, n in enumerate(expected)]

    @pytest.mark.asyncio
    @pytest.mark.parametrize("test_db", ["sqlite", "postgres"], indirect=True)
    async def test_moves_run_above_higher_priority(self, test_db, session: AsyncSession):
        user, project, repo = await _create_project_with_repo(session)
        await _apply_task(session, user, project, repo, run_name="high", priority=100)
        await _apply_task(session, user, project, repo, run_name="low", priority=0)

        await move_run_in_queue(
            session=session, user=user, project=project, run_name="low", before_run_name="high"
        )
        # New runs still go after the runs with the same or higher priority.
        await _apply_task(session, user, project, repo, run_name="mid", priority=50)

        assert await _get_queue(session, project) == [("low", 0), ("high", 1), ("mid", 2)]

    @pytest.mark.asyncio
    @pytest.mark.parametrize("test_db", ["sqlite", "postgres"], indirect=True)
    @pytest.mark.parametrize(
        ("run_name", "before", "after", "error"),
        [
            pytest.param("run-a", None, None, ServerClientError, id="no-anchor"),
            pytest.param("run-a", "run-b", "run-b", ServerClientError, id="two-anchors"),
            pytest.param("run-a", "run-a", None, ServerClientError, id="itself"),
            pytest.param("missing", "run-a", None, ResourceNotExistsError, id="missing-run"),
            pytest.param("run-a", "missing", None, ResourceNotExistsError, id="missing-anchor"),
            pytest.param("dev", "run-a", None, ResourceNotExistsError, id="not-queued"),
            pytest.param("done", "run-a", None, ResourceNotExistsError, id="finished"),
        ],
    )
    async def test_rejects_invalid_moves(
        self,
        test_db,
        session: AsyncSession,
        run_name: str,
        before: Optional[str],
        after: Optional[str],
        error: type[Exception],
    ):
        user, project, repo = await _create_project_with_repo(session)
        await _apply_task(session, user, project, repo, run_name="run-a", priority=0)
        await _apply_task(session, user, project, repo, run_name="run-b", priority=0)
        await create_run(session=session, project=project, repo=repo, user=user, run_name="dev")
        await create_run(
            session=session,
            project=project,
            repo=repo,
            user=user,
            run_name="done",
            status=RunStatus.DONE,
            queue_position=0,
        )

        with pytest.raises(error):
            await move_run_in_queue(
                session=session,
                user=user,
                project=project,
                run_name=run_name,
                before_run_name=before,
                after_run_name=after,
            )

        assert await _get_queue(session, project) == [("run-a", 0), ("run-b", 1)]


class TestApplyPlanQueuePosition:
    @pytest.mark.asyncio
    @pytest.mark.parametrize("test_db", ["sqlite", "postgres"], indirect=True)
    async def test_places_run_again_when_priority_changes(self, test_db, session: AsyncSession):
        user, project, repo = await _create_project_with_repo(session)
        for run_name in ["run-a", "run-b", "run-c"]:
            await _apply_task(session, user, project, repo, run_name=run_name, priority=50)
        await move_run_in_queue(
            session=session, user=user, project=project, run_name="run-c", before_run_name="run-a"
        )
        assert await _get_queue(session, project) == [("run-c", 0), ("run-a", 1), ("run-b", 2)]

        await _apply_task(session, user, project, repo, run_name="run-b", priority=100, force=True)

        assert await _get_queue(session, project) == [("run-b", 0), ("run-c", 1), ("run-a", 2)]

    @pytest.mark.asyncio
    @pytest.mark.parametrize("test_db", ["sqlite", "postgres"], indirect=True)
    async def test_keeps_position_when_priority_does_not_change(
        self, test_db, session: AsyncSession
    ):
        user, project, repo = await _create_project_with_repo(session)
        for run_name in ["run-a", "run-b"]:
            await _apply_task(session, user, project, repo, run_name=run_name, priority=50)
        await move_run_in_queue(
            session=session, user=user, project=project, run_name="run-b", before_run_name="run-a"
        )

        await _apply_task(session, user, project, repo, run_name="run-b", priority=50, force=True)

        assert await _get_queue(session, project) == [("run-b", 0), ("run-a", 1)]


async def _create_project_with_repo(
    session: AsyncSession,
) -> tuple[UserModel, ProjectModel, RepoModel]:
    user = await create_user(session=session, global_role=GlobalRole.USER)
    project = await create_project(session=session, owner=user)
    await add_project_member(
        session=session, project=project, user=user, project_role=ProjectRole.USER
    )
    repo = await create_repo(session=session, project_id=project.id)
    return user, project, repo


async def _apply_task(
    session: AsyncSession,
    user: UserModel,
    project: ProjectModel,
    repo: RepoModel,
    run_name: str,
    priority: int,
    force: bool = False,
) -> None:
    run_spec = get_run_spec(
        repo_id=repo.name,
        run_name=run_name,
        configuration=TaskConfiguration(commands=["echo"], priority=priority),
    )
    await runs_services.apply_plan(
        session=session,
        user=user,
        project=project,
        plan=ApplyRunPlanInput(run_spec=run_spec, current_resource=None),
        force=force,
    )


async def _get_queue(session: AsyncSession, project: ProjectModel) -> list[tuple[str, int]]:
    res = await session.execute(
        select(RunModel.run_name, RunModel.queue_position)
        .where(
            RunModel.project_id == project.id,
            RunModel.queue_position.is_not(None),
            RunModel.status.not_in(RunStatus.finished_statuses()),
        )
        .order_by(RunModel.queue_position)
        .execution_options(populate_existing=True)
    )
    return [(row.run_name, row.queue_position) for row in res.all()]
