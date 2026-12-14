import uuid
from datetime import datetime, timedelta, timezone
from typing import Optional

import pytest

from dstack._internal.core.models.configurations import TaskConfiguration
from dstack._internal.core.models.runs import RunStatus
from dstack._internal.server.models import RunModel
from dstack._internal.server.services.runs.preemption import (
    _can_preempt_run,
    _Candidate,
    _InstanceCapacity,
    _Plan,
    _plan_preemption_in_fleet,
)
from dstack._internal.server.services.runs.queue import get_queue_key
from dstack._internal.server.testing.common import get_run_spec

_NOW = datetime(2023, 1, 2, 3, 4, tzinfo=timezone.utc)


class TestPlanPreemptionInFleet:
    def test_preempts_nothing_if_enough_instances_fit(self):
        run = _candidate()
        instances = [_instance(candidate_blocks={run.run_id: 1}), _instance(free_blocks=1)]

        plan = _plan_preemption_in_fleet(nodes=1, instances=instances, candidates=[run])

        assert plan is not None
        assert plan.candidates == []
        assert plan.instances == [instances[1]]

    def test_preempts_lowest_priority_then_latest_submitted(self):
        older = _candidate(submitted_minutes=1)
        newer = _candidate(submitted_minutes=2)
        important = _candidate(priority=5, submitted_minutes=3)
        instances = [
            _instance(candidate_blocks={run.run_id: 1}) for run in [older, newer, important]
        ]

        plan = _plan_preemption_in_fleet(
            nodes=2, instances=instances, candidates=[important, older, newer]
        )

        assert plan is not None
        assert plan.candidates == [newer, older]
        assert plan.instances == instances[:2]

    def test_spares_runs_whose_instances_do_not_fit_anyway(self):
        newer = _candidate(submitted_minutes=2)
        older = _candidate(submitted_minutes=1)
        instances = [
            # The other block runs a job that cannot be preempted.
            _instance(needed_blocks=2, candidate_blocks={newer.run_id: 1}),
            _instance(needed_blocks=2, candidate_blocks={older.run_id: 2}),
        ]

        plan = _plan_preemption_in_fleet(nodes=1, instances=instances, candidates=[newer, older])

        assert plan is not None
        assert plan.candidates == [older]
        assert plan.instances == [instances[1]]

    def test_holds_instances_that_fit_without_preemption_first(self):
        run = _candidate()
        instances = [_instance(candidate_blocks={run.run_id: 1}), _instance(free_blocks=1)]

        plan = _plan_preemption_in_fleet(nodes=2, instances=instances, candidates=[run])

        assert plan is not None
        assert plan.candidates == [run]
        assert plan.instances == [instances[1], instances[0]]

    def test_counts_blocks_of_stopping_jobs_as_free(self):
        # `_get_instance_capacity` adds the blocks of stopping jobs to the free blocks.
        run = _candidate()
        instances = [
            _instance(free_blocks=1, stopping_run_ids={uuid.uuid4()}),
            _instance(candidate_blocks={run.run_id: 1}),
        ]

        plan = _plan_preemption_in_fleet(nodes=1, instances=instances, candidates=[run])

        assert plan is not None
        assert plan.candidates == []
        assert plan.instances == [instances[0]]

    def test_returns_none_if_not_enough_instances_can_fit(self):
        run = _candidate()
        instances = [_instance(candidate_blocks={run.run_id: 1}), _instance()]

        assert _plan_preemption_in_fleet(nodes=2, instances=instances, candidates=[run]) is None


class TestPlanCost:
    def test_prefers_preempting_less_important_then_fewer_runs(self):
        nothing = _Plan(instances=[], candidates=[])
        one_low = _Plan(instances=[], candidates=[_candidate()])
        two_low = _Plan(instances=[], candidates=[_candidate(), _candidate()])
        one_high = _Plan(instances=[], candidates=[_candidate(priority=5)])

        plans = sorted([one_high, two_low, one_low, nothing], key=lambda p: p.cost)

        assert plans == [nothing, one_low, two_low, one_high]


class TestCanPreemptRun:
    @pytest.mark.parametrize(
        ("priority", "queued_minutes", "submitted_minutes", "expected"),
        [
            pytest.param(0, 1, 1, True, id="behind-in-queue"),
            pytest.param(-1, -1, -1, True, id="lower-priority"),
            pytest.param(0, -1, -1, False, id="ahead-in-queue"),
            pytest.param(1, 1, 1, False, id="higher-priority"),
            # A run that is back in the queue does not preempt runs that started before,
            # so that one preemption does not cause a cascade of them.
            pytest.param(0, 1, -1, False, id="submitted-before-preemptor-was-requeued"),
        ],
    )
    def test_preempts_runs_behind_in_queue(
        self, priority: int, queued_minutes: int, submitted_minutes: int, expected: bool
    ):
        project_id = uuid.uuid4()
        run_model = _run_model(
            project_id=project_id,
            priority=priority,
            submitted_at=_NOW + timedelta(minutes=queued_minutes),
        )

        assert (
            _can_preempt_run(
                run_model=run_model,
                submitted_at=_NOW + timedelta(minutes=submitted_minutes),
                project_id=project_id,
                preemptor_queue_key=get_queue_key(
                    run_id=uuid.uuid4(), priority=0, submitted_at=_NOW, next_triggered_at=None
                ),
                preemptor_priority=0,
                preemptor_waiting_since=_NOW,
            )
            == expected
        )

    @pytest.mark.parametrize(
        ("preemptible", "status", "same_project"),
        [
            pytest.param(None, RunStatus.RUNNING, True, id="not-preemptible"),
            pytest.param(False, RunStatus.RUNNING, True, id="preemptible-false"),
            pytest.param(True, RunStatus.TERMINATING, True, id="stopping"),
            pytest.param(True, RunStatus.RUNNING, False, id="other-project"),
        ],
    )
    def test_does_not_preempt_runs_that_cannot_be_preempted(
        self, preemptible: Optional[bool], status: RunStatus, same_project: bool
    ):
        project_id = uuid.uuid4()
        run_model = _run_model(
            project_id=project_id if same_project else uuid.uuid4(),
            submitted_at=_NOW + timedelta(minutes=1),
            preemptible=preemptible,
            status=status,
        )

        assert not _can_preempt_run(
            run_model=run_model,
            submitted_at=_NOW + timedelta(minutes=1),
            project_id=project_id,
            preemptor_queue_key=get_queue_key(
                run_id=uuid.uuid4(), priority=0, submitted_at=_NOW, next_triggered_at=None
            ),
            preemptor_priority=0,
            preemptor_waiting_since=_NOW,
        )


def _candidate(priority: int = 0, submitted_minutes: int = 0) -> _Candidate:
    return _Candidate(
        run_id=uuid.uuid4(),
        priority=priority,
        submitted_at=_NOW + timedelta(minutes=submitted_minutes),
    )


def _instance(
    needed_blocks: int = 1,
    free_blocks: int = 0,
    candidate_blocks: Optional[dict[uuid.UUID, int]] = None,
    stopping_run_ids: Optional[set[uuid.UUID]] = None,
) -> _InstanceCapacity:
    return _InstanceCapacity(
        instance_id=uuid.uuid4(),
        needed_blocks=needed_blocks,
        free_blocks=free_blocks,
        candidate_blocks=candidate_blocks or {},
        stopping_run_ids=stopping_run_ids or set(),
    )


def _run_model(
    project_id: uuid.UUID,
    submitted_at: datetime,
    priority: int = 0,
    preemptible: Optional[bool] = True,
    status: RunStatus = RunStatus.RUNNING,
) -> RunModel:
    run_spec = get_run_spec(
        repo_id="test-repo",
        configuration=TaskConfiguration(commands=["echo"], preemptible=preemptible),
    )
    return RunModel(
        id=uuid.uuid4(),
        project_id=project_id,
        run_name=run_spec.run_name,
        status=status,
        priority=priority,
        submitted_at=submitted_at,
        next_triggered_at=None,
        run_spec=run_spec.model_dump_json(),
    )
