import uuid
from datetime import datetime, timedelta, timezone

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
from dstack._internal.server.testing.common import get_run_spec

_NOW = datetime(2023, 1, 2, 3, 4, tzinfo=timezone.utc)


class TestPlanPreemptionInFleet:
    def test_spares_runs_whose_instances_do_not_fit_anyway(self):
        newer = _candidate(submitted_minutes=2)
        older = _candidate(submitted_minutes=1)
        # The other block of the first instance runs a job that cannot be preempted.
        instances = [
            _InstanceCapacity(
                instance_id=uuid.uuid4(),
                needed_blocks=2,
                free_blocks=0,
                candidate_blocks={run.run_id: blocks},
            )
            for run, blocks in [(newer, 1), (older, 2)]
        ]

        plan = _plan_preemption_in_fleet(nodes=1, instances=instances, candidates=[newer, older])

        assert plan is not None
        assert plan.candidates == [older]
        assert plan.instances == [instances[1]]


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
        ("same_project", "priority", "queued_minutes", "submitted_minutes", "expected"),
        [
            pytest.param(True, 0, 1, 1, True, id="behind-in-queue"),
            pytest.param(True, -1, -1, -1, True, id="lower-priority"),
            pytest.param(True, 0, -1, -1, False, id="ahead-in-queue"),
            pytest.param(True, 1, 1, 1, False, id="higher-priority"),
            # A run that is back in the queue does not preempt runs that started before,
            # so that one preemption does not cause a cascade of them.
            pytest.param(True, 0, 1, -1, False, id="submitted-before-preemptor-was-requeued"),
            pytest.param(False, 0, 1, 1, False, id="other-project"),
        ],
    )
    def test_preempts_runs_of_same_project_behind_in_queue(
        self,
        same_project: bool,
        priority: int,
        queued_minutes: int,
        submitted_minutes: int,
        expected: bool,
    ):
        preemptor = RunModel(
            id=uuid.uuid4(), project_id=uuid.uuid4(), priority=0, submitted_at=_NOW
        )
        run_spec = get_run_spec(
            repo_id="test-repo",
            configuration=TaskConfiguration(commands=["echo"], preemptible=True),
        )
        run_model = RunModel(
            id=uuid.uuid4(),
            project_id=preemptor.project_id if same_project else uuid.uuid4(),
            status=RunStatus.RUNNING,
            priority=priority,
            # A scheduled run is queued when it is triggered.
            submitted_at=_NOW - timedelta(days=1),
            next_triggered_at=_NOW + timedelta(minutes=queued_minutes),
            run_spec=run_spec.model_dump_json(),
        )

        can_preempt = _can_preempt_run(
            run_model=run_model,
            submitted_at=_NOW + timedelta(minutes=submitted_minutes),
            preemptor=preemptor,
            preemptor_waiting_since=_NOW,
        )

        assert can_preempt == expected


def _candidate(priority: int = 0, submitted_minutes: int = 0) -> _Candidate:
    return _Candidate(
        run_id=uuid.uuid4(),
        priority=priority,
        submitted_at=_NOW + timedelta(minutes=submitted_minutes),
    )
