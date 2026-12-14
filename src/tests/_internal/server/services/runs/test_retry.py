from datetime import datetime, timedelta, timezone

import pytest

from dstack._internal.core.models.runs import JobTerminationReason
from dstack._internal.server.models import JobModel, RunModel
from dstack._internal.server.services.runs.retry import is_back_in_queue_after_preemption

_SUBMITTED_AT = datetime(2023, 1, 2, 3, 4, tzinfo=timezone.utc)


class TestIsBackInQueueAfterPreemption:
    @pytest.mark.parametrize(
        ("termination_reason", "expected"),
        [
            pytest.param(JobTerminationReason.PREEMPTED, True, id="preempted"),
            pytest.param(JobTerminationReason.INTERRUPTED_BY_NO_CAPACITY, False, id="interrupted"),
        ],
    )
    def test_checks_termination_reason_of_last_provisioned_job(
        self, termination_reason: JobTerminationReason, expected: bool
    ):
        run_model = RunModel(submitted_at=_SUBMITTED_AT, next_triggered_at=None)
        job_model = JobModel(
            submitted_at=_SUBMITTED_AT + timedelta(minutes=1),
            termination_reason=termination_reason,
        )

        assert is_back_in_queue_after_preemption(run_model, job_model) is expected

    def test_returns_false_if_never_provisioned(self):
        run_model = RunModel(submitted_at=_SUBMITTED_AT, next_triggered_at=None)

        assert not is_back_in_queue_after_preemption(run_model, None)

    @pytest.mark.parametrize(
        ("preempted_after_trigger", "expected"),
        [
            pytest.param(timedelta(minutes=5), True, id="current-execution"),
            pytest.param(timedelta(minutes=-55), False, id="previous-execution"),
        ],
    )
    def test_only_counts_preemption_in_current_execution_of_scheduled_run(
        self, preempted_after_trigger: timedelta, expected: bool
    ):
        triggered_at = _SUBMITTED_AT + timedelta(days=1)
        run_model = RunModel(submitted_at=_SUBMITTED_AT, next_triggered_at=triggered_at)
        job_model = JobModel(
            submitted_at=triggered_at + preempted_after_trigger,
            termination_reason=JobTerminationReason.PREEMPTED,
        )

        assert is_back_in_queue_after_preemption(run_model, job_model) is expected
