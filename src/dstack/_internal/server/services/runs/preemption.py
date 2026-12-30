"""Preemption in the task queue, see "Preemption" in `contributing/RUNS-AND-JOBS.md`."""

import uuid
from dataclasses import dataclass, field
from datetime import datetime
from typing import Optional

from sqlalchemy import or_, select
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import load_only, raiseload

from dstack._internal.core.models.configurations import TaskConfiguration
from dstack._internal.core.models.fleets import InstanceGroupPlacement
from dstack._internal.core.models.instances import InstanceStatus
from dstack._internal.core.models.runs import (
    Job,
    JobStatus,
    RunSpec,
    RunStatus,
    RunTerminationReason,
    get_job_blocks,
)
from dstack._internal.server.db import get_db
from dstack._internal.server.models import (
    InstanceModel,
    JobModel,
    ProjectModel,
    RunModel,
)
from dstack._internal.server.services import events
from dstack._internal.server.services.fleets import get_fleet_spec
from dstack._internal.server.services.instances import get_instance_provisioning_data
from dstack._internal.server.services.jobs import get_job_runtime_data
from dstack._internal.server.services.locking import get_locker
from dstack._internal.server.services.prometheus.client_metrics import run_metrics
from dstack._internal.server.services.runs import get_run_spec, switch_run_status
from dstack._internal.server.services.runs.plan import (
    get_instance_offers_from_instances,
    get_run_candidate_fleet_filters,
    get_unusable_instance_ids,
    select_run_candidate_fleet_models_with_filters,
)
from dstack._internal.server.services.runs.priority import get_blocks_kept_for_runs_before
from dstack._internal.server.services.runs.queue import get_queue_key
from dstack._internal.server.services.runs.retry import get_last_provisioned_job_model

_PREEMPTIBLE_RUN_STATUSES = [RunStatus.SUBMITTED, RunStatus.PROVISIONING, RunStatus.RUNNING]


@dataclass
class PreemptionPlan:
    instance_ids: list[uuid.UUID]
    """The instances to hold, one for each node."""
    run_ids_to_preempt: list[uuid.UUID]
    run_names_to_preempt: list[str]
    run_names_to_wait_for: list[str]
    """The project's runs to preempt and its stopping runs on the held instances."""
    waits_for_runs_of_other_projects: bool

    @property
    def wait_reason(self) -> Optional[str]:
        """Names only runs of the job's project, since other projects' runs are hidden from it."""
        if len(self.run_names_to_wait_for) == 0:
            if self.waits_for_runs_of_other_projects:
                return "Waiting for runs of other projects to stop"
            return None
        reason = "Waiting for runs to stop: " + ", ".join(self.run_names_to_wait_for)
        if self.waits_for_runs_of_other_projects:
            reason += ", and runs of other projects"
        return reason


async def plan_preemption(
    session: AsyncSession,
    project: ProjectModel,
    run_model: RunModel,
    run_spec: RunSpec,
    job: Job,
    nodes: int,
) -> Optional[PreemptionPlan]:
    """
    Returns the instances to hold and the runs to preempt so that `nodes` jobs like `job` fit, or
    `None`. Only uses existing instances in the run's candidate fleets of its own project.
    Idle blocks kept for runs with a higher priority are not free, and instances drained for
    them are not used, since the blocks freed there would be kept too.
    """
    unusable_instance_ids = set(
        await get_unusable_instance_ids(session=session, project=project, run_model=run_model)
    )
    # Blocks are kept on all instances, including those the job cannot use.
    fleet_models, _ = await select_run_candidate_fleet_models_with_filters(
        session=session,
        fleet_filters=get_run_candidate_fleet_filters(
            project=project, run_model=run_model, run_spec=run_spec
        ),
        instance_filters=[InstanceModel.deleted == False],
        lock_instances=False,
    )
    kept_blocks = await get_blocks_kept_for_runs_before(
        session=session,
        fleet_models=fleet_models,
        run_model=run_model,
        include_busy_instances=True,
    )
    instance_offers_by_fleet = []
    for fleet_model in fleet_models:
        if fleet_model.project_id != project.id:
            # Holds in imported fleets would block the runs of the fleet's own project.
            continue
        fleet_spec = get_fleet_spec(fleet_model)
        if nodes > 1 and fleet_spec.configuration.placement != InstanceGroupPlacement.CLUSTER:
            continue
        instance_offers = [
            (instance, offer)
            for instance, offer in get_instance_offers_from_instances(
                instances=fleet_model.instances,
                run_spec=run_spec,
                job=job,
                include_busy_for_multinode=True,
            )
            if instance.status in [InstanceStatus.IDLE, InstanceStatus.BUSY]
            and instance.id not in unusable_instance_ids
            and instance.id not in kept_blocks.drained_instance_ids
        ]
        if len(instance_offers) >= nodes:
            instance_offers_by_fleet.append(instance_offers)
    if len(instance_offers_by_fleet) == 0:
        return None

    res = await session.execute(
        select(JobModel, RunModel)
        .join(RunModel, RunModel.id == JobModel.run_id)
        .where(
            JobModel.instance_id.in_(
                [i.id for offers in instance_offers_by_fleet for i, _ in offers]
            ),
            RunModel.id != run_model.id,
        )
        .options(
            load_only(
                JobModel.run_id,
                JobModel.status,
                JobModel.submitted_at,
                JobModel.instance_id,
                JobModel.job_runtime_data,
            ),
            load_only(
                RunModel.run_name,
                RunModel.project_id,
                RunModel.status,
                RunModel.priority,
                RunModel.submitted_at,
                RunModel.next_triggered_at,
                RunModel.run_spec,
            ),
            raiseload(RunModel.jobs),
        )
    )
    rows = res.all()
    job_models = [j for j, _ in rows]
    run_models_by_id = {r.id: r for _, r in rows}
    preemptor_waiting_since = await _get_waiting_since(
        session=session, run_model=run_model, job=job
    )
    candidates_by_run_id: dict[uuid.UUID, _Candidate] = {}
    for run_id, other_run_model in run_models_by_id.items():
        submitted_at = max(j.submitted_at for j in job_models if j.run_id == run_id)
        if _can_preempt_run(
            run_model=other_run_model,
            submitted_at=submitted_at,
            preemptor=run_model,
            preemptor_waiting_since=preemptor_waiting_since,
        ):
            candidates_by_run_id[run_id] = _Candidate(
                run_id=run_id,
                priority=other_run_model.priority,
                submitted_at=submitted_at,
            )

    plans: list[_Plan] = []
    for instance_offers in instance_offers_by_fleet:
        instances = [
            _get_instance_capacity(
                instance=instance,
                needed_blocks=offer.blocks,
                kept_blocks=kept_blocks.blocks.get(instance.id, 0),
                job_models=[j for j in job_models if j.instance_id == instance.id],
                run_models_by_id=run_models_by_id,
                candidates_by_run_id=candidates_by_run_id,
            )
            for instance, offer in instance_offers
        ]
        plan = _plan_preemption_in_fleet(
            nodes=nodes, instances=instances, candidates=list(candidates_by_run_id.values())
        )
        if plan is not None:
            plans.append(plan)
    if len(plans) == 0:
        return None
    plan = min(plans, key=lambda p: p.cost)
    run_models_to_wait_for = [
        run_models_by_id[r]
        for r in {c.run_id for c in plan.candidates}.union(
            *(i.stopping_run_ids for i in plan.instances)
        )
    ]
    return PreemptionPlan(
        instance_ids=[i.instance_id for i in plan.instances],
        run_ids_to_preempt=[c.run_id for c in plan.candidates],
        run_names_to_preempt=sorted(run_models_by_id[c.run_id].run_name for c in plan.candidates),
        run_names_to_wait_for=sorted(
            r.run_name for r in run_models_to_wait_for if r.project_id == project.id
        ),
        waits_for_runs_of_other_projects=any(
            r.project_id != project.id for r in run_models_to_wait_for
        ),
    )


async def preempt_runs(
    session: AsyncSession,
    project: ProjectModel,
    run_ids: list[uuid.UUID],
    preemptor_run_name: str,
) -> None:
    """Stops the runs as `stop_runs` does unless they have stopped. Commits the session."""
    run_ids = sorted(run_ids)
    await session.commit()
    async with get_locker(get_db().dialect_name).lock_ctx(RunModel.__tablename__, run_ids):
        res = await session.execute(
            select(RunModel)
            .where(
                RunModel.id.in_(run_ids),
                RunModel.status.in_(_PREEMPTIBLE_RUN_STATUSES),
            )
            .order_by(RunModel.id)  # take locks in order
            .with_for_update(key_share=True)
            .execution_options(populate_existing=True)
        )
        for run_model in res.scalars().all():
            run_model.termination_reason = RunTerminationReason.PREEMPTED
            run_model.termination_reason_message = None
            switch_run_status(session, run_model, RunStatus.TERMINATING)
            run_model.skip_min_processing_interval = True
            events.emit(
                session,
                f"Run is preempted for run {preemptor_run_name} ahead of it in the queue",
                actor=events.SystemActor(),
                targets=[events.Target.from_model(run_model)],
            )
            run_metrics.increment_preempted_runs(
                project_name=project.name,
                run_type=get_run_spec(run_model).configuration.type,
            )
        await session.commit()


async def has_stopping_jobs_on_instances(
    session: AsyncSession,
    instance_ids: list[uuid.UUID],
) -> bool:
    """Includes jobs that released their instance but still detach volumes from it."""
    res = await session.execute(
        select(JobModel.id)
        .join(RunModel, RunModel.id == JobModel.run_id)
        .where(
            JobModel.used_instance_id.in_(instance_ids),
            JobModel.status.not_in(JobStatus.finished_statuses()),
            or_(
                JobModel.status == JobStatus.TERMINATING,
                RunModel.status == RunStatus.TERMINATING,
            ),
        )
        .limit(1)
    )
    return res.scalar_one_or_none() is not None


@dataclass
class _Candidate:
    run_id: uuid.UUID
    priority: int
    submitted_at: datetime
    """When the current submission of the run was submitted."""


@dataclass
class _InstanceCapacity:
    instance_id: uuid.UUID
    needed_blocks: int
    free_blocks: int
    """The idle blocks and the blocks of jobs that stop already."""
    candidate_blocks: dict[uuid.UUID, int] = field(default_factory=dict)
    stopping_run_ids: set[uuid.UUID] = field(default_factory=set)

    def fits(self, preempted_run_ids: set[uuid.UUID]) -> bool:
        freed_blocks = sum(
            blocks
            for run_id, blocks in self.candidate_blocks.items()
            if run_id in preempted_run_ids
        )
        return self.free_blocks + freed_blocks >= self.needed_blocks


@dataclass
class _Plan:
    instances: list[_InstanceCapacity]
    candidates: list[_Candidate]

    @property
    def cost(self) -> tuple[float, int]:
        """Plans that preempt less important runs, then fewer runs, are better."""
        return max((c.priority for c in self.candidates), default=float("-inf")), len(
            self.candidates
        )


def _plan_preemption_in_fleet(
    nodes: int,
    instances: list[_InstanceCapacity],
    candidates: list[_Candidate],
) -> Optional[_Plan]:
    # The least important first: the lowest priority, then the latest submitted.
    candidates = sorted(candidates, key=lambda c: c.submitted_at, reverse=True)
    candidates = sorted(candidates, key=lambda c: c.priority)
    preempted: list[_Candidate] = []
    while _count_fitting_instances(instances, preempted) < nodes:
        if len(preempted) == len(candidates):
            return None
        preempted.append(candidates[len(preempted)])
    # Spare the most important runs first.
    for candidate in reversed(list(preempted)):
        rest = [c for c in preempted if c is not candidate]
        if _count_fitting_instances(instances, rest) >= nodes:
            preempted = rest
    preempted_run_ids = {c.run_id for c in preempted}
    fitting_instances = [i for i in instances if i.fits(preempted_run_ids)]
    # Hold the instances that fit without preemption first.
    fitting_instances.sort(key=lambda i: not i.fits(set()))
    return _Plan(instances=fitting_instances[:nodes], candidates=preempted)


def _count_fitting_instances(
    instances: list[_InstanceCapacity],
    preempted: list[_Candidate],
) -> int:
    preempted_run_ids = {c.run_id for c in preempted}
    return sum(1 for i in instances if i.fits(preempted_run_ids))


def _can_preempt_run(
    run_model: RunModel,
    submitted_at: datetime,
    preemptor: RunModel,
    preemptor_waiting_since: datetime,
) -> bool:
    """
    A run back in the queue, e.g. after it was preempted, does not preempt runs of its priority
    that started before it came back, so that one preemption does not cause a chain of them.
    """
    if (
        run_model.project_id != preemptor.project_id
        or run_model.status not in _PREEMPTIBLE_RUN_STATUSES
        or get_queue_key(run_model) < get_queue_key(preemptor)
    ):
        return False
    run_spec = get_run_spec(run_model)
    if not isinstance(run_spec.configuration, TaskConfiguration):
        return False
    if not run_spec.configuration.preemptible:
        return False
    return run_model.priority < preemptor.priority or submitted_at > preemptor_waiting_since


async def _get_waiting_since(session: AsyncSession, run_model: RunModel, job: Job) -> datetime:
    """When the run entered the queue or, if it ran before, when its job last stopped."""
    queued_at = run_model.next_triggered_at or run_model.submitted_at
    last_provisioned_job_model = await get_last_provisioned_job_model(
        session=session,
        run_id=run_model.id,
        replica_num=job.job_spec.replica_num,
        job_num=job.job_spec.job_num,
    )
    if last_provisioned_job_model is None:
        return queued_at
    return max(queued_at, last_provisioned_job_model.last_processed_at)


def _get_instance_capacity(
    instance: InstanceModel,
    needed_blocks: int,
    kept_blocks: int,
    job_models: list[JobModel],
    run_models_by_id: dict[uuid.UUID, RunModel],
    candidates_by_run_id: dict[uuid.UUID, _Candidate],
) -> _InstanceCapacity:
    total_blocks = instance.total_blocks or 1
    capacity = _InstanceCapacity(
        instance_id=instance.id,
        needed_blocks=needed_blocks,
        free_blocks=max(total_blocks - instance.busy_blocks - kept_blocks, 0),
    )
    jpd = get_instance_provisioning_data(instance)
    if jpd is None or not jpd.dockerized:
        # The instance is terminated when its jobs stop.
        return capacity
    for job_model in job_models:
        run_model = run_models_by_id.get(job_model.run_id)
        if run_model is None or job_model.status.is_finished():
            continue
        blocks, _ = get_job_blocks(get_job_runtime_data(job_model))
        if job_model.status == JobStatus.TERMINATING or run_model.status == RunStatus.TERMINATING:
            capacity.free_blocks += blocks
            capacity.stopping_run_ids.add(run_model.id)
        elif job_model.run_id in candidates_by_run_id:
            capacity.candidate_blocks[job_model.run_id] = (
                capacity.candidate_blocks.get(job_model.run_id, 0) + blocks
            )
    return capacity
