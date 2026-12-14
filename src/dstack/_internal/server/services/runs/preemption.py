"""
Preemption in the task queue: a task that waits in the queue stops preemptible tasks behind it
to take their instances. It follows Kubernetes scheduler preemption and the
`LowerOrNewerEqualPriority` policy of Kueue:

1. When the master job of a waiting task finds no capacity, `plan_preemption` looks for instances
   in the task's fleets that fit all of its nodes once some runs stop. It picks runs from the
   least important (the lowest priority, then the latest submitted) until enough instances fit,
   then spares the most important of the picked runs if the rest is still enough.
2. The job holds the instances (`JobModel.held_instance_ids`), so that runs behind it in the queue
   cannot take them, and `preempt_runs` stops the picked runs as a user stop would,
   with the termination reason `preempted`.
3. `RunPipeline` stops the jobs of the preempted runs gracefully and puts the runs back to
   the queue. The runs keep their submission time, so they keep their places in the queue.
4. The waiting job takes the held instances once they are free. Until then, the blocks of jobs
   that stop count as free, so the job preempts no more runs while the held instances still fit it.

A run can be preempted for the waiting run if it is a task of the same project with
`preemptible: true`, it is behind the waiting run in the queue, and it has a lower priority or
its current submission is newer than the time the waiting run started waiting. The last condition
limits chains: a preempted run that goes back to the queue cannot preempt the runs of the same
priority submitted before it came back, only runs of a lower priority.
"""

import uuid
from dataclasses import dataclass, field
from datetime import datetime
from typing import Optional

from sqlalchemy import or_, select
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import load_only

from dstack._internal.core.models.configurations import TaskConfiguration
from dstack._internal.core.models.fleets import InstanceGroupPlacement
from dstack._internal.core.models.instances import InstanceStatus
from dstack._internal.core.models.runs import (
    Job,
    JobStatus,
    RunSpec,
    RunStatus,
    RunTerminationReason,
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
    get_run_candidate_fleet_models_filters,
    select_run_candidate_fleet_models_with_filters,
)
from dstack._internal.server.services.runs.queue import get_queue_key, is_queued_run_spec
from dstack._internal.server.services.runs.retry import get_last_provisioned_job_model

_PREEMPTIBLE_RUN_STATUSES = [RunStatus.SUBMITTED, RunStatus.PROVISIONING, RunStatus.RUNNING]


@dataclass
class PreemptionPlan:
    instance_ids: list[uuid.UUID]
    """The instances to hold, one for each node."""
    run_ids_to_preempt: list[uuid.UUID]
    run_names_to_preempt: list[str]
    run_names_to_wait_for: list[str]
    """
    The runs of the project that have to stop on the held instances:
    the runs to preempt and stopping runs.
    """
    waits_for_runs_of_other_projects: bool
    """Whether stopping runs of other projects, e.g. importers of the fleet, have to stop too."""

    @property
    def wait_reason(self) -> Optional[str]:
        """
        Why the job waits. Names only the runs of its own project, since the names of other
        projects' runs on shared instances are not shown to its members.
        """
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
    Returns the instances to hold and the runs to preempt so that `nodes` jobs like `job` fit,
    one on each instance, or `None` if preempting runs cannot make them fit.
    Only plans with existing instances of the run's candidate fleets of its own project.
    Makes no changes.
    """
    fleet_filters, instance_filters = await get_run_candidate_fleet_models_filters(
        session=session,
        project=project,
        run_model=run_model,
        run_spec=run_spec,
    )
    fleet_models, _ = await select_run_candidate_fleet_models_with_filters(
        session=session,
        fleet_filters=fleet_filters,
        instance_filters=instance_filters,
        lock_instances=False,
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
        ]
        if len(instance_offers) >= nodes:
            instance_offers_by_fleet.append(instance_offers)
    if len(instance_offers_by_fleet) == 0:
        return None

    job_models = await _load_instance_job_models(
        session=session,
        instance_ids=[i.id for offers in instance_offers_by_fleet for i, _ in offers],
    )
    run_models_by_id = await _load_run_models_by_id(
        session=session,
        run_ids={j.run_id for j in job_models if j.run_id != run_model.id},
    )
    preemptor_queue_key = get_queue_key(
        run_id=run_model.id,
        priority=run_model.priority,
        submitted_at=run_model.submitted_at,
        next_triggered_at=run_model.next_triggered_at,
    )
    preemptor_waiting_since = await _get_waiting_since(
        session=session, run_model=run_model, job=job
    )
    candidates_by_run_id: dict[uuid.UUID, _Candidate] = {}
    for run_id, other_run_model in run_models_by_id.items():
        submitted_at = max(j.submitted_at for j in job_models if j.run_id == run_id)
        if _can_preempt_run(
            run_model=other_run_model,
            submitted_at=submitted_at,
            project_id=project.id,
            preemptor_queue_key=preemptor_queue_key,
            preemptor_priority=run_model.priority,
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
                job_models=[j for j in job_models if j.instance_id == instance.id],
                run_models_by_id=run_models_by_id,
                candidates_by_run_id=candidates_by_run_id,
            )
            for instance, offer in instance_offers
        ]
        plan = _plan_preemption_in_fleet(
            nodes=nodes,
            instances=instances,
            candidates=[
                c
                for c in candidates_by_run_id.values()
                if any(c.run_id in i.candidate_blocks for i in instances)
            ],
        )
        if plan is not None:
            plans.append(plan)
    if len(plans) == 0:
        return None
    plan = min(plans, key=lambda p: p.cost)
    run_models_to_wait_for = [
        run_models_by_id[r]
        for r in plan.candidates_run_ids.union(*(i.stopping_run_ids for i in plan.instances))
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
    """
    Stops the runs of `project` for the waiting run `preemptor_run_name` as `stop_runs` does,
    unless they have stopped already. Commits the session.
    """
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
    """
    Returns whether jobs that are stopping still use any of the instances,
    including jobs that released their instance but still detach volumes from it.
    """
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
    """A run that can be preempted."""

    run_id: uuid.UUID
    priority: int
    submitted_at: datetime
    """When the current submission of the run was submitted."""


@dataclass
class _InstanceCapacity:
    instance_id: uuid.UUID
    needed_blocks: int
    """The blocks that a node of the waiting run needs on the instance."""
    free_blocks: int
    """The idle blocks and the blocks of jobs that stop already."""
    candidate_blocks: dict[uuid.UUID, int] = field(default_factory=dict)
    """The blocks of the runs that can be preempted, by run."""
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
    def candidates_run_ids(self) -> set[uuid.UUID]:
        return {c.run_id for c in self.candidates}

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
    project_id: uuid.UUID,
    preemptor_queue_key: tuple[int, datetime, uuid.UUID],
    preemptor_priority: int,
    preemptor_waiting_since: datetime,
) -> bool:
    """
    Returns whether the preemptor can preempt the run whose current submission was submitted
    at `submitted_at`: a preemptible task of the same project that is not ahead in the queue,
    and has a lower priority or started after the preemptor started to wait. The latter
    keeps a run that is back in the queue, e.g. after it was preempted, from preempting
    the runs that started before, so that one preemption does not cause a chain of them.
    """
    if run_model.project_id != project_id or run_model.status not in _PREEMPTIBLE_RUN_STATUSES:
        return False
    run_spec = get_run_spec(run_model)
    if (
        not is_queued_run_spec(run_spec)
        or not isinstance(run_spec.configuration, TaskConfiguration)
        or not run_spec.configuration.preemptible
    ):
        return False
    queue_key = get_queue_key(
        run_id=run_model.id,
        priority=run_model.priority,
        submitted_at=run_model.submitted_at,
        next_triggered_at=run_model.next_triggered_at,
    )
    if queue_key < preemptor_queue_key:
        return False
    return run_model.priority < preemptor_priority or submitted_at > preemptor_waiting_since


async def _get_waiting_since(session: AsyncSession, run_model: RunModel, job: Job) -> datetime:
    """
    Returns when the run started to wait in the queue: when it entered the queue,
    or when the job stopped running last time, e.g. when it was preempted.
    """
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
    job_models: list[JobModel],
    run_models_by_id: dict[uuid.UUID, RunModel],
    candidates_by_run_id: dict[uuid.UUID, _Candidate],
) -> _InstanceCapacity:
    total_blocks = instance.total_blocks or 1
    capacity = _InstanceCapacity(
        instance_id=instance.id,
        needed_blocks=needed_blocks,
        free_blocks=max(total_blocks - instance.busy_blocks, 0),
    )
    jpd = get_instance_provisioning_data(instance)
    if jpd is None or not jpd.dockerized:
        # The instance is terminated when its jobs stop.
        return capacity
    for job_model in job_models:
        run_model = run_models_by_id.get(job_model.run_id)
        if run_model is None or job_model.status.is_finished():
            continue
        jrd = get_job_runtime_data(job_model)
        blocks = jrd.offer.blocks if jrd is not None and jrd.offer is not None else 1
        if job_model.status == JobStatus.TERMINATING or run_model.status == RunStatus.TERMINATING:
            capacity.free_blocks += blocks
            capacity.stopping_run_ids.add(run_model.id)
        elif job_model.run_id in candidates_by_run_id:
            capacity.candidate_blocks[job_model.run_id] = (
                capacity.candidate_blocks.get(job_model.run_id, 0) + blocks
            )
    return capacity


async def _load_instance_job_models(
    session: AsyncSession,
    instance_ids: list[uuid.UUID],
) -> list[JobModel]:
    res = await session.execute(
        select(JobModel)
        .where(JobModel.instance_id.in_(instance_ids))
        .options(
            load_only(
                JobModel.id,
                JobModel.run_id,
                JobModel.status,
                JobModel.submitted_at,
                JobModel.instance_id,
                JobModel.job_runtime_data,
            )
        )
    )
    return list(res.scalars().all())


async def _load_run_models_by_id(
    session: AsyncSession,
    run_ids: set[uuid.UUID],
) -> dict[uuid.UUID, RunModel]:
    res = await session.execute(
        select(RunModel)
        .where(RunModel.id.in_(run_ids))
        .options(
            load_only(
                RunModel.id,
                RunModel.run_name,
                RunModel.project_id,
                RunModel.status,
                RunModel.priority,
                RunModel.submitted_at,
                RunModel.next_triggered_at,
                RunModel.run_spec,
            )
        )
    )
    return {r.id: r for r in res.scalars().all()}
