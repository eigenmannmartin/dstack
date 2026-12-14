# Runs and jobs

## Introduction

Run is the primary unit of workload in `dstack`. Users can:

1. Submit a run using `dstack apply` or the API.
2. Stop a run using `dstack stop` or the API.

Runs are created from run configurations. There are three types of run configurations:

1. `dev-environment` — runs a VS Code server.
2. `task` — runs the user's bash script until completion.
3. `service` — runs the user's bash script and exposes a port through [dstack-proxy](PROXY.md).

A run can spawn one or multiple jobs, depending on the configuration. A task that specifies multiple `nodes` spawns a job for every node (a multi-node task). A service that specifies multiple `replicas` spawns a job for every replica. A job submission is always assigned to one particular instance. If a job fails and the configuration allows retrying, the server creates a new job submission for the job.

## Run's Lifecycle

- STEP 1: The user submits the run. `services.runs.submit_run` creates jobs with status `SUBMITTED`. The run starts in `SUBMITTED`.
- STEP 2: `RunPipeline` continuously processes unfinished runs.
  - For active runs, it derives the run status from the latest job states in priority order:
    1. If any non-retryable failure is present, the run becomes `TERMINATING` with the relevant `RunTerminationReason`.
    2. Otherwise, if any job is `RUNNING`, the run becomes `RUNNING`.
    3. Otherwise, if any job is `PROVISIONING` or `PULLING`, the run becomes `PROVISIONING`.
    4. Otherwise, if jobs are still waiting for placement or provisioning, the run stays `SUBMITTED`.
    5. Otherwise, if all contributing jobs are `DONE`, the run becomes `TERMINATING` with `ALL_JOBS_DONE`.
    6. Otherwise, if no active replicas remain and the run should be retried, the run becomes `PENDING`.
  - `stop_criteria` applies within a replica. With `MASTER_DONE`, once the replica's master job (`job_num == 0`) is `DONE` or `TERMINATING` with `DONE_BY_RUNNER`, the whole replica counts as `DONE`: the other jobs are neither waited for nor retried, and their failures are ignored.
  - Retryable replica failures are handled before the final transition is applied:
    - If a replica fails with a retryable reason while other replicas are still active, `RunPipeline` creates a new `SUBMITTED` submission for that replica and terminates the old jobs in that replica.
    - If all remaining work is retryable, the run ends up in `PENDING`.
- STEP 3: If the run is `PENDING`, `RunPipeline` processes it in the pending phase.
  - For retrying runs, it waits for an exponential backoff before resubmitting.
  - For scheduled runs, it waits until `next_triggered_at`.
  - For scaled-to-zero services, it can keep the run in `PENDING` until autoscaling wants replicas again.
  - Once the run is ready to continue, `RunPipeline` creates new `SUBMITTED` jobs and moves the run back to `SUBMITTED`.
- STEP 4: If the run is `TERMINATING`, `RunPipeline` marks active jobs as `TERMINATING` and assigns the corresponding `JobTerminationReason`.
- STEP 5: Once all jobs are finished, the terminating phase of `RunPipeline` either:
  - assigns the final run status (`TERMINATED`, `DONE`, or `FAILED`), or
  - for scheduled runs that were not stopped or aborted by the user, returns the run to `PENDING` and computes a new `next_triggered_at`.

### Services

Services' run lifecycle has some modifications:

- During STEP 1, the service itself is registered on the gateway or the in-server proxy. If the gateway is not accessible or the domain name is taken, submission fails.
- During STEP 2, active run processing also computes desired replica counts from gateway stats and handles scale-up, scale-down, rolling deployment, and cleanup of removed replica groups.
- During STEP 2, jobs already marked `SCALED_DOWN` do not contribute to the run status.
- During STEP 2, a service never ends with `ALL_JOBS_DONE`. A replica that exits with 0 is inactive, so scaling resubmits it regardless of `retry`. If all replicas are `DONE` at once, the run becomes `PENDING` instead and is resubmitted as a whole after the backoff.
- During STEP 3, a service can stay in `PENDING` when autoscaling currently wants zero replicas.
- During STEP 5, the terminating phase of `RunPipeline` unregisters the service from the gateway.

### When can the job be retried?

`dstack` retries the run only if:

- The configuration enables `retry`.
- The job termination reason is covered by `retry.on_events`.
- The `retry.duration` is not exceeded.

## Job's Lifecycle

- STEP 1: A newly submitted job has status `SUBMITTED`. It is not assigned to any instance yet.
- STEP 2: `JobSubmittedPipeline` assigns the job in two phases:
  - Assignment: claim an existing instance or reserve a *placeholder* `InstanceModel`. Placeholders are `PENDING` instances that reserve an `instance_num` and a `nodes.max` slot. `InstancePipeline` ignores them.
  - Provisioning: reuse the existing instance, or cloud-provision and promote the placeholder to `PROVISIONING`.
  - On success, the job becomes `PROVISIONING`.
  - On failure, the job becomes `TERMINATING`. `JobTerminatingPipeline` later assigns the final failed status.
- STEP 3: `JobRunningPipeline` processes `PROVISIONING`, `PULLING`, and `RUNNING` jobs.
  - While `dstack-shim` / `dstack-runner` is not responding, the job stays `PROVISIONING`.
  - Once `dstack-shim` (for VM-featured backends) becomes available, the pipeline submits the image and the job becomes `PULLING`.
  - Once `dstack-runner` inside the container becomes available, the pipeline uploads the code and job spec, and the job becomes `RUNNING`.
  - While the job is `RUNNING`, the pipeline keeps collecting logs and runner status.
  - If startup, runner communication, or replica registration fails, the job becomes `TERMINATING`.
- STEP 4: Once the job is actually ready, `JobRunningPipeline` initializes probes.
- STEP 5: `JobTerminatingPipeline` processes `TERMINATING` jobs.
  - If the job has `remove_at` in the future, it waits. This gives the job time for a graceful stop.
  - Once `remove_at` is in the past, it stops the container, detaches volumes, unregisters service replicas if needed, and releases the instance assignment.
  - If some volumes are not detached yet, the job stays `TERMINATING` and is retried.
  - When cleanup is complete, the job becomes `TERMINATED`, `DONE`, `FAILED`, or `ABORTED` based on `JobTerminationReason`.

### Services' Jobs

Services' jobs lifecycle has some modifications:

- During STEP 3, once the primary job of a replica is `RUNNING` and ready to receive traffic, `JobRunningPipeline` registers that replica on the gateway. If the gateway is not accessible, the job fails with a gateway-related termination reason.
- During STEP 5, `JobTerminatingPipeline` does not stop the replica until every running gateway replica has unregistered it, so that requests stop arriving first. Gateway replicas unregister replicas that are no longer `RUNNING` when they sync, and the pipeline asks them to sync right away. The wait is capped at a minute, since a gateway replica that cannot be reached never unregisters anything. Aborted jobs are not waited for. The in-server proxy stops routing requests to a replica as soon as it is no longer `RUNNING`, so it needs no wait.

## Task queue

The tasks of a project wait to start in the project's queue (`services/runs/queue.py`).

- The queue order is `QUEUE_ORDER_BY`: `RunModel.priority` descending, then `RUN_QUEUED_AT` (`RunModel.submitted_at`, or the last trigger time of a scheduled run). It is computed, not stored, so a `priority` change with `apply_plan` moves the run right away. `JobSubmittedPipeline` fetches jobs by `RunModel.priority` and, within a priority, the waiting jobs woken up by released capacity in the queue order, while other jobs, including waiting jobs re-checked on their interval, take turns by `last_processed_at`. The order is best effort: a job that cannot be assigned does not block the jobs after it.
- If the master job (`job_num == 0`) of a task finds no capacity while assigning (no matching fleet, no instance to reuse, or the fleet is at its `nodes.max`), and its `retry` covers `no-capacity` with the retry `duration` not exceeded, the job stays `SUBMITTED` with `JobModel.wait_reason` set instead of failing with `FAILED_TO_START_DUE_TO_NO_CAPACITY`. The run and job status message is `waiting`. Other jobs of multi-node tasks, and failures to provision new cloud capacity, keep the regular retry: the run becomes `PENDING` and is resubmitted after the backoff.
- The master job of a node group (see `_select_jobs_to_provision`) takes idle instances for all jobs of the group at once (`_ExistingInstanceAssignment.assign_node_group`), so that a multi-node task does not hold some nodes while it waits for the rest. Whether the group fits is decided on the unlocked fleet snapshot: if it does not, and the fleet cannot add the missing instances, the master job fails with no capacity, and waits as above if it is the master job of the run (`job_num == 0`). Masters of later node groups fail as before. If the instances are taken or locked once the fleet is locked, or another job of the group no longer waits for an instance, the job is unlocked fully, `lock_owner` and `wait_reason` included, and tried again after `min_processing_interval`: with many nodes, other pipelines may lock one of the instances on many attempts in a row, and `RunPipeline` must still be able to lock the run's jobs. If the fleet can add the missing instances, or the jobs have network volumes or target `instances`, the jobs take instances one by one as before. The other jobs keep `waiting_master_job` until the master job is provisioned, and then go straight to provisioning on their instances. They need no locks of their own: the fetcher skips them while they wait for the master job, and `RunPipeline` locks either all jobs of the run or none.
- A waiting job is fetched again 30 seconds after `last_processed_at`, unless `skip_min_processing_interval` is set. Only `JobSubmittedPipeline` moves `last_processed_at` of a waiting job: `RunPipeline` locks and unlocks it without touching it. A waiting job whose lock is reset for retry keeps `lock_owner` (see `PIPELINES.md`), and the fetcher tries it again after the usual `min_processing_interval`.
- When `JobTerminatingPipeline` releases an instance or detaches volumes, it sets `skip_min_processing_interval` on the first waiting jobs of the project in the queue order (`wake_jobs_waiting_for_capacity`), in a separate transaction. This write does not respect the submitted jobs' locks: in the worst case, a job is processed one extra time.
- The queue API (`runs/list_queue`) lists the `SUBMITTED` tasks and the `PENDING` tasks that wait to be resubmitted, in the queue order. Scheduled tasks that wait for their next trigger time are not listed.

### Preemption

A waiting task can stop `preemptible` tasks behind it in the queue to take their instances (`services/runs/preemption.py`). It follows the kube-scheduler preemption (pick victims, then nominate the node) and Kueue's `LowerOrNewerEqualPriority` policy.

- `_handle_no_capacity` in `JobSubmittedPipeline` plans preemption when the master job of a task is about to wait, if the run's jobs form one node group without network volumes or `instances` (`_can_preempt`). `plan_preemption` uses the run's candidate fleets of its own project, with the same filters as assignment but without locks, and their `IDLE` and `BUSY` instances that would fit a node, busy ones included for multi-node tasks. A preemptible run is a task of the same project with `preemptible: true` that is not ahead in the queue, and has a lower priority or a current submission newer than the time the preemptor started waiting: its queue time or, if it ran before, the time its last provisioned job was last processed. The second condition means that a run back in the queue, e.g. after it was preempted, does not preempt runs of the same priority submitted before it came back, so that a preemption only causes further preemptions of lower-priority runs.
- In each fleet, the plan preempts runs from the least important (the lowest priority, then the newest submission) until enough instances fit all nodes, then spares the most important ones that are not needed. The blocks of stopping jobs and runs count as free. Among fleets, the plan that preempts less important runs, then fewer, wins.
- The job stores the planned instances in `JobModel.held_instance_ids` and keeps waiting. While it is `SUBMITTED` without an instance, `get_unusable_instance_ids` excludes these instances for runs behind it in the queue and for runs of other projects, in both candidate fleets and targeted `instances`, so that they cannot take the capacity freed for it. Fleet growth checks still count them (`count_active_instances_by_fleet`). The hold is cleared when the job gets an instance. While jobs on the held instances are stopping, the job does not plan again (`has_stopping_jobs_on_instances`), as kube-scheduler does not preempt more while victims terminate. After that, the hold is planned again on every attempt that finds no capacity before taking fleet or instance locks. A multi-node job that holds instances does not take instances one by one; it waits until all nodes fit. The wait reason names only the runs of the job's project, since the instances of an exported fleet may run other projects' runs.
- `preempt_runs` stops the runs as `stop_runs` does, with `RunTerminationReason.PREEMPTED`. It commits the job's changes first and takes no fleet or instance locks, so `_handle_no_capacity` gets no context, and does not preempt, while fleets or instances are locked. `RunPipeline` stops the jobs with `JobTerminationReason.PREEMPTED` and, once they are finished, returns the run to `PENDING` with `resubmission_attempt = 0`, so it is resubmitted at once and keeps its `submitted_at` and its place in the queue. The new submission waits in the queue whatever its `retry` (`_can_wait_for_capacity`), and if it fails with no capacity, e.g. if no offer could be provisioned, `RunPipeline` resubmits it whatever its `retry` too. For a scheduled run, only a preemption in the current execution counts (`is_back_in_queue_after_preemption`). A run is only requeued if its termination reason is still `PREEMPTED` when `RunPipeline` applies the result, so that a user who stops it meanwhile wins.
- Preemption only uses existing instances. If a fleet can add instances and its backends have offers, the job provisions them as before. `_select_assignment` checks for offers before it picks new capacity, so that a job without offers waits and preempts instead of failing when provisioning.
- `RunPipeline` may overwrite the status of a run that is preempted while it processes the run. The preemptor plans again on its next attempt.
