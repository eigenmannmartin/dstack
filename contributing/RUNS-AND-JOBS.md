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
    - If a replica fails with a retryable reason while other replicas are still active, `RunPipeline` creates a new `SUBMITTED` submission for that replica and terminates the old jobs in that replica. If the new jobs cannot be built, the retry is skipped and attempted again after the job submission backoff (see below) until the retry duration is exceeded.
    - If all remaining work is retryable, the run ends up in `PENDING`.
- STEP 3: If the run is `PENDING`, `RunPipeline` processes it in the pending phase.
  - For retrying runs, it waits for an exponential backoff before resubmitting.
  - For scheduled runs, it waits until `next_triggered_at`.
  - For scaled-to-zero services, it can keep the run in `PENDING` until autoscaling wants replicas again.
  - Once the run is ready to continue, `RunPipeline` creates new `SUBMITTED` jobs and moves the run back to `SUBMITTED`.
  - If new jobs cannot be built from the run spec, e.g. the image config cannot be fetched from the registry, a transient error keeps the run `PENDING` and starts the job submission backoff (see below). A permanent error terminates the run with `SERVER_ERROR` and `termination_reason_message`.
- Job submission backoff: whenever `RunPipeline` fails to build new jobs, in pending or active processing, it increments `job_submission_failures`, sets `job_submission_failed_at`, and emits a run event with the next retry delay. Building jobs is skipped until that delay passes, using the same exponential delays as resubmission. Active processing counts at most one failure per pass and skips the remaining job builds in that pass. The count is reset once jobs are built, when a scheduled run returns to `PENDING`, and when the run configuration is updated.
- STEP 4: If the run is `TERMINATING`, `RunPipeline` marks active jobs as `TERMINATING` and assigns the corresponding `JobTerminationReason`.
- STEP 5: Once all jobs are finished, the terminating phase of `RunPipeline` either:
  - assigns the final run status (`TERMINATED`, `DONE`, or `FAILED`), or
  - for scheduled runs that were not stopped or aborted by the user, returns the run to `PENDING` and computes a new `next_triggered_at`, or
  - for preempted runs (`PREEMPTED`), returns the run to `PENDING` (see [Preemption](#preemption)).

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

A preempted run waits in the queue whatever its `retry` (see [Preemption](#preemption)).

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
- During STEP 4, `JobRunningPipeline` also creates readiness gates: server-side conditions that must be opened, in addition to the probes passing, before the replica is `ready`. A worker replica behind an SMG router, or behind a Dynamo router if its group sets `worker`, gets the `dstack.ai/routable` gate, which `ServiceRouterWorkerSyncPipeline` opens once every running router replica routes requests to the worker. SMG routers list the workers that are ready. Dynamo frontends report the state of each worker in their metrics, and the pipeline reads each worker's ID from its own metrics, served on the service port since the configurator sets `DYN_SYSTEM_PORT`. A Dynamo worker that a frontend excludes because its model configuration differs from the current workers' gets its gate opened too, since the frontend routes requests to it only once they are gone. A gate is never closed again. Rolling deployment and scale-down count a replica as receiving requests only once it is `ready`, so a new worker counts only once the router routes requests to it.
- During STEP 5, `JobTerminatingPipeline` does not stop the replica until every running gateway replica has unregistered it, so that requests stop arriving first. Gateway replicas unregister replicas that are no longer `RUNNING` when they sync, and the pipeline asks them to sync right away. The wait is capped at a minute, since a gateway replica that cannot be reached never unregisters anything. Aborted jobs are not waited for. The in-server proxy stops routing requests to a replica as soon as it is no longer `RUNNING`, so it needs no wait.

## Task queue

The tasks of a project wait for capacity in a queue (`services/runs/queue.py`). Keep these invariants, which span several pipelines:

- The order is `QUEUE_ORDER_BY`: `priority` descending, then `RUN_QUEUED_AT` (the submission time, or the last trigger time of a scheduled run), then id. It is computed, not stored, so a `priority` change applies at once. It is best effort: a job that cannot be assigned does not block the jobs behind it, except that `services/runs/priority.py` keeps the idle blocks it could use from runs with a lower priority.
- Only the master job (`job_num == 0`) of a task waits (`_can_wait_for_capacity`): it stays `SUBMITTED` with `JobModel.wait_reason` set instead of failing with no capacity. Failures to provision new capacity keep the regular retry.
- When the master job of a node group takes idle instances for all jobs of the group at once (`assign_node_group`), the other jobs keep `waiting_master_job` and take no locks of their own: the fetcher skips them, and `RunPipeline` locks either all jobs of a run or none.
- A waiting job is re-checked 30 seconds after its `last_processed_at`, so only `JobSubmittedPipeline` moves it: `RunPipeline` locks and unlocks waiting jobs without touching it. Code that frees capacity (an instance released, volumes detached) calls `wake_jobs_waiting_for_capacity` in a separate transaction.

### Preemption

A waiting task stops `preemptible` tasks behind it to take their instances (`services/runs/preemption.py`), after kube-scheduler preemption and Kueue's `LowerOrNewerEqualPriority` policy.

- Only a master job whose run is one node group without network volumes or `instances` preempts (`_can_preempt`), and only on existing instances of its own project's candidate fleets: if a fleet can add instances and its backends have offers, the job provisions them (`_select_assignment` checks offers first).
- A run can be preempted if it is a task of the same project with `preemptible: true`, behind the preemptor in the queue, with a lower priority or a current submission newer than the time the preemptor started waiting. The last condition stops chains: a run back in the queue does not preempt same-priority runs that started before it came back.
- `plan_preemption` picks runs from the least important (lowest priority, then newest submission) until all nodes fit, then spares the most important ones it does not need. The blocks of stopping jobs count as free, and idle blocks kept for runs with a higher priority do not. Instances drained for such runs (`KeptBlocks.drained_instance_ids`), busy ones included, are skipped: the blocks freed there would be kept too, so preempting would only serve those runs. The job holds the planned instances in `JobModel.held_instance_ids` and does not plan again while jobs on them stop (`has_stopping_jobs_on_instances`).
- Wherever instances are picked, targeted `instances` included, `get_unusable_instance_ids` must exclude held instances for runs behind the holder and for runs of other projects without a higher priority. Fleet growth checks must still count them (`count_active_instances_by_fleet`). Blocks are kept on all instances, held ones included, at selection, under the fleet lock, and in preemption plans, so that all three agree: a held instance counts toward the fit of a waiting run that cannot pass the hold, as a busy one does, but keeps no blocks for it. Preempting takes run locks, so it never happens while the job holds fleet or instance locks (`can_preempt=False` in `_handle_no_capacity`).
- `RunPipeline` returns a preempted run to `PENDING` with `resubmission_attempt = 0` and its `submitted_at` kept, so that it keeps its place, and only if its termination reason is still `PREEMPTED`. The run then waits, and its no-capacity failures are retried, whatever its `retry` (`is_back_in_queue_after_preemption`, `_failed_with_no_capacity_after_preemption`).
