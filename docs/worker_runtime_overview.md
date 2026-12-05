# Worker Runtime Overview

This document summarizes how the worker agent operates so that Job Orchestrator
implementations can provide the correct contracts. The intent is to keep this
as the single reference when coordinating changes between the orchestrator and the
worker service.

## High-level flow

1. **Heartbeat:** the worker periodically calls `POST /api/agent/heartbeat` with
   `{"worker_id": <id>, "info": {...}}`. A heartbeat is always sent immediately
   after a job finishes, even if the configured interval is `0`.
2. **Poll for work:** the worker calls `POST /api/agent/next-job` with
   `worker_id` and `capabilities`. All executors advertise `attempt_fencing_v1`.
   Docker adds `attempt_artifacts_v1` and Union adds `algorithms_source_v1`.
   - `204 No Content` means no work is available.
   - Any other non-2xx code is treated as an error.
   - A successful response returns JSON describing the job (see below).
3. **Run the job via executor:**
   - `docker` executor: launches the configured image with the shared directory
     mounted at `/data`.
   - `union` executor: stages inputs in object storage and runs the selected job image remotely. [Union setup and recovery](#union-mode)
   - `deucalion` executor: submits a Slurm job via SSH (`sbatch`) and runs the
     payload command through Singularity (`.sif`) on Deucalion (`run` by default,
     optional `exec` override).
4. **Stream/sync logs:** write container logs or synced remote logs to the
   job's `logs/<job_id>.log`. Docker jobs using artifact isolation write inside
   the dispatched attempt directory. The default directory is
   `<shared_dir>/jobs/<job_id>/`.
5. **Status updates:**
   - The worker posts `POST /api/agent/job-status` with
     `{"job_id": <id>, "worker_id": <id>, "worker_version": <version>, "status": <status>, ...}`.
   - While running, it sends periodic `status="running"` updates to refresh
     `status_updated_at` on the server (avoids stale-job handling).
   - Terminal transitions: `finished`, `failed`, `stopped`, or `canceled`.
   - The worker includes `container_id`, `container_name`, and `exit_code` when
     available.
6. **Cooperative stop/cancel:** Docker and Deucalion check
   `GET /api/agent/status/<job_id>` when `status_poll_interval` is positive.
   Union checks that endpoint during run monitoring and result recovery.
   The executor handles `stop_requested` as a request to stop and reports
   `stopped` when that path completes. It preserves `canceled` for cancellation.
7. **Graceful shutdown:** `WORKER_EXIT_AFTER_JOB=1` or `--exit-after-job`
   requests exit after work completes. `SIGUSR1` requests the same and stops
   immediately when the worker is idle. On a multi-slot worker, quiesce new
   assignments separately before using this for replacement. The poll loop can
   still claim work in free slots while an exit request is pending.

Worker logs describe agent control flow on stdout/stderr. Job stdout/stderr is
stored in the job or attempt log directory.

## Job payload contract

A dispatch payload contains these fields:

- `job_id` *(str, required)* – unique identifier for the job.
- `config_path` *(str, required)* – path within the shared directory that the
  container should read (`/data/<config_path>` inside the container).
- `job_name` *(str, optional)* – human-friendly name used for log readability.
- `image` *(str)* – job image. Docker can use the worker default when the field
  is absent. Union requires an explicit sidecar image. Deucalion requires an
  explicit tagged image for SIF resolution.
- `command` *(str, optional)* – container command; falls back to
  `--config /data/<config_path> --job_id <job_id>`.
- `container_name` *(str, optional)* – explicit name for the container.
- `volumes` *(list, optional)* – explicit volume mappings.
- `env` *(dict, optional)* – environment variables to pass to the container.

When the server provides an `attempt_number` and `attempt_token`, echo them with
`worker_id` on status updates for that attempt. HTTP 409 with
`detail.code=stale_job_attempt` revokes the execution and triggers executor
cleanup. Other 409 responses have separate state semantics. For
`artifact_protocol=attempt_artifacts_v1`, resolve the supplied `artifact_job_dir`
within the logical job's shared directory and use it for logs and storage manifests.

## Docker execution details

- **Image:** provided by payload or configured per worker via CLI flags
  (default `calof/opeva_simulator:latest`).
- **Command:** provided by payload or `--config /data/<config_path> --job_id <job_id>`.
- **Volume:** provided by payload or the shared directory is mounted read/write to `/data`.
  `WORKER_REMAP_DATA_VOLUME=true` replaces only the host source of the `/data`
  mount with `OPEVA_SHARED_DIR`. It preserves the mode and other mounts. It is
  off for the direct worker by default and on in local Compose.
- **GPU support:** enable with `WORKER_ENABLE_GPU=true` on GPU-capable hosts.
  Set `WORKER_REQUIRE_GPU=true` to fail instead of falling back to CPU.
- **Container name:** `job_<worker_id>_<job_name_forced_snake_case>_<job_id[:8]>`.
- **Labels:** `opeva.worker_id` and `opeva.job_id` are attached to each job container.
- **Log file:** `logs/<job_id>.log` inside the supplied attempt directory, with
  `<shared_dir>/jobs/<job_id>/` as the legacy fallback.

## Union mode

The Union bridge uses the dedicated `Dockerfile.union` image. It packages the
resolved config and referenced datasets, uploads them to Union object storage,
and launches a two-container task: the worker runner as primary and the
selected Algorithms image as a one-GPU sidecar. Logs, progress and final
artifacts are synchronized back into the existing shared job directory.
When the Algorithms process starts, the sidecar records the assigned GPU model
once and includes it in active-job heartbeats for the host details UI.

Example settings for a Union bridge (use the endpoint, project, credentials and published runner image selected for your installation):

```bash
WORKER_ID=cloud-01
WORKER_EXECUTOR=union
WORKER_MAX_ACTIVE_JOBS=10
UNION_AUTH_MODE=device_flow
UNION_OBJECT_STORE_CA_FILE=/run/secrets/union_object_store_ca.pem
UNION_ENDPOINT=dns:///union.example.org
UNION_ORG=example-org
UNION_PROJECT=batuta-example
UNION_DOMAIN=development
UNION_RUNNER_IMAGE=calof/job_worker_agent:union-vX.Y.Z
UNION_GPU_COUNT=1
UNION_RUN_TIMEOUT_SECONDS=2592000
UNION_ARTIFACT_REFRESH_ATTEMPTS=6
UNION_UNREACHABLE_GRACE_SECONDS=900
UNION_RETRY_MAX_BACKOFF_SECONDS=60
UNION_AUTH_VERIFY_INTERVAL_SECONDS=300
UNION_MAX_CONCURRENT_RECOVERIES=1
UNION_RECOVERY_MIN_FREE_GIB=20
UNION_RECOVERY_UNKNOWN_SIZE_MULTIPLIER=4
UNION_RECOVERY_RETRY_INTERVAL_SECONDS=60
```

`UNION_OBJECT_STORE_CA_FILE` is used only for S3 artifact traffic. Set the
separate optional `UNION_CONTROL_PLANE_CA_FILE` only if the Union API endpoint
itself uses a private CA.

Runtime state is persisted atomically at
`jobs/<job_id>/.worker/union.json`. Restarting the bridge recovers an existing
run by deterministic job/attempt ID, including a restart during upload or
submission. Temporary Union control-plane failures use bounded exponential
backoff and keep the job in `setup` or `running`; they do not create a second
run. Result installation, remote cleanup and final orchestrator acknowledgment
are persisted as separate idempotent steps. Successful remote compute moves
the job to `recovering`; transfer failures keep retrying without rerunning
Algorithms. A separate recovery limiter defaults to one result at a time;
recovering jobs count toward `WORKER_MAX_ACTIVE_JOBS`, which is ten in the
example above. Expired
signed URLs are refreshed and retried. Manual recovery requests are also
persisted on shared storage in `.worker/union-recovery-request.json`. The
worker scans that file to resume after an Orchestrator restart.
Before download, compressed and uncompressed artifact metadata is checked
against local free space plus a reserve. Final log merging streams large logs
without loading them entirely into bridge memory, and extracted files are moved
into place without creating another complete result copy.
After every successful job, the worker writes
`jobs/<job_id>/.worker/result-storage.json` with installed byte/file totals
split into KPIs, time series, checkpoints, logs and other files. Union jobs
also record the downloaded archive size. The manifest is rebuilt from the
installed job directory if Union recovery resumes after the artifact was
already installed.
Union recovery state retains the dispatch attempt fields in its mode-`0600`
state file so terminal delivery remains fenced after a bridge restart.
In `device_flow` mode the Flyte keyring must be mounted from a persistent Docker
volume. The worker refreshes stored credentials automatically and advertises a
browser URL/code in heartbeat telemetry only when user authentication is needed.
The same hook covers refresh failure during run monitoring: the remote run is
left intact, UI authentication is requested, and the blocked reconciliation
call resumes after login. Authenticated sessions are also verified periodically;
the SDK reuses the persistent refresh token unless interactive login is truly
required.
API-key mode remains available by setting `UNION_AUTH_MODE=api_key` and mounting
`FLYTE_API_KEY_FILE`. Secrets and CA files must not be baked into either image.

Algorithms progress follows the validated `latest_attempt.json` when the job
supplies one. The bridge relays wrapper and Algorithms attempt output into the
shared job log and tracks separate cursors for recovery. GPU wait and running
timestamps describe the enclosing Union Run for the dispatch attempt.
[Runner and relay history](releases.md#084)

### Union source execution

The Orchestrator resolves the image by digest and provides the frozen source
archive. The worker verifies the archive and reports the source digest for the
current fenced attempt. Preserve the existing filesystem, network and privilege
restrictions, and accept source receipts only from runner events. Trial results
and worker-owned state have separate ownership. Use matched Union worker and
runner images, a compatible Algorithms image and a Linux node with Landlock
ABI 3 or newer. [Orchestrator contract](https://github.com/Soft-CPS-Research-Group/job_orchestrator_agent/blob/main/docs/execution-boundary.md)

## Deucalion execution details

- The worker connects to Deucalion over SSH and validates remote prerequisites:
  - the explicit remote project root exists (`DEUCALION_REMOTE_ROOT` is required by Compose)
  - the selected `.sif` exists or is resolved into the versioned remote cache
  - optional `execution.deucalion.required_paths` exist
- The dispatched job must carry an image tag, even with an explicit `sif_path`.
  The tag determines the default SIF cache path and supersedes YAML
  `sif_image` and `sif_version`. Digest-only and untagged references are rejected.
- The worker writes config + sbatch script under:
  - `<remote_root>/runs/<job_id>/`
- The worker syncs the resolved datasets under `<remote_root>/datasets`.
  `DEUCALION_DATASET_SYNC_MODE=always` refreshes the cache by default. `exists`
  reuses existing paths. Set it in the direct worker environment or a private
  Compose override to select `exists`. The worker materializes datasets for the job under
  `<remote_root>/runs/<job_id>/data/datasets` for the container's `/data` bind.
- Slurm lifecycle:
  - submit: `sbatch --parsable`
  - monitor active states: `squeue`
  - resolve terminal state/exit code: `sacct` (prefers root job row over steps)
  - cooperative stop/cancel: `scancel`
- Status mapping to orchestrator:
  - queued/running Slurm states -> `dispatched` / `running`
  - `COMPLETED` with exit 0 or an unavailable exit code -> `finished` after
    successful terminal artifact synchronization
  - failed terminal artifact synchronization -> `failed` with
    `artifact_sync_failed` if the compute would otherwise finish successfully
  - cancellation by orchestrator -> `stopped` or `canceled`
  - other terminal states -> `failed`
- Connectivity policy:
  - heartbeat continues independently from SSH availability
  - if SSH remains unavailable beyond
    `DEUCALION_UNREACHABLE_GRACE_SECONDS`, job is marked `failed` with
    `error=deucalion_unreachable_timeout`
- UNKNOWN policy:
  - transient `UNKNOWN` keeps monitoring
  - continuous `UNKNOWN` longer than
    `DEUCALION_UNKNOWN_STATE_TIMEOUT_SECONDS` fails with
    `error=slurm_unknown_timeout`
- Job-specific overrides under `execution.deucalion` cover account, partition,
  time, CPU, memory, GPUs, modules, explicit `sif_path`, required paths, command
  mode and datasets. The dispatched image still supplies the SIF version.

For a configured cluster, start the SSH/Slurm agent with the [Deucalion Compose file](../docker-compose.deucalion.yml).

## CLI & configuration inputs

The CLI front-end (`worker_agent.cli:main`) accepts the following arguments and
reads matching environment variables:

| CLI flag | Environment variable | Default |
| --- | --- | --- |
| `--server` | `OPEVA_SERVER` | `http://localhost:8011` |
| `--worker-id` | `WORKER_ID` | hostname at runtime |
| `--shared-dir` | `OPEVA_SHARED_DIR` | `/opt/opeva_shared_data` |
| `--image` | `WORKER_IMAGE` | `calof/opeva_simulator:latest` |
| `--executor` | `WORKER_EXECUTOR` | `docker` |
| `--poll-interval` | `POLL_INTERVAL` | `5` seconds |
| `--heartbeat-interval` | `WORKER_HEARTBEAT_INTERVAL` | `30` seconds |
| `--status-poll-interval` | `STATUS_POLL_INTERVAL` | `10` seconds |
| `--exit-after-job` | `WORKER_EXIT_AFTER_JOB` | `False` |
| `--log-level` | `LOG_LEVEL` | `INFO` |

Setting `--status-poll-interval 0` disables the regular Docker and Deucalion
stop polling. Union continues its own Orchestrator checks during monitoring
and recovery.

Deucalion-only variables:

| Variable | Description |
|----------|-------------|
| `DEUCALION_SSH_HOST` / `DEUCALION_SSH_USER` | SSH endpoint for Deucalion login node. |
| `DEUCALION_SSH_PORT` | SSH port (default `22`). |
| `DEUCALION_SSH_KEY_PATH` | Path inside container to private key (recommended mount RO). |
| `DEUCALION_SSH_KNOWN_HOSTS` | Path inside container to known_hosts file (recommended mount RO). |
| `DEUCALION_REMOTE_ROOT` | Absolute remote project directory. Required by Compose. Direct configuration falls back to `/scratch/batuta`. |
| `DEUCALION_SIF_REPOSITORY` | OCI repository containing pre-built SIF artifacts (default `calof/opeva_simulator_sif`). |
| `DEUCALION_SIF_REGISTRY` | OCI registry host for SIF artifacts (default `docker.io`). |
| `DEUCALION_SIF_REMOTE_CACHE_DIR` | Remote versioned cache directory for downloaded `.sif` files (default `<remote_root>/images/cache`). |
| `DEUCALION_SIF_LOCAL_CACHE_DIR` | Local worker cache directory for pulled artifacts (default `/tmp/opeva_sif_artifacts`). |
| `DEUCALION_SIF_PULL_TIMEOUT_SECONDS` | Timeout for each ORAS pull attempt (default `1800`). |
| `DEUCALION_SIF_PULL_RETRIES` | Retry count for transient artifact pull failures (default `3`). |
| `DEUCALION_SIF_PULL_RETRY_BACKOFF` | Base backoff seconds for SIF pull retries (default `5`). |
| `DEUCALION_SIF_LOCK_WAIT_TIMEOUT_SECONDS` | Max wait for remote per-tag lock acquisition (default `900`). |
| `DEUCALION_SIF_LOCK_POLL_INTERVAL` | Poll interval while waiting for remote lock (default `2`). |
| `DEUCALION_SIF_LOCK_STALE_SECONDS` | Age after which stale lock directories are cleaned up (default `1800`). |
| `DEUCALION_SIF_PATH` | Optional legacy override path; normally the worker computes a versioned cache path from image tag. |
| `DEUCALION_SIF_COMMAND_MODE` | Singularity mode (`run` or `exec`). Default: `run`. |
| `DEUCALION_CONTAINER_WORKDIR` | Working directory inside container for Singularity actions (default `/app`). |
| `DEUCALION_DATASET_COPY_RETRIES` | Retries for dataset SCP sync (default `3`). |
| `DEUCALION_DATASET_COPY_RETRY_BACKOFF` | Base backoff seconds for dataset copy retries (default `2.0`). |
| `DEUCALION_DATASET_COPY_TIMEOUT_SECONDS` | Timeout for directory dataset copy (default `1800`). |
| `DEUCALION_DATASET_SYNC_MODE` | `always` refreshes existing remote data and is the default. `exists` reuses it. |
| `DEUCALION_POLL_INTERVAL` | Slurm state poll interval in seconds (default `10`). |
| `DEUCALION_SYNC_INTERVAL` | Remote log sync interval in seconds (default `15`). |
| `DEUCALION_UNREACHABLE_GRACE_SECONDS` | Grace window before failing unreachable jobs (default `900`). |
| `DEUCALION_UNKNOWN_STATE_TIMEOUT_SECONDS` | Max seconds to tolerate continuous `UNKNOWN` state before failing (`300`). |
| `DEUCALION_SLURM_ACCOUNT_CPU/GPU` | Optional accounts for CPU and GPU jobs. If omitted, Slurm uses the login account’s default allocation. |
| `DEUCALION_SLURM_PARTITION_CPU/GPU` | Site-specific partitions. `WORKER_ID=deucalion` retains its compatibility defaults (`normal-x86` / `normal-a100-80`). |
| `DEUCALION_SLURM_TIME` | Default time limit, e.g. `04:00:00`. |
| `DEUCALION_SLURM_CPUS_PER_TASK` | Default CPU cores per task. |
| `DEUCALION_SLURM_MEM_GB` | Default memory in GB (default `16`). |
| `DEUCALION_SLURM_GPUS` | Default GPU count (`0` means CPU job). |

Per-job overrides in YAML (`execution.deucalion`) support:
- `command_mode: run|exec` (default `run`)
- `datasets: [datasets/...,...]` (relative to the shared root, with remote
  copies governed by the selected dataset sync mode)
- existing keys: `account`, `partition`, `time`, `cpus_per_task`, `mem_gb`,
  `gpus`, `modules`, `sif_path`, `required_paths`


## Job Orchestrator expectations

- `/api/agent/heartbeat` and `/api/agent/job-status` should be idempotent.
- `/api/agent/next-job` must respond quickly; long-polling should either be
  implemented on the orchestrator or via short poll intervals on the worker.
- `/api/agent/status/<job_id>` should return `404` when the job is unknown and include a
  JSON object with at least a `status` field when known.
- Orchestrator should ensure that the referenced config files exist on the shared
  filesystem prior to assigning a job.

### Heartbeat `info` payload (current contract)

Every heartbeat includes:

- `executor` – `docker`, `union` or `deucalion`
- `worker_version` – package/app version string
- `active_job_id` – currently active job id (or `null`)
- `active_job_count` – number of active jobs on this worker (Union can run several jobs concurrently)
- `last_job_id` – latest job seen by this worker
- `last_terminal_status` – last terminal status emitted by this worker

Every `POST /api/agent/job-status` also includes `worker_version`. The worker
uses the `WORKER_VERSION` override when set, then package metadata and the
source version as fallback. The Orchestrator can expose the version reported
for the latest status publication.

Deucalion workers additionally include:

- `budget` – parsed snapshot from `billing` output (`accounts`, used/limit/percent)
- `budget_refreshed_at` – UNIX timestamp for last successful budget refresh

Budget refresh is cached and executed at most once per
`DEUCALION_BUDGET_REFRESH_INTERVAL_SECONDS` (default `3600`).

Keeping this contract stable allows the worker agent and orchestrator to evolve
independently while preserving compatibility.
