# Releases

This is the operational release log for `job_worker_agent`. Every version bump should record runtime-contract changes, validation and deployment impact.

Default release owner: [@calofonseca](https://github.com/calofonseca).

## Version Policy

| Type | Use when | Example |
| --- | --- | --- |
| Patch | Compatible fixes and telemetry/reporting improvements. | `0.4.1 -> 0.4.2` |
| Minor | New compatible executor capability or worker contract. | `0.4.x -> 0.5.0` |
| Major | Breaking CLI, API or executor contract change. | `0.x -> 1.0.0` |

## 0.8.9

The Docker worker checks the Orchestrator before removing a job container. This protects containers during startup and result collection across concurrent slots. Slots using a digest-pinned image share the initial pull and reuse the local image.

## 0.8.8

The Union worker reports provisioning when Flyte returns a job to its scheduler. Each Union pod attempt has its own progress, log cursor and terminal events. The worker follows a replacement pod using the same Union run and Orchestrator attempt, and recovers results from the successful pod. Deploy matching bridge and runner images.

The runner preserves the input archive and stop marker across scheduler retries. The bridge cleans them up after Flyte confirms the run is terminal.

## 0.8.7

The Union recovery signer runs as a native Flyte Python task. Its named output contains the download metadata for the stored archive. The worker reuses the same signer while Union is scheduling it, then verifies and installs the archive for the original attempt.

## 0.8.6

The worker keeps monitoring active attempts when a dispatch request returns an HTTP error. The Union artifact signer publishes expiring URLs as a Flyte task output, and recovery reuses the same signer while Union is scheduling it. Deploy matching bridge and runner images.

## 0.8.5

The Union worker now shares one Device Flow renewal across the SDK clients for the same endpoint. Failed attempts retain the saved session, and successful refreshes preserve the refresh token when the provider does not rotate it. Concurrent jobs observe the same sign-in challenge if the provider requires interactive authorisation. Replace the worker and runner together once the worker is idle.

## 0.8.4

The Union runner follows the active Algorithms attempt for live progress and relays both the wrapper output and the attempt log. The Union worker tracks those log streams separately when it recovers the result archive. Deploy the matching Union worker and runner image.

## 0.8.3

Union status reports the UTC timestamps for GPU resource wait and execution from the scheduler transitions of the current attempt. Recovery reads the same transitions after a worker restart.

## 0.8.2

Union source trials prepare the local MLflow directory on the attempt's temporary volume. Algorithms can initialize its output paths with tracking disabled. The staged input YAML keeps its bytes and parent directory so Algorithms can write results directly to the published job directory. The source process retains its existing filesystem permissions.

## 0.8.1

Fixed CUDA initialization in Union source trials. The NVIDIA driver can name its helper threads and create its local UVM listener. The trial still blocks client connections, incoming connections and IP sockets. Deploy the matching worker and runner images together. Verified a PyTorch tensor operation inside the source trial on an RTX 4080 Laptop GPU.

## 0.8.0

Union workers accept frozen source snapshots on an existing Algorithms image. Each trial runs offline under an unprivileged UID, with kernel-enforced filesystem access scoped to its runtime, inputs and output. The worker independently checks the ZIP digest and reports the source that entered the interpreter on the current attempt. Source trials require a Linux node with Landlock ABI 3 or newer, a compatible published image and the matching Union runner.

## Release Checklist

1. Update `pyproject.toml`.
2. Update `worker_agent/version.py`.
3. Update this file with release notes.
4. Update README/runtime docs when public contracts change.
5. Run validation:
   - `.venv/bin/pytest`
   - `python3 -m compileall worker_agent`
   - `docker build -t job_worker_agent:test .`
6. Commit and tag.
7. Push `main` and tag `vX.Y.Z`.
8. Verify GitHub Actions pushed Docker tags:
   - Standard worker, Linux amd64 and arm64: `<commit-sha>`, `latest` from
     `main` and `vX.Y.Z` from release tags.
   - Union bridge and runner, Linux amd64: `union-<commit-sha>`, `union-latest`
     from `main` and `union-vX.Y.Z` from release tags. Use matching builds.

## v0.7.0 — one worker control API

All executors poll `/api/agent/status/{job_id}`. Orchestrator 1.4.0 or newer is required; the temporary `WORKER_EXECUTION_API_V1` setting was removed. Attempt isolation, result publication and Union transfers remain compatible.

## v0.6.1 — transition to the agent status endpoint

Introduced opt-in polling on the agent control plane to support the server-first upgrade from the legacy status route. This option was superseded by 0.7.0.

## v0.6.0 - 2026-10-23

Docker workers advertise `attempt_artifacts_v1`. When the orchestrator supplies
an isolated attempt directory, worker logs and storage manifests remain in that
same directory, including delayed completion updates. The command provided by the
orchestrator selects the corresponding runtime output root. Existing status
fences continue to reject revoked attempts.

Orchestrator 1.3.0 enables the capability for newly dispatched jobs. Older
orchestrators and other executor types keep the previous behaviour. Drain active
jobs before replacing a worker container; no historical output migration is needed.

## v0.5.7 - 2026-08-24

Release owner: [@calofonseca](https://github.com/calofonseca).

### Summary

Prevents deleted orchestrator jobs from being recovered again from stale local
Union state after a worker restart.

### Changed

- Distinguishes a confirmed orchestrator `404` from a temporary status lookup
  failure.
- Retires local Union recovery state only when the orchestrator confirms that
  the corresponding terminal job was deleted.
- Removes durable recovery requests for deleted jobs, avoiding repeated status
  reports and startup `404` warnings.

### Validation

- Adds regression coverage for deleted Union recovery state.
- Runs the complete worker test suite.

## v0.5.6 - 2026-08-24

Release owner: [@calofonseca](https://github.com/calofonseca).

### Summary

Prevents best-effort Union pod-log authorization failures from repeatedly
invalidating an otherwise healthy control-plane session during active runs.

### Changed

- Keeps Run polling and submission authentication authoritative for the global
  Union authentication state.
- Pod-log and final-log authorization errors now reconnect independently
  without forcing Device Flow or temporarily blocking new submissions.

### Validation

- Adds a regression test for `pods/log` credential errors.
- Runs the complete worker test suite.

## v0.5.5 - 2026-08-10

Release owner: [@calofonseca](https://github.com/calofonseca).

### Summary

Restores Union control-plane TLS compatibility after an unbounded transitive
HTTP client upgrade caused valid hosted certificates to fail with
`UnknownIssuer` inside the bridge image.

### Changed

- Pins `pyqwest` to the previously validated `0.6.2` release used by the live
  Union integration tests.
- Worker version is now reported as `0.5.5`.

### Validation

- Builds the dedicated Union image and verifies the installed dependency set.
- Runs the complete worker test suite.

## v0.5.4 - 2026-08-10

Release owner: [@calofonseca](https://github.com/calofonseca).

### Summary

Separates successful Union compute from durable result recovery so temporary
transfer, authentication or local-space failures do not turn completed training
into failed jobs.

### Changed

- Publishes `recovering` after remote compute succeeds and retries result
  reconciliation indefinitely without resubmitting Algorithms.
- Supports operator-requested recovery from persisted Union state and resumes it
  after bridge restarts.
- Serializes large result installation with a dedicated limiter inside the ten active slots,
  validates announced compressed/uncompressed sizes against local free space,
  and avoids a second full result copy during installation.
- Refreshes and retries expired signed object URLs and deletes the remote result
  only after successful local installation.
- Recognizes pod-log `provide credentials` failures, invalidates stale auth
  telemetry and periodically verifies persisted Device Flow credentials.
- Stops a recovering job without downloading its result.
- Records installed result sizes by artefact category for every successful job;
  Union jobs also record the downloaded archive size.
- Worker version is now reported as `0.5.4`.

### Validation

- Union-focused tests cover durable retry, signed-URL refresh, auth recovery,
  stop-without-download and copy-free installation.
- `.venv/bin/pytest`: pass (`147 passed`).

## v0.5.3 - 2026-07-17

Release owner: [@calofonseca](https://github.com/calofonseca).

### Summary

Recovers Union start and result events that can be missed after long
provisioning or log-stream reconnections.

### Changed

- Treats the first progress event as proof that Algorithms started when the
  earlier `started` event was missed, preventing zero-duration completed Runs.
- Replays structured terminal events after the Union Run finishes so
  `started`, artifact and terminal metadata can be recovered idempotently.
- Reads artifact signer events while its pod is still active and keeps the
  signer alive for a bounded grace period, avoiding post-exit log races.
- Retains the existing signed-URL download, checksum validation, atomic NFS
  installation and remote cleanup contract.
- Worker version is now reported as `0.5.3`.

### Validation

- Live Union signer test recovered the failed Run's existing result metadata.
- `.venv/bin/pytest`: pass (`137 passed`).

## v0.5.2 - 2026-07-16

Release owner: [@calofonseca](https://github.com/calofonseca).

### Summary

Preserves intentional Union stop/cancel outcomes without downloading result
artifacts from an aborted Run.

### Changed

- Persists cancellation intent and timestamp in Union recovery state so bridge
  restarts cannot lose the requested terminal outcome.
- Stops publishing active status updates after cancellation begins.
- Skips result download and installation entirely after an explicit stop or
  cancellation, while retaining strict size and checksum validation for
  completed Runs.
- Attempts only best-effort remote cleanup of any stopped Run artifact without
  converting a successful stop into a failed job.
- Worker version is now reported as `0.5.2`.

### Validation

- `.venv/bin/pytest`: pass (`135 passed`).

## v0.5.1 - 2026-07-16

Release owner: [@calofonseca](https://github.com/calofonseca).

### Summary

Hardens long-running Union jobs against interrupted live logs, temporary Union
control-plane/object-store failures, bridge restarts and delayed result
metadata.

### Changed

- Reconnects interrupted Union log streams with bounded backoff and resumes
  from the persisted line/event cursor, keeping UI logs and progress current.
- Limits temporary artifact-signer Run names to Union's 30-character maximum.
- Drains terminal events before closing the log stream for short Runs.
- Adopts the deterministic existing Run when submission succeeded remotely but
  the client lost the response, preventing duplicate Algorithms executions.
- Retries temporary input/result object-store operations and treats cancel
  marker checks and remote cleanup as best effort.
- Retries delayed result metadata before failing a completed Run and streams
  large final logs without loading the entire file into bridge memory.
- Re-authenticates Device Flow sessions without discarding active remote Runs,
  and tolerates eventual consistency when a newly submitted Run is queried.
- Aborts remote work when the orchestrator already reports the job as stopped.
- Extends the default Algorithms timeout from 7 to 30 days.
- Reports the GPU model assigned by Union once per running job so host details
  can distinguish resources such as H200 and RTX PRO 6000 without polling.
- Worker version is now reported as `0.5.1`.

### Validation

- `.venv/bin/pytest`: pass (`134 passed`).
- Dedicated Union image build and import smoke: pass.

## v0.5.0 - 2026-07-14

Release owner: [@calofonseca](https://github.com/calofonseca).

### Summary

Adds the Union INESC TEC GPU executor while preserving the existing Docker,
Deucalion and Jetson execution paths.

### Changed

- Added a recoverable `union` executor with deterministic run IDs, live logs,
  progress events, controlled cancellation and validated artifact installation.
- Added the dedicated amd64 `Dockerfile.union` image and `union-*` CI tags.
- Added input packaging for the resolved config and referenced datasets only.
- Added durable Union run state and restart recovery across setup and execution.
- Added capability-negotiated attempt fencing so stale workers cannot publish
  status into a requeued execution. Superseded Docker, Slurm and Union
  executions are actively terminated; legacy orchestrators and workers remain
  usable during rolling upgrades.
- Worker version is now reported as `0.5.0`.

### Compatibility

- Existing worker images still use the original `Dockerfile` and dependencies.
- The Union dependencies are isolated in the optional `union` extra and the
  dedicated image.
- The orchestrator must include `union-inesctec` in `AVAILABLE_HOSTS`.

### Validation

- `.venv/bin/pytest`: pass (`105 passed`).
- Real Union GPU smoke with `calof/opeva_simulator:sha-91811d4`: pass.
- Two generic Union GPU tasks: confirmed parallel start on separate GPUs.

## v0.4.1 - 2026-05-16

Release owner: [@calofonseca](https://github.com/calofonseca).

### Summary

Patch release that makes the worker runtime version visible to the Job Orchestrator on both heartbeat and job-status publications.

### Changed

- `job-status` payloads now include `worker_version`.
- Default local worker server URL now points to the Job Orchestrator port `8011`.
- CI now publishes Docker tag images for `v*` release tags.

### Compatibility

- Backward compatible with existing orchestrator versions; unknown extra fields are ignored by older servers.
- New orchestrator versions expose the latest worker version under `/hosts`.

### Validation

- `.venv/bin/pytest`: pass (`67 passed`)
- `python3 -m compileall worker_agent`: pass
- `docker build -t job_worker_agent:test .`: pass
- `docker run --rm --entrypoint python job_worker_agent:test -c "from worker_agent import __version__; print(__version__)"`: pass (`0.4.1`)
