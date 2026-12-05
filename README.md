# Job Worker Agent

The agent claims jobs from the [Job Orchestrator](https://github.com/Soft-CPS-Research-Group/job_orchestrator_agent), runs the selected job image and reports the outcome. The **agent image** contains the worker; the **job image** contains the algorithm or simulator. Version 0.7.0 uses the agent status API in Orchestrator 1.4.0 or later. Workers do not need AI Training credentials or database access.

| Destination | Execution and storage | Setup |
| --- | --- | --- |
| CPU or GPU Docker host | The local Docker daemon starts the job with the shared data mounted at `/data`. | See below. |
| Laptop on VPN | Same Docker executor; the helper mounts NFS and handles shutdown. | [Laptop setup and checks](docs/laptop_worker_notes.md) |
| Union | The bridge uploads inputs, starts a remote GPU run and retrieves results. Remote tasks do not require NFS. | [Union settings, authentication and recovery](docs/worker_runtime_overview.md#union-inesc-tec-mode) |
| Deucalion | SSH, Slurm and a Singularity image for installations using this executor. | [Runtime guide](docs/worker_runtime_overview.md#deucalion-execution-details) |

## Start a Docker worker

On a host with Docker Compose and the data share **already mounted**, configure the variables below for that host. Use a unique worker ID known to the Orchestrator and a server URL reachable **from inside the agent container**. Both shared-directory variables should point to the mounted directory on the Docker host when volume remapping is enabled.

```sh
export WORKER_ID=worker-a
export WORKER_CONTAINER_NAME="job-worker-$WORKER_ID"
export OPEVA_SERVER=http://orchestrator.example:8011
export LOCAL_SHARED_DIR=/mnt/opeva_shared OPEVA_SHARED_DIR=/mnt/opeva_shared
export WORKER_AGENT_IMAGE=calof/job_worker_agent:be7684f2218a4010a07a4d78ce4d4b1cd8cec8a4
mountpoint -q "$LOCAL_SHARED_DIR" && docker compose -f docker-compose.local.yml up -d
docker compose -f docker-compose.local.yml logs --tail=50
```

The [Compose file](docker-compose.local.yml) mounts the Docker socket so the agent can start job containers. Set `WORKER_ENABLE_GPU=true` on GPU hosts and `WORKER_REQUIRE_GPU=true` when CPU fallback is unacceptable. Check the host heartbeat in the Orchestrator; a heartbeat confirms connectivity but does not prove that the job can read its inputs.

## Operating a worker

Agent logs describe claims and executor errors. Job logs, progress and results belong to the job on shared storage. For Union, `recovering` means remote compute succeeded but the results still need to be installed: resume the transfer rather than launching a duplicate run. Before replacing an agent, let active work drain. For the laptop use the helper's normal `stop` command.

See the [runtime guide](docs/worker_runtime_overview.md) for payloads, attempt fencing, polling intervals and executor settings. Changes to the agent protocol and supported images are recorded in the [release history](docs/releases.md).

## Development

Use Python 3.10 or later in a virtual environment. Install with `pip install -e '.[test]'` and run `pytest`. The [standard Dockerfile](Dockerfile) and [Union Dockerfile](Dockerfile.union) package different executors.

For installation instructions and pinned examples, see the [Batuta quickstart](https://github.com/Soft-CPS-Research-Group/batuta).

Before updating an existing installation, make its Orchestrator URL, worker ID, shared storage, Union endpoint and project, and Slurm directory and accounts explicit in private deployment settings as applicable. Read the [worker runtime guide](docs/worker_runtime_overview.md) for variable names.
