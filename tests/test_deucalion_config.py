import pytest

from worker_agent.deucalion.config import resolve_deucalion_job_config


def test_resolve_config_cpu_defaults():
    cfg = resolve_deucalion_job_config(
        config={"execution": {"deucalion": {"sif_path": "/remote/sim.sif"}}},
        env={},
    )
    assert cfg.profile.gpus == 0
    assert cfg.profile.account == ""
    assert cfg.profile.partition == "normal-x86"
    assert cfg.command_mode == "run"
    assert cfg.datasets == []
    assert cfg.sif_version is None


def test_resolve_config_gpu_and_yaml_override():
    cfg = resolve_deucalion_job_config(
        config={
            "execution": {
                "deucalion": {
                    "sif_path": "/remote/sim.sif",
                    "gpus": 1,
                    "partition": "dev-a100-80",
                    "account": "custom-gpu-account",
                    "time": "01:00:00",
                    "command_mode": "exec",
                    "datasets": ["datasets/site_a/input.csv"],
                }
            }
        },
        env={
            "DEUCALION_SLURM_ACCOUNT_GPU": "example-gpu",
            "DEUCALION_SLURM_PARTITION_GPU": "normal-a100-80",
        },
    )
    assert cfg.profile.gpus == 1
    assert cfg.profile.partition == "dev-a100-80"
    assert cfg.profile.account == "custom-gpu-account"
    assert cfg.profile.time_limit == "01:00:00"
    assert cfg.command_mode == "exec"
    assert cfg.datasets == ["datasets/site_a/input.csv"]


def test_resolve_config_infers_gpu_from_gpu_partition():
    cfg = resolve_deucalion_job_config(
        config={
            "execution": {
                "deucalion": {
                    "sif_path": "/remote/sim.sif",
                    "partition": "normal-a100-80",
                }
            }
        },
        env={
            "DEUCALION_SLURM_ACCOUNT_GPU": "example-gpu",
            "DEUCALION_SLURM_PARTITION_GPU": "normal-a100-80",
        },
    )
    assert cfg.profile.gpus == 1
    assert cfg.profile.account == "example-gpu"
    assert cfg.profile.partition == "normal-a100-80"


def test_resolve_config_rejects_gpus_on_cpu_partition():
    with pytest.raises(ValueError, match="requires a GPU partition"):
        resolve_deucalion_job_config(
            config={
                "execution": {
                    "deucalion": {
                        "sif_path": "/remote/sim.sif",
                        "partition": "normal-x86",
                        "gpus": 1,
                    }
                }
            },
            env={},
        )


def test_resolve_config_rejects_walltime_above_partition_limit():
    with pytest.raises(ValueError, match="48 hours"):
        resolve_deucalion_job_config(
            config={
                "execution": {
                    "deucalion": {
                        "sif_path": "/remote/sim.sif",
                        "partition": "normal-x86",
                        "time": "49:00:00",
                    }
                }
            },
            env={},
        )


def test_resolve_config_allows_large_partition_walltime():
    cfg = resolve_deucalion_job_config(
        config={
            "execution": {
                "deucalion": {
                    "sif_path": "/remote/sim.sif",
                    "partition": "large-x86",
                    "time": "72:00:00",
                }
            }
        },
        env={},
    )
    assert cfg.profile.partition == "large-x86"
    assert cfg.profile.time_limit == "72:00:00"


def test_resolve_config_rejects_unknown_partition():
    with pytest.raises(ValueError, match="Unknown Deucalion partition"):
        resolve_deucalion_job_config(
            config={
                "execution": {
                    "deucalion": {
                        "sif_path": "/remote/sim.sif",
                        "partition": "debug-x86",
                    }
                }
            },
            env={},
        )


def test_resolve_config_command_mode_env_default():
    cfg = resolve_deucalion_job_config(
        config={"execution": {"deucalion": {"sif_path": "/remote/sim.sif"}}},
        env={"DEUCALION_SIF_COMMAND_MODE": "exec"},
    )
    assert cfg.command_mode == "exec"


def test_resolve_config_defaults_sif_path_from_remote_root():
    cfg = resolve_deucalion_job_config(
        config={"execution": {"deucalion": {}}},
        env={"DEUCALION_REMOTE_ROOT": "/projects/demo/root"},
    )
    assert cfg.sif_path == "/projects/demo/root/images/cache/simulator.sif"
    assert cfg.sif_path_explicit is False


def test_resolve_config_marks_explicit_sif_path():
    cfg = resolve_deucalion_job_config(
        config={"execution": {"deucalion": {}}},
        env={
            "DEUCALION_REMOTE_ROOT": "/projects/demo/root",
            "DEUCALION_SIF_PATH": "/projects/demo/root/images/simulator.sif",
        },
    )
    assert cfg.sif_path == "/projects/demo/root/images/simulator.sif"
    assert cfg.sif_path_explicit is True


def test_resolve_config_sif_version_from_yaml_and_env():
    cfg = resolve_deucalion_job_config(
        config={"execution": {"deucalion": {"sif_path": "/remote/sim.sif", "sif_version": "v0.2.5"}}},
        env={"DEUCALION_SIF_VERSION": "v0.2.4"},
    )
    assert cfg.sif_version == "v0.2.5"

    cfg_env = resolve_deucalion_job_config(
        config={"execution": {"deucalion": {"sif_path": "/remote/sim.sif"}}},
        env={"DEUCALION_SIF_VERSION": "v0.2.4"},
    )
    assert cfg_env.sif_version == "v0.2.4"


@pytest.mark.parametrize(
    "field,value",
    [
        ("gpus", "x"),
        ("cpus_per_task", "two"),
        ("mem_gb", "16g"),
    ],
)
def test_resolve_config_invalid_int_values_fail_fast(field, value):
    with pytest.raises(ValueError):
        resolve_deucalion_job_config(
            config={"execution": {"deucalion": {"sif_path": "/remote/sim.sif", field: value}}},
            env={},
        )


def test_resolve_config_rejects_absolute_dataset_path():
    with pytest.raises(ValueError):
        resolve_deucalion_job_config(
            config={
                "execution": {
                    "deucalion": {
                        "sif_path": "/remote/sim.sif",
                        "datasets": ["/opt/opeva_shared_data/datasets/a.csv"],
                    }
                }
            },
            env={},
        )


def test_resolve_config_rejects_parent_dataset_path():
    with pytest.raises(ValueError):
        resolve_deucalion_job_config(
            config={
                "execution": {
                    "deucalion": {
                        "sif_path": "/remote/sim.sif",
                        "datasets": ["datasets/../secret.txt"],
                    }
                }
            },
            env={},
        )


def test_resolve_config_infers_dataset_root_from_simulator_dataset_path():
    cfg = resolve_deucalion_job_config(
        config={
            "simulator": {
                "dataset_path": "/data/datasets/citylearn_charging_constraints_demo/schema.json",
            }
        },
        env={},
    )
    assert cfg.datasets == ["datasets/citylearn_charging_constraints_demo"]


def test_resolve_config_infers_dataset_root_from_simulator_dataset_name():
    cfg = resolve_deucalion_job_config(
        config={
            "simulator": {
                "dataset_name": "citylearn_charging_constraints_demo",
            }
        },
        env={},
    )
    assert cfg.datasets == ["datasets/citylearn_charging_constraints_demo"]


def test_runtime_options_datasets_override_config_inference():
    cfg = resolve_deucalion_job_config(
        config={
            "simulator": {
                "dataset_path": "/data/datasets/citylearn_charging_constraints_demo/schema.json",
            }
        },
        env={},
        runtime_options={
            "datasets": ["datasets/custom_override"],
        },
    )
    assert cfg.datasets == ["datasets/custom_override"]


def test_runtime_options_dataset_schema_path_syncs_dataset_root():
    cfg = resolve_deucalion_job_config(
        config=None,
        env={},
        runtime_options={
            "datasets": ["datasets/citylearn_parquet_demo/schema.json"],
        },
    )
    assert cfg.datasets == ["datasets/citylearn_parquet_demo"]


def test_custom_slurm_worker_accepts_site_partition():
    cfg = resolve_deucalion_job_config({}, env={
        "WORKER_ID": "hpc-01",
        "DEUCALION_REMOTE_ROOT": "/scratch/batuta",
        "DEUCALION_SLURM_PARTITION_CPU": "batch",
    })
    assert cfg.profile.partition == "batch"
    assert cfg.profile.account == ""
