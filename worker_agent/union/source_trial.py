"""Trusted bootstrap copied into the attempt's private Union volume.

The published Algorithms image supplies Python and its runtime. The kernel enforces filesystem restrictions, an offline syscall policy and an
unprivileged UID for the submitted process.
"""
import hashlib
import os
import shutil
import stat
import subprocess
import sys
import tempfile
import zipfile
from pathlib import Path

ROOTS = ("algorithms", "utils", "reward_function")


def extract_snapshot(bundle, expected, destination):
    if hashlib.sha256(bundle.read_bytes()).hexdigest() != expected:
        raise ValueError("Source digest mismatch in execution container")
    with zipfile.ZipFile(bundle) as archive:
        for member in archive.infolist():
            path = Path(member.filename)
            if (path.is_absolute() or ".." in path.parts or not path.parts
                    or any(part.startswith(".") for part in path.parts)
                    or not stat.S_ISREG(member.external_attr >> 16)
                    or not (path.as_posix() == "run_experiment.py" or path.parts[0] in ROOTS)):
                raise ValueError("Invalid file in frozen source")
            target = destination / path
            target.parent.mkdir(parents=True, exist_ok=True)
            with target.open("xb") as stream:
                stream.write(archive.read(member))
    for name in ROOTS:
        (destination / name).mkdir(exist_ok=True)


READ = "execute,read-file,read-dir"
WRITE = READ + ",write-file,remove-dir,remove-file,make-dir,make-reg,refer,truncate"
HANDLED = WRITE + ",make-char,make-block,make-sock,make-fifo,make-sym"


def command(root, job_id, arguments, home, tools):
    args = [str(tools / "loader"), "--library-path", str(tools), str(tools / "setpriv"),
            "--reuid=65534", "--regid=65534", "--clear-groups", "--no-new-privs",
            "--bounding-set=-all", "--inh-caps=-all", "--ambient-caps=-all",
            "--landlock-access", "fs:" + HANDLED, "--seccomp-filter", str(tools / "offline.bpf")]
    def allow(path, rights):
        path = Path(path)
        if path.exists():
            if not path.is_dir():
                rights = ",".join(r for r in rights.split(",") if r in ("execute","read-file","write-file","truncate"))
            args.extend(["--landlock-rule", f"path-beneath:{rights}:{path}"])

    for directory in ("/usr", "/lib", "/lib64", "/bin", "/opt/conda", "/sys", root,
                      "/data/datasets", "/app/configs", "/app/contracts"):
        allow(directory, READ)
    for device in (*Path("/dev").glob("nvidia*"), Path("/dev/null"), Path("/dev/zero")):
        allow(device, "read-file,write-file" if not device.is_dir() else READ + ",write-file")
    for item in ("/etc/ld.so.cache", "/etc/localtime", "/etc/passwd", "/etc/group",
                 "/dev/urandom", "/dev/random", "/proc/cpuinfo", "/proc/meminfo",
                 "/proc/stat", "/proc/self/stat", "/proc/self/status", "/proc/self/maps",
                 "/proc/self/cmdline", "/proc/sys/vm/mmap_min_addr", "/proc/driver/nvidia"):
        allow(item, READ)
    # The NVIDIA driver names its helper threads via /proc/self/task/<tid>/comm.
    # setpriv resolves "self" in the child which will exec Algorithms.
    allow("/proc/self/task", "write-file,truncate")
    # Resolved configs can be outside the per-job directory in legacy layouts.
    allow(Path(arguments[arguments.index("--config") + 1]), READ)
    allow(Path("/data/jobs") / job_id, WRITE)
    allow(home, WRITE)
    return args


def prepare_runtime_paths(data_root, job_id, arguments):
    # Algorithms creates this path even with tracking disabled. Pre-create it
    # on the pod's emptyDir without granting the source process write access.
    (data_root / "mlflow" / "mlruns").mkdir(parents=True, exist_ok=True)
    job = data_root / "jobs" / job_id
    config_index = arguments.index("--config") + 1
    config = Path(arguments[config_index])
    if config == job / "config.resolved.yaml":
        # Algorithms treats an existing output config as a previous attempt.
        # Keep its frozen input beside the outputs so relative paths still work.
        arguments[config_index] = str(config.rename(job / ".source-input.yaml"))
    return job


def main():
    digest, job_id, *args = sys.argv[1:]
    marker = Path("/data/.opeva")
    with tempfile.TemporaryDirectory(prefix="algorithms-source-") as working:
        root = Path(working)
        extract_snapshot(marker / "source.zip", digest, root)
        # Resource files provided by the image remain usable, but source-owned
        # modules resolve exclusively from the immutable snapshot.
        for name in ("configs", "contracts"):
            (root / name).symlink_to(Path("/app") / name, target_is_directory=True)
        root.chmod(0o755)
        for item in root.rglob("*"):
            if not item.is_symlink():
                item.chmod(0o755 if item.is_dir() else 0o644)
        job = prepare_runtime_paths(marker.parent, job_id, args)
        for item in (job, *job.rglob("*")):
            if item.is_symlink():
                raise ValueError("Unexpected link in staged job inputs")
            os.chown(item, 65534, 65534)
        home = Path(tempfile.mkdtemp(prefix="source-home-"))
        os.chown(home, 65534, 65534)
        env = {key: os.environ[key] for key in (
            "PATH", "LD_LIBRARY_PATH", "CUDA_VISIBLE_DEVICES", "NVIDIA_VISIBLE_DEVICES", "CUDA_HOME"
        ) if key in os.environ}
        env.update(HOME=str(home), TMPDIR=str(home), OPEVA_BASE_DIR="/data", PYTHONUNBUFFERED="1")
        # Python isolated mode ignores environment-injected import paths.
        start_code = ("import runpy,sys;sys.dont_write_bytecode=True;"
                      "sys.path.insert(0,sys.argv[1]);sys.argv=sys.argv[2:];"
                      "print('OPEVA_SOURCE_ENTERED',flush=True);"
                      "runpy.run_path(sys.argv[0],run_name='__main__')")
        tools = Path(tempfile.mkdtemp(prefix="source-tools-"))
        shutil.copytree(marker / "tools", tools, dirs_exist_ok=True)
        argv = command(root, job_id, args, home, tools)
        argv += ["--", sys.executable, "-I", "-c", start_code, str(root), str(root / "run_experiment.py"), *args]
        with subprocess.Popen(argv, cwd=root, env=env, stdin=subprocess.DEVNULL, stdout=subprocess.PIPE) as child:
            if child.stdout.readline() != b"OPEVA_SOURCE_ENTERED\n":
                raise RuntimeError("Source isolation failed before Algorithms started")
            (marker / "source.verified").write_text(digest)
            (marker / "algorithm.started").touch()
            shutil.copyfileobj(child.stdout, sys.stdout.buffer)
            return child.wait()


if __name__ == "__main__":
    raise SystemExit(main())
