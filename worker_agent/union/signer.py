"""Publish recovery metadata as the result of a native Flyte task."""

from datetime import timedelta
import json
import os
import time
from typing import NamedTuple

import flyte

from .runner import S3Store, _retry_store_operation


class SignedArtifact(NamedTuple):
    artifact: str


environment = flyte.TaskEnvironment(
    "opeva-artifact-recovery",
    image=flyte.Image.from_base(os.environ.get("UNION_RUNNER_IMAGE", "calof/job_worker_agent:union-latest")),
    resources=flyte.Resources(cpu="1", memory="1Gi"),
)


@environment.task(timeout=timedelta(minutes=10))
def sign_result(uri: str, ttl: int) -> SignedArtifact:
    signing_started = time.time()
    store = S3Store()
    artifact = _retry_store_operation("result metadata lookup", lambda: store.artifact(uri, ttl))
    artifact["expires_at"] = signing_started + ttl
    return SignedArtifact(json.dumps(artifact))
