import asyncio
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
import threading

import pytest

from worker_agent.union.auth import DEVICE_REFRESH_ACTIVE, SharedDeviceCredentials


@dataclass(frozen=True)
class Credentials:
    id: str
    refresh_token: str | None


class Authenticator:
    def __init__(self, credentials, renew):
        self._creds = credentials
        self._creds_id = credentials.id if credentials else None
        self._disable_keyring = False
        self._renew = renew

    def get_credentials(self):
        return self._creds

    def _set_credentials(self, credentials):
        self._creds = credentials

    async def _do_refresh_credentials(self):
        assert DEVICE_REFRESH_ACTIVE.get()
        return await self._renew(self._creds)


@pytest.mark.parametrize("old", [None, Credentials("previous", "refresh")])
def test_concurrent_sdk_clients_share_one_device_renewal_across_threads(old):
    shared = SharedDeviceCredentials()
    entered, follower_waiting, release = (threading.Event() for _ in range(3))
    new = Credentials("current", "rotated")
    persisted = []

    async def renew(previous):
        assert previous == old
        entered.set()
        assert await asyncio.to_thread(release.wait, 4)
        return new

    async def unneeded(_):
        pytest.fail("A concurrent authenticator opened a second flow")

    def store(credentials, *, disable):
        assert not disable
        persisted.append(credentials)

    leader = Authenticator(old, renew)
    follower = Authenticator(old, unneeded)
    creds_id = old.id if old else None

    async def await_follower():
        task = asyncio.create_task(shared.refresh(follower, creds_id, store))
        await asyncio.sleep(0)
        follower_waiting.set()
        await task

    with ThreadPoolExecutor(max_workers=2) as threads:
        first = threads.submit(asyncio.run, shared.refresh(leader, creds_id, store))
        try:
            assert entered.wait(4)
            second = threads.submit(asyncio.run, await_follower())
            assert follower_waiting.wait(4)
        finally:
            release.set()
        first.result(timeout=4)
        second.result(timeout=4)

    assert leader.get_credentials() == follower.get_credentials() == new
    assert persisted == [new]
    stale = Authenticator(old, unneeded)
    asyncio.run(shared.refresh(stale, creds_id, store))
    assert stale.get_credentials() == new
    assert persisted == [new]


def test_failed_device_attempt_leaves_the_previous_refresh_token_available():
    shared = SharedDeviceCredentials()
    saved = Credentials("previous", "refresh")
    renewed = Credentials("current", "rotated")
    persisted = [saved]

    async def timeout(previous):
        assert previous == saved
        raise TimeoutError("identity provider unreachable")

    async def retry(previous):
        assert previous == saved
        return renewed

    def store(credentials, *, disable):
        persisted.append(credentials)

    with pytest.raises(TimeoutError):
        asyncio.run(shared.refresh(Authenticator(saved, timeout), saved.id, store))
    assert persisted == [saved]
    asyncio.run(shared.refresh(Authenticator(None, retry), saved.id, store))
    assert persisted == [saved, renewed]
