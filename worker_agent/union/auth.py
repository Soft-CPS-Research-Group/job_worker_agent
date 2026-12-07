"""Share Flyte Device Flow renewal across the worker's SDK clients."""

import asyncio
from concurrent.futures import Future
from contextvars import ContextVar
import logging
import threading


_LOGGER = logging.getLogger(__name__)
DEVICE_REFRESH_ACTIVE: ContextVar[bool] = ContextVar("union_device_refresh_active", default=False)


class SharedDeviceCredentials:
    """Keep one credential generation and one refresh per Union endpoint."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._credentials = None
        self._pending: Future | None = None

    async def refresh(self, authenticator, creds_id, store) -> None:
        previous = authenticator.get_credentials()
        with self._lock:
            if self._credentials is None:
                self._credentials = previous
            current = self._credentials
            pending = self._pending
            if pending is None and current is not None and (
                (creds_id is None and previous is None) or (creds_id and current.id != creds_id)
            ):
                self._adopt(authenticator, current)
                return
            leader = pending is None
            if leader:
                pending = self._pending = Future()

        if not leader:
            credentials = await asyncio.shield(asyncio.wrap_future(pending))
            self._adopt(authenticator, credentials)
            return

        try:
            if current is not None:
                self._adopt(authenticator, current)
            scope = DEVICE_REFRESH_ACTIVE.set(True)
            try:
                credentials = await authenticator._do_refresh_credentials()
            finally:
                DEVICE_REFRESH_ACTIVE.reset(scope)
            store(credentials, disable=authenticator._disable_keyring)
        except BaseException as exc:
            # Flyte's default implementation deletes the keyring on any
            # refresh failure, including a network error or expired sign-in.
            with self._lock:
                self._pending = None
                pending.set_exception(
                    RuntimeError("Union credential renewal was interrupted")
                    if isinstance(exc, asyncio.CancelledError)
                    else exc
                )
            raise

        self._adopt(authenticator, credentials)
        _LOGGER.info("Union credentials renewed (refresh token present: %s)", bool(credentials.refresh_token))
        with self._lock:
            self._credentials = credentials
            self._pending = None
            pending.set_result(credentials)

    @staticmethod
    def _adopt(authenticator, credentials) -> None:
        # Match Flyte 2.5.8's successful refresh so its next RPC knows the
        # credential generation. Do not retain an SDK client across event loops.
        authenticator._set_credentials(credentials)
        authenticator._creds_id = credentials.id
