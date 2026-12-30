"""The hub's end of the connections to its sites, see `contributing/FEDERATION.md`."""

import asyncio
import base64
import hashlib
from contextlib import suppress
from hmac import compare_digest
from itertools import count
from typing import Any, Protocol
from uuid import UUID

import httpx2
from sqlalchemy import select
from starlette.websockets import WebSocketDisconnect
from websockets.exceptions import ConnectionClosed

from dstack._internal.core.backends.federated.compute import FederatedInstanceBackendData
from dstack._internal.core.backends.federated.link import (
    AnyCall,
    Request,
    Response,
    RunnerRequest,
    RunnerResponse,
    call_site,
    dump_message,
    site_links,
)
from dstack._internal.core.backends.federated.models import FederatedBackendConfig
from dstack._internal.core.errors import ComputeError, ProvisioningError, SkipOffer
from dstack._internal.core.models.backends.base import BackendType
from dstack._internal.core.models.common import validate_json_extra_ignore
from dstack._internal.core.models.runs import JobProvisioningData
from dstack._internal.server.db import get_session_ctx
from dstack._internal.server.models import BackendModel, ProjectModel
from dstack._internal.server.services.ssh_connections.errors import PeerConnectionError

CLOSED = (WebSocketDisconnect, RuntimeError, ConnectionClosed)
"""What a closed connection raises: one of the first two on the port of the API, else the last."""
AUTHORIZATION_CHECK_INTERVAL = 60
SITE_CONNECT_TIMEOUT = 20
"""How long a site may take to connect to a job, on top of the runner's time to answer."""


async def is_authorized(project_id: UUID, token: str) -> bool:
    """Tells whether the token is that of the project's site."""
    async with get_session_ctx() as session:
        res = await session.execute(
            select(BackendModel.config)
            .join(BackendModel.project)
            .where(
                ProjectModel.id == project_id,
                ProjectModel.deleted == False,
                BackendModel.type == BackendType.FEDERATED,
            )
        )
        config_json = res.scalar()
    if config_json is None or not token:
        return False
    config = validate_json_extra_ignore(FederatedBackendConfig, config_json)
    return compare_digest(config.token_hash, hashlib.sha256(token.encode()).hexdigest())


class Connection(Protocol):
    """Starlette's on the port of the API, that of `websockets` on a port of its own."""

    async def receive_text(self) -> Any: ...
    async def send_text(self, data: str, /) -> None: ...
    async def close(self) -> None: ...


async def serve_site(websocket: Connection, project_id: UUID, token: str) -> None:
    """Runs until the site disconnects, connects anew, or is no longer authorized."""
    link = site_links[project_id] = HubLink(websocket)
    try:
        while site_links.get(project_id) is link and await is_authorized(project_id, token):
            with suppress(TimeoutError):
                async with asyncio.timeout(AUTHORIZATION_CHECK_INTERVAL):
                    await link.receive_answers()
        await websocket.close()
    except CLOSED:
        pass
    finally:
        link.cancel_calls()
        if site_links.get(project_id) is link:
            del site_links[project_id]


class HubLink:
    def __init__(self, websocket: Connection) -> None:
        self._websocket = websocket
        self._loop = asyncio.get_running_loop()
        self._ids = count()
        self._answers: dict[int, asyncio.Future[Response]] = {}

    async def receive_answers(self) -> None:
        while True:
            message = await self._websocket.receive_text()
            response = validate_json_extra_ignore(Response, message)
            answer = self._answers.get(response.id)
            # Missing or cancelled if the call has timed out in the meantime
            if answer is not None and not answer.done():
                answer.set_result(response)

    def cancel_calls(self) -> None:
        for answer in self._answers.values():
            answer.cancel()

    def call(self, call: AnyCall, timeout: float) -> Any:
        return asyncio.run_coroutine_threadsafe(self._call(call, timeout), self._loop).result()

    async def _call(self, call: AnyCall, timeout: float) -> Any:
        request = Request(id=next(self._ids), call=call)
        answer = self._answers[request.id] = self._loop.create_future()
        try:
            async with asyncio.timeout(timeout):
                await self._websocket.send_text(dump_message(request))
                response = await answer
        except (TimeoutError, asyncio.CancelledError, *CLOSED) as e:
            raise ComputeError(f"The site did not answer: {type(e).__name__}") from e
        finally:
            del self._answers[request.id]
        if response.error is not None:
            error_types = {"SkipOffer": SkipOffer, "ProvisioningError": ProvisioningError}
            raise error_types.get(response.error_type or "", ComputeError)(response.error)
        return response.result


class SiteTransport(httpx2.BaseTransport):
    """Has the site of a job make the requests of a `RunnerClient`."""

    def __init__(self, job_provisioning_data: JobProvisioningData) -> None:
        self._instance = FederatedInstanceBackendData.load(job_provisioning_data.backend_data)

    def handle_request(self, request: httpx2.Request) -> httpx2.Response:
        timeout = request.extensions["timeout"]["read"]
        call = RunnerRequest(
            handle=self._instance.handle,
            http_method=request.method,
            path=request.url.raw_path.decode(),
            content_type=request.headers.get("Content-Type"),
            body=base64.b64encode(request.read()),
            timeout=timeout,
        )
        try:
            response = call_site(
                self._instance.project_id, call, RunnerResponse, timeout + SITE_CONNECT_TIMEOUT
            )
        except ComputeError as e:
            raise PeerConnectionError(f"the request did not get through: {e}") from e
        return httpx2.Response(response.status, content=response.body)
