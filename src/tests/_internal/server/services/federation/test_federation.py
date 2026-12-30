import asyncio
import hashlib
import logging
from collections.abc import AsyncIterator, Callable, Iterator
from contextlib import nullcontext
from typing import Any, Optional
from unittest.mock import AsyncMock, Mock, patch
from uuid import UUID, uuid4

import pytest
import pytest_asyncio
import uvicorn
from sqlalchemy.ext.asyncio import AsyncSession
from websockets.asyncio.client import connect
from websockets.exceptions import InvalidStatus

from dstack._internal.core.backends.federated import compute as federated_compute
from dstack._internal.core.backends.federated import link
from dstack._internal.core.backends.federated.compute import FederatedCompute
from dstack._internal.core.backends.federated.link import site_links
from dstack._internal.core.errors import ComputeError, SkipOffer
from dstack._internal.core.models.backends.base import BackendType
from dstack._internal.core.models.instances import InstanceOfferWithAvailability
from dstack._internal.core.models.resources import ResourcesSpec
from dstack._internal.core.models.runs import Requirements
from dstack._internal.server import settings
from dstack._internal.server.main import app
from dstack._internal.server.services.federation import hub, site
from dstack._internal.server.testing.common import (
    create_backend,
    create_project,
    create_user,
    get_instance_offer_with_availability,
)
from dstack._internal.utils.common import run_async

TOKEN = "the-token-of-the-site"
REQUIREMENTS = Requirements(resources=ResourcesSpec())

pytestmark = [pytest.mark.asyncio, pytest.mark.usefixtures("test_db")]


@pytest_asyncio.fixture(scope="module", loop_scope="session")
async def port() -> AsyncIterator[int]:
    """
    The port of a real server, which is both the hub and the site. What a client gets to see of a
    rejected connection is up to that server. Started once, since it takes a while.
    """
    config = uvicorn.Config(app, host="127.0.0.1", port=0, lifespan="off", log_config=None)
    server = uvicorn.Server(config)
    with patch.object(server, "capture_signals", nullcontext):
        serving = asyncio.create_task(server.serve())
        await _until(lambda: server.started)
    yield server.servers[0].sockets[0].getsockname()[1]
    server.should_exit = True
    await serving


@pytest_asyncio.fixture
async def project_id(session: AsyncSession) -> AsyncIterator[UUID]:
    """The project of the hub. Also creates the one of the site."""
    owner = await create_user(session=session)
    project = await create_project(session=session, owner=owner, name="hub-project")
    await create_backend(
        session=session,
        project_id=project.id,
        backend_type=BackendType.FEDERATED,
        config=_get_config(TOKEN),
        auth={},
    )
    await create_project(
        session=session,
        owner=owner,
        name=settings.DEFAULT_PROJECT_NAME,
        ssh_public_key="public key of the site",
        ssh_private_key="private key of the site",
    )
    yield project.id
    # Else the server could still use the database, and get in the way of the next test
    await _until(lambda: project.id not in site_links)


@pytest_asyncio.fixture
async def compute(
    project_id: UUID,
    port: int,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> AsyncIterator[FederatedCompute]:
    """The compute of the hub's project, with the site connected."""
    hub_url = f"ws://127.0.0.1:{port}{_get_path(project_id)}"
    monkeypatch.setattr(settings, "FEDERATION_HUB_URL", hub_url)
    monkeypatch.setattr(settings, "FEDERATION_SITE_TOKEN", TOKEN)
    caplog.set_level(logging.DEBUG, logger="websockets")
    running_site = asyncio.create_task(site.run_site())
    await _until(lambda: project_id in site_links)
    assert TOKEN not in caplog.text
    yield FederatedCompute(project_id)
    running_site.cancel()


@pytest.fixture
def slurm() -> Iterator[Mock]:
    """The compute of the site's `slurm` backend."""
    slurm = Mock()
    slurm.get_offers.return_value = [
        get_instance_offer_with_availability(backend=BackendType.SLURM, region="cluster1")
    ]
    lease = Mock(return_value=nullcontext(Mock(compute=lambda: slurm)))
    with patch.object(site, "lease_project_backend_by_type", lease):
        yield slurm


class TestConnectSite:
    @pytest.mark.parametrize("token", [None, "wrong"])
    async def test_answers_like_an_unknown_path_without_valid_token(
        self, project_id: UUID, port: int, token: Optional[str]
    ):
        answer = await _get_rejection(port, "/api/no/such/path", TOKEN)
        assert answer.startswith(b"HTTP/1.1 403 ")
        assert await _get_rejection(port, _get_path(project_id), token) == answer
        assert await _get_rejection(port, _get_path(uuid4()), TOKEN) == answer

    async def test_disconnects_site_once_its_token_is_not_valid(self, project_id: UUID, port: int):
        with (
            patch.object(hub, "AUTHORIZATION_CHECK_INTERVAL", 0.01),
            patch.object(hub, "is_authorized", AsyncMock(side_effect=[True, True, False])),
        ):
            async with _connect(port, _get_path(project_id), TOKEN) as connection:
                await asyncio.wait_for(connection.wait_closed(), timeout=5)

    async def test_new_connection_replaces_previous_one(self, project_id: UUID, port: int):
        with patch.object(hub, "AUTHORIZATION_CHECK_INTERVAL", 0.01):
            async with _connect(port, _get_path(project_id), TOKEN) as previous:
                await _until(lambda: project_id in site_links)
                async with _connect(port, _get_path(project_id), TOKEN):
                    await asyncio.wait_for(previous.wait_closed(), timeout=5)
                    assert project_id in site_links


class TestErrors:
    @pytest.mark.parametrize("error_type", [ComputeError, SkipOffer])
    async def test_hub_gets_errors_of_backend(
        self, compute: FederatedCompute, slurm: Mock, error_type: type[ComputeError]
    ):
        slurm.get_offers.side_effect = error_type("no nodes")
        with pytest.raises(ComputeError, match="^no nodes$") as e:
            await _get_offers(compute)
        assert type(e.value) is error_type

    async def test_hub_gets_no_other_errors(self, compute: FederatedCompute, slurm: Mock):
        slurm.get_offers.side_effect = ValueError("the password is 1234")
        with pytest.raises(ComputeError, match="^Unexpected error, see the log of the site$"):
            await _get_offers(compute)

    @pytest.mark.parametrize("size", [300, 3000])  # Too small for the request, for the answer
    async def test_too_large_message_does_not_break_the_link(
        self, compute: FederatedCompute, slurm: Mock, size: int
    ):
        slurm.get_offers.return_value *= 10
        with patch.object(link, "MAX_MESSAGE_SIZE", size):
            with pytest.raises(ComputeError, match="Too much data"):
                await _get_offers(compute)
        assert len(await _get_offers(compute)) == 10

    async def test_late_answer_does_not_break_the_link(
        self, compute: FederatedCompute, slurm: Mock
    ):
        with patch.object(federated_compute, "OFFERS_TIMEOUT", -1):
            with pytest.raises(ComputeError, match="did not answer: TimeoutError"):
                await _get_offers(compute)
        assert len(await _get_offers(compute)) == 1
        assert slurm.get_offers.call_count == 2

    async def test_calls_do_not_wait_for_a_site_that_is_gone(self, project_id: UUID, port: int):
        compute = FederatedCompute(project_id)
        async with _connect(port, _get_path(project_id), TOKEN) as connection:
            await _until(lambda: project_id in site_links)
            call = asyncio.create_task(_get_offers(compute))
            await connection.recv()
        with pytest.raises(ComputeError, match="did not answer: CancelledError"):
            await asyncio.wait_for(call, timeout=5)
        with pytest.raises(ComputeError, match="not connected"):
            await _get_offers(compute)


class TestRunSite:
    async def test_does_not_send_token_in_clear(
        self, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
    ):
        monkeypatch.setattr(settings, "FEDERATION_HUB_URL", "ws://hub.example/connect")
        await asyncio.wait_for(site.run_site(), timeout=1)
        assert "the URL has to start with wss://" in caplog.text


async def _get_offers(compute: FederatedCompute) -> list[InstanceOfferWithAvailability]:
    return list(await run_async(compute.get_offers, REQUIREMENTS, False, False))


def _get_config(token: str) -> dict[str, Any]:
    return {"type": "federated", "token_hash": hashlib.sha256(token.encode()).hexdigest()}


def _get_path(project_id: UUID) -> str:
    return f"/api/federation/projects/{project_id}/connect"


def _connect(port: int, path: str, token: Optional[str]) -> connect:
    headers = {} if token is None else {"Authorization": f"Bearer {token}"}
    return connect(f"ws://127.0.0.1:{port}{path}", additional_headers=headers, proxy=None)


async def _get_rejection(port: int, path: str, token: Optional[str]) -> bytes:
    """Returns the whole answer, but for the date."""
    with pytest.raises(InvalidStatus) as e:
        async with _connect(port, path, token):
            pass
    del e.value.response.headers["Date"]
    return e.value.response.serialize()


async def _until(condition: Callable[[], bool]) -> None:
    async with asyncio.timeout(5):
        while not condition():
            await asyncio.sleep(0)
