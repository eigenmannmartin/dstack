import asyncio
import hashlib
import json
import logging
from collections.abc import AsyncIterator, Callable, Iterator, Mapping
from contextlib import nullcontext, suppress
from pathlib import Path
from typing import Any, Optional
from unittest.mock import AsyncMock, Mock, patch
from uuid import UUID, uuid4

import httpx2
import pytest
import pytest_asyncio
import uvicorn
from fastapi import FastAPI
from sqlalchemy.ext.asyncio import AsyncSession
from websockets.asyncio.client import connect
from websockets.client import ClientProtocol
from websockets.exceptions import InvalidStatus
from websockets.uri import parse_uri

from dstack._internal.core.backends.federated import compute as federated_compute
from dstack._internal.core.backends.federated import link
from dstack._internal.core.backends.federated.compute import FederatedCompute
from dstack._internal.core.backends.federated.link import site_links
from dstack._internal.core.consts import DSTACK_RUNNER_HTTP_PORT
from dstack._internal.core.errors import ComputeError, ProvisioningError, SkipOffer
from dstack._internal.core.models.backends.base import BackendType
from dstack._internal.core.models.common import RegistryAuth
from dstack._internal.core.models.configurations import (
    AnyRunConfiguration,
    DevEnvironmentConfiguration,
    TaskConfiguration,
)
from dstack._internal.core.models.instances import InstanceOfferWithAvailability
from dstack._internal.core.models.resources import ResourcesSpec
from dstack._internal.core.models.runs import (
    Job,
    JobProvisioningData,
    JobSpec,
    JobStatus,
    JobSubmission,
    Requirements,
    Run,
    RunStatus,
)
from dstack._internal.core.models.volumes import InstanceMountPoint
from dstack._internal.server import settings
from dstack._internal.server.app import register_routes
from dstack._internal.server.main import app
from dstack._internal.server.routers import federation
from dstack._internal.server.services.federation import hub, site
from dstack._internal.server.services.runner import ssh as runner_ssh
from dstack._internal.server.services.runner.client import LocalAddress, RunnerClient
from dstack._internal.server.testing.common import (
    create_backend,
    create_project,
    create_user,
    get_instance_offer_with_availability,
    get_job_provisioning_data,
    get_run_spec,
)
from dstack._internal.utils.common import get_current_datetime, run_async

TOKEN = "the-token-of-the-site"
REQUIREMENTS = Requirements(resources=ResourcesSpec())

pytestmark = [pytest.mark.asyncio, pytest.mark.usefixtures("test_db")]


@pytest_asyncio.fixture(scope="module", loop_scope="session", params=["shared", "own"])
async def port(request: pytest.FixtureRequest) -> AsyncIterator[int]:
    """
    The port of a real hub: that of the API, or one for sites only. What a client gets to see of a
    rejected connection is up to the server library. Started once, since it takes a while.
    """
    if request.param == "own":
        with patch.multiple(settings, SERVER_HOST="127.0.0.1", FEDERATION_PORT=0):
            async with federation.listen() as own_server:
                yield own_server.sockets[0].getsockname()[1]
        return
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
    slurm.run_job.return_value = get_job_provisioning_data(
        backend=BackendType.SLURM, hostname="10.0.0.1", ssh_port=10022
    )
    backends = [Mock(TYPE=BackendType.RUNPOD), Mock(TYPE=BackendType.SLURM, compute=lambda: slurm)]
    with patch.object(site, "lease_project_backends", Mock(return_value=nullcontext(backends))):
        yield slurm


@pytest.fixture
def pool() -> Iterator[Mock]:
    """The site's SSH connections to the jobs, with a runner at the other end."""

    def answer(request: httpx2.Request) -> httpx2.Response:
        assert request.url.path == "/api/healthcheck"
        return httpx2.Response(200, json={"service": "dstack-runner", "version": "1.2.3"})

    def make_transport(path: str) -> httpx2.MockTransport:
        assert path == f"/{DSTACK_RUNNER_HTTP_PORT}"
        return httpx2.MockTransport(answer)

    pool = Mock()
    connection = Mock(forwarded_path=lambda forward: Path(f"/{forward.port}"))
    pool.connection.return_value = nullcontext(connection)
    with (
        patch.object(runner_ssh, "get_ssh_connection_pool", return_value=pool),
        patch.object(site, "make_uds_transport", make_transport),
    ):
        yield pool


class TestConnectSite:
    @pytest.mark.parametrize("port", ["shared"], indirect=True)
    @pytest.mark.parametrize("token", [None, "wrong"])
    async def test_answers_like_an_unknown_path_without_valid_token(
        self, project_id: UUID, port: int, token: Optional[str]
    ):
        answer = await _get_rejection(port, "/api/no/such/path", TOKEN)
        assert answer.startswith(b"HTTP/1.1 403 ")
        assert await _get_rejection(port, _get_path(project_id), token) == answer
        assert await _get_rejection(port, _get_path(uuid4()), TOKEN) == answer

    @pytest.mark.parametrize("port", ["own"], indirect=True)
    async def test_own_port_answers_nothing_without_valid_token(self, project_id: UUID, port: int):
        path, headers = _get_path(project_id), {"Authorization": f"Bearer {TOKEN}"}
        assert (await _get_answer(port, path, headers)).startswith(b"HTTP/1.1 101 ")
        assert await _get_answer(port, path, {"Authorization": "Bearer wrong"}) == b""
        assert await _get_answer(port, path, {}) == b""
        assert await _get_answer(port, _get_path(uuid4()), headers) == b""
        assert await _get_answer(port, "/", headers) == b""
        assert await _send(port, b"GET / HTTP/1.1\r\n\r\n") == b""
        assert await _send(port, b"GET /" + b"a" * 10_000) == b""

    async def test_not_on_port_of_api_if_there_is_an_own_one(self):
        api = FastAPI()
        with patch.object(settings, "FEDERATION_PORT", 1234):
            register_routes(api)
        assert federation.route in app.router.routes
        assert federation.route not in api.router.routes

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


class TestRunJob:
    async def test_runs_job_at_site(self, compute: FederatedCompute, slurm: Mock, pool: Mock):
        (offer,) = await _get_offers(compute)
        (site_offer,) = slurm.get_offers.return_value
        assert offer == site_offer.model_copy(update={"backend": BackendType.FEDERATED})

        jpd = await _run_job(compute, offer)
        kwargs = slurm.run_job.call_args.kwargs
        assert kwargs["run"].run_spec.run_name == "hub-run"
        assert kwargs["instance_offer"] == site_offer
        assert kwargs["project_ssh_public_key"] == "public key of the site"
        assert "key of the hub" not in str(kwargs)
        assert "10.0.0.1" not in jpd.model_dump_json()

        assert await run_async(_get_runner_version, "key of the hub", jpd, None, None) == "1.2.3"
        (spec,) = pool.connection.call_args.args
        assert (spec.target.hostname, spec.target.port) == ("10.0.0.1", 10022)
        assert spec.identity.content == "private key of the site"

        await run_async(compute.terminate_instance, jpd.instance_id, jpd.region, jpd.backend_data)
        slurm.terminate_instance.assert_called_once()

    async def test_waits_until_job_has_address(
        self, compute: FederatedCompute, slurm: Mock, pool: Mock
    ):
        def update(jpd: JobProvisioningData, public_key: str, private_key: str) -> None:
            assert private_key == "private key of the site"
            jpd.hostname, jpd.instance_type.name = "10.0.0.2", "node-2"

        slurm.run_job.return_value.hostname = None
        jpd = await _run_job(compute, slurm.get_offers.return_value[0])
        await run_async(compute.update_provisioning_data, jpd, "", "key of the hub")
        assert jpd.hostname is None
        slurm.update_provisioning_data.side_effect = update
        await run_async(compute.update_provisioning_data, jpd, "", "key of the hub")
        assert (jpd.hostname, jpd.internal_ip) == ("site.invalid", "127.0.0.1")
        assert jpd.instance_type.name == "node-2"
        assert await run_async(_get_runner_version, "key of the hub", jpd, None, None) == "1.2.3"
        assert pool.connection.call_args.args[0].target.hostname == "10.0.0.2"

    async def test_drops_settings_that_reach_beyond_the_container(
        self, compute: FederatedCompute, slurm: Mock
    ):
        await _run_job(
            compute,
            slurm.get_offers.return_value[0],
            configuration=TaskConfiguration(commands=["true"], tags={"app": "of-the-site"}),
            privileged=True,
            volumes=[InstanceMountPoint(instance_path="/", path="/node")],
        )
        run, job = (slurm.run_job.call_args.kwargs[name] for name in ("run", "job"))
        assert (job.job_spec.privileged, job.job_spec.volumes) == (False, [])
        assert run.run_spec.configuration.tags is None
        assert job.job_submissions == []  # They have the hub's `provider_ref`

    @pytest.mark.parametrize(
        ("run_name", "image"),
        [("hub-run\n", "ubuntu"), ("hub-run", "ubuntu\nEOF\ntouch /tmp/pwned")],
    )
    async def test_refuses_what_would_get_out_of_the_script(
        self, compute: FederatedCompute, slurm: Mock, run_name: str, image: str
    ):
        (offer,) = await _get_offers(compute)
        with pytest.raises(ComputeError):
            await _run_job(compute, offer, run_name=run_name, image=image)
        slurm.run_job.assert_not_called()

    async def test_refuses_handles_that_the_site_has_not_made(
        self, compute: FederatedCompute, slurm: Mock
    ):
        jpd = await _run_job(compute, slurm.get_offers.return_value[0])
        handle = slurm.run_job.return_value.model_dump_json()
        backend_data = json.dumps({**json.loads(jpd.backend_data or ""), "handle": handle})
        with pytest.raises(ComputeError):
            await run_async(compute.terminate_instance, jpd.instance_id, jpd.region, backend_data)
        slurm.terminate_instance.assert_not_called()

    @pytest.mark.parametrize(
        "unsupported",
        [
            {"configuration": DevEnvironmentConfiguration(ide="vscode")},
            {"configuration": TaskConfiguration(commands=["true"], dstack=True)},
            {"registry_auth": RegistryAuth(username="hub", password="secret")},
        ],
    )
    async def test_does_not_send_unsupported_jobs(
        self, compute: FederatedCompute, slurm: Mock, unsupported: dict[str, Any]
    ):
        with pytest.raises(SkipOffer):
            await _run_job(compute, slurm.get_offers.return_value[0], **unsupported)


class TestErrors:
    @pytest.mark.parametrize("error_type", [ComputeError, ProvisioningError, SkipOffer])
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
        slurm.get_offers.return_value *= 3000  # More than 1 MiB, the default of `websockets`
        with patch.object(link, "MAX_MESSAGE_SIZE", size):
            with pytest.raises(ComputeError, match="Too much data"):
                await _get_offers(compute)
        assert len(await _get_offers(compute)) == 3000

    async def test_late_answer_does_not_break_the_link(
        self, compute: FederatedCompute, slurm: Mock
    ):
        with patch.object(federated_compute, "OFFERS_TIMEOUT", -1):
            with pytest.raises(ComputeError, match="did not answer: TimeoutError"):
                await _get_offers(compute)
        assert len(await _get_offers(compute)) == 1
        assert slurm.get_offers.call_count == 2

    async def test_calls_do_not_wait_for_a_site_that_is_gone(
        self, project_id: UUID, port: int, caplog: pytest.LogCaptureFixture
    ):
        compute = FederatedCompute(project_id)
        async with _connect(port, _get_path(project_id), TOKEN) as connection:
            await _until(lambda: project_id in site_links)
            call = asyncio.create_task(_get_offers(compute))
            await connection.recv()
        with pytest.raises(ComputeError, match="did not answer: CancelledError"):
            await asyncio.wait_for(call, timeout=5)
        with pytest.raises(ComputeError, match="not connected"):
            await _get_offers(compute)
        assert "Traceback" not in caplog.text


class TestRunSite:
    async def test_does_not_send_token_in_clear(
        self, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
    ):
        monkeypatch.setattr(settings, "FEDERATION_HUB_URL", "ws://hub.example/connect")
        await asyncio.wait_for(site.run_site(), timeout=1)
        assert "the URL has to start with wss://" in caplog.text


async def _get_offers(compute: FederatedCompute) -> list[InstanceOfferWithAvailability]:
    return list(await run_async(compute.get_offers, REQUIREMENTS, False, False))


async def _run_job(
    compute: FederatedCompute,
    offer: InstanceOfferWithAvailability,
    run_name: str = "hub-run",
    image: str = "ubuntu",
    configuration: AnyRunConfiguration = TaskConfiguration(commands=["true"]),
    **job_spec_fields: Any,
) -> JobProvisioningData:
    now = get_current_datetime()
    run = Run(
        id=uuid4(),
        project_name="hub-project",
        user="hub-user",
        submitted_at=now,
        last_processed_at=now,
        status=RunStatus.SUBMITTED,
        run_spec=get_run_spec(repo_id="repo", run_name=run_name, configuration=configuration),
        jobs=[],
    )
    job_spec = JobSpec(
        job_num=0,
        job_name="hub-run-0-0",
        commands=["true"],
        env={},
        image_name=image,
        requirements=REQUIREMENTS,
        **job_spec_fields,
    )
    status = JobStatus.SUBMITTED
    submission = JobSubmission(
        id=uuid4(), submission_num=0, submitted_at=now, last_processed_at=now, status=status
    )
    return await run_async(
        compute.run_job,
        run=run,
        job=Job(job_spec=job_spec, job_submissions=[submission]),
        instance_offer=offer,
        project_name="hub-project",
        project_ssh_public_key="public key of the hub",
        project_ssh_private_key="private key of the hub",
        volumes=[],
        placement_group=None,
        requirements=REQUIREMENTS,
        extra_authorized_keys=[],
    )


@runner_ssh.runner_ssh_tunnel
def _get_runner_version(addresses: Mapping[int, LocalAddress]) -> str:
    return RunnerClient.from_address(addresses[DSTACK_RUNNER_HTTP_PORT]).get_version_string()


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


async def _get_answer(port: int, path: str, headers: Mapping[str, str]) -> bytes:
    request = ClientProtocol(parse_uri(f"ws://hub{path}")).connect()
    request.headers.update(headers)
    return await _send(port, request.serialize())


async def _send(port: int, data: bytes) -> bytes:
    """Returns the beginning of the answer, or nothing if the server closes the connection."""
    reader, writer = await asyncio.open_connection("127.0.0.1", port)
    writer.write(data)
    answer = b""
    with suppress(ConnectionError):
        answer = await asyncio.wait_for(reader.read(100), timeout=5)
    writer.transport.abort()
    return answer


async def _until(condition: Callable[[], bool]) -> None:
    async with asyncio.timeout(5):
        while not condition():
            await asyncio.sleep(0)
