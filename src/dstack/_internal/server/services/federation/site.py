"""The site's end of the connection to its hub, see `contributing/FEDERATION.md`."""

import asyncio
import base64
import hmac
import logging
import re
from contextlib import suppress
from functools import partial
from typing import Any, Union
from urllib.parse import urlsplit

from cryptography.fernet import Fernet
from websockets.asyncio.client import ClientConnection, connect
from websockets.exceptions import ConnectionClosed

from dstack._internal.core.backends.base.compute import Compute
from dstack._internal.core.backends.federated.link import (
    MAX_MESSAGE_SIZE,
    AnyCall,
    GetOffers,
    Request,
    Response,
    RunJob,
    SiteInstance,
    dump_message,
)
from dstack._internal.core.errors import BackendError, ComputeError, SkipOffer
from dstack._internal.core.models.backends.base import BackendType
from dstack._internal.core.models.common import validate_json_extra_ignore
from dstack._internal.core.models.runs import JobProvisioningData
from dstack._internal.server import settings
from dstack._internal.server.db import get_session_ctx
from dstack._internal.server.models import ProjectModel
from dstack._internal.server.services.backends.cache import lease_project_backend_by_type
from dstack._internal.server.services.projects import get_project_model_by_name
from dstack._internal.utils.common import run_async
from dstack._internal.utils.docker import validate_image_name
from dstack._internal.utils.logging import get_logger
from dstack._internal.utils.tls import get_default_ssl_context

logger = get_logger(__name__)
# At the debug level, the library logs the token
logging.getLogger("websockets.client").setLevel(logging.INFO)

RECONNECT_DELAY = 5


async def run_site() -> None:
    """Keeps this server connected to its hub, if it is configured as a site."""
    hub_url = settings.FEDERATION_HUB_URL
    if hub_url is None:
        return
    is_tls = hub_url.startswith("wss://")
    if not is_tls and urlsplit(hub_url).hostname not in ("localhost", "127.0.0.1"):
        logger.error("Not connecting to the hub: the URL has to start with wss://")
        return
    answers: set[asyncio.Task] = set()  # Keeps them from being garbage-collected
    while True:
        try:
            async with _Connect(
                hub_url,
                additional_headers={"Authorization": f"Bearer {settings.FEDERATION_SITE_TOKEN}"},
                ssl=get_default_ssl_context() if is_tls else None,
                proxy=True if is_tls else None,  # Without TLS, a proxy would see the token
                max_size=MAX_MESSAGE_SIZE,
                # Else pings wait for a hub that has stopped reading, and do not time out
                write_limit=2**30,
            ) as connection:
                logger.info("Connected to the hub")
                async for message in connection:
                    answer = asyncio.create_task(_answer(connection, message))
                    answers.add(answer)
                    answer.add_done_callback(answers.discard)
        except Exception as e:
            logger.warning("Not connected to the hub: %s: %s", type(e).__name__, e)
        await asyncio.sleep(RECONNECT_DELAY)


class _Connect(connect):
    def process_redirect(self, exc: Exception) -> Exception:
        return exc  # Else the hub could make the site connect to any address


async def _answer(connection: ClientConnection, message: Union[str, bytes]) -> None:
    request = validate_json_extra_ignore(Request, message)
    try:
        answer = dump_message(Response(id=request.id, result=await _handle(request.call)))
    except BackendError as e:
        skip_offer = isinstance(e, SkipOffer)
        answer = dump_message(Response(id=request.id, error=str(e)[:500], skip_offer=skip_offer))
    except Exception:
        logger.exception("Failed to answer the hub")
        error = "Unexpected error, see the log of the site"
        answer = dump_message(Response(id=request.id, error=error))
    with suppress(ConnectionClosed):
        await connection.send(answer)


async def _handle(call: AnyCall) -> Any:
    async with get_session_ctx() as session:
        project = await get_project_model_by_name(session, settings.DEFAULT_PROJECT_NAME)
    if project is None:
        raise ComputeError("The site has no project `main`")
    async with lease_project_backend_by_type(project, BackendType.SLURM) as backend:
        if backend is None:
            raise ComputeError("The project `main` of the site has no `slurm` backend")
        compute = backend.compute()
        if isinstance(call, GetOffers):
            args = (call.requirements, call.full_offers, call.unallocated_resources)
            # The thread also reads the offers, for which `slurm` may connect to the login node
            return await run_async(lambda: list(compute.get_offers(*args)))
        if isinstance(call, RunJob):
            return await _run_job(project, compute, call)
        jpd = _decrypt(project, call.handle)
        await run_async(compute.terminate_instance, jpd.instance_id, jpd.region, jpd.backend_data)


async def _run_job(project: ProjectModel, compute: Compute, call: RunJob) -> SiteInstance:
    # Both get into the script that the cluster runs, outside of a container
    if re.fullmatch("[a-z][a-z0-9-]{1,40}", call.run.run_spec.run_name or "") is None:
        raise ComputeError("Invalid run name")
    validate_image_name(call.job.job_spec.image_name)
    jpd = await run_async(
        partial(
            compute.run_job,
            run=call.run,
            job=call.job,
            instance_offer=call.offer,
            project_name=project.name,
            project_ssh_public_key=project.ssh_public_key,
            project_ssh_private_key=project.ssh_private_key,
            volumes=[],
            placement_group=None,
            requirements=call.requirements,
            extra_authorized_keys=[],
        )
    )
    handle = _get_cipher(project).encrypt(jpd.model_dump_json().encode()).decode()
    return SiteInstance(
        handle=handle, instance_id=jpd.instance_id, instance_type=jpd.instance_type
    )


def _decrypt(project: ProjectModel, handle: str) -> JobProvisioningData:
    """Raises `InvalidToken` if the handle is not one that this site has made."""
    return validate_json_extra_ignore(JobProvisioningData, _get_cipher(project).decrypt(handle))


def _get_cipher(project: ProjectModel) -> Fernet:
    # With a key that only the site has, and still has after a restart
    key = hmac.digest(project.ssh_private_key.encode(), b"dstack federation", "sha256")
    return Fernet(base64.urlsafe_b64encode(key))
