"""The site's end of the connection to its hub, see `contributing/FEDERATION.md`."""

import asyncio
import logging
from contextlib import suppress
from typing import Any, Union
from urllib.parse import urlsplit

from websockets.asyncio.client import ClientConnection, connect
from websockets.exceptions import ConnectionClosed

from dstack._internal.core.backends.federated.link import (
    MAX_MESSAGE_SIZE,
    AnyCall,
    GetOffers,
    Request,
    Response,
    dump_message,
)
from dstack._internal.core.errors import BackendError, ComputeError, SkipOffer
from dstack._internal.core.models.backends.base import BackendType
from dstack._internal.core.models.common import validate_json_extra_ignore
from dstack._internal.server import settings
from dstack._internal.server.db import get_session_ctx
from dstack._internal.server.services.backends.cache import lease_project_backend_by_type
from dstack._internal.server.services.projects import get_project_model_by_name
from dstack._internal.utils.common import run_async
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
