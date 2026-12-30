"""
The way in for sites, see `contributing/FEDERATION.md`: a path on the port of the API, or on a port
of its own. To anyone without a valid token, it looks as if nothing was there.
"""

import logging
from http import HTTPStatus
from typing import Any, Optional
from uuid import UUID

from starlette.routing import WebSocketRoute
from starlette.websockets import WebSocket
from websockets.asyncio.server import Server, ServerConnection, serve
from websockets.http11 import Request, Response

from dstack._internal.core.backends.federated.link import MAX_MESSAGE_SIZE
from dstack._internal.server import settings
from dstack._internal.server.services.federation.hub import is_authorized, serve_site
from dstack._internal.utils.logging import get_logger

logger = get_logger(__name__)
# Else the library logs all requests of strangers, and at the debug level the token
logging.getLogger("websockets.server").setLevel(logging.WARNING)


async def connect_site(websocket: WebSocket) -> None:
    """On the port of the API. Without a valid token, the answer is that of an unknown path."""
    project_id = websocket.path_params["project_id"]
    token = websocket.headers.get("Authorization", "").removeprefix("Bearer ")
    if not await _authorize(project_id, token, websocket.client):
        await websocket.close()
        return
    await websocket.accept()
    await serve_site(websocket, project_id, token)


# Not a FastAPI route, for which the app's dependencies would run: they are for HTTP requests
route = WebSocketRoute("/api/federation/projects/{project_id:uuid}/connect", connect_site)


def listen() -> Server:
    """On a port of its own. Without a valid token, there is no answer to anything."""
    return serve(
        _serve_connection,
        settings.SERVER_HOST,
        settings.FEDERATION_PORT,
        process_request=_check_request,
        create_connection=_Connection,
        max_size=MAX_MESSAGE_SIZE,
        write_limit=2**30,  # Else pings to a frozen site wait, and do not time out
    )


class _Connection(ServerConnection):
    site: Optional[tuple[UUID, str]] = None
    """The project ID and the token, once they are known to be valid."""
    receive_text, send_text = ServerConnection.recv, ServerConnection.send

    def send_data(self) -> None:
        if self.site is not None:
            super().send_data()
        elif self.protocol.data_to_send():  # A rejection, or an error about what is not HTTP
            self.transport.abort()


async def _check_request(connection: ServerConnection, request: Request) -> Optional[Response]:
    assert isinstance(connection, _Connection)
    match = route.path_regex.match(request.path)
    if match is not None:
        project_id = UUID(match["project_id"])
        token = "".join(request.headers.get_all("Authorization")).removeprefix("Bearer ")
        if await _authorize(project_id, token, connection.remote_address):
            connection.site = project_id, token
            return None
    return connection.respond(HTTPStatus.FORBIDDEN, "")  # Not sent, see `send_data()`


async def _serve_connection(connection: ServerConnection) -> None:
    assert isinstance(connection, _Connection) and connection.site is not None
    await serve_site(connection, *connection.site)


async def _authorize(project_id: UUID, token: str, client: Any) -> bool:
    if not await is_authorized(project_id, token):
        logger.warning("Rejected a site of project %s from %s", project_id, client)
        return False
    logger.info("The site of project %s connects from %s", project_id, client)
    return True
