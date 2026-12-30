from starlette.routing import WebSocketRoute
from starlette.websockets import WebSocket

from dstack._internal.server.services.federation.hub import is_authorized, serve_site
from dstack._internal.utils.logging import get_logger

logger = get_logger(__name__)


async def connect_site(websocket: WebSocket) -> None:
    """The only way in for sites. Without a valid token, the answer is that of an unknown path."""
    project_id = websocket.path_params["project_id"]
    token = websocket.headers.get("Authorization", "").removeprefix("Bearer ")
    if not await is_authorized(project_id, token):
        logger.warning("Rejected a site of project %s from %s", project_id, websocket.client)
        await websocket.close()
        return
    logger.info("The site of project %s connects from %s", project_id, websocket.client)
    await websocket.accept()
    await serve_site(websocket, project_id, token)


# Not a FastAPI route, for which the app's dependencies would run: they are for HTTP requests
route = WebSocketRoute("/api/federation/projects/{project_id:uuid}/connect", connect_site)
