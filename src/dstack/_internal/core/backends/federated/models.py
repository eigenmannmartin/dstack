from typing import Annotated, Literal

from pydantic import Field

from dstack._internal.core.models.common import CoreModel


class FederatedBackendConfig(CoreModel):
    type: Literal["federated"] = "federated"
    token_hash: Annotated[str, Field(pattern="^[0-9a-f]{64}$")]
    """The SHA-256 of the token that the site connects with. Not a secret: it lets no one connect."""
