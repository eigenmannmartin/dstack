"""What a hub and the site of a project say to each other, see `contributing/FEDERATION.md`."""

from typing import Annotated, Any, Literal, Optional, Protocol, TypeVar, Union
from uuid import UUID

from pydantic import Base64Bytes, Field, ValidationError

from dstack._internal.core.errors import ComputeError
from dstack._internal.core.models.common import CoreModel, validate_extra_ignore
from dstack._internal.core.models.instances import InstanceOfferWithAvailability, InstanceType
from dstack._internal.core.models.runs import Job, Requirements, Run

T = TypeVar("T")

MAX_MESSAGE_SIZE = 16 * 1024 * 1024
"""In bytes. The default limit of uvicorn, which closes the connection on a larger message."""


class GetOffers(CoreModel):
    """Answered with a list of `InstanceOfferWithAvailability`."""

    method: Literal["get_offers"] = "get_offers"
    requirements: Requirements
    full_offers: bool
    unallocated_resources: bool


class RunJob(CoreModel):
    """Answered with `SiteInstance`."""

    method: Literal["run_job"] = "run_job"
    run: Run
    job: Job
    offer: InstanceOfferWithAvailability
    requirements: Requirements


class SiteInstance(CoreModel):
    handle: str
    """What the site has to know about the instance, encrypted by the site."""
    instance_id: str
    instance_type: InstanceType
    is_ready: bool
    """Whether the site knows the address of the job."""


class UpdateProvisioningData(CoreModel):
    """Answered with `SiteInstance`."""

    method: Literal["update_provisioning_data"] = "update_provisioning_data"
    handle: str


class TerminateInstance(CoreModel):
    method: Literal["terminate_instance"] = "terminate_instance"
    handle: str


class RunnerRequest(CoreModel):
    """An HTTP request to the runner of an instance. Answered with `RunnerResponse`."""

    method: Literal["runner_request"] = "runner_request"
    handle: str
    http_method: str
    path: str
    content_type: Optional[str]
    body: Base64Bytes
    timeout: float


class RunnerResponse(CoreModel):
    status: int
    body: str


AnyCall = Union[GetOffers, RunJob, UpdateProvisioningData, TerminateInstance, RunnerRequest]


class Request(CoreModel):
    id: int
    call: Annotated[AnyCall, Field(discriminator="method")]


class Response(CoreModel):
    id: int
    result: Any = None
    error: Optional[str] = None
    error_type: Optional[str] = None
    """The name of its class, since the server handles some errors of backends differently."""


def dump_message(message: Union[Request, Response]) -> str:
    message_json = message.model_dump_json()
    if len(message_json.encode()) > MAX_MESSAGE_SIZE:
        raise ComputeError("Too much data for one message between the hub and the site")
    return message_json


class SiteLink(Protocol):
    def call(self, call: AnyCall, timeout: float) -> Any: ...


site_links: dict[UUID, SiteLink] = {}
"""The connected sites, by the ID of the project that they are for."""


def call_site(project_id: UUID, call: AnyCall, result_type: type[T], timeout: float) -> T:
    """Blocks, so not for the event loop. Raises `ComputeError` if there is no valid answer."""
    link = site_links.get(project_id)
    if link is None:
        raise ComputeError("The site is not connected")
    try:
        return validate_extra_ignore(result_type, link.call(call, timeout))
    except ValidationError as e:
        raise ComputeError("Unexpected answer of the site") from e
