from collections.abc import Iterator
from typing import Optional
from uuid import UUID

from dstack._internal.core.backends.base.compute import Compute
from dstack._internal.core.backends.federated.link import (
    GetOffers,
    RunJob,
    SiteInstance,
    TerminateInstance,
    UpdateProvisioningData,
    call_site,
)
from dstack._internal.core.consts import DSTACK_RUNNER_SSH_PORT
from dstack._internal.core.errors import SkipOffer
from dstack._internal.core.models.backends.base import BackendType
from dstack._internal.core.models.common import CoreModel, validate_json_extra_ignore
from dstack._internal.core.models.instances import InstanceOfferWithAvailability
from dstack._internal.core.models.placement import PlacementGroup
from dstack._internal.core.models.runs import Job, JobProvisioningData, Requirements, Run
from dstack._internal.core.models.volumes import Volume

OFFERS_TIMEOUT = 20
RUN_JOB_TIMEOUT = 150  # `slurm` waits up to a minute for the job to start
INSTANCE_TIMEOUT = 60


class FederatedInstanceBackendData(CoreModel):
    project_id: UUID
    handle: str
    """`SiteInstance.handle`"""

    @classmethod
    def load(cls, raw: Optional[str]) -> "FederatedInstanceBackendData":
        assert raw is not None
        return validate_json_extra_ignore(cls, raw)


class FederatedCompute(Compute):
    """Leaves the work to the site that is connected for the project."""

    def __init__(self, project_id: UUID):
        super().__init__()
        self._project_id = project_id

    def get_offers(
        self, requirements: Requirements, full_offers: bool, unallocated_resources: bool
    ) -> Iterator[InstanceOfferWithAvailability]:
        call = GetOffers(
            requirements=requirements,
            full_offers=full_offers,
            unallocated_resources=unallocated_resources,
        )
        offers = call_site(
            self._project_id, call, list[InstanceOfferWithAvailability], OFFERS_TIMEOUT
        )
        return iter([o.model_copy(update={"backend": BackendType.FEDERATED}) for o in offers])

    def run_job(
        self,
        run: Run,
        job: Job,
        instance_offer: InstanceOfferWithAvailability,
        project_name: str,
        project_ssh_public_key: str,
        project_ssh_private_key: str,
        volumes: list[Volume],
        placement_group: Optional[PlacementGroup],
        requirements: Requirements,
        extra_authorized_keys: list[str],
    ) -> JobProvisioningData:
        configuration = run.run_spec.configuration
        if configuration.type != "task" or configuration.dstack:
            raise SkipOffer("Sites only run tasks, and only without `dstack: true`")
        if job.job_spec.registry_auth is not None:  # May be the hub's own, from its settings
            raise SkipOffer("Sites do not support private registries")
        call = RunJob(run=run, job=job, offer=instance_offer, requirements=requirements)
        instance = call_site(self._project_id, call, SiteInstance, RUN_JOB_TIMEOUT)
        provisioning_data = JobProvisioningData(
            backend=BackendType.FEDERATED,
            instance_type=instance.instance_type,
            instance_id=instance.instance_id,
            region=instance_offer.region,
            price=instance_offer.price,
            username="root",
            dockerized=False,
        )
        self._update(provisioning_data, instance)
        return provisioning_data

    def update_provisioning_data(
        self,
        provisioning_data: JobProvisioningData,
        project_ssh_public_key: str,
        project_ssh_private_key: str,
    ) -> None:
        data = FederatedInstanceBackendData.load(provisioning_data.backend_data)
        call = UpdateProvisioningData(handle=data.handle)
        instance = call_site(self._project_id, call, SiteInstance, INSTANCE_TIMEOUT)
        self._update(provisioning_data, instance)

    def terminate_instance(
        self, instance_id: str, region: str, backend_data: Optional[str] = None
    ) -> None:
        call = TerminateInstance(handle=FederatedInstanceBackendData.load(backend_data).handle)
        call_site(self._project_id, call, type(None), INSTANCE_TIMEOUT)

    def _update(self, provisioning_data: JobProvisioningData, instance: SiteInstance) -> None:
        provisioning_data.backend_data = FederatedInstanceBackendData(
            project_id=self._project_id, handle=instance.handle
        ).model_dump_json()
        provisioning_data.instance_type = instance.instance_type
        if instance.is_ready:
            # The server waits for an address. Only the site has it, and connects to it.
            provisioning_data.hostname = "site.invalid"
            provisioning_data.internal_ip = "127.0.0.1"  # Sites run single-node tasks only
            provisioning_data.ssh_port = DSTACK_RUNNER_SSH_PORT
