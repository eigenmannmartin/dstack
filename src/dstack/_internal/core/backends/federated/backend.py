from uuid import UUID

from dstack._internal.core.backends.base.backend import Backend
from dstack._internal.core.backends.federated.compute import FederatedCompute
from dstack._internal.core.models.backends.base import BackendType


class FederatedBackend(Backend):
    TYPE = BackendType.FEDERATED
    COMPUTE_CLASS = FederatedCompute

    def __init__(self, project_id: UUID):
        self._compute = FederatedCompute(project_id)

    def compute(self) -> FederatedCompute:
        return self._compute
