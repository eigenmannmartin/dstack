from dstack._internal.core.backends.base.configurator import (
    BackendRecord,
    Configurator,
    StoredBackendRecord,
)
from dstack._internal.core.backends.federated.backend import FederatedBackend
from dstack._internal.core.backends.federated.models import FederatedBackendConfig
from dstack._internal.core.models.backends.base import BackendType
from dstack._internal.core.models.common import validate_json_extra_ignore


class FederatedConfigurator(Configurator[FederatedBackendConfig, FederatedBackendConfig]):
    TYPE = BackendType.FEDERATED
    BACKEND_CLASS = FederatedBackend

    def validate_config(self, config: FederatedBackendConfig, default_creds_enabled: bool):
        pass

    def create_backend(self, project_name: str, config: FederatedBackendConfig) -> BackendRecord:
        return BackendRecord(config=config.model_dump_json(), auth="")

    def get_backend_config_with_creds(self, record: StoredBackendRecord) -> FederatedBackendConfig:
        return validate_json_extra_ignore(FederatedBackendConfig, record.config)

    get_backend_config_without_creds = get_backend_config_with_creds

    def get_backend(self, record: StoredBackendRecord) -> FederatedBackend:
        return FederatedBackend(record.project_id)
