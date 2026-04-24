from typing import Any, Dict, List, Union, Optional
from oea.core.interfaces.secret import AbstractSecretsManager

class DummySecretsManager(AbstractSecretsManager):
    def _create_default_client(self) -> Any:
        return "dummy_client"

    def __init__(self, config: Dict[str, Any] = {}, platform_utils: Optional[Any] = None) -> None:
        self._secrets = {}
        self._metadata = {}
        self._versions = {}
        super().__init__(config, platform_utils)

    def create_secret(self, name: str, value: Union[str, bytes], metadata: Optional[Dict[str, Any]] = None, overwrite: bool = False) -> None:
        if name in self._secrets and not overwrite:
            raise ValueError("Secret already exists")
        self._secrets[name] = value
        self._metadata[name] = metadata or {}
        self._versions[name] = {"v1": value}

    def get_secret(self, name: str, version: Optional[str] = None) -> Union[str, bytes]:
        if version:
            return self._versions[name][version]
        return self._secrets[name]

    def update_secret(self, name: str, value: Union[str, bytes], metadata: Optional[Dict[str, Any]] = None) -> None:
        self._secrets[name] = value
        self._metadata[name] = metadata or {}
        v = f"v{len(self._versions[name]) + 1}"
        self._versions[name][v] = value

    def delete_secret(self, name: str, force: bool = False) -> None:
        del self._secrets[name]
        del self._metadata[name]
        del self._versions[name]

    def list_secrets(self, prefix: Optional[str] = None) -> List[str]:
        return [k for k in self._secrets if not prefix or k.startswith(prefix)]

    def secret_exists(self, name: str) -> bool:
        return name in self._secrets

    def get_secret_metadata(self, name: str) -> Dict[str, Any]:
        return self._metadata[name]

    def rotate_secret(self, name: str, new_value: Union[str, bytes]) -> None:
        self.update_secret(name, new_value)

    def get_secret_versions(self, name: str) -> List[str]:
        return list(self._versions[name].keys())

    def get_secret_version(self, name: str, version: str) -> Union[str, bytes]:
        return self._versions[name][version]

    def delete_secret_version(self, name: str, version: str) -> None:
        del self._versions[name][version]

    def enable_secret_version(self, name: str, version: str) -> None:
        self._metadata[name]["enabled"] = version

    def disable_secret_version(self, name: str, version: str) -> None:
        self._metadata[name]["disabled"] = version
