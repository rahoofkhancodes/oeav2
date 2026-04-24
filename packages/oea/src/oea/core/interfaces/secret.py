from abc import ABC, abstractmethod
from typing import Any, Dict, Optional, Union, List
from oea.core.interfaces.utilities import AbstractPlatformUtils

class AbstractSecretsManager(ABC):
    """
    Abstract base class for cloud-agnostic secrets management.

    This interface defines methods for managing secrets across different cloud providers.
    It supports optional integration with platform-specific utilities for enhanced functionality.
    """

    def __init__(
        self,
        config: Optional[Dict[str, Any]],
        platform_utils: Optional[AbstractPlatformUtils] = None,
        prefer_platform_utils: bool = True) -> None:
        """
        Initialize the secrets manager with configuration and optional platform utilities.

        :param config: Configuration dictionary containing credentials, endpoints, etc.
        :param platform_utils: Optional platform-specific utilities for enhanced functionality.
        """
        self.config = config
        self.platform_utils = platform_utils
        self.use_platform_utils = bool(prefer_platform_utils and platform_utils)
        self._initialize_client()

    def _initialize_client(self) -> None:
        """
        Instantiate the underlying secrets manager client.
        """
        if self.platform_utils and hasattr(self.platform_utils, 'create_client'):
            self.client = self.platform_utils.create_client(self.config)
        else:
            self.client = self._create_default_client()

    @abstractmethod
    def _create_default_client(self) -> Any:
        """
        Create a default secrets manager client based on the provided configuration.
        """
        pass

    # ─── Core Secrets Management Operations ──────────────────────────────────────

    @abstractmethod
    def create_secret(
        self,
        name: str,
        value: Union[str, bytes],
        metadata: Optional[Dict[str, Any]] = None,
        overwrite: bool = False) -> None:
        """
        Create a new secret with the given name and value.

        :param name: Name of the secret.
        :param value: Secret value as a string or bytes.
        :param metadata: Optional metadata associated with the secret.
        :param overwrite: If True, overwrite the secret if it already exists.
        """
        pass

    @abstractmethod
    def get_secret(
        self,
        name: str,
        key_vault: Optional[str] = None,
        version: Optional[str] = None) -> Union[str, bytes]:
        """
        Retrieve the value of the specified secret.

        :param name: Name of the secret.
        :param version: Optional version identifier. If None, retrieves the latest version.
        :return: Secret value as a string or bytes.
        """
        pass

    @abstractmethod
    def update_secret(
        self,
        name: str,
        value: Union[str, bytes],
        metadata: Optional[Dict[str, Any]] = None) -> None:
        """
        Update the value and/or metadata of an existing secret.

        :param name: Name of the secret.
        :param value: New secret value as a string or bytes.
        :param metadata: Optional new metadata for the secret.
        """
        pass

    @abstractmethod
    def delete_secret(
        self,
        name: str,
        force: bool = False) -> None:
        """
        Delete the specified secret.

        :param name: Name of the secret.
        :param force: If True, force deletion without recovery options.
        """
        pass

    @abstractmethod
    def list_secrets(
        self,
        prefix: Optional[str] = None) -> List[str]:
        """
        List all secrets, optionally filtering by a prefix.

        :param prefix: Optional prefix to filter secrets.
        :return: List of secret names.
        """
        pass

    @abstractmethod
    def secret_exists(
        self,
        name: str) -> bool:
        """
        Check if a secret with the given name exists.

        :param name: Name of the secret.
        :return: True if the secret exists, False otherwise.
        """
        pass

    @abstractmethod
    def get_secret_metadata(
        self,
        name: str) -> Dict[str, Any]:
        """
        Retrieve metadata associated with the specified secret.

        :param name: Name of the secret.
        :return: Dictionary containing metadata.
        """
        pass

    @abstractmethod
    def rotate_secret(
        self,
        name: str,
        new_value: Union[str, bytes]) -> None:
        """
        Rotate the secret by updating it with a new value.

        :param name: Name of the secret.
        :param new_value: New secret value as a string or bytes.
        """
        pass

    @abstractmethod
    def get_secret_versions(
        self,
        name: str) -> List[str]:
        """
        Retrieve a list of version identifiers for the specified secret.

        :param name: Name of the secret.
        :return: List of version identifiers.
        """
        pass

    @abstractmethod
    def get_secret_version(
        self,
        name: str,
        version: str) -> Union[str, bytes]:
        """
        Retrieve a specific version of the secret.

        :param name: Name of the secret.
        :param version: Version identifier.
        :return: Secret value as a string or bytes.
        """
        pass

    @abstractmethod
    def delete_secret_version(
        self,
        name: str,
        version: str) -> None:
        """
        Delete a specific version of the secret.

        :param name: Name of the secret.
        :param version: Version identifier.
        """
        pass

    @abstractmethod
    def enable_secret_version(
        self,
        name: str,
        version: str) -> None:
        """
        Enable a specific version of the secret.

        :param name: Name of the secret.
        :param version: Version identifier.
        """
        pass

    @abstractmethod
    def disable_secret_version(
        self,
        name: str,
        version: str) -> None:
        """
        Disable a specific version of the secret.

        :param name: Name of the secret.
        :param version: Version identifier.
        """
        pass
