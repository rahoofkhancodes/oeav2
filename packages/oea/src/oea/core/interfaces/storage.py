from abc import ABC, abstractmethod
from typing import Any, Dict, Optional, Union, List
from oea.core.interfaces.utilities import AbstractPlatformUtils
from oea.core.interfaces.secret import AbstractSecretsManager

class AbstractCloudStorageIO(ABC):
    """
    Abstract base for cloud-agnostic storage and I/O operations.
    Optionally accepts a platform_utils instance to enrich behavior
    with platform-specific utilities (e.g., client wrappers, auth).
    Supports a protocol attribute to control URL generation (e.g., 's3', 'https').
    Includes generic filesystem methods (fs_*) for easy overriding.
    """

    def __init__(
        self,
        config: Optional[Dict[str, Any]],
        protocol: Optional[str] = None,
        key_vault_manager: Optional[AbstractSecretsManager] = None,
        platform_utils: Optional[AbstractPlatformUtils] = None,
        prefer_platform_utils: bool = False,
        ) -> None:
        """
        :param config: Generic storage configuration (credentials, endpoints, etc.)
        :param protocol: URI scheme or storage protocol to use in URL generation
        :param platform_utils: Optional utilities for platform-specific enhancements
        """
        self.config = config
        self.protocol = protocol
        self.key_vault_manager = key_vault_manager
        self.platform_utils = platform_utils
        self.use_platform_utils = bool(prefer_platform_utils and platform_utils)
        self._initialize_client()

    def _initialize_client(self) -> None:
        """
        Instantiate underlying storage client, optionally using platform_utils.
        """
        self.client = self._create_default_client()

    # ─── Core Storage Operations ─────────────────────────────────────────────────

    @abstractmethod
    def _create_default_client(self) -> Any:
        """Create a default storage client based on config."""
        pass

    @abstractmethod
    def upload(
        self,
        path: str,
        content: Any,
        overwrite: bool = False,
        **options: Any) -> None:
        """Upload a file from memory to path in storage."""
        pass

    @abstractmethod
    def download(
        self,
        path: str,
        **options: Any) -> None:
        """Download a file from path to memory."""
        pass

    @abstractmethod
    def list(
        self,
        path: Optional[str] = None,
        recurse: bool = False) -> List[str]:
        """List objects in storage under the given path."""
        pass

    @abstractmethod
    def exists(self, 
               path: str) -> bool:
        """Check if an object exists at path."""
        pass

    @abstractmethod
    def delete(
        self,
        path: str,
        recurse: bool = False) -> None:
        """Delete object(s) at path."""
        pass

    @abstractmethod
    def copy(
        self,
        source_path: str,
        destination_path: str,
        recurse: bool=False,
        **options: Any) -> None:
        """Copy an object within or across buckets/storage accounts."""
        pass

    @abstractmethod
    def read_file_chunk(self, 
                   path: str, 
                   max_bytes: int) -> str:
        pass

    read = download
    write = upload
    remove = delete

    # ─── URL Generation ──────────────────────────────────────────────────────────

    @abstractmethod
    def to_url(
        self,
        root_level: str,
        sub_level: Optional[str],
        relative_path: str) -> str:
        """
        Convert a storage object path to a fully-qualified URL.
        Honors the `protocol` attribute if set, else default platform behavior.
        """
        pass

    @abstractmethod
    def get_url(
        self,
        path: str,
        expires_in: Optional[int] = None) -> str:
        """Alias for to_url; generate a pre-signed or direct URL."""
        pass

    @abstractmethod
    def multipart_upload(
        self,
        path: str,
        content: Any,
        chunk_size: int = 8 * 1024 * 1024,
        **options: Any) -> Dict[str, Any]:
        """Perform multipart upload for large files or multiple files."""
        pass