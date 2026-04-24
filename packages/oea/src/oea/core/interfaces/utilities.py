from abc import ABC, abstractmethod
from typing import Any, Dict, List, Optional

class AbstractPlatformUtils(ABC):
    """
    Abstract interface for platform-specific utilities, including:
      - Generic hooks (auth, secrets, logging, notebook execution)
      - Storage helpers (path normalization, presigned URLs, mounts)
      - Generic filesystem operations (fs_copy, fs_move, etc.)
    """
    # ─── Generic Utilities ───────────────────────────────────────────────────────

    @abstractmethod
    def create_client(self, config: Dict[str, Any]) -> Any:
        """Instantiate and return a platform-specific client using config."""
        pass

    @abstractmethod
    def get_secret(self, key_vault: str, secret: str) -> str:
        pass

    @abstractmethod
    def log(self, message: str, level: str = 'INFO') -> None:
        """Log a message to the platform's logging system."""
        pass

    @abstractmethod
    def execute_notebook(self, 
                         path: str,
                         parameters: Dict[str, Any],
                         timeout_seconds: int) -> None:
        """Run a notebook located at `path` with the given parameters."""
        pass

    @abstractmethod
    def configure_environment(self, settings: Dict[str, Any]) -> None:
        """Apply global environment settings (e.g., compute configs)."""
        pass


    # ─── Storage Helpers ─────────────────────────────────────────────────────────

    @abstractmethod
    def normalize_path(self, path: str) -> str:
        """Normalize or resolve a storage path according to platform conventions."""
        pass

    @abstractmethod
    def is_remote_path(self, path: str) -> bool:
        """Return True if `path` refers to remote/cloud storage."""
        pass

    @abstractmethod
    def generate_presigned_url(
        self,
        path: str,
        method: str = 'GET',
        expires_in: int = 3600
    ) -> str:
        """Generate a presigned URL for the given storage path."""
        pass

    @abstractmethod
    def list_mounts(self) -> List[str]:
        """List all storage mount points in the environment."""
        pass

    @abstractmethod
    def resolve_mount_point(self, mount_alias: str) -> str:
        """Resolve a mount alias to its fully-qualified path."""
        pass


    # ─── Generic Filesystem Operations ──────────────────────────────────────────

    @abstractmethod
    def fs_copy(self, source_path: str, destination_path: str, recurse: bool = False) -> None:
        """
        Copy files or directories from source_path to destination_path.
        Supports recursive copy if recurse=True.
        """
        pass

    @abstractmethod
    def fs_move(self, source_path: str, destination_path: str) -> None:
        """
        Move or rename files/directories from source_path to destination_path.
        """
        pass

    @abstractmethod
    def fs_list(self, path: str, metadata: bool) -> List[Any]:
        """
        List files or objects under the given path.
        Returns a list of paths.
        """
        pass

    @abstractmethod
    def fs_rm(self, path: str, recurse: bool = False) -> None:
        """
        Delete a file or directory at path.
        Supports recursive deletion if recurse=True.
        """
        pass

    @abstractmethod
    def fs_head(self, path: str, max_bytes: int = 65536) -> Any:
        """
        Return the first up to max_bytes of the file located at path.
        """
        pass
    
    @abstractmethod
    def fs_read(self, path: str, format: Optional[str]=None) -> Any:
        pass

    @abstractmethod
    def fs_put(self, path: str, content: str, overwrite: bool = False) -> None:
        """
        Upload content to path in the filesystem.
        If overwrite=True, replace any existing file at path.
        """
        pass

    @abstractmethod
    def fs_exists(self, path: str) -> bool:
        pass

    fs_cp = fs_copy
    fs_get = fs_read
    fs_ls = fs_list
    fs_mv = fs_move
    
    @abstractmethod
    def lh_get_id(self,
                  name: str,
                  workspace_id: Optional[str] = ""):
        pass

    @abstractmethod
    def lh_create(self,
                  name: str, 
                  description: str="", 
                  workspace_id: str="",
                  **kwargs):
        pass

    @abstractmethod
    def lh_create_if_not_exists(self,
                                name: str, 
                                description: str="", 
                                workspace_id: str="",
                                **kwargs):
        pass

    @abstractmethod
    def stop_session(self) -> Any:
        pass

