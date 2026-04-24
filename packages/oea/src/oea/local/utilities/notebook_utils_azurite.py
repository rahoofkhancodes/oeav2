import json
import os
import shutil
from typing import Any, Dict, List, Optional,Tuple, Union

import yaml

from oea.core.interfaces.utilities import AbstractPlatformUtils


class LocalUtils(AbstractPlatformUtils):
    """
    Local PlatformUtils implementation.
    Acts as a filesystem + notebook utility layer for local/dev environments.
    Supports Azurite for storage and JSON-based secrets for development.
    """

    def __init__(self, secrets_path: Optional[str] = None, azurite_storage_io: Optional[Any] = None):
        """
        Initialize LocalUtils with optional secrets file path and Azurite storage.
        
        :param secrets_path: Path to secrets JSON file (default: ./lakehouses/local.system/secrets.json)
        :param azurite_storage_io: Optional LocalADLSGen2StorageIO instance for Azurite operations
        """
        self.secrets_path = secrets_path or os.path.join(
            os.getcwd(), 
            "lakehouses", 
            "local.system", 
            "secrets.json"
        )
        self._secrets_cache = None
        self._ensure_secrets_file()
        
        # Azurite storage for remote-like operations
        self.azurite_storage = azurite_storage_io

    def _ensure_secrets_file(self) -> None:
        """Create secrets file with template if it doesn't exist."""
        if not os.path.exists(self.secrets_path):
            os.makedirs(os.path.dirname(self.secrets_path), exist_ok=True)
            template = {
                "_readme": "This is a local secrets store for development. DO NOT commit to git!",
                "default": {
                    "example_api_key": "your-api-key-here",
                    "example_connection_string": "your-connection-string-here"
                }
            }
            with open(self.secrets_path, 'w') as f:
                json.dump(template, f, indent=2)
            
            # Create .gitignore to prevent accidental commits
            gitignore_path = os.path.join(os.path.dirname(self.secrets_path), '.gitignore')
            if not os.path.exists(gitignore_path):
                with open(gitignore_path, 'w') as f:
                    f.write("secrets.json\n")

    def _load_secrets(self) -> Dict[str, Any]:
        """Load secrets from JSON file."""
        if self._secrets_cache is None:
            try:
                with open(self.secrets_path, 'r') as f:
                    self._secrets_cache = json.load(f)
            except FileNotFoundError:
                self._ensure_secrets_file()
                with open(self.secrets_path, 'r') as f:
                    self._secrets_cache = json.load(f)
        return self._secrets_cache

    def _parse_azurite_path(self, path: str) -> Tuple[str, str]:
        """
        Parse path into filesystem vs Azurite paths.
        Azurite paths start with abfss:// or /mnt/
        """
        if path.startswith('abfss://') or path.startswith('/mnt/'):
            return ('azurite', path)
        return ('local', path)

    # ─── Generic Utilities ────────────────────────────────────────────
    def create_client(self, config: Dict[str, Any]) -> Any:
        return None

    def get_secret(
        self,
        key_vault: str,
        secret: str,
        linked_service_name: Optional[str] = None,
    ) -> str:
        """
        Get secret from local JSON secrets file.
        
        :param key_vault: Namespace/section in secrets.json (e.g., 'default', 'edfi', 'database')
        :param secret: Secret key name
        :return: Secret value
        """
        secrets = self._load_secrets()
        
        # Try to get from specified vault
        if key_vault in secrets and secret in secrets[key_vault]:
            return secrets[key_vault][secret]
        
        # Fallback to default vault
        if 'default' in secrets and secret in secrets['default']:
            return secrets['default'][secret]
        
        raise KeyError(f"Secret '{secret}' not found in vault '{key_vault}' or 'default'")

    def set_secret(
        self,
        key_vault: str,
        secret: str,
        value: str
    ) -> None:
        """
        Set secret in local JSON secrets file.
        
        :param key_vault: Namespace/section in secrets.json
        :param secret: Secret key name
        :param value: Secret value
        """
        secrets = self._load_secrets()
        
        if key_vault not in secrets:
            secrets[key_vault] = {}
        
        secrets[key_vault][secret] = value
        
        with open(self.secrets_path, 'w') as f:
            json.dump(secrets, f, indent=2)
        
        # Reload cache
        self._secrets_cache = secrets

    def get_token(self, audience: str) -> str:
        raise NotImplementedError("Tokens not supported in local mode")

    def log(self, message: str, level: str = "INFO") -> None:
        print(f"[{level}] {message}")

    def execute_notebook(
        self,
        path: str,
        parameters: Dict[str, Any],
        timeout_seconds: int = 3600,
    ) -> Any:
        """
        Execute notebook using papermill.
        
        For local development, notebooks should be run via:
        1. Jupyter notebooks directly in the container
        2. papermill for programmatic execution
        3. nbconvert for batch execution
        """
        try:
            import papermill as pm
            
            # Generate output path
            output_path = path.replace('.ipynb', '_output.ipynb')
            
            # Execute notebook
            pm.execute_notebook(
                path,
                output_path,
                parameters=parameters,
                kernel_name='python3',
                execution_timeout=timeout_seconds
            )
            
            return {"status": "success", "output_path": output_path}
        except ImportError:
            raise NotImplementedError(
                "Install papermill for notebook execution: pip install papermill"
            )

    def configure_environment(self, settings: Dict[str, Any]) -> None:
        pass

    def stop_session(self):
        return None

    # ─── Path Helpers ────────────────────────────────────────────────
    def normalize_path(self, path: str) -> str:
        storage_type, _ = self._parse_azurite_path(path)
        if storage_type == 'azurite':
            return path  # Keep Azurite paths as-is
        return os.path.abspath(path)

    def is_remote_path(self, path: str) -> bool:
        storage_type, _ = self._parse_azurite_path(path)
        return storage_type == 'azurite'

    def generate_presigned_url(
        self,
        path: str,
        method: str = "GET",
        expires_in: int = 3600,
    ) -> str:
        raise NotImplementedError("Presigned URLs not supported locally")

    def list_mounts(self) -> List[str]:
        return []

    def resolve_mount_point(self, mount_alias: str) -> str:
        return mount_alias

    # ─── Filesystem Operations ───────────────────────────────────────
    def fs_copy(
        self,
        source_path: str,
        destination_path: str,
        recurse: bool = False,
    ) -> None:
        """Copy files/directories, supporting both local and Azurite paths."""
        src_type, src_path = self._parse_azurite_path(source_path)
        dst_type, dst_path = self._parse_azurite_path(destination_path)
        
        # Both Azurite
        if src_type == 'azurite' and dst_type == 'azurite':
            if self.azurite_storage:
                self.azurite_storage.copy(src_path, dst_path, recurse=recurse)
            else:
                raise RuntimeError("Azurite storage not initialized")
        
        # Local to local
        elif src_type == 'local' and dst_type == 'local':
            if recurse and os.path.isdir(src_path):
                shutil.copytree(src_path, dst_path, dirs_exist_ok=True)
            else:
                shutil.copy2(src_path, dst_path)
        
        # Mixed (download/upload)
        else:
            raise NotImplementedError("Cross-storage copy not yet implemented")

    def fs_move(self, source_path: str, destination_path: str) -> None:
        storage_type, _ = self._parse_azurite_path(source_path)
        if storage_type == 'azurite':
            # Copy then delete
            self.fs_copy(source_path, destination_path, recurse=True)
            self.fs_rm(source_path, recurse=True)
        else:
            shutil.move(source_path, destination_path)

    def fs_list(self, path: str, metadata: bool = False) -> List[Any]:
        """List files/directories, supporting both local and Azurite paths."""
        storage_type, actual_path = self._parse_azurite_path(path)
        
        if storage_type == 'azurite':
            if self.azurite_storage:
                results = self.azurite_storage.list(actual_path)
                if metadata:
                    # Return with metadata structure
                    return [{"name": r, "isDir": False, "size": 0} for r in results]
                return results
            else:
                raise RuntimeError("Azurite storage not initialized")
        
        # Local filesystem
        if not os.path.exists(actual_path):
            return []

        entries = os.listdir(actual_path)
        if metadata:
            return [
                {
                    "name": e,
                    "isDir": os.path.isdir(os.path.join(actual_path, e)),
                    "size": os.path.getsize(os.path.join(actual_path, e))
                    if not os.path.isdir(os.path.join(actual_path, e))
                    else 0,
                }
                for e in entries
            ]
        return entries

    def fs_rm(self, path: str, recurse: bool = False) -> None:
        """Remove files/directories, supporting both local and Azurite paths."""
        storage_type, actual_path = self._parse_azurite_path(path)
        
        if storage_type == 'azurite':
            if self.azurite_storage:
                self.azurite_storage.delete(actual_path, recurse=recurse)
            else:
                raise RuntimeError("Azurite storage not initialized")
        else:
            if os.path.isdir(actual_path) and recurse:
                shutil.rmtree(actual_path)
            elif os.path.exists(actual_path):
                os.remove(actual_path)

    def fs_head(self, path: str, max_bytes: int = 65536) -> str:
        """Read first N bytes, supporting both local and Azurite paths."""
        storage_type, actual_path = self._parse_azurite_path(path)
        
        if storage_type == 'azurite':
            if self.azurite_storage:
                return self.azurite_storage.read_file_chunk(actual_path, max_bytes)
            else:
                raise RuntimeError("Azurite storage not initialized")
        
        with open(actual_path, "r") as f:
            return f.read(max_bytes)

    def fs_read(self, path: str, format: Optional[str] = None) -> Any:
        """Read file content, supporting both local and Azurite paths."""
        storage_type, actual_path = self._parse_azurite_path(path)
        
        if storage_type == 'azurite':
            if self.azurite_storage:
                content = self.azurite_storage.download(actual_path)
                if format == "json":
                    return json.loads(content)
                elif format in ("yaml", "yml"):
                    return yaml.safe_load(content)
                return content
            else:
                raise RuntimeError("Azurite storage not initialized")
        
        # Local filesystem
        if format is None:
            format = actual_path.split(".")[-1].lower()

        with open(actual_path, "r") as f:
            if format == "json":
                return json.load(f)
            if format in ("yaml", "yml"):
                return yaml.safe_load(f)
            return f.read()

    def fs_put(self, path: str, content: str, overwrite: bool = False) -> None:
        """Write file content, supporting both local and Azurite paths."""
        storage_type, actual_path = self._parse_azurite_path(path)
        
        if storage_type == 'azurite':
            if self.azurite_storage:
                self.azurite_storage.upload(actual_path, content, overwrite=overwrite)
            else:
                raise RuntimeError("Azurite storage not initialized")
        else:
            os.makedirs(os.path.dirname(actual_path), exist_ok=True)
            if os.path.exists(actual_path) and not overwrite:
                raise FileExistsError(actual_path)
            with open(actual_path, "w") as f:
                f.write(content)

    def fs_exists(self, path: str) -> bool:
        """Check if path exists, supporting both local and Azurite paths."""
        storage_type, actual_path = self._parse_azurite_path(path)
        
        if storage_type == 'azurite':
            if self.azurite_storage:
                return self.azurite_storage.exists(actual_path)
            else:
                return False
        
        return os.path.exists(actual_path)

    # Aliases to match Synapse naming
    fs_cp = fs_copy
    fs_get = fs_read
    fs_ls = fs_list
    fs_mv = fs_move

    # ─── Lakehouse / Catalog (Local Stubs) ────────────────────────────
    def get_lakehouse_id(
        self,
        lakehouse_name: Optional[str],
        workspace_id: Optional[str] = "",
    ) -> Optional[str]:
        """
        For local development, lakehouse 'ID' is just the name.
        This maintains compatibility with Fabric/Synapse patterns.
        """
        return lakehouse_name

    def lh_get_id(self, 
                  name: str, 
                  workspace_id: Optional[str] = "") -> Union[str,int,None]:
        return name

    def lh_create(
        self,
        name: str,
        description: str = "",
        workspace_id: str = "",
        **kwargs,
    ):
        """
        Create a 'lakehouse' locally by creating directory structure.
        """
        lakehouse_path = os.path.join(os.getcwd(), "lakehouses", name)
        os.makedirs(lakehouse_path, exist_ok=True)
        
        # Create standard subdirectories
        for subdir in ["Files", "Tables"]:
            os.makedirs(os.path.join(lakehouse_path, subdir), exist_ok=True)
        
        return name

    def lh_create_if_not_exists(
        self,
        name: str,
        description: str = "",
        workspace_id: str = "",
        **kwargs,
    ):
        lakehouse_path = os.path.join(os.getcwd(), "lakehouses", name)
        if not os.path.exists(lakehouse_path):
            return self.lh_create(name, description, workspace_id, **kwargs)
        return name