from typing import Any, Dict, Optional, List, Literal
from urllib.parse import urlparse
import logging

from azure.core.exceptions import ResourceNotFoundError
from azure.identity import ManagedIdentityCredential, DefaultAzureCredential, ClientSecretCredential, EnvironmentCredential
from azure.storage.filedatalake import DataLakeServiceClient

from oea.core.interfaces.storage import AbstractCloudStorageIO
from oea.core.interfaces.secret import AbstractSecretsManager
from oea.core.interfaces.utilities import AbstractPlatformUtils

logger = logging.Logger(name='storage-onelake',
                        level=logging.DEBUG)
logger.addHandler(logging.StreamHandler())


class OneLakeStorageIO(AbstractCloudStorageIO):
    """
    CloudStorageIO implementation for Microsoft Fabric OneLake.

    OneLake is backed by ADLS Gen2. This class supports:
      1. Delegation via platform_utils (Fabric notebookutils)
      2. Python SDK fallback via DataLakeServiceClient

    Key OneLake mappings:
      - account name  : onelake
      - DFS endpoint : onelake.dfs.fabric.microsoft.com
      - container    : workspace GUID
      - path root    : <lakehouse/lakehouse GUID>/Files or /Tables
    """

    ONE_LAKE_ACCOUNT = "onelake"
    ONE_LAKE_ENDPOINT = "onelake.dfs.fabric.microsoft.com"

    def __init__(
        self,
        config: Optional[Dict[str, Any]] = None,
        protocol: str = "abfss",
        key_vault_manager: Optional[AbstractSecretsManager] = None,
        platform_utils: Optional[AbstractPlatformUtils] = None,
        prefer_platform_utils: bool = True,
    ) -> None:
        self.config = config or {}
        self.protocol = protocol or "abfss"
        self.key_vault_manager = key_vault_manager
        self.platform_utils = platform_utils
        self.use_platform_utils = bool(prefer_platform_utils and platform_utils)

        self.client: Optional[DataLakeServiceClient] = None
        if not self.use_platform_utils:
            self.client = self._create_default_client()

    # ------------------------------------------------------------------
    # Client bootstrap (SDK fallback)
    # ------------------------------------------------------------------

    def _create_default_client(self) -> Optional[DataLakeServiceClient]:
        try:
            config = self.config
            account_url = f"https://{self.ONE_LAKE_ENDPOINT}"
        
            auth_mode = config.get("auth", {}).get("mode")
            if auth_mode == 'managed_identity':
                credential = ManagedIdentityCredential()
            elif auth_mode in {'spn', 'secure_spn', 'service_principal'}:
                tenant_id = config['auth']["tenant_id"]
                client_id = self.key_vault_manager.get_secret(name=config['auth']["kv_client_id"])
                client_secret = self.key_vault_manager.get_secret(name=config['auth']["kv_client_secret"])
                credential = ClientSecretCredential(
                    tenant_id=tenant_id,
                    client_id=client_id,
                    client_secret=client_secret,
                )
            elif auth_mode == 'env':
                # load_dotenv(override=True)
                credential = EnvironmentCredential()
            elif auth_mode == "default":
                credential = DefaultAzureCredential()
            else:
                raise ValueError(
                    "storage.auth.mode must be one of ['managed_identity', 'secure_spn', 'env','default']"
                )       
            return DataLakeServiceClient(account_url=account_url, 
                                        credential=credential)
        except Exception as error:
            logger.exception(error)
            return None

    
    # ------------------------------------------------------------------
    # Internal helpers
    # ------------------------------------------------------------------

    def _parse_onelake_path(self, path: str):
        """
        Supports:
          abfss://<workspaceGUID>@onelake.dfs.fabric.microsoft.com/<lakehouseGUID>/<subpath>
          https://onelake.dfs.fabric.microsoft.com/<workspaceGUID>/<lakehouseGUID>/<subpath>

        Returns:
          workspace_guid, lakehouse_guid, relative_path
        """
        parsed = urlparse(path)

        if parsed.scheme == "abfss":
            container, account = parsed.netloc.split("@", 1)
            if not account.startswith(self.ONE_LAKE_ENDPOINT):
                raise ValueError(f"Invalid OneLake endpoint: {account}")
            workspace = container
            parts = parsed.path.lstrip("/").split("/", 1)
            lakehouse = parts[0]
            relative_path = parts[1] if len(parts) > 1 else ""

        elif parsed.scheme == "https":
            if not parsed.netloc.startswith(self.ONE_LAKE_ENDPOINT):
                raise ValueError(f"Invalid OneLake endpoint: {parsed.netloc}")
            parts = parsed.path.lstrip("/").split("/", 2)
            if len(parts) < 2:
                raise ValueError(f"Invalid OneLake path: {path}")
            workspace = parts[0]
            lakehouse = parts[1]
            relative_path = parts[2] if len(parts) > 2 else ""

        else:
            raise ValueError(f"Unsupported OneLake path scheme: {path}")

        return workspace, lakehouse, relative_path

    # ------------------------------------------------------------------
    # Core Storage Operations
    # ------------------------------------------------------------------

    def upload(self, path: str, content: Any, overwrite: bool = False, **_) -> None:
        if self.use_platform_utils:
            self.platform_utils.fs_put(path, content, overwrite)
            return

        workspace, lakehouse, rel = self._parse_onelake_path(path)
        fs = self.client.get_file_system_client(workspace)
        file_client = fs.get_file_client(f"{lakehouse}/{rel}")

        data = content if isinstance(content, (bytes, bytearray)) else str(content).encode("utf-8")
        file_client.upload_data(data, overwrite=overwrite)

    def download(self, path: str, format: Optional[str] = None, **_) -> str:
        if self.use_platform_utils:
            return self.platform_utils.fs_read(path)

        workspace, lakehouse, rel = self._parse_onelake_path(path)
        fs = self.client.get_file_system_client(workspace)
        file_client = fs.get_file_client(f"{lakehouse}/{rel}")

        return file_client.download_file().readall().decode("utf-8")

    def list(self, path: str, recurse: bool = False) -> List[str]:
        if self.use_platform_utils:
            return self.platform_utils.fs_ls(path, metadata=False)

        workspace, lakehouse, rel = self._parse_onelake_path(path)
        fs = self.client.get_file_system_client(workspace)

        base_path = f"{lakehouse}/{rel}" if rel else lakehouse
        paths = fs.get_paths(path=base_path, recursive=recurse)

        return [p.name.split("/")[-1] for p in paths]

    def exists(self, path: str) -> bool:
        if self.use_platform_utils:
            return self.platform_utils.fs_exists(path)

        try:
            workspace, lakehouse, rel = self._parse_onelake_path(path)
            fs = self.client.get_file_system_client(workspace)
            fs.get_file_client(f"{lakehouse}/{rel}").get_file_properties()
            return True
        except ResourceNotFoundError:
            return False

    def delete(self, path: str, recurse: bool = False) -> None:
        if self.use_platform_utils:
            self.platform_utils.fs_rm(path, recurse)
            return

        workspace, lakehouse, rel = self._parse_onelake_path(path)
        fs = self.client.get_file_system_client(workspace)
        full_path = f"{lakehouse}/{rel}"

        if recurse:
            fs.delete_directory(full_path)
        else:
            fs.get_file_client(full_path).delete_file()

    def copy(self, source_path: str, destination_path: str, recurse: bool = False, **_) -> None:
        if self.use_platform_utils:
            self.platform_utils.fs_cp(source_path, destination_path, recurse)
            return

        src_ws, src_lh, src_rel = self._parse_onelake_path(source_path)
        dst_ws, dst_lh, dst_rel = self._parse_onelake_path(destination_path)

        src_fs = self.client.get_file_system_client(src_ws)
        dst_fs = self.client.get_file_system_client(dst_ws)

        src_file = src_fs.get_file_client(f"{src_lh}/{src_rel}")
        dst_file = dst_fs.get_file_client(f"{dst_lh}/{dst_rel}")

        dst_file.start_copy_from_url(src_file.url)

    def read_file_chunk(self, path: str, max_bytes: int = 65536) -> str:
        if self.use_platform_utils:
            return self.platform_utils.fs_head(path, max_bytes)

        workspace, lakehouse, rel = self._parse_onelake_path(path)
        fs = self.client.get_file_system_client(workspace)
        file_client = fs.get_file_client(f"{lakehouse}/{rel}")

        return file_client.download_file(offset=0, length=max_bytes).readall().decode("utf-8")

    # Aliases
    read = download
    write = upload
    remove = delete

    # ------------------------------------------------------------------
    # URL generation
    # ------------------------------------------------------------------

    def to_url(
        self,
        root_level: str,          # workspace GUID
        sub_level: Optional[str], # lakehouse / lakehouse GUID
        relative_path: str,
        external: bool = True,
        is_relative_path_prefixed: bool = False,   # Only used when relative_path already has Files/ and Tables/ root
        protocol: Optional[str] = None) -> str:
        protocol = protocol or self.protocol
        if not sub_level:
            raise ValueError("sub_level (lakehouse GUID) is required for OneLake")

        relative_path = relative_path.lstrip("/")
        sub_level = sub_level.lstrip('/')
        if not is_relative_path_prefixed and not external and len(relative_path.split('/')) > 2:
            raise ValueError(f"[ALERT] Managed table detected. Invalid 'relative_path' passed: {relative_path}")

        if protocol == "abfss":
            if is_relative_path_prefixed:
                return (
                    f"abfss://{root_level}@{self.ONE_LAKE_ENDPOINT}/"
                    f"{sub_level}/{relative_path}"
                )
            elif external:
                return (
                    f"abfss://{root_level}@{self.ONE_LAKE_ENDPOINT}/"
                    f"{sub_level}/Files/{relative_path}"
                )
            else:
                return f"abfss://{root_level}@{self.ONE_LAKE_ENDPOINT}/{sub_level}/Tables/{relative_path}"

        if protocol == "https":
            if is_relative_path_prefixed:
                return (
                    f"https://{self.ONE_LAKE_ENDPOINT}/"
                    f"{root_level}/{sub_level}/{relative_path}"
                )
            elif external:
                return (
                    f"https://{self.ONE_LAKE_ENDPOINT}/"
                    f"{root_level}/{sub_level}/Files/{relative_path}"
                )
            else:
                return (
                    f"https://{self.ONE_LAKE_ENDPOINT}/"
                    f"{root_level}/{sub_level}/Tables/{relative_path}"
                )
        raise NotImplementedError(f"Protocol not supported: {self.protocol}")

    def get_url(self, path: str, expires_in: Optional[int] = None) -> str:
        parts = path.lstrip("/").split("/", 2)
        if len(parts) < 2:
            raise ValueError(f"Invalid path format: {path}")

        root = parts[0]
        sub = parts[1]
        rel = parts[2] if len(parts) > 2 else ""

        return self.to_url(root, sub, rel)

    # ------------------------------------------------------------------
    # Unsupported operations
    # ------------------------------------------------------------------

    def multipart_upload(self, path: str, content: Any, chunk_size: int = 8 * 1024 * 1024, **_) -> Dict[str, Any]:
        raise NotImplementedError("Multipart upload is not supported for OneLake")
