from typing import Any, Dict, Optional, List
from urllib.parse import urlparse
import re
import logging

from azure.core.exceptions import ResourceNotFoundError
from azure.identity import ClientSecretCredential, ManagedIdentityCredential, DefaultAzureCredential, EnvironmentCredential
from azure.storage.filedatalake import DataLakeServiceClient

from oea.core.interfaces.storage import AbstractCloudStorageIO
from oea.core.interfaces.secret import AbstractSecretsManager
from oea.core.interfaces.utilities import AbstractPlatformUtils

logger = logging.Logger(name='storage-adls-gen2',
                        level=logging.DEBUG)
logger.addHandler(logging.StreamHandler())

class ADLSGen2StorageIO(AbstractCloudStorageIO):
    """
    CloudStorageIO implementation for ADLS Gen2.

    Supports dual execution modes:
      1. Synapse-native via platform_utils (mssparkutils)
      2. Python SDK fallback via DataLakeServiceClient

    Behavior is intentionally aligned with mssparkutils.fs.* semantics.
    """

    def __init__(
        self,
        config: Optional[Dict[str, Any]] = None,
        protocol: str = "abfss",
        key_vault_manager: Optional[AbstractSecretsManager] = None,
        platform_utils: Optional[AbstractPlatformUtils] = None,
        prefer_platform_utils: bool = True,
    ) -> None:
        self.config = config or {}
        self.protocol = protocol
        self.key_vault_manager = key_vault_manager
        self.platform_utils = platform_utils
        self.use_platform_utils = bool(prefer_platform_utils and platform_utils)

        self.client: Optional[DataLakeServiceClient] = None
        if not self.use_platform_utils:
            try:
                self.client = self._create_default_client()
            except Exception as error:
                logger.exception(error)

    # ------------------------------------------------------------------
    # Client / Auth bootstrap
    # ------------------------------------------------------------------

    def _create_default_client(self) -> DataLakeServiceClient:
        config = self.config
        storage_account = config.get("storage_account")
        if not storage_account:
            raise ValueError("'storage_account' must be provided in config")

        if not storage_account.startswith('https://'):
            account_url = f"https://{storage_account}.dfs.core.windows.net"
        else:
            account_url = storage_account
        auth_mode = config.get("auth", {}).get("mode")
        if auth_mode == 'managed_identity':
            credential = ManagedIdentityCredential()
        elif auth_mode in {'spn','secure_spn', 'service_principal'}:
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

    # ------------------------------------------------------------------
    # Internal helpers
    # ------------------------------------------------------------------

    def _parse_adls_path(self, path: str):
        """
        Supports:
          abfss://<container>@<account>.dfs.core.windows.net/<path>
          https://<account>.dfs.core.windows.net/<container>/<path>
        Returns: (account, container, relative_path)
        """
        parsed = urlparse(path)

        if parsed.scheme == "abfss":
            container, account = parsed.netloc.split("@", 1)
            account = account.replace(".dfs.core.windows.net", "")
            relative_path = parsed.path.lstrip("/")
        elif parsed.scheme == "https":
            account = parsed.netloc.replace(".dfs.core.windows.net", "")
            parts = parsed.path.lstrip("/").split("/", 1)
            container = parts[0]
            relative_path = parts[1] if len(parts) > 1 else ""
        else:
            raise ValueError(f"Unsupported ADLS Gen2 path scheme: {path}")

        return account, container, relative_path

    # ------------------------------------------------------------------
    # Core Storage Operations
    # ------------------------------------------------------------------

    def upload(self, path: str, content: Any, overwrite: bool = False, **_) -> None:
        if self.use_platform_utils:
            self.platform_utils.fs_put(path, content, overwrite)
            return

        _, container, rel = self._parse_adls_path(path)
        fs = self.client.get_file_system_client(container)
        file_client = fs.get_file_client(rel)

        data = content if isinstance(content, (bytes, bytearray)) else str(content).encode("utf-8")
        file_client.upload_data(data, overwrite=overwrite)

    def download(self, path: str, format: Optional[str] = None, **_) -> str:
        if self.use_platform_utils:
            return self.platform_utils.fs_read(path)

        _, container, rel = self._parse_adls_path(path)
        fs = self.client.get_file_system_client(container)
        file_client = fs.get_file_client(rel)

        return file_client.download_file().readall().decode("utf-8")

    def list(self, path: str, recurse: bool = False) -> List[str]:
        if self.use_platform_utils:
            return self.platform_utils.fs_ls(path, metadata=False)

        _, container, rel = self._parse_adls_path(path)
        fs = self.client.get_file_system_client(container)

        return [p.name.split("/")[-1] for p in fs.get_paths(path=rel, recursive=recurse)]

    def exists(self, path: str) -> bool:
        if self.use_platform_utils:
            return self.platform_utils.fs_exists(path)

        try:
            _, container, rel = self._parse_adls_path(path)
            self.client.get_file_system_client(container).get_file_client(rel).get_file_properties()
            return True
        except ResourceNotFoundError:
            return False

    def delete(self, path: str, recurse: bool = False) -> None:
        if self.use_platform_utils:
            self.platform_utils.fs_rm(path, recurse)
            return

        _, container, rel = self._parse_adls_path(path)
        fs = self.client.get_file_system_client(container)

        if recurse:
            fs.delete_directory(rel)
        else:
            fs.get_file_client(rel).delete_file()

    def copy(self, source_path: str, destination_path: str, recurse: bool = False, **_) -> None:
        if self.use_platform_utils:
            self.platform_utils.fs_cp(source_path, destination_path, recurse)
            return

        _, src_container, src_rel = self._parse_adls_path(source_path)
        _, dst_container, dst_rel = self._parse_adls_path(destination_path)

        src_fs = self.client.get_file_system_client(src_container)
        dst_fs = self.client.get_file_system_client(dst_container)

        src_file = src_fs.get_file_client(src_rel)
        dst_file = dst_fs.get_file_client(dst_rel)

        dst_file.start_copy_from_url(src_file.url)

    def read_file_chunk(self, path: str, max_bytes: int = 65536) -> str:
        if self.use_platform_utils:
            return self.platform_utils.fs_head(path, max_bytes)

        _, container, rel = self._parse_adls_path(path)
        fs = self.client.get_file_system_client(container)
        file_client = fs.get_file_client(rel)

        return file_client.download_file(offset=0, length=max_bytes).readall().decode("utf-8")

    # Aliases for AbstractCloudStorageIO compatibility
    read = download
    write = upload
    remove = delete

    # ------------------------------------------------------------------
    # URL helpers (unchanged behavior)
    # ------------------------------------------------------------------

    def _validate_logical_lakehouse_name(self, logical_lakehouse: str):
        pattern = re.compile(r"^(system|checkpoint|raw|bronze|silver|gold)_")
        if not pattern.match(logical_lakehouse):
            raise ValueError("Logical Lakehouse must be under system_, raw_, bronze_, silver_, or gold_ root")

    def _return_abfss_url(self, storage_account: str, container: str, relative_path: str):
        return f"abfss://{container}@{storage_account}.dfs.core.windows.net/{relative_path}"

    def _return_https_url(self, storage_account: str, container: str, relative_path: str):
        return f"https://{storage_account}.dfs.core.windows.net/{container}/{relative_path}"

    def to_url(
        self,
        root_level: str,   # storage_account@container
        sub_level: Optional[str], # Logical Lakehouse
        relative_path: str,
        external: bool = True,
        stage_isolation: bool = True,
        protocol: Optional[str]=None,
    ) -> str:
        protocol = protocol or self.protocol
        if protocol not in {"https", "abfss"}:
            raise NotImplementedError("Invalid protocol")

        sub_level = sub_level.lstrip("/") if isinstance(sub_level, str) else sub_level
        relative_path = relative_path.lstrip("/")

        storage_account = root_level.split("@")[1]
        container = root_level.split("@")[0]

        if sub_level:
            self._validate_logical_lakehouse_name(sub_level)
            if stage_isolation:
                stage_name = sub_level.split("_")[0]
                path = f"Lakehouses/stage.{stage_name}/{sub_level}/{relative_path}"
            else:
                path = f"Lakehouses/{sub_level}/{relative_path}"
        else:
            path = relative_path

        if protocol == "abfss":
            return self._return_abfss_url(storage_account, container, path)
        return self._return_https_url(storage_account, container, path)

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
        raise NotImplementedError("Multipart upload not supported for ADLS Gen2 via this interface")
