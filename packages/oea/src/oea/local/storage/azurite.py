from typing import Any, Dict, Optional, List
from oea.core.interfaces.storage import AbstractCloudStorageIO
from azure.storage.blob import BlobServiceClient, ContainerClient
from azure.core.exceptions import ResourceNotFoundError
import re
import os
from typing import Tuple



class LocalADLSGen2StorageIO(AbstractCloudStorageIO):
    """
    Local development storage implementation using Azurite.
    Compatible with ADLSGen2StorageIO interface but uses Azure Blob SDK
    to connect to Azurite emulator.
    """

    def __init__(
        self,
        config: Optional[Dict[str, Any]] = None,
        protocol: Optional[str] = "abfss",
        platform_utils: Optional[Any] = None
    ) -> None:
        """
        Initialize local storage client for Azurite.
        
        :param config: Storage configuration with optional keys:
            - storage_account: Account name (default: devstoreaccount1)
            - storage_key: Access key (default: Azurite default key)
            - azurite_host: Host for Azurite (default: localhost)
            - azurite_port: Port for Azurite (default: 11000)
        :param protocol: URI scheme (abfss for compatibility)
        :param platform_utils: Optional utilities (not used in local mode)
        """
        # Azurite defaults - set before calling parent __init__
        config = config or {}
        self.storage_account = config.get(
            'storage_account',
            os.getenv('AZURE_STORAGE_ACCOUNT', 'devstoreaccount1')
        )
        self.storage_key = config.get(
            'storage_key',
            os.getenv('AZURE_STORAGE_KEY', 
                     'Eby8vdM02xNOcqFlQ+QRt+yzKWo5jtA3uxAyf2ySB3lCGRi7yNnQWmzQ1xpCh/1I6R1FgLQpHx6a8KqX+FMQ==')
        )
        self.azurite_host = config.get('azurite_host', 'azurite')
        self.azurite_port = config.get('azurite_port', 10010)
        
        # Call parent constructor which will call _initialize_client
        super().__init__(config=config, protocol=protocol, platform_utils=platform_utils)

    def _create_default_client(self) -> Any:
        """Initialize BlobServiceClient for Azurite."""
        # Azurite connection string
        connection_string = (
            f"DefaultEndpointsProtocol=http;"
            f"AccountName={self.storage_account};"
            f"AccountKey={self.storage_key};"
            f"BlobEndpoint=http://{self.azurite_host}:{self.azurite_port}/{self.storage_account};"
        )
        
        return BlobServiceClient.from_connection_string(connection_string)

    def _parse_abfss_path(self, path: str) -> Tuple[str, str]:
        """
        Parse ABFSS path into container and blob path.
        
        Supports formats:
        - abfss://container@account.dfs.core.windows.net/path/to/blob
        - abfss://account.dfs.core.windows.net/container/path/to/blob
        - /container/path/to/blob
        """
        if path.startswith('abfss://'):
            # Remove protocol
            path = path[8:]
            
            if '@' in path:
                # Format: container@account.dfs.core.windows.net/path
                container_and_account, _, blob_path = path.partition('/')
                container = container_and_account.split('@')[0]
            else:
                # Format: account.dfs.core.windows.net/container/path
                _, _, rest = path.partition('/')
                if '/' in rest:
                    container, _, blob_path = rest.partition('/')
                else:
                    container = rest
                    blob_path = ''
        else:
            # Format: /container/path/to/blob
            parts = path.lstrip('/').split('/', 1)
            container = parts[0]
            blob_path = parts[1] if len(parts) > 1 else ''
        
        return container, blob_path

    def _ensure_container(self, container_name: str) -> ContainerClient:
        """Ensure container exists, create if not."""
        container_client = self.client.get_container_client(container_name)
        try:
            container_client.get_container_properties()
        except ResourceNotFoundError:
            container_client.create_container()
        return container_client

    # ────────────────────────────────────────────────────────────────
    # Core Storage Operations
    # ────────────────────────────────────────────────────────────────

    def upload(
        self,
        path: str,
        content: Any,
        overwrite: bool = False,
        **options: Any
    ) -> None:
        """Upload content to blob storage."""
        container, blob_path = self._parse_abfss_path(path)
        container_client = self._ensure_container(container)
        
        blob_client = container_client.get_blob_client(blob_path)
        
        # Convert content to bytes if string
        if isinstance(content, str):
            content = content.encode('utf-8')
        
        blob_client.upload_blob(content, overwrite=overwrite, **options)

    def download(
        self,
        path: str,
        **options: Any
    ) -> str:
        """Download blob content as string."""
        container, blob_path = self._parse_abfss_path(path)
        container_client = self.client.get_container_client(container)
        blob_client = container_client.get_blob_client(blob_path)
        
        download_stream = blob_client.download_blob()
        return download_stream.readall().decode('utf-8')

    def list(
        self,
        path: str,
        recurse: bool = False
    ) -> List[str]:
        """List blobs in container/prefix."""
        container, prefix = self._parse_abfss_path(path)
        
        try:
            container_client = self.client.get_container_client(container)
            
            if not prefix:
                # List all blobs in container
                blobs = container_client.list_blobs()
            else:
                # List blobs with prefix
                blobs = container_client.list_blobs(name_starts_with=prefix)
            
            result = []
            for blob in blobs:
                full_path = f"abfss://{container}@{self.storage_account}.dfs.core.windows.net/{blob.name}"
                result.append(full_path)
            
            return result
            
        except ResourceNotFoundError:
            return []

    def exists(self, path: str) -> bool:
        """Check if blob exists."""
        container, blob_path = self._parse_abfss_path(path)
        
        try:
            container_client = self.client.get_container_client(container)
            blob_client = container_client.get_blob_client(blob_path)
            blob_client.get_blob_properties()
            return True
        except ResourceNotFoundError:
            return False

    def delete(
        self,
        path: str,
        recurse: bool = False
    ) -> None:
        """Delete blob or container."""
        container, blob_path = self._parse_abfss_path(path)
        container_client = self.client.get_container_client(container)
        
        if not blob_path or recurse:
            # Delete container or all blobs with prefix
            if recurse and blob_path:
                # Delete all blobs with prefix
                blobs = container_client.list_blobs(name_starts_with=blob_path)
                for blob in blobs:
                    container_client.delete_blob(blob.name)
            else:
                # Delete entire container
                container_client.delete_container()
        else:
            # Delete single blob
            blob_client = container_client.get_blob_client(blob_path)
            blob_client.delete_blob()

    def copy(
        self,
        source_path: str,
        destination_path: str,
        recurse: bool = False,
        **options: Any
    ) -> None:
        """Copy blob from source to destination."""
        src_container, src_blob = self._parse_abfss_path(source_path)
        dst_container, dst_blob = self._parse_abfss_path(destination_path)
        
        src_client = self.client.get_container_client(src_container)
        dst_client = self._ensure_container(dst_container)
        
        if recurse:
            # Copy multiple blobs
            blobs = src_client.list_blobs(name_starts_with=src_blob)
            for blob in blobs:
                src_url = f"http://{self.azurite_host}:{self.azurite_port}/{self.storage_account}/{src_container}/{blob.name}"
                dst_blob_name = blob.name.replace(src_blob, dst_blob, 1)
                dst_blob_client = dst_client.get_blob_client(dst_blob_name)
                dst_blob_client.start_copy_from_url(src_url)
        else:
            # Copy single blob
            src_url = f"http://{self.azurite_host}:{self.azurite_port}/{self.storage_account}/{src_container}/{src_blob}"
            dst_blob_client = dst_client.get_blob_client(dst_blob)
            dst_blob_client.start_copy_from_url(src_url)

    def read_file_chunk(self, path: str, max_bytes: int = 65536) -> str:
        """Read first N bytes from blob."""
        container, blob_path = self._parse_abfss_path(path)
        container_client = self.client.get_container_client(container)
        blob_client = container_client.get_blob_client(blob_path)
        
        download_stream = blob_client.download_blob(length=max_bytes)
        return download_stream.readall().decode('utf-8')

    # Aliases for compatibility
    read = download
    write = upload
    remove = delete

    # ────────────────────────────────────────────────────────────────
    # URL Generation
    # ────────────────────────────────────────────────────────────────

    def to_url(
        self,
        root_level: str,
        sub_level: Optional[str],
        relative_path: str,
        external: bool = True,
        stage_isolation: bool = True
    ) -> str:
        """
        Build ABFSS URI compatible with production format.
        
        Local development URLs use Azurite endpoint but maintain
        same path structure as production.
        """
        if self.protocol != "abfss":
            raise Exception(f"Protocol not supported {self.protocol}")

        root_level = f"{root_level}.dfs.core.windows.net"
        relative_path = relative_path.lstrip('/')
        
        if sub_level:
            sub_level = sub_level.lstrip('/')
            pattern = re.compile(r'^(system|checkpoint|raw|bronze|silver|gold)_')
            if not pattern.match(sub_level):
                raise ValueError('Logical Lakehouse must be under bronze_, silver_, or gold_ sub-roots')
            
            if stage_isolation:
                stage_name = sub_level.split('_')[0]
                return f"abfss://{root_level}/Lakehouses/stage.{stage_name}/{sub_level}/{relative_path}"
            else:
                return f"abfss://{root_level}/Lakehouses/{sub_level}/{relative_path}"
        else:
            return f"abfss://{root_level}/{relative_path}"

    def get_url(
        self,
        path: str,
        expires_in: Optional[int] = None
    ) -> str:
        """Convert composite path to ABFSS URL."""
        parts = path.lstrip("/").split("/", 2)
        if len(parts) < 2:
            raise ValueError(f"Invalid path format: {path}")

        root = parts[0]
        sub = parts[1]
        rel = parts[2] if len(parts) > 2 else ""

        return self.to_url(root, sub, rel)

    def multipart_upload(
        self,
        path: str,
        content: Any,
        chunk_size: int = 8 * 1024 * 1024,
        **options: Any
    ) -> Dict[str, Any]:
        """Multipart upload using block blobs."""
        container, blob_path = self._parse_abfss_path(path)
        container_client = self._ensure_container(container)
        blob_client = container_client.get_blob_client(blob_path)
        
        # Convert to bytes if needed
        if isinstance(content, str):
            content = content.encode('utf-8')
        
        # Upload in chunks
        block_list = []
        offset = 0
        block_id_prefix = "block"
        
        while offset < len(content):
            chunk = content[offset:offset + chunk_size]
            block_id = f"{block_id_prefix}{offset:010d}"
            
            blob_client.stage_block(block_id, chunk)
            block_list.append(block_id)
            
            offset += chunk_size
        
        # Commit blocks
        blob_client.commit_block_list(block_list)
        
        return {
            "path": path,
            "blocks": len(block_list),
            "size": len(content)
        }