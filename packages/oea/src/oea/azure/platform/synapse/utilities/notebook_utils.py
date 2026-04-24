from typing import Any, Dict, List, Optional, Union
from oea.core.interfaces.utilities import AbstractPlatformUtils
import uuid, json, tempfile, os, yaml

try:
    from notebookutils import mssparkutils
except Exception as error:
    raise error

class SynapsePlatformUtils(AbstractPlatformUtils):
    """
    Concrete PlatformUtils for Azure Synapse (Spark-notebook session) backed by mssparkutils.
    """
    def __init__(self):
        pass

    # ─── Generic Utilities ────────────────────────────────────────────────────
    def create_client(self, 
                      config: Dict[str, Any]) -> Any:
        return mssparkutils

    def get_secret(self, 
                   key_vault: str, 
                   secret: str, 
                   linked_service_name: Optional[str]=None) -> str:
        """
        Retrieve a secret from Azure Key Vault via a linked service using mssparkutils.credentials.
        """
        if linked_service_name:
            return mssparkutils.credentials.getSecret(key_vault, secret, linked_service_name)
        return mssparkutils.credentials.getSecret(key_vault, secret)

    def get_token(self, 
                  audience: str) -> str:
        """
        Retrieve OAuth bearer token for a supported service via mssparkutils.credentials.getToken. :contentReference[oaicite:4]{index=4}
        """
        return mssparkutils.credentials.getToken(audience)

    def log(self, message: str, level: str = 'INFO') -> None:
        """
        Simple console logging; could be replaced with platform logging.
        """
        print(f"[{level}] {message}")

    def execute_notebook(self, 
                         path: str, 
                         parameters: Dict[str, Any], 
                         timeout_seconds: int = 3600) -> Any:
        """
        Run another Synapse notebook. Returns the exit value (string) of the notebook run.
        """
        return mssparkutils.notebook.run(path, timeout_seconds, parameters)

    def configure_environment(self, settings: Dict[str, Any]) -> None:
        raise NotImplementedError("Configure Environment not supported via mssparkutils in Synapse")

    def stop_session(self):
        return mssparkutils.session.stop()
    
    # ─── Storage Helpers ─────────────────────────────────────────────────────
    def normalize_path(self, path: str) -> str:
        """
        No special normalization; could expand mount aliases if you use mount points.
        """
        return path

    def is_remote_path(self, path: str) -> bool:
        """
        Detect ADLS Gen2 URI (abfss://) or blob/https etc.
        """
        return any(path.startswith(p) for p in ("abfss://", "abfs://", "https://", "http://"))

    def generate_presigned_url(
        self,
        path: str,
        method: str = 'GET',
        expires_in: int = 3600) -> str:
        """
        Synapse + mssparkutils does *not* directly support SAS generation via this interface.
        You must use Azure SDK manually. Stub out.
        """
        raise NotImplementedError("Presigned URLs require Azure SDK integration.")

    def list_mounts(self) -> List[str]:
        """
        Synapse supports mounts via mssparkutils.fs.mount/unmount — but there's no direct API to list all mounts.
        Return empty or maintain your own registry.
        :contentReference[oaicite:6]{index=6}
        """
        return []

    def resolve_mount_point(self, mount_alias: str) -> str:
        """
        Return alias as is; or raise if you want to enforce tracked mounts.
        """
        return mount_alias

    # ─── Generic Filesystem Operations ───────────────────────────────────────
    def fs_copy(self, source_path: str, destination_path: str, recurse: bool = False) -> None:
        mssparkutils.fs.cp(source_path, destination_path, recurse)

    def fs_move(self, source_path: str, destination_path: str) -> None:
        mssparkutils.fs.mv(source_path, destination_path)

    def fs_list(self, path: str, metadata: bool=False) -> List[Any]:
        entries = mssparkutils.fs.ls(path)
        if metadata:
            return entries
        # note: entries are dicts with .name etc in Scala/Python; for simplicity assume entries have .name
        return [e.name if hasattr(e, 'name') else e for e in entries]

    def fs_rm(self, path: str, recurse: bool = False) -> None:
        mssparkutils.fs.rm(path, recurse)

    def fs_head(self, path: str, max_bytes: int = 65536) -> str:
        return mssparkutils.fs.head(path, max_bytes)

    def fs_read(self, path: str, format: Optional[str] = None) -> Any:
        if format is None:
            fmt = path.split('.')[-1].strip().lower()
            fn = f"config_{str(uuid.uuid4()).replace('-', '')}"
        else:
            fmt = format.strip().lower()
            fn = f"config_{str(uuid.uuid4()).replace('-', '')}.{fmt}"
        if fmt not in ('json', 'txt', 'yaml', 'yml', 'sql'):
            raise NotImplementedError(f"Format '{format}' not supported")
        local = os.path.join(tempfile.gettempdir(), fn)
        self.fs_copy(source_path=path, destination_path=f"file:{local}")
        try:
            with open(local, 'r') as f:
                if fmt == 'json':
                    return json.load(f)
                elif fmt in ('txt', 'sql'):
                    return f.read()
                elif fmt in ('yaml', 'yml'):
                    return yaml.safe_load(f)
        finally:
            try:
                os.remove(local)
            except OSError:
                pass

    def fs_put(self, path: str, content: str, overwrite: bool = False) -> None:
        mssparkutils.fs.put(path, content, overwrite)

    def fs_exists(self, path: str) -> bool:
        return mssparkutils.fs.exists(path)

    fs_cp = fs_copy
    fs_get = fs_read
    fs_ls = fs_list
    fs_mv = fs_move

    # ─── Generic Lakehouse / Catalog Operations ───────────────────────────────
    def get_lakehouse_id(self,
                         lakehouse_name: Optional[str],
                         workspace_id: Optional[str] = "") -> Optional[str]:
        return lakehouse_name

    def lh_get_id(self,
                  name: str,
                  workspace_id: Optional[str] = "") -> Union[str,int,None]:
        return name

    def lh_create(self,
                  name: str,
                  description: str = "",
                  workspace_id: str = "",
                  **kwargs):
        raise NotImplementedError("Lakehouse create not supported via mssparkutils in Synapse")

    def lh_create_if_not_exists(self,
                                name: str,
                                description: str = "",
                                workspace_id: str = "",
                                **kwargs):
        if self.lh_get_id(name=name, workspace_id=workspace_id) == -1:
            self.lh_create(name=name, description=description, workspaceId=workspace_id, **kwargs)
