from typing import Any, Dict, List, Optional, Union
from oea.core.interfaces.utilities import AbstractPlatformUtils
import uuid, json, tempfile, os, yaml
import zipfile

try:
    import notebookutils  # Ensure this is available in your Fabric environment
except Exception as error:
    raise error

class FabricPlatformUtils(AbstractPlatformUtils):
    """
    Concrete PlatformUtils for Microsoft Fabric, backed by notebookutils.
    """
    def __init__(self):
        pass

    # ─── Generic Utilities ────────────────────────────────────────────────────
    def create_client(self, config: Dict[str, Any]) -> Any:
        """
        Return notebookutils and treat as client
        """
        return notebookutils

    def get_secret(self, key_vault: str, secret: str) -> str:
        if not key_vault.lower().startswith('https'):
            key_vault = f"https://{key_vault}.vault.azure.net/"
        return notebookutils.credentials.getSecret(key_vault, secret)
    
    def get_token(self, audience) -> str:
        return notebookutils.credentials.getToken(audience)

    def log(self, message: str, level: str = 'INFO') -> None:
        """
        Simple console logging; could be replaced with platform logging.
        """
        print(f"[{level}] {message}")

    def execute_notebook(self, 
                         path: str, 
                         parameters: Dict[str, Any],
                         timeout_seconds: int = 3600) -> None:
        """
        Run another Fabric notebook; timeout default 3600s.
        """
        notebookutils.notebook.run(path, timeout_seconds, parameters)

    def configure_environment(self, settings: Dict[str, Any]) -> None:
        """
        Apply Spark or Python env settings.
        """
        raise NotImplementedError("Configure Environment not supported")
    
    def stop_session(self):
        return notebookutils.session.stop()
    
    # ─── Storage Helpers ─────────────────────────────────────────────────────
    def normalize_path(self, path: str) -> str:
        """
        No-op for Fabric; could expand mount aliases or env vars.
        """
        return path

    def is_remote_path(self, path: str) -> bool:
        """
        Detect abfss://, abfs://, https:// or adls:// URIs.
        """
        return any(path.startswith(p) for p in ("abfss://", "abfs://", "https://", "adls://"))

    def generate_presigned_url(
        self,
        path: str,
        method: str = 'GET',
        expires_in: int = 3600) -> str:
        """
        Fabric’s notebookutils doesn’t natively generate SAS URLs.
        You’d need Azure SDK here; stub out for now.
        """
        raise NotImplementedError("Presigned URLs require Azure SDK integration.")

    def list_mounts(self) -> List[str]:
        """
        Fabric no longer exposes mount listing via notebookutils.
        Stub out or return known mounts from configuration.
        """
        return []

    def resolve_mount_point(self, mount_alias: str) -> str:
        """
        Fabric doesn’t use mounts; return alias or raise.
        """
        return mount_alias

    # ─── Generic Filesystem Operations ───────────────────────────────────────
    def fs_copy(self, source_path: str, destination_path: str, recurse: bool = False) -> None:
        notebookutils.fs.cp(source_path, destination_path, recurse)

    def fs_move(self, source_path: str, destination_path: str) -> None:
        notebookutils.fs.mv(source_path, destination_path)

    def fs_list(self, path: str, metadata: bool) -> List[Any]:
        entries = notebookutils.fs.ls(path)
        if metadata:
            return entries
        return [e.name for e in entries]

    def fs_rm(self, path: str, recurse: bool = False) -> None:
        notebookutils.fs.rm(path, recurse)

    def fs_head(self, path: str, max_bytes: int = 65536) -> str:
        return notebookutils.fs.head(file = path, max_bytes = max_bytes)

    def fs_read(self, path: str, format: Optional[str]=None) -> Any:
        if format is None:
            fmt = path.split('.')[-1].strip().lower()
            fn = f"config_{str(uuid.uuid4()).replace('-', '')}"
        else:
            fmt = format.strip().lower()
            fn = f"config_{str(uuid.uuid4()).replace('-', '')}.{fmt}"
        if fmt not in ('json', 'txt', 'yaml', 'yml', 'sql'):
            raise NotImplementedError(f"Format '{format}' not supported")
        tmp_dir = tempfile.gettempdir()
        local = os.path.join(tmp_dir, fn)
        self.fs_copy(source_path=path, 
                     destination_path=f"file:{local}")
        try:
            with open(local, 'r') as f:
                if fmt == 'json':
                    return json.load(f)
                elif fmt in ('txt', 'csv', 'sql'):
                    return f.read()
                elif fmt in ('yaml', 'yml'):
                    return yaml.safe_load(f)
        finally:
            try:
                os.remove(local)
            except OSError:
                pass        
    
    def fs_put(self, path: str, content: str, overwrite: bool = False) -> None:
        notebookutils.fs.put(file = path, content = content, overwrite = overwrite)
    
    def fs_exists(self, path: str) -> bool:
        return notebookutils.fs.exists(path)

    # def fs_read_and_extract(self,
    #                         zip_path: str,
    #                         cleanup_zip: bool = False):
    #     tmp_dir = tempfile.gettempdir()
    #     fn = f"config_{str(uuid.uuid4()).replace('-', '')}"
    #     local_path = os.path.join(tmp_dir, fn)
    #     self.fs_copy(source_path=zip_path, 
    #                  destination_path=f"file:{local_path}")
    #     if not zip_path.endswith('.zip'):
    #         raise ValueError('Pass a valid zip file location')
    #     with zipfile.ZipFile(local_path, 'r') as z:
    #         z.extractall(tmp_dir)
    #     if cleanup_zip:
    #         self.fs_rm(path=f"file:{local_path}")
    #     return tmp_dir    
    
    fs_cp = fs_copy
    fs_get = fs_read
    fs_ls = fs_list
    fs_mv = fs_move

    # ─── Generic Lakehouse Operations ───────────────────────────────────────
    def get_lakehouse_id(self,
                         lakehouse_name: Optional[str],
                         workspace_id: Optional[str]=""):
        if lakehouse_name is None:
            return lakehouse_name
        workspace_id = "" if workspace_id is None else workspace_id
        return notebookutils.lakehouse.get(name=lakehouse_name,
                                           workspaceId=workspace_id)['id']
    
    def lh_get_id(self,
                  name: str,
                  workspace_id: Optional[str] = "") -> Union[str,int,None]:
        try: 
            workspace_id = "" if workspace_id is None else workspace_id
            return notebookutils.lakehouse.get(name=name,
                                               workspaceId=workspace_id)['id']
        except:
            return -1
    
    def lh_create(self,
                  name: str, 
                  description: str="", 
                  workspace_id: str="",
                  **kwargs):
        notebookutils.lakehouse.create(name=name,
                                       description=description,
                                       workspaceId=workspace_id,
                                       **kwargs)
    
    def lh_create_if_not_exists(self,
                                name: str, 
                                description: str="", 
                                workspace_id: str="",
                                **kwargs):
        lh_exists = self.lh_get_id(name=name,
                                   workspace_id=workspace_id)
        if lh_exists == -1:
            self.lh_create(name=name,
                           description=description,
                           workspaceId=workspace_id,
                           **kwargs)