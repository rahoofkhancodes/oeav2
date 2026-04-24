import json
import os
import shutil
from typing import Any, Dict, List, Optional, Union

import yaml

from oea.core.interfaces.utilities import AbstractPlatformUtils


class LocalUtils(AbstractPlatformUtils):
    """
    Local PlatformUtils implementation.
    Acts as a filesystem + notebook utility layer for local/dev environments.
    """

    def __init__(self):
        pass

    # ─── Generic Utilities ────────────────────────────────────────────
    def create_client(self, config: Dict[str, Any]) -> Any:
        return None

    def get_secret(
        self,
        key_vault: str,
        secret: str,
        linked_service_name: Optional[str] = None,
    ) -> str:
        raise NotImplementedError("Secrets not supported in local mode")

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
        raise NotImplementedError("Notebook execution not supported locally")

    def configure_environment(self, settings: Dict[str, Any]) -> None:
        pass

    def stop_session(self):
        return None

    # ─── Path Helpers ────────────────────────────────────────────────
    def normalize_path(self, path: str) -> str:
        return os.path.abspath(path)

    def is_remote_path(self, path: str) -> bool:
        return False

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
        if recurse and os.path.isdir(source_path):
            shutil.copytree(source_path, destination_path, dirs_exist_ok=True)
        else:
            shutil.copy2(source_path, destination_path)

    def fs_move(self, source_path: str, destination_path: str) -> None:
        shutil.move(source_path, destination_path)

    def fs_list(self, path: str, metadata: bool = False) -> List[Any]:
        if not os.path.exists(path):
            return []

        entries = os.listdir(path)
        if metadata:
            return [
                {
                    "name": e,
                    "isDir": os.path.isdir(os.path.join(path, e)),
                    "size": os.path.getsize(os.path.join(path, e)),
                }
                for e in entries
            ]
        return entries

    def fs_rm(self, path: str, recurse: bool = False) -> None:
        if os.path.isdir(path) and recurse:
            shutil.rmtree(path)
        elif os.path.exists(path):
            os.remove(path)

    def fs_head(self, path: str, max_bytes: int = 65536) -> str:
        with open(path, "r") as f:
            return f.read(max_bytes)

    def fs_read(self, path: str, format: Optional[str] = None) -> Any:
        if format is None:
            format = path.split(".")[-1].lower()

        with open(path, "r") as f:
            if format == "json":
                return json.load(f)
            if format in ("yaml", "yml"):
                return yaml.safe_load(f)
            return f.read()

    def fs_put(self, path: str, content: str, overwrite: bool = False) -> None:
        os.makedirs(os.path.dirname(path), exist_ok=True)
        if os.path.exists(path) and not overwrite:
            raise FileExistsError(path)
        with open(path, "w") as f:
            f.write(content)

    def fs_exists(self, path: str) -> bool:
        return os.path.exists(path)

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
        return lakehouse_name

    def lh_get_id(self, 
                  name: str, 
                  workspace_id: Optional[str] = "") -> Union[str, int, None]:
        return name

    def lh_create(
        self,
        name: str,
        description: str = "",
        workspace_id: str = "",
        **kwargs,
    ):
        raise NotImplementedError("Lakehouse not supported locally")

    def lh_create_if_not_exists(
        self,
        name: str,
        description: str = "",
        workspace_id: str = "",
        **kwargs,
    ):
        return name
