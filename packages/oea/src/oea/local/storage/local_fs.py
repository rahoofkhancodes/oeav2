import os
import shutil
from typing import Any, Dict, List, Optional
import re

from oea.core.interfaces.storage import AbstractCloudStorageIO


class LocalFileSystemStorageIO(AbstractCloudStorageIO):
    """
    Local filesystem implementation of CloudStorageIO.
    Mirrors ADLSGen2StorageIO behavior for local development.
    """

    def __init__(
        self,
        config: Optional[Dict[str, Any]] = None,
        protocol: Optional[str] = "file",
        platform_utils: Optional[Any] = None,
    ) -> None:
        self.config = config or {}
        self.protocol = protocol or "file"
        self.platform_utils = None  # not used locally
        self.root_dir = self.config.get("root_dir", "/tmp/oea")
        os.makedirs(self.root_dir, exist_ok=True)
        self._initialize_client()

    # ────────────────────────────────────────────────────────────────
    # Client
    # ────────────────────────────────────────────────────────────────

    def _create_default_client(self) -> Any:
        return None  # no client needed

    # ────────────────────────────────────────────────────────────────
    # Core Storage Operations
    # ────────────────────────────────────────────────────────────────

    def upload(self, path: str, content: Any, overwrite: bool = False, **_) -> None:
        full_path = self.get_url(path)
        os.makedirs(os.path.dirname(full_path), exist_ok=True)

        if os.path.exists(full_path) and not overwrite:
            raise FileExistsError(full_path)

        mode = "wb" if isinstance(content, (bytes, bytearray)) else "w"
        with open(full_path, mode) as f:
            f.write(content)

    def download(self, path: str, format: Optional[str] = None, **_) -> Any:
        full_path = self.get_url(path)
        with open(full_path, "r") as f:
            return f.read()

    def list(self, path: str, recurse: bool = False) -> List[str]:
        full_path = self.get_url(path)
        if not recurse:
            return os.listdir(full_path)

        results = []
        for root, _, files in os.walk(full_path):
            for f in files:
                results.append(os.path.join(root, f))
        return results

    def exists(self, path: str) -> bool:
        return os.path.exists(self.get_url(path))

    def delete(self, path: str, recurse: bool = False) -> None:
        full_path = self.get_url(path)
        if os.path.isdir(full_path) and recurse:
            shutil.rmtree(full_path)
        elif os.path.isfile(full_path):
            os.remove(full_path)

    def copy(
        self, source_path: str, destination_path: str, recurse: bool = False, **_
    ) -> None:
        src = self.get_url(source_path)
        dst = self.get_url(destination_path)
        os.makedirs(os.path.dirname(dst), exist_ok=True)

        if recurse and os.path.isdir(src):
            shutil.copytree(src, dst, dirs_exist_ok=True)
        else:
            shutil.copy(src, dst)

    def read_file_chunk(self, path: str, max_bytes: int = 65536) -> str:
        full_path = self.get_url(path)
        with open(full_path, "r") as f:
            return f.read(max_bytes)

    # Aliases (same as ADLS)
    read = download
    write = upload
    remove = delete

    # ────────────────────────────────────────────────────────────────
    # URL / Path Handling
    # ────────────────────────────────────────────────────────────────

    def _validate_logical_lakehouse_name(self, logical_lakehouse: str):
        pattern = re.compile(r"^(system|checkpoint|raw|bronze|bronzestaging|silver|gold)_",
                             re.IGNORECASE)
        if not pattern.match(logical_lakehouse):
            raise ValueError("Logical Lakehouse must be under system_, raw_, bronze_, silver_, or gold_ root")

    def to_url(
        self,
        root_level: str,
        sub_level: Optional[str],
        relative_path: Optional[str] = None,
        path: Optional[str] = None,
        external: bool = True,
        stage_isolation: bool = True,
    ) -> str:
        # 1. If relative_path is missing, fall back to path
        if not relative_path:
            relative_path = path

        # 2. If still None / empty, return root
        if not relative_path:
            return root_level

        # 3. SHORT-CIRCUIT: already a resolved local filesystem path
        if isinstance(relative_path, str) and relative_path.startswith("/opt/oeav2"):
            return relative_path

        # ---- original logic unchanged below ----
        relative_path = relative_path.lstrip("/")

        parts = [root_level]
        parts.append("Lakehouses")

        if sub_level:
            sub_level = sub_level.lstrip("/")
            logical_lakehouse = sub_level[len("lakehouse_"):] if sub_level.lower().startswith("lakehouse_") else sub_level
            self._validate_logical_lakehouse_name(logical_lakehouse=logical_lakehouse)
            if stage_isolation:
                stage_name = logical_lakehouse.split("_")[0]
                parts.extend(
                    [
                        f"stage.{stage_name}",
                        sub_level,
                    ]
                )
            else:
                parts.append(sub_level)

        if relative_path:
            parts.append(relative_path)

        return os.path.join(*parts)

    def get_url(self, path: str, expires_in: Optional[int] = None) -> str:
        if path.startswith(self.root_dir):
            return path
        return os.path.join(self.root_dir, path.lstrip("/"))

    # ────────────────────────────────────────────────────────────────

    def multipart_upload(self, *_, **__) -> Dict[str, Any]:
        raise NotImplementedError("Multipart upload not supported for local FS")
