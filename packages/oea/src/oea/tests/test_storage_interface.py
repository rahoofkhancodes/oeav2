import pytest
from typing import Any, Dict, List, Optional, Union
from oea.core.interfaces.storage import AbstractCloudStorageIO

class DummyStorage(AbstractCloudStorageIO):
    def _create_default_client(self) -> Any:
        return "dummy_client"

    def upload(self, path: str, content: Any, overwrite: bool = False, **options: Any) -> None:
        self._uploaded = (path, content)

    def download(self, path: str, **options: Any) -> str:
        return f"downloaded: {path}"

    def list(self, path: Optional[str] = None, recursive: bool = False) -> List[str]:
        return ["file1.txt", "file2.csv"]

    def exists(self, path: str) -> bool:
        return path == "file1.txt"

    def delete(self, path: Union[str, List[str]], recursive: bool = False) -> None:
        self._deleted = path

    def copy(self, source_path: str, destination_path: str, **options: Any) -> None:
        self._copied = (source_path, destination_path)

    def to_url(self, root_level: str, sub_level: str, relative_path: str) -> str:
        return f"dummy://{root_level}/{sub_level}/{relative_path}"

    def get_url(self, path: str, expires_in: Optional[int] = None) -> str:
        return self.to_url("root", "sub", path)

    def multipart_upload(self, path: str, content: Any, chunk_size: int = 8 * 1024 * 1024, **options: Any) -> Dict[str, Any]:
        return {"status": "uploaded", "chunks": 1}


@pytest.fixture
def dummy_storage():
    return DummyStorage(config={}, protocol="dummy")


def test_upload_behavior(dummy_storage):
    dummy_storage.upload("path/file.txt", "hello")
    assert dummy_storage._uploaded == ("path/file.txt", "hello")


def test_download_returns_expected_string(dummy_storage):
    result = dummy_storage.download("myfile.csv")
    assert "downloaded:" in result


def test_list_returns_files(dummy_storage):
    result = dummy_storage.list()
    assert isinstance(result, list)
    assert "file1.txt" in result


def test_exists_check(dummy_storage):
    assert dummy_storage.exists("file1.txt") is True
    assert dummy_storage.exists("nonexistent.txt") is False


def test_url_generation(dummy_storage):
    url = dummy_storage.to_url("bucket", "folder", "data.csv")
    assert url == "dummy://bucket/folder/data.csv"


def test_get_url_uses_to_url(dummy_storage):
    url = dummy_storage.get_url("data.csv")
    assert "dummy://" in url


def test_multipart_upload_returns_status(dummy_storage):
    result = dummy_storage.multipart_upload("hugefile.zip", "dummy-content")
    assert result["status"] == "uploaded"
