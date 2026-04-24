import pytest
from oea.tests.dummy_secrets import DummySecretsManager

@pytest.fixture(scope="function")
def dummy_secrets():
    return DummySecretsManager()

def test_create_and_get_secret(dummy_secrets):
    dummy_secrets.create_secret("api_key", "12345")
    assert dummy_secrets.get_secret("api_key") == "12345"

def test_update_secret(dummy_secrets):
    dummy_secrets.create_secret("token", "abc")
    dummy_secrets.update_secret("token", "xyz")
    assert dummy_secrets.get_secret("token") == "xyz"

def test_delete_secret(dummy_secrets):
    dummy_secrets.create_secret("temp", "delete-me")
    dummy_secrets.delete_secret("temp")
    assert dummy_secrets.secret_exists("temp") is False

def test_list_secrets(dummy_secrets):
    dummy_secrets.create_secret("secret1", "val1")
    dummy_secrets.create_secret("secret2", "val2")
    secrets = dummy_secrets.list_secrets()
    assert "secret1" in secrets
    assert "secret2" in secrets

def test_rotate_and_versions(dummy_secrets):
    dummy_secrets.create_secret("rotate", "v1")
    dummy_secrets.rotate_secret("rotate", "v2")
    versions = dummy_secrets.get_secret_versions("rotate")
    assert len(versions) == 2
    assert dummy_secrets.get_secret_version("rotate", versions[1]) == "v2"

def test_enable_disable_versions(dummy_secrets):
    dummy_secrets.create_secret("env_key", "initial")
    dummy_secrets.enable_secret_version("env_key", "v1")
    dummy_secrets.disable_secret_version("env_key", "v1")
    meta = dummy_secrets.get_secret_metadata("env_key")
    assert meta["enabled"] == "v1"
    assert meta["disabled"] == "v1"
