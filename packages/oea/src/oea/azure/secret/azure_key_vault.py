from typing import Any, Dict, Optional, Union, List
from azure.identity import ClientSecretCredential, ManagedIdentityCredential, DefaultAzureCredential, EnvironmentCredential
from oea.core.interfaces.secret import AbstractSecretsManager
from oea.core.interfaces.utilities import AbstractPlatformUtils
from copy import deepcopy

class AzureKeyVault(AbstractSecretsManager):
    """
    Concrete OneLakeStAzureSecretsorageIO implemented via PlatformUtils (e.g. Fabric notebookutils).
    All secrets methods delegate to platform_utils. As defualt credentials don't work in synapse notebooks,
    Future implementations may use a different client.
    """
    def __init__(
        self,
        config: Optional[Dict[str, Any]] = None,
        platform_utils: Optional[AbstractPlatformUtils] = None,
        prefer_platform_utils: bool = True
    ) -> None:
        """
        :param config: Generic storage configuration (credentials, endpoints, etc.)
        :param protocol: URI scheme or storage protocol to use in URL generation
        :param platform_utils: Optional utilities for platform-specific enhancements
        """
        self.config = config or {}
        if not self.config.get('key_vault'):
            raise ValueError("Mandatory config 'key_vault' not specified for key vault")
        self.platform_utils = platform_utils
        self.use_platform_utils = bool(prefer_platform_utils and platform_utils)
        self.clients = {}
        self.default_client = self._create_default_client()

    def _create_default_client(self):
        return self._get_client(config=self.config) 

    def _get_client(self,
                       config: Optional[Dict[str, Any]]=None) -> Any:
        if self.use_platform_utils:
            return None   
        from azure.keyvault.secrets import SecretClient
        key_vault = config.get("key_vault")
        if key_vault in self.clients:
            return self.clients[key_vault]
        if not key_vault:
            raise ValueError("'key_vault' must be provided in config")
        if not key_vault.startswith('https://'):
            key_vault_url = f"https://{key_vault}.vault.azure.net"
        else:
            key_vault_url = key_vault
        auth_mode = config.get("auth", {}).get("mode")
        if auth_mode == 'managed_identity':
            credential = ManagedIdentityCredential()
        elif auth_mode == 'env':
            # load_dotenv(override=True)
            credential = EnvironmentCredential()
        elif auth_mode == "default":
            credential = DefaultAzureCredential()
        else:
            raise ValueError(
                "key_vault.auth.mode must be one of ['managed_identity', 'env', 'default']"
            )    
    
        self.clients[key_vault] = SecretClient(
                vault_url=key_vault_url,
                credential=credential
            ) 
        return self.clients[key_vault] # Cache key is vault name only because auth mode is invariant per vault by design

    
    def get_secret(self, name: str, 
                   key_vault: Optional[str] = None, 
                   version: Optional[str] = None) -> Union[str, bytes]:
         # delegate to generic put
        key_vault = key_vault or self.config['key_vault']
        if version is not None:
            raise NotImplementedError('Only current version of secret is supported.') 
        if self.use_platform_utils:
            return self.platform_utils.get_secret(key_vault, name)
        # TODO: 2026-01-09: Make it more general
        config = deepcopy(self.config)
        config['key_vault'] = key_vault 
        return self._get_client(config=config).get_secret(name).value
    
    def create_secret(self, name: str, value: str, metadata=None, overwrite=False):
        # delegate to generic put
        raise NotImplementedError()
    
    def list_secrets(self, prefix: Optional[str] = None) -> List[str]:  
        # delegate to generic list
        raise NotImplementedError()
    
    def delete_secret(self, name: str, force: bool = False):
        # delegate to generic delete
        raise NotImplementedError()
    
    def update_secret(self, name: str, value: str, metadata=None):  
        # delegate to generic update
        raise NotImplementedError()

    def secret_exists(self, name): raise NotImplementedError()
    def get_secret_metadata(self, name): raise NotImplementedError()
    def rotate_secret(self, name, new_value): raise NotImplementedError()
    def get_secret_versions(self, name): raise NotImplementedError()
    def get_secret_version(self, name, version): raise NotImplementedError()
    def delete_secret_version(self, name, version): raise NotImplementedError()
    def enable_secret_version(self, name, version): raise NotImplementedError()
    def disable_secret_version(self, name, version): raise NotImplementedError()



    