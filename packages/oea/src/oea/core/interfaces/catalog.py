from abc import ABC, abstractmethod
from typing import Any, Dict, List, Optional, TypeVar

T = TypeVar('T', bound='AbstractDataCatalog')

class AbstractDataCatalog(ABC):
    """
    Abstract base class for data‐catalog services (e.g. AWS Glue, OneLake),
    with full support for namespaced identifiers of the form
      catalog.schema.table
    """

    @classmethod
    def create_catalog(cls, 
                       config: Optional[Dict[str, Any]] = None) -> 'AbstractDataCatalog':
        return cls(config)  # type: ignore

    @abstractmethod
    def __init__(self, 
                 config: Optional[Dict[str, Any]] = None,
                 key_vault_manager: Any = None) -> None:
        self.config = config or {}
        self.key_vault_manager = key_vault_manager
    
    def _parse_identifier(identifier: str, *args, **kwargs) -> Dict[str, Optional[str]]:
        pass
    
    @abstractmethod
    def register_external_table(
        self, 
        identifier: str,
        location: str,
        table_definition: Optional[Dict[str, Any]]=None,
        table_properties: Optional[Dict[str, Any]]=None,
        overwrite: bool = False,
        *args, 
        **kwargs) -> None:
        """
        Register a new table given a fully-qualified identifier.

        :param identifier: e.g. 'catalog.schema.table' (or 'schema.table' using default_catalog)
        :param schema: dict of column→type
        :param location: underlying storage location
        :param table_properties: extra catalog options
        """

    @abstractmethod
    def get_table(
        self,
        identifier: str) -> Dict[str, Any]:
        """
        Retrieve metadata for a namespaced table.
        :param identifier: 'catalog.schema.table'
        :returns: metadata dict
        """

    @abstractmethod
    def list_tables(
        self,
        namespace: str) -> List[str]:
        """
        List all tables in a given namespace.
        :param namespace: 'catalog.schema' or just 'schema' (uses default_catalog)
        """

    @abstractmethod
    def update_table(
        self,
        identifier: str,
        table_definition: Optional[Dict[str, Any]] = None,
        location: Optional[str] = None,
        options: Optional[Dict[str, Any]] = None) -> None:
        """
        Update table metadata.
        :param identifier: 'catalog.schema.table'
        """

    @abstractmethod
    def drop_table(
        self,
        identifier: str) -> None:
        """
        Delete a table from the catalog.
        :param identifier: 'catalog.schema.table'
        """