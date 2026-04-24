from abc import ABC, abstractmethod
from typing import Any, Dict, List, Optional, Tuple, Union
import importlib

T = Any

class AbstractOEACoreEngine(ABC):
    """
    Abstract base for dynamic OEA framework initialization.
    Defines interface for storage, compute, catalog, key vault,
    and platform utilities components, as well as common operations.
    """

    def __init__(
        self,
        configs: Dict[str, Any],
        kernel: Optional[str]=None
    ) -> None:
        self.configs = configs
        self.kernel = kernel
        self._initialize_framework()

    def _initialize_framework(self) -> None:
        """Initialize all engine components in order."""
        self._initialize_storage()
        self._initialize_compute()
        self._initialize_catalog()
        self._initialize_key_vault()
        self._initialize_platform_utils()

    def _dynamic_init(
        self,
        mapping: Dict[T, Tuple[str, str]],
        key: T,
        parameters: Dict[str, Any],
        attribute_name: str
    ) -> None:
        """
        Dynamically import and instantiate a component.
        - mapping: maps key to (module_path, class_name)
        - key: lookup key in mapping
        - parameters: constructor kwargs
        - attribute_name: attribute name to set on self
        """
        module_path, class_name = mapping[key]
        module = importlib.import_module(module_path)
        cls = getattr(module, class_name)
        instance = cls(**parameters) if parameters else cls()
        setattr(self, attribute_name, instance)

    # initialization hooks
    @abstractmethod
    def _initialize_storage(self) -> None:
        """Instantiate and assign self.storage."""
        pass

    @abstractmethod
    def _initialize_compute(self) -> None:
        """Instantiate and assign self.compute."""
        pass

    @abstractmethod
    def _initialize_catalog(self) -> None:
        """Instantiate and assign self.catalog."""
        pass

    @abstractmethod
    def _initialize_key_vault(self) -> None:
        """Instantiate and assign self.key_vault."""
        pass

    @abstractmethod
    def _initialize_platform_utils(self) -> None:
        """Instantiate and assign self.platform_utils."""
        pass
    
    @abstractmethod
    def _patch_docstrings(self) -> None:
        pass 

    # # component properties
    # @property
    # def storage(self) -> Any:
    #     """Underlying storage instance."""
    #     pass

    # @property
    # def compute(self) -> Any:
    #     """Underlying compute engine instance."""
    #     pass

    # @property
    # def catalog(self) -> Any:
    #     """Underlying catalog instance."""
    #     pass

    # @property
    # def key_vault(self) -> Any:
    #     """Underlying key vault utility."""
    #     pass

    # @property
    # def platform_utils(self) -> Any:
    #     """Platform-specific utilities instance."""
    #     pass

    # ──────────── Path & Metadata Utilities ────────────
    @abstractmethod
    def path_exists(self, 
                    path: str) -> bool:
        """Check if a path exists."""
        pass

    @abstractmethod
    def to_url(self,
               path: str,
               url_type: str = 'default',
               lakehouse: Optional[Dict[str,Any]]=None,
               external:bool=True) -> str:
        pass

    @abstractmethod
    def listdir(self, 
                path: str) -> List[str]:
        """List contents of a path."""
        pass

    @abstractmethod
    def remove(self, 
               path: str, 
               recursive: bool = True) -> None:
        """Remove a path, optionally recursively."""
        pass

    @abstractmethod
    def delete_workspace_data(self, 
                              path: str) -> None:
        """Delete data in non-production workspaces only."""
        pass

    @abstractmethod
    def get_folders(self, 
                    path: str,
                    path_options: Optional[Dict[str,Any]]=None) -> List[str]:
        """Return list of subfolder names for a given path."""
        pass

    @abstractmethod
    def get_latest_folder(self, 
                          path: str,
                          path_options: Optional[Dict[str,Any]]=None) -> str:
        """Get the latest (sorted) folder name at a path."""
        pass

    @abstractmethod
    def get_latest_runtime(self, 
                           path: str, 
                           pattern: str,
                           path_options: Optional[Dict[str,Any]]=None) -> Any:
        """Get datetime of latest runtime matching pattern."""
        pass

    @abstractmethod
    def has_children(self, 
                     path: str,
                     path_options: Optional[Dict[str,Any]]=None) -> bool:
        """Return True if the folder contains children."""
        pass

    @abstractmethod
    def has_batch_folder(self, 
                         path: str,
                         path_options: Optional[Dict[str,Any]]=None) -> bool:
        """Detect presence of batch folder under a path."""
        pass

    @abstractmethod
    def get_batch_info(self, 
                       path: str,
                       path_options: Optional[Dict[str,Any]]=None):
        pass
    
    @abstractmethod
    def read_metadata(self, 
                      path: str,
                      path_options: Optional[Dict[str,Any]]=None) -> Dict[str, Any]:
        """Read metadata from storage or URL."""
        pass

    @abstractmethod
    def parse_path(self, 
                   path: str,
                   path_options: Optional[Dict[str,Any]]=None) -> Dict[str, Any]:
        """Parse OEA data lake path into components."""
        pass

    @abstractmethod
    def fix_column_name(self, 
                        name: str) -> str:
        """Sanitize a column name for Parquet compatibility."""
        pass

    # ──────────── Secret & Config Utilities ────────────
    @abstractmethod
    def get_secret(self, 
                   secret: str, 
                   key_vault: Optional[str]=None) -> str:
        """Retrieve secret from key vault."""
        pass
    
    @abstractmethod
    def set_salt(self, 
                 secret: str) -> None:
        pass
    
    @abstractmethod
    def set_workspace(self, 
                      workspace: str) -> None:
        """Switch engine to a different workspace context."""
        pass

    # ──────────── Data Operations ────────────
    @abstractmethod
    def load(self, 
             source: Union[str, List[str]], 
             source_options: Optional[Dict[str,Any]]=None,
             *args, 
             **kwargs) -> Any:
        """Load data from storage via compute engine."""
        pass

    @abstractmethod
    def unload(self, 
               dataframe: Any,
               destination: Union[str, List[str]],
               destination_options: Optional[Dict[str,Any]]=None,
               external:bool=True,
               *args, 
               **kwargs) -> None:
        """Write data to storage via compute engine."""
        pass

    read = load
    write = unload

    @abstractmethod
    def display(self, 
                path,
                path_options: Optional[Dict[str,Any]]=None,
                *args, 
                **kwargs) -> Any:
        """Display data for interactive sessions."""
        pass

    @abstractmethod
    def query(self, 
              source, 
              source_options: Optional[Dict[str,Any]]=None,
              *args, 
              **kwargs) -> Any:
        """Run a query against the compute engine."""
        pass

    @abstractmethod
    def get_incremental_changes(
        self,
        source: Union[str, List[str]],
        destination: str,
        source_options: Optional[Dict[str,Any]]=None,
        destination_options: Optional[Dict[str,Any]]=None,
        *args,
        **kwargs
    ) -> Any:
        """Fetch incremental changes between source and destination."""
        pass

    # ──────────── Dataframe & Schema Utilities ────────────
    @abstractmethod
    def to_dataframe_schema(self, 
                            schema_definition: Any) -> Any:
        """Convert OEA schema definition to Spark schema."""
        pass

    @abstractmethod
    def pseudonymize(
        self,
        dataframe: Any,
        metadata: List[Any]
    ) -> Tuple[Any, Any]:
        """Pseudonymize dataframe and produce lookup table."""
        pass

    @abstractmethod
    def get_datetime(self, 
                     pattern: str) -> str:
        """Generate a datetime string for audit/logging."""
        pass

    # ──────────── Transformation Utilities ────────────
    @abstractmethod
    def add_missing_columns(*args, **kwargs) -> Any:
        """Ensure all schema fields exist in dataframe, filling nulls for missing columns."""
        pass

    @abstractmethod
    def enrich_with_metadata(
        self,
        dataframe: Any,
        metadata: Dict[str, Any],
        overwrite: bool = False
    ) -> Any:
        """Add constant metadata columns to dataframe, optionally overwriting existing."""
        pass

    @abstractmethod
    def generate_record_hash(self, *args, **kwargs) -> Any:
        """Generate an arbitrary hash column based on all but excluded fields."""
        pass

    @abstractmethod
    def generate_surrogate_key(self, *args, **kwargs) -> Tuple[Any, Union[str, List[str], None]]:
        """Optionally generate surrogate key column(s) based on primary key(s)."""
        pass

    @abstractmethod
    def generate_composite_key(self, *args, **kwargs) -> Any:
        """Concatenate multiple columns into a single composite Key."""
        pass

    @abstractmethod
    def drop_duplicates(
        self,
        dataframe: Any,
        keys: Union[str,List[str]],
        drop_method: str,
        ordering_column: Optional[str] = None,
        **params: Any
    ) -> Any:
        """Drop duplicates by specified key(s), optionally within partitions."""
        pass

    @abstractmethod
    def rename_ingestion_metadata(
        self,
        dataframe: Any,
        destination_table: str,
        default_values: Dict[str, Any],
        partition_keys: List[str]
    ) -> Any:
        """Rename or inject ingestion metadata columns based on destination context."""
        pass

    # ──────────── Write Patterns: upsert, overwrite, append, delete ────────────
    @abstractmethod
    def upsert(self, 
               dataframe: Any,
               destination: Union[str, List[str]],
               destination_options: Optional[Dict[str,Any]]=None,
               *args, 
               **kwargs) -> Optional[Dict[Any, Any]]:
        """Upsert DataFrame into destination."""
        pass

    @abstractmethod
    def delete_then_insert(self, 
                           dataframe: Any,
                           keys:List[str],
                           destination: Union[str, List[str]], 
                           destination_options: Optional[Dict[str,Any]]=None,
                           partitioned:bool=True,
                           partition_keys:List[str]=[],
                           *args, 
                           **kwargs) -> Optional[Dict[Any, Any]]:
        """Upsert DataFrame into destination."""
        pass

    @abstractmethod
    def overwrite(self, 
                  dataframe: Any,
                  destination: Union[str, List[str]],
                  destination_options: Optional[Dict[str,Any]]=None,
                  *args, 
                  **kwargs) -> Optional[Dict[Any, Any]]:
        """Overwrite destination with DataFrame."""
        pass

    @abstractmethod
    def append(self, 
               dataframe: Any,
               destination: Union[str, List[str]],
               destination_options: Optional[Dict[str,Any]]=None,
               *args, 
               **kwargs) -> Optional[Dict[Any, Any]]:
        """Append DataFrame to destination."""
        pass

    @abstractmethod
    def delete(self, 
               destination,
               destination_options: Optional[Dict[str,Any]]=None,
               *args, 
               **kwargs) -> Optional[Dict[Any, Any]]:
        """Delete records matching expression from destination."""
        pass

    # ──────────── Streaming & Batch Transfer ────────────
    @abstractmethod
    def checkpointed_transfer(self, 
                              source: Union[str, List[str]],
                              destination: Union[str, List[str]],
                              checkpoint_location: str,
                              source_options: Optional[Dict[str,Any]]=None,
                              destination_options: Optional[Dict[str,Any]]=None,
                              checkpoint_location_options: Optional[Dict[str,Any]]=None,
                              *args, 
                              **kwargs) -> Dict[Any,Any]:
        """Run incremental streaming with checkpoint support."""
        pass

    process = checkpointed_transfer

    # ──────────── Catalog Management ────────────
    @abstractmethod
    def register_external_table(self, 
                                identifier: str,
                                location: str,
                                location_options: Optional[Dict[str,Any]] = None,
                                *args, 
                                **kwargs) -> None:
        """Register a new table in the catalog."""
        pass

    @abstractmethod
    def drop_table(self, *args, **kwargs) -> None:
        """Remove a table from the catalog."""
        pass

    @abstractmethod
    def drop_database(self, *args, **kwargs) -> None:
        """Remove a database from the catalog."""
        pass

    # ──────────── Delegated Operations ────────────
    @abstractmethod
    def land(self, 
             client: Any, 
             **params: Any) -> Any:
        """Delegate 'land' operation to client."""
        pass

    @abstractmethod
    def ingest(self, 
               *args,
               **kwargs) -> Any:
        """Perform high-level ingest operation."""
        pass

    @abstractmethod
    def refine(self, 
               client: Any, 
               **params: Any) -> Any:
        """Delegate 'refine' operation to client."""
        pass
