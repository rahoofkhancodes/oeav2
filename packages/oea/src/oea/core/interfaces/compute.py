from abc import ABC, abstractmethod
from typing import Optional, Union, List, Any, Dict, Type, TypeVar, Literal

T = TypeVar('T', bound='AbstractComputeEngine')

class AbstractComputeEngine(ABC):
    """
    Unified abstract base class defining both table-format I/O and compute operations:
    - load/unload/display for table-formats
    - upsert/overwrite/append/delete with pluggable table formats (e.g., 'delta', 'iceberg', 'hudi')
    """

    @classmethod
    def create_engine(cls: Type[T], 
                      config: Optional[Dict[str, Any]] = None) -> T:
        """Factory to instantiate an engine with given config."""
        return cls(config)  # type: ignore

    @abstractmethod
    def __init__(self, 
                 config: Optional[Dict[str, Any]] = None,
                 session: Optional[Any] = None) -> None:
        """Initialize engine with optional configuration settings."""
        self.config = config or {}
        if self.session is not None:
            self.session = session

    @abstractmethod
    def get_session(self) -> Any:
        """
        Return the underlying engine/session/connection object
        (e.g. SparkSession, Dask-SQL Session, DuckDB Session, etc.).
        """
        pass

    @property
    @abstractmethod
    def supported_formats(self) -> List[str]:
        """List of raw formats supported by this engine (e.g., 'csv', 'parquet', 'delta')."""
        pass
    
    @property
    @abstractmethod
    def supported_table_formats(self) -> List[str]:
        """List of raw formats supported by this engine (e.g., 'delta', 'iceberg', 'hudi')."""
        pass

    @property
    @abstractmethod
    def default_format(self) -> str:
        """Default table format if none is specified."""
        pass

    @abstractmethod
    def load(
        self,
        source: Union[str, List[str]],
        format: Optional[str] = None,
        filter_expr: Optional[str] = None,
        options: Optional[Dict[str, Any]] = None) -> Any:
        """Load data from source URL(s) in specified table format."""
        pass

    @abstractmethod
    def unload(
        self,
        dataframe: Any,
        destination: Union[str, List[str]],
        format: Optional[str] = None,
        options: Optional[Dict[str, Any]] = None) -> None:
        """Write DataFrame to destination URL(s) in specified table format."""
        pass

    @abstractmethod
    def read_stream(self,
                    source,
                    format,
                    schema,
                    options) -> Any:
        pass
    @abstractmethod
    def display(
        self,
        location: Union[str, List[str]] = None,
        dataframe: Optional[Any] = None,
        format: str = 'delta',
        num_rows: int = 20,
        options: Optional[Dict[str, Any]] = None) -> Any:
        """Read and display a sample of data from URL(s)."""
        pass

    @abstractmethod
    def upsert(
        self,
        dataframe: Any,
        destination: Union[str, List[str]],
        save_as_table: bool,
        keys: Union[str, List[str]],
        format: str,
        partitioned: bool = False,
        partition_keys: Optional[Union[str, List[str]]] = None,
        prune_expr: Optional[str] = None,
        enable_surrogate_key: bool = False,
        surrogate_key: str = '_META_SURROGATE_KEY',
        compare_hash: bool = False,
        drop_duplicates: bool = False,
        compare_fields: Optional[Union[str, List[str]]] = None,
        update_fields: Optional[Union[str, List[str]]] = None,
        insert_fields: Optional[Union[str, List[str]]] = None,
        ignore_fields: Optional[Union[str, List[str]]] = None,
        merge_deletes:bool=False,
        obfuscation_flag: bool = False,
        obfuscation_fields_map: Optional[Dict[str, str]] = None,
        options: Optional[Dict[str, Any]] = None) -> Optional[Dict[str, str]]:
        """Upsert DataFrame (update or insert) in given table_format."""
        pass

    @abstractmethod
    def overwrite(
        self,
        dataframe: Any,
        destination: Union[str, List[str]],
        save_as_table: bool,
        format: str,
        partitioned: bool = False,
        partition_keys: Optional[Union[str, List[str]]] = None,
        prune_expr: Optional[None]=None,
        enable_surrogate_key: bool = False,
        surrogate_key: str='_META_SURROGATE_KEY',
        obfuscation_flag: bool = False,
        obfuscation_fields_map: Optional[Dict[str, str]] = None,
        options: Optional[Dict[str, Any]] = None) -> Optional[Dict[str, str]]:
        """Overwrite existing data at destination in given table_format."""
        pass

    @abstractmethod
    def append(
        self,
        dataframe: Any,
        destination: Union[str, List[str]],
        save_as_table: bool,
        format: str,
        partitioned: bool = False,
        partition_keys: Optional[Union[str, List[str]]] = None,
        obfuscation_flag: bool = False,
        obfuscation_fields_map: Optional[Dict[str, str]] = None,
        options: Optional[Dict[str, Any]] = None) -> Optional[Dict[str, str]]:
        """Append rows in DataFrame to destination in given table_format."""
        pass

    @abstractmethod
    def delete(
        self,
        destination: Union[str, List[str]],
        delete_expr: str,
        format: str,
        options: Optional[Dict[str, Any]] = None) -> Optional[Dict[str, str]]:
        """Delete records matching expression from destination in given table_format."""
        pass
    
    @abstractmethod
    def sql(self,
            query: str) -> Any:
        """SQL Interface for the compute engine"""
        pass

    @abstractmethod
    def query(self,
              source: str = None,
              predicates: Union[str, List[str]] = None, 
              sql_query: str = None, 
              format: str = None) -> Any:
        pass

    @abstractmethod
    def checkpointed_transfer(self, 
               source: Union[str,List[str]],
               destination: Union[str,List[str]],
               checkpoint_location: str,
               source_format: str,
               destination_format: str,
               hash_fields: Optional[Union[str,List[str]]], 
               synthetic_key_components: Optional[List[str]],
               partition_keys: Union[str,List[str]], 
               read_options: Optional[Dict[str,Any]],
               write_options: Optional[Dict[str,Any]],
               metadata_map: Dict[str,Any],
               path_field_map: Union[Dict[str,str], List[Dict[str,str]]],
               streaming_dataframe: Optional[Any]=None,
               schema: Optional[Any]=None,
               force_string_schema: bool = False,
               select_columns: Optional[List[str]]=None,
               parse_schema_dict: bool = False,
               repartition: Optional[int]=None,
               debug: bool = False,
               **params: Any) -> Dict[Any, Any]:
        pass
    
    @abstractmethod
    def get_incremental_changes(
        self,
        source: Union[str, List[str]],
        destination: str,
        keys: Union[str, List[str]],
        watermark_field: str,
        drop_duplicates: bool=False,
        fail_on_no_watermak_field: bool=True,
        source_filter: Optional[str]=None,
        destination_filter: Optional[str]=None) -> Any:
        pass
    
    @abstractmethod
    def has_column(self,
                     dataframe: Any,
                     column: str):
        pass
    
    @abstractmethod
    def add_metadata(self,
                     dataframe: Any,
                     metadata_map: Dict[str, Any]):
        pass
    
    @abstractmethod
    def get_new_or_updated_records(self,
                                    dataframe: Any,
                                    destination: str,
                                    keys: Union[str, List[str]],
                                    format: str,
                                    compare_fields: Union[str, List[str]],
                                    cache_result: Optional[bool]):
        pass
    
    @abstractmethod
    def drop_duplicates(
        self,
        dataframe: Any,
        keys: Union[str,List[str]],
        drop_method: str,
        ordering_column: Optional[str] = None,
        **params: Any) -> Any:
        """Drop duplicates by specified key(s), optionally within partitions."""
        pass

    @abstractmethod
    def enforce_schema(self,
                       dataframe: Any, 
                       schema: Any,
                       apply_schema_to_nested_fields: bool=False,
                       force_json_serialize_fields: Optional[List[str]]=None,
                       behavior: Literal['legacy', 'new', None]='legacy'):
        pass
    
    @abstractmethod
    def filter_by_watermark(self,
                            dataframe: Any,
                            watermark_column: str,
                            watermark_type: str,
                            watermark_format: str,
                            old_watermark: Union[str,int],
                            new_watermark: Union[str,int],
                            buffer_period_days: Union[str,int],
                            bypass_buffering:bool=False,
                            days_since_no_watermark_change: Optional[int]=None):
        pass
        
    # Per-format helper stubs declared abstract to enforce implementation
    @abstractmethod
    def _delta_upsert(self, 
                      dataframe: Any, 
                      destination: Union[str, List[str]],
                      keys: Union[str, List[str]], 
                      partitioned: bool,
                      partition_keys: Optional[Union[str, List[str]]], 
                      prune_expr: Optional[str],
                      update_fields: Optional[Union[str, List[str]]],
                      insert_fields: Optional[Union[str, List[str]]],
                      save_as_table: bool,
                      options: Optional[Dict[str, Any]]) -> Optional[Dict[str, str]]:
        """Delta Lake specific upsert implementation."""
        pass

    @abstractmethod
    def _iceberg_upsert(self, 
                        dataframe: Any, 
                        destination: Union[str, List[str]],
                        keys: Union[str, List[str]], 
                        partitioned: bool,
                        partition_keys: Optional[Union[str, List[str]]], 
                        prune_expr: Optional[str],
                        update_fields: Optional[Union[str, List[str]]],
                        insert_fields: Optional[Union[str, List[str]]],
                        save_as_table: bool,
                        options: Optional[Dict[str, Any]]) -> Optional[Dict[str, str]]:
        """Apache Iceberg specific upsert implementation."""
        pass

    @abstractmethod
    def _hudi_upsert(self, 
                     dataframe: Any, 
                     destination: Union[str, List[str]],
                     keys: Union[str, List[str]], 
                     partitioned: bool,
                     partition_keys: Optional[Union[str, List[str]]], 
                     prune_expr: Optional[str],
                     update_fields: Optional[Union[str, List[str]]],
                     insert_fields: Optional[Union[str, List[str]]],
                     save_as_table: bool,
                     options: Optional[Dict[str, Any]]) -> Optional[Dict[str, str]]:
        """Apache Hudi specific upsert implementation."""
        pass

    @abstractmethod
    def _generic_overwrite(self, 
                         dataframe: Any, 
                         destination: Union[str, List[str]],
                         format: str,
                         partitioned: bool, 
                         partition_keys: Optional[Union[str, List[str]]],
                         save_as_table: bool,
                         options: Optional[Dict[str, Any]]) -> Optional[Dict[str, str]]:
        pass
    
    @abstractmethod
    def _delta_overwrite(self, 
                         dataframe: Any, 
                         destination: Union[str, List[str]],
                         partitioned: bool, 
                         partition_keys: Optional[Union[str, List[str]]],
                         save_as_table: bool,
                         options: Optional[Dict[str, Any]]) -> Optional[Dict[str, str]]:
        """Delta Lake overwrite implementation."""
        pass

    @abstractmethod
    def _iceberg_overwrite(self, 
                           dataframe: Any, 
                           destination: Union[str, List[str]],
                           partitioned: bool, 
                           partition_keys: Optional[Union[str, List[str]]],
                           save_as_table: bool,
                           options: Optional[Dict[str, Any]]) -> Optional[Dict[str, str]]:
        """Apache Iceberg overwrite implementation."""
        pass

    @abstractmethod
    def _hudi_overwrite(self, 
                        dataframe: Any, 
                        destination: Union[str, List[str]],
                        partitioned: bool, 
                        partition_keys: Optional[Union[str, List[str]]],
                        save_as_table: bool,
                        options: Optional[Dict[str, Any]]) -> Optional[Dict[str, str]]:
        """Apache Hudi overwrite implementation."""
        pass

    @abstractmethod
    def _generic_append(self, 
                      dataframe: Any, 
                      destination: Union[str, List[str]],
                      format: str,
                      partitioned: bool, 
                      partition_keys: Optional[Union[str, List[str]]],
                      save_as_table: bool,
                      options: Optional[Dict[str, Any]]) -> Optional[Dict[str, str]]:
        pass
   
    @abstractmethod
    def _delta_append(self, 
                      dataframe: Any, 
                      destination: Union[str, List[str]],
                      partitioned: bool, 
                      partition_keys: Optional[Union[str, List[str]]],
                      save_as_table: bool,
                      options: Optional[Dict[str, Any]]) -> Optional[Dict[str, str]]:
        """Delta Lake append implementation."""
        pass

    @abstractmethod
    def _iceberg_append(self, 
                        dataframe: Any, 
                        destination: Union[str, List[str]],
                        partitioned: bool, 
                        partition_keys: Optional[Union[str, List[str]]],
                        save_as_table: bool,
                        options: Optional[Dict[str, Any]]) -> Optional[Dict[str, str]]:
        """Apache Iceberg append implementation."""
        pass

    @abstractmethod
    def _hudi_append(self, 
                     dataframe: Any, 
                     destination: Union[str, List[str]],
                     partitioned: bool, 
                     partition_keys: Optional[Union[str, List[str]]],
                     save_as_table: bool,
                     options: Optional[Dict[str, Any]]) -> Optional[Dict[str, str]]:
        """Apache Hudi append implementation."""
        pass

    @abstractmethod
    def _delta_delete(self, 
                      destination: Union[str, List[str]],
                      delete_expr: str, 
                      options: Optional[Dict[str, Any]]) -> Optional[Dict[str, str]]:
        """Delta Lake delete implementation."""
        pass

    @abstractmethod
    def _iceberg_delete(self, 
                        destination: Union[str, List[str]],
                        delete_expr: str, 
                        options: Optional[Dict[str, Any]]) -> Optional[Dict[str, str]]:
        """Apache Iceberg delete implementation."""
        pass

    @abstractmethod
    def _hudi_delete(self, 
                     destination: Union[str, List[str]],
                     delete_expr: str, 
                     options: Optional[Dict[str, Any]]) -> Optional[Dict[str, str]]:
        """Apache Hudi delete implementation."""
        pass
    
    @abstractmethod
    def _validate_table_format(self, 
                               format: str) -> None:
        """Ensure provided table_format is supported."""
        pass
    
    @abstractmethod
    def _validate_keys(self, 
                       keys: Union[str, List[str]]) -> None:
        """Ensure primary key fields are provided for upsert."""
        pass
    
    @abstractmethod
    def _drop_duplicates(self, 
                         dataframe: Any, 
                         keys: Union[str, List[str]]) -> Any:
        """Drop duplicate rows based on key fields."""
        pass
    
    @abstractmethod
    def _apply_pruning(self, 
                       dataframe: Any, 
                       prune_expr: Optional[str]) -> Any:
        """Filter rows according to prune expression."""
        pass

    @abstractmethod
    def generate_composite_key(
        self,
        dataframe: Any,
        components: List[str],
        column_name: str = 'lakeId',
        hash:bool=True) -> Any:
        """Concatenate multiple columns into a single composite Key."""
        pass

    @abstractmethod
    def apply_column_transformations(
        self,
        dataframe: Any,
        map: Dict[Any,str]) -> Any:
        pass

    @abstractmethod
    def check_table_exists_at_path(self, 
        path: str,
        format: str):
        pass
    
    @abstractmethod
    def generate_surrogate_key(self, 
                                 dataframe: Any,
                                 keys: Union[str,List[str]],
                                 surrogate_key: str,
                                 integer_prefix: Optional[int],
                                 target_num_digits: Optional[int]) -> Any:
        """Assign surrogate keys to the DataFrame."""
        pass

    @abstractmethod
    def generate_record_hash(self, 
                      dataframe: Any,
                      algorithm: str, 
                      target_field: str,
                      fields: Optional[Union[str, List[str]]],
                      field_delimiter: str = "||") -> Any:
        """Compute hash column for comparison fields."""
        pass

    @abstractmethod
    def _filter_update_fields(self, 
                              dataframe: Any, 
                              update_fields: Optional[Union[str, List[str]]]) -> Any:
        """Select only the fields to update in the DataFrame."""
        pass

    @abstractmethod
    def register_temporary_view(self, 
                                 dataframe: Any, 
                                 view: str) -> Any:
        """Register dataframe as a temporary view"""
        pass

    @abstractmethod
    def drop_temporary_view(self,
                             view: str) -> bool:
        """De-register temporary view"""
        pass

    @abstractmethod
    def cache_dataframe(self,
                         dataframe: Any) -> Any:
        pass
    
    @abstractmethod
    def add_missing_columns(self, 
                            dataframe:Any,
                            field_datatype_map:Dict[str,str]):
        pass

    @abstractmethod
    def rename_column(self,
                      dataframe: Any,
                      original_column: str,
                      renamed_column: str) -> Any:
        pass

    @abstractmethod
    def drop_column(self,
                    dataframe: Any,
                    column: str) -> Any:
        pass

    @abstractmethod
    def coalesce_column(self,
                        dataframe: Any,
                        target_column: str,
                        source_columns: List[str]) -> Any:
        pass