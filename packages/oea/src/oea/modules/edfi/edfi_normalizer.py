from typing import Any, Dict, List, Optional, Tuple, Union, Literal
import json
import threading
import re
from datetime import datetime, timedelta, timezone
import copy

from pyspark.sql.window import Window as W
import pyspark.sql.functions as F
import pyspark.sql.functions as f
from pyspark.sql.types import ArrayType
from delta.tables import DeltaTable
import inspect
from oea.core.oea_core import capture_log, logger

class EdFiNormalizer:
    def __init__(self,
                 oea_concurrent,
                 oea_engine,
                 logger,
                 metadata_map,
                 rename_map,
                 edfi_utils,
                 source_lakehouse,
                 destination_lakehouse,
                 source_workspace_id: Optional[str]=None,
                 destination_workspace_id: Optional[str]=None,
                 edfi_map: Optional[Dict[str,Any]]=None,
                 edfi_options: Optional[Dict[str,Any]]=None,
                 tenant_ids: Optional[List[str]]=None,
                 school_years: Optional[List[str]]=None,
                 column_tenant_id: str = 'DistrictId',
                 column_school_year: str = 'SchoolYear',
                 column_watermark: str ='rundate',
                 column_created_timestamp: str='CreatedDate',
                 column_modified_timestamp: str='LastModifiedDate',
                 partition_columns: Optional[List[str]]=None,
                 required_columns: Optional[List[str]]=None,
                 custom_namespace: Optional[str]=None, # Marked for deprecation
                 debug: bool=False):
        self.oea_concurrent = oea_concurrent
        self.oea_engine = oea_engine
        
        self.source_lakehouse = source_lakehouse
        self.destination_lakehouse = destination_lakehouse
        self.source_workspace_id = source_workspace_id
        self.destination_workspace_id = destination_workspace_id
        self.platform_name = self.oea_engine.configs['platform']
        if self.platform_name == 'fabric':
            # NOTE: 2026-02-16: Under Review [Preview Feature]: Map Lakehouse Name to Lakehouse ID if platform is 'fabric'
            self.source_lakehouse = self.oea_engine.platform_utils.lh_get_id(source_lakehouse, source_workspace_id)
            self.destination_lakehouse = self.oea_engine.platform_utils.lh_get_id(destination_lakehouse, destination_workspace_id)
        else:
            self.source_lakehouse = source_lakehouse
            self.destination_lakehouse = destination_lakehouse

        self.session = self.oea_engine.compute.get_session()
        self.oea_engine.catalog.create_database(database=self.destination_lakehouse)
        self.logger = logger
        
        self.edfi_utils = edfi_utils
        self.edfi_map = self._set_default_values(main_dict=edfi_map,
                                                 default_dict={'lakeId': 'lakeId',
                                                               'validationLakeId': 'validationRecordId',
                                                               'rowActiveMarker': 'rowIsActive'})
        self.edfi_options = self._set_default_values(main_dict=edfi_options,
                                                     default_dict={'use_href_reference': True,
                                                                   'sanitize_natural_key': False,
                                                                   'hash_natural_key': False,
                                                                   'drop_reference_columns': True})
        self.session_meta_metrics = {'numIncomingRecords': {},
                                     'upsertAndRegisterFuncArgs': {}}
        
        self.metadata_map = metadata_map
        self.rename_map = rename_map
        self.column_watermark = column_watermark
        self.column_created_timestamp = column_created_timestamp
        self.column_modified_timestamp =  column_modified_timestamp
        self.column_tenant_id = column_tenant_id
        self.column_school_year = column_school_year
        
        self.partition_columns = partition_columns
        self.required_columns = required_columns or ([column_watermark] + list(edfi_map.values()))
        if self.partition_columns:
            self.required_columns = list(set(self.required_columns + self.partition_columns))
        self.tenant_ids = tenant_ids
        self.school_years = school_years
        
        self.debug = debug
        self.lock = threading.Lock()
        self._create_spark_schemas()
        
        self.primitive_datatypes = ["string", "boolean", "byte", "short", "integer", "long", "float", "double", "decimal", "date", "timestamp", "timestamp_ntz", "binary"]
        self.logger.info("[WARNING][PREVIEW][FABRIC] Explicit workspace refs via the object attrs `source_workspace_id` and `destination_workspace_id`. Default value is None, which resolves to the workspace where this class is initialized")
        self.logger.info("[WARNING] In Fabric lakehouse = Lakehouse Id (not name); In Synapse lakehouse = Logical Lakehouse Name")
    
    def _set_default_values(self,
                           main_dict: Optional[Dict[Any, Any]],
                           default_dict: Optional[Dict[Any, Any]]):
        main_dict = main_dict or {}
        default_dict = default_dict or {}
        for key in default_dict.keys():
            main_dict[key] = main_dict.get(key, default_dict[key])
        return main_dict
    
    def _drop_columns(self,
                      df, 
                      columns_to_drop):
        df = df.drop(*columns_to_drop)
        return df

    def _create_spark_schemas(self):
        # NOTE: 2025-07-21: Current Stop-gap
        swagger_url = self.edfi_utils.swagger_url
        schemas = {}
        with self.lock:
            for resource_type in ['resources', 'descriptors']:
                url = swagger_url.replace(f'/resources/', f'/{resource_type}/')
                temp_schemas = self.edfi_utils.create_spark_schemas(swagger_url=url)
                for table, spark_schema in temp_schemas.items():
                    if table not in schemas:
                        schemas[table] = spark_schema
        self.schemas = schemas

    def _populate_session_metrics(self, df, table):
        table_metrics = {'numIncomingRecords': df.count()}
        self.session_meta_metrics['numIncomingRecords'][table] = table_metrics['numIncomingRecords']
        return table_metrics

    def set_params(self, prefix:Optional[str]=None, 
                   attrs:Dict[str,Any]={}):
        for key, value in attrs.items():
            if prefix is not None:
                setattr(self, prefix+key, value)
            else:
                setattr(self, key, value)

    def has_column(self, df, col):
        if col in df.columns:
            return True
        else:
            return 

    def add_edfi_composite_key(
        self,
        df,
        column_name,
        components,
        hash: bool = True,
        reference_column_name: Optional[str] = None,
        include_metadata_columns: bool = False
    ):
        # Helper to null-safe a column
        def safe_col(col_name):
            return F.coalesce(F.col(col_name), F.lit(''))

        # Prepare the list of component columns
        if reference_column_name:
            # NOTE: 2025-12-04: In Spark dot is acceptable in the column name. 
            # Hence, sessionReference.sessionIdentifier != `sessionReference.sessionIdentifier`
            # If the incoming columns already have dot (.) in the name, assume that it's correct
            component_columns = []
            for component in components:
                full_reference_column = component if '.' in component else f"{reference_column_name}.{component}"
                target_column = f"`{full_reference_column}`" if full_reference_column in df.columns else full_reference_column
                component_columns.append(safe_col(target_column))
        else:
            component_columns = [
                safe_col(f"`{component}`") if "." in component else safe_col(component)
                for component in components
            ]

        # Combine with underscore using concat_ws
        base_expression = F.concat_ws("_", *component_columns)

        # Apply hash (only when reference_column is not null, if present)
        if reference_column_name:
            key_expression = F.when(
                F.col(reference_column_name).isNotNull(),
                F.sha2(base_expression, 256) if hash else base_expression
            )
        else:
            key_expression = F.sha2(base_expression, 256) if hash else base_expression
        
        # Optionally add district_id and school_year metadata
        if include_metadata_columns:
            key_expression = F.concat_ws("_",
                                         safe_col(self.column_tenant_id),
                                         safe_col(self.column_school_year),
                                         key_expression)
        
        df = df.withColumn(column_name, key_expression)
        # NOTE: 2025-12-04: Clean Up Routine to remove the extra columns created (Under Review)
        # This will not remove the component within reference_column_name but rather a column named `{reference_column_name}.{component}`
        if reference_column_name:
            for component in components:
                col_name = f"{reference_column_name}.{component}"
                if col_name in df.columns:
                    df = df.drop(col_name)
        return df

    def extract_reference_key(self, 
                              target_column_struct, 
                              nullable_primary_key: Optional[bool]=None):
        # NOTE: This method assumes that all the non-nullable columns target_column_struct are identity columns
        #       In case, a non-nullable, non-identity column is included - it will corrupt the reference key
        if nullable_primary_key is None:
            nullable_primary_key = self.edfi_utils.allow_nullable_primary_key
        if not nullable_primary_key:
            reference_key = []
            field_names = target_column_struct.dataType.fields
            for candidate_field in field_names:
                candidate_field_name = candidate_field.name
                if candidate_field.nullable == False:
                    identifier_field_name = f"{candidate_field_name}"
                    reference_key = reference_key + [identifier_field_name]
        else:
            reference_key = self.edfi_utils.reference_to_natural_key[target_column_struct.name]
        # reference_key only includes the part after dot in a column like schoolReference.schoolId
        reference_key = list(set(reference_key))
        return sorted(reference_key)

    def extract_primary_key(self, 
                            table_name, 
                            spark_schema: Any,
                            depluralize = True):
        '''
        EXAMPLE:
        pk, _ = self.extract_primary_key('payrollExts', depluralize = True)
        fk = self.extract_reference_key(schemas['payrollExts']['educationOrganizationReference'])
        '''
        if table_name.lower().endswith('descriptors'):
            return ['namespace', 'codeValue'], ['namespace', 'codeValue']
        target_schema = spark_schema or copy.deepcopy(self.schemas[table_name])
        if depluralize:
            table_name = self.edfi_utils.pluralization_mappings[table_name] #self.sap_oea_utils.depluralize(table_name)
        identity_cols = []
        cleanup_cols = []
        for column_name in self.edfi_utils.definitions[table_name]:
            target_col = target_schema[column_name]
            col_schema = self.edfi_utils.definitions[table_name][column_name]
            key = self.edfi_utils.pluralize(table_name)
            if 'x-Ed-Fi-isIdentity' in col_schema and col_schema['x-Ed-Fi-isIdentity'] != ["*"]:
                identity_cols = identity_cols + [column_name]
                cleanup_cols = identity_cols
            if (re.search('Reference$', column_name) is not None) and (col_schema['required']):
                cleanup_cols = identity_cols + [column_name]
                identity_cols = identity_cols + [f'{column_name}.{x}' for x in self.extract_reference_key(target_col)]
        # Sort only by the part after dot
        identity_cols = list(set(identity_cols))
        identity_cols = sorted(identity_cols, key=lambda x: x.split(".")[-1])
        return identity_cols, cleanup_cols

    def modify_descriptor_value(self, 
                                df, 
                                descriptor_column,
                                keep_original_column: bool = False):
        column_tenant_id = self.column_tenant_id
        column_school_year = self.column_school_year
        if descriptor_column in df.columns:
            if '.' in descriptor_column:
                df = df.withColumn(f"{descriptor_column}LakeId", F.concat_ws('_', F.col(column_tenant_id), F.col(column_school_year), F.regexp_replace(f"`{descriptor_column}`", '#', '_')))
            else:
                df = df.withColumn(f"{descriptor_column}LakeId", F.concat_ws('_', F.col(column_tenant_id), F.col(column_school_year), F.regexp_replace(descriptor_column, '#', '_')))
            if not keep_original_column:
                df = df.drop(descriptor_column)
        else:
            if keep_original_column:
                df = df.withColumn(f"{descriptor_column}",  F.lit(None).cast("String"))
            df = df.withColumn(f"{descriptor_column}LakeId", F.lit(None).cast("String"))
        return df

    def flatten_reference_column(self, 
                              df, 
                              destination_table,
                              reference_column_struct,
                              reference_key: Optional[List[str]]=None,
                              use_href_reference: bool=True,
                              hash_key: bool=False):
        column_tenant_id = self.column_tenant_id
        column_school_year = self.column_school_year
        column_prefix = reference_column_struct.name.replace('Reference', '')
        reference_column_name = reference_column_struct.name
        if df.schema[reference_column_name].dataType.simpleString() == 'string':
            df = df.withColumn(reference_column_name, f.from_json(F.col(reference_column_name, reference_column_struct.dataType)))

        santization_result = self._get_sanitized_dataframe(df=df,
                                                    table=destination_table,
                                                    identity_columns=reference_key,
                                                    reference_column=reference_column_struct.name,
                                                    sanitize_natural_key=None,
                                                    replace_inplace=False)   
        df = santization_result['dataframe']       
        sanitized_reference_key_components = santization_result['sanitized_columns']  
        if use_href_reference:
            df = df.withColumn(f"{column_prefix}LakeId", F.when(F.col(reference_column_struct.name).isNotNull(), F.concat_ws('_', F.col(column_tenant_id), F.col(column_school_year), F.split(F.col(f'{reference_column_struct.name}.link.href'), '/').getItem(3))))
        else:
            # Keep include_metadata_columns=False since District Id and School Year are added in downstream
            df = self.add_edfi_composite_key(df=df,
                                             column_name=f"{column_prefix}LakeId",
                                             components=sanitized_reference_key_components,
                                             hash=hash_key,
                                             reference_column_name=reference_column_struct.name,
                                             include_metadata_columns=False)
            df = df.withColumn(f"{column_prefix}LakeId",
                               F.concat_ws("_",
                                    F.col(self.column_tenant_id),
                                    F.col(self.column_school_year),
                                    F.col(f"{column_prefix}LakeId")
                                    )
                               )        
        return df

    def modify_references_and_descriptors(self, 
                                          df, 
                                          destination_table,
                                          target_column_struct):
        for reference_column in [x for x in df.columns if re.search('Reference$', x) is not None]:
            try:
                reference_column_struct = target_column_struct.dataType.elementType[reference_column]
            except Exception as error:
                self.logger.exception(error)
            else:
                reference_key = self.extract_reference_key(reference_column_struct)
                df = self.flatten_reference_column(df=df, 
                                                destination_table=destination_table,
                                                reference_column_struct=reference_column_struct,
                                                reference_key=reference_key,
                                                use_href_reference=self.edfi_options.get('use_href_reference', True),
                                                hash_key=self.edfi_options.get('hash_natural_key', True))
        for desc_col in [x for x in df.columns if re.search('Descriptor$', x) is not None]:
            df = self.modify_descriptor_value(df=df, 
                                              descriptor_column=desc_col,
                                              keep_original_column=False)
        return df

    def get_table_context(self, 
                          lakehouse: Optional[str],
                          schema: Optional[str],
                          table: Optional[str],
                          is_table_managed: bool,
                          three_part_identifier_flag: bool,
                          remove_special_characters: bool = False) -> str:
        """
            Returns:
                * fully_qualified_table_name      [schema.table or schema_table]
                * path_tail                       [schema/table (General) or schema_table (Fabric)]
        """
        schema = schema if schema else 'dbo'
        path_tail = f"{schema}/{table}"
        if remove_special_characters:
            pattern = r'[^A-Za-z0-9 _]'   # Remove special characters but keep underscore (since in our current Ed-Fi model underscore represents parent, child relationship)
            lakehouse = re.sub(pattern, '', lakehouse) if isinstance(lakehouse, str) else lakehouse
            schema = re.sub(pattern, '', schema) if isinstance(schema, str) else schema
            table = re.sub(pattern, '', table) if isinstance(table, str) else table
        if isinstance(self.platform_name, str) and self.platform_name.lower() == 'fabric':
            if not three_part_identifier_flag and is_table_managed:
                path_tail = f"{schema}_{table}" # schema and table both are cleaned
        if three_part_identifier_flag:
            fully_qualified_table_name = f"{lakehouse}.{schema}.{table}"
        elif not three_part_identifier_flag:
            fully_qualified_table_name = f"{lakehouse}.{schema}_{table}"
                
        return {'fully_qualified_table_name': fully_qualified_table_name,
                'path_tail': path_tail}
    
    def add_lake_id(self, 
                    df, 
                    table_name, 
                    primary_key):
        column_tenant_id = self.column_tenant_id
        column_school_year = self.column_school_year
        column_lake_id = self.edfi_map.get('lakeId', 'lakeId')
        if re.search('Descriptors$', table_name) is None:
            # Add primary key
            if table_name.lower().endswith('schoolyeartypes'):
                # FIXME: 2025-11-05 STOP-GAP
                df = df.withColumn(column_lake_id, F.concat_ws('_', F.col(column_tenant_id), F.col('_META_SCHOOL_YEAR'), F.col(primary_key)).cast("String"))
            elif self.has_column(df, primary_key):
                df = df.withColumn(column_lake_id, F.concat_ws('_', F.col(column_tenant_id), F.col(column_school_year), F.col(primary_key)).cast("String"))
            else:
                df = df.withColumn(column_lake_id, F.lit(None).cast("String"))
        else:
            # Add primary key
            if self.has_column(df, 'codeValue') and self.has_column(df, 'namespace'):
                df = df.withColumn(column_lake_id, F.concat_ws('_', F.col(column_tenant_id), F.col(column_school_year), F.col('namespace'), F.col('codeValue')).cast("String"))
                df = df.withColumn('descriptorLakeId', F.col(column_lake_id))
                df = df.withColumn('descriptorLakeIdProxy', F.concat_ws('_', F.col(column_tenant_id), F.col(column_school_year), F.col(primary_key)).cast("String"))
            else:
                df = df.withColumn(column_lake_id, F.lit(None).cast("String"))
                df = df.withColumn('descriptorLakeId', F.col(column_lake_id))
                df = df.withColumn('descriptorLakeIdProxy', F.lit(None).cast("String"))
            df = df.withColumn('descriptorHKey', F.col(column_lake_id))
            df = df.withColumn('shortDescriptionOrder', F.lit(None).cast('long'))
        df = df.withColumn(self.edfi_map.get('validationLakeId', 'validationRecordId'), F.col(column_lake_id))
        df = self.add_lakehouse_guid(df=df,
                                     column_lakehouse_guid='lakehouseGuid',
                                     guid_source_columns=['lakeId'])
        df = df.withColumn('parentLakehouseGuid', F.lit(None).cast('String'))
        return df
    
    def add_lakehouse_guid(self,
                           df,
                           column_lakehouse_guid: str,
                           guid_source_columns: List[str]):
        df = self.oea_engine.compute.generate_record_hash(dataframe=df, 
                                               algorithm='sha2', 
                                               target_field=column_lakehouse_guid,
                                               fields=guid_source_columns,
                                               field_delimiter="||",
                                               salt=None)
        return df

    def add_metadata(self, 
                     df,
                     metadata_map:Optional[Dict[str,Any]]=None, 
                     rename_map:Optional[Dict[str,Any]]=None,
                     keep_original:bool=False):
        if not keep_original and rename_map:
            for original_name, renamed_name in rename_map.items():
                if original_name not in df.columns and renamed_name not in df.columns:
                    df = df.withColumnRenamed(original_name, renamed_name)
        elif keep_original and rename_map:
            rename_map_reversed = {}
            for original_column, renamed_column in rename_map.items():
                if renamed_column not in df.columns:
                    rename_map_reversed[renamed_column] = F.col(original_column)
            df = self.oea_engine.compute.add_metadata(dataframe=df,
                                                      metadata_map=rename_map_reversed)
        if metadata_map:
            df = self.oea_engine.compute.add_metadata(dataframe=df,
                                                      metadata_map=metadata_map)
        return df
        
    def filter_by_tenant_ids(self, 
                             df, 
                             tenant_ids: Optional[List[str]]):
        if tenant_ids is None:
            return df
        return df.filter(F.col(self.column_tenant_id).cast('string').isin(tenant_ids))
   
    def filter_by_school_years(self, 
                               df, 
                               school_years: Optional[List[str]]):
        if school_years is None:
            return df
        return df.filter(F.col(self.column_school_year).cast('string').isin(school_years))

    @capture_log
    def upsert_and_register(self,
               df,
               destination_url: str,
               destination_table: str,
               primary_key: Union[str,List[str]],
               is_destination_managed: bool = True,
               parent = True,
               write_options: Optional[Dict[str,Any]]=None,
               write_mode: Literal['upsert', 'overwrite', 'append']='upsert'):
        # NOTE: 2025-10-30: Partition Pruning Optimization
        func_args = inspect.getargvalues(inspect.currentframe()).locals
        self.session_meta_metrics['upsertAndRegisterFuncArgs'][destination_table] = func_args
        if not self.school_years:  # empty or None
            prune_expr = "1=1"  # or skip filter entirely
        else:
            school_year_datatype = type(self.school_years[0])
            if school_year_datatype == str:
                prune_expr = ", ".join([f"'{y}'" for y in self.school_years])
            else:
                prune_expr = ", ".join([str(y) for y in self.school_years])
            prune_expr = f"sink.{self.column_school_year} IN ({prune_expr})"    
        if isinstance(primary_key, str):
            primary_key = [primary_key]
        # primary_key = primary_key + ['_META_SCHOOL_YEAR'] if destination_table and destination_table.endswith('schoolYearTypes') and '_META_SCHOOL_YEAR' in df.columns else primary_key
        # NOTE: 2026-01-23: "lakeId" is added as a mandatory component primary key for multi-tenant silver layer
        primary_key = primary_key + [self.edfi_map.get('lakeId', 'lakeId')]
        primary_key = list(set(primary_key))
        if destination_table.lower().endswith('schoolyeartypes'):
            partition_keys = [self.column_tenant_id]
        elif self.partition_columns:
            partition_keys = self.partition_columns
        else:
            partition_keys = [self.column_tenant_id, self.column_school_year]            
        column_row_active_marker = self.edfi_map.get('rowActiveMarker', 'rowIsActive')
        if column_row_active_marker not in df.columns:
            df = df.withColumn(column_row_active_marker, F.lit(True))
        if not DeltaTable.isDeltaTable(self.session, destination_url):
            df = df.where(f'{column_row_active_marker} == True')
        if destination_table.lower().endswith('descriptors'):
            df = df.withColumn(self.edfi_map.get('lakeId', 'lakeId'), F.when(F.col(column_row_active_marker) == False, 'DESCRIPTOR_DELETED').otherwise(F.col(self.edfi_map.get('lakeId', 'lakeId'))))

        if isinstance(self.platform_name, str) and self.platform_name.lower() == 'fabric':
            # NOTE: 2025-11-13: Fabric Platform specific stop-gap
            # Assumes: destination_url is already valid URL within Tables/ section
            #          Need to populate tables like this since lakehouse here is lakehouse id
            #          This also enables cross-workspace writes
            external_table_registration_allowed = False if is_destination_managed else True
            is_destination_managed = False 
        else:
            external_table_registration_allowed = not is_destination_managed
        if write_mode == 'overwrite':
            self.logger.info(f"[ALERT] Forcing 'overwrite' for the table {destination_table}")
            self.oea_engine.overwrite(
                    dataframe=df,
                    destination=destination_table if is_destination_managed else destination_url,
                    format='delta',
                    partitioned=True,
                    partition_keys=partition_keys,
                    save_as_table=is_destination_managed,
                    options=write_options or {}
                )
        elif write_mode == 'append':
            self.logger.info(f"[ALERT] Appending to the table {destination_table}")
            self.oea_engine.append(
                    dataframe=df,
                    destination=destination_table if is_destination_managed else destination_url,
                    format='delta',
                    partitioned=True,
                    partition_keys=partition_keys,
                    save_as_table=is_destination_managed,
                    options=write_options or {}
                )
        elif parent:
            self.oea_engine.upsert(
                    dataframe=df,
                    destination=destination_table if is_destination_managed else destination_url,
                    keys=primary_key,
                    format='delta',
                    partitioned=True,
                    partition_keys=partition_keys,
                    prune_expr=prune_expr,
                    enable_surrogate_key=False,
                    compare_hash=False,
                    drop_duplicates=True,
                    compare_fields=None,
                    update_fields="*",
                    insert_fields="*",
                    ignore_fields=None,
                    save_as_table=is_destination_managed,
                    options=write_options or {}
                )
        else:
            self.oea_engine.delete_then_insert(
                    dataframe=df,
                    destination=destination_table if is_destination_managed else destination_url,
                    keys=primary_key,
                    format='delta',
                    partitioned=True,
                    partition_keys=partition_keys,
                    save_as_table=is_destination_managed,
                    options=write_options or {}
                )
        # print(f"HERE: {destination_table.replace('/', '.')}:::{destination_url}:::{is_destination_managed}")
        if external_table_registration_allowed:
            self.oea_engine.register_external_table(identifier=destination_table.replace('/', '.'),
                                                    location=destination_url,
                                                    location_options=None,
                                                    overwrite=True if write_mode == 'overwrite' else False)  

    def _select_child_columns_for_grandchild(self,
                                    allowed_array_column_struct,
                                    child_exploded_schema):
        # NOTE: 2025-12-29: Under Review
        child_exploded_fields = []
        for field in child_exploded_schema.fields:
            is_array = isinstance(field.dataType, ArrayType)
            is_target_array = field.name == allowed_array_column_struct.name
            if is_target_array:
                child_exploded_fields.append(field.name)   
            elif not is_array:
                if field.name.endswith('Reference'):
                    child_exploded_fields.append(field.name.replace('Reference', 'LakeId'))
                elif field.name.endswith('Descriptor'):
                    child_exploded_fields.append(field.name.replace('Descriptor', 'DescriptorLakeId'))
                else:
                    child_exploded_fields.append(field.name)
        return child_exploded_fields
    
    def process_child(self,
                      parent_df,
                      parent_array_column_struct,
                      destination_table,
                      destination_url,
                      is_destination_managed: bool,
                      select_columns,
                      temp_exploded_column,
                      table_type:str,
                      write_options=None,
                      write_mode='upsert',
                      nested_level: int = 1):
        self.logger.info(f'[TYPE={table_type.upper()}][TABLE={destination_table}] Processing')
        child_df = None
        if parent_array_column_struct.name not in parent_df.columns:
            parent_df = parent_df.withColumn(
                parent_array_column_struct.name,
                F.lit(None).cast(parent_array_column_struct.dataType)
            )
        child_df = parent_df.withColumn(temp_exploded_column, f.explode(f.col(parent_array_column_struct.name)))  
        exploded_schema = child_df.schema[temp_exploded_column].dataType
        
        # NOTE: 2026-01-13: Assumes that the parent table always have lakehouseGuid and parentLakehouseGuid
        select_columns = select_columns + ['lakehouseGuid'] if 'lakehouseGuid' not in select_columns else select_columns
        select_columns = select_columns + ['parentLakehouseGuid'] if 'parentLakehouseGuid' not in select_columns else select_columns
        try:            
            valid_columns = set(child_df.columns)
            select_columns = [c for c in select_columns if c in valid_columns or c.startswith(temp_exploded_column)]
            child_df = child_df.select(*select_columns)
                        
            # Modifying Reference and Descriptor columns for the grand_child array
            child_df = self.modify_references_and_descriptors(df = child_df, 
                                                              destination_table = destination_table,
                                                              target_column_struct = parent_array_column_struct)
            
            # NOTE: 2026-01-13: Current lakehouseGuid becomes child's parentLakehouseGuid
            child_df = child_df.withColumn('parentLakehouseGuid', F.col('lakehouseGuid'))
           
            # NOTE: 2025-12-29: Do not delete the parent column since it could be used by other children
            columns_to_drop = {
                col for col in child_df.columns
                if col.startswith("__temp_")
                or col == parent_array_column_struct.name
                or (col.endswith("Reference") and self.edfi_options['drop_reference_columns'])
            }
            
            # TODO: 2026-01-13: Extend beyond naive logic: Child's lakehouseGuid is SHA2 hash of parentLakehouseGuid and all the child's primitive columns that won't be dropped
            primitive_fields = [
                field.name
                for field in child_df.schema.fields
                if field.name not in columns_to_drop
                and field.dataType.simpleString() in self.primitive_datatypes
            ]            
            child_df = self.add_lakehouse_guid(df=child_df,
                                               column_lakehouse_guid='lakehouseGuid',
                                               guid_source_columns=['parentLakehouseGuid'] + primitive_fields)

            
            child_df_for_write = self._drop_columns(df=child_df,
                                                    columns_to_drop=columns_to_drop)

            if nested_level == 1:
                final_columns = [field.name for field in child_df_for_write.schema.fields if field.dataType.typeName() != "array"]
                child_df_for_write = child_df_for_write.select(*final_columns)
            self.upsert_and_register(df = child_df_for_write,
                        destination_url = destination_url,
                        destination_table = destination_table,
                        primary_key = self.edfi_map.get('lakeId', 'lakeId'),
                        is_destination_managed = is_destination_managed,
                        parent = False,
                        write_options=write_options or {},
                        write_mode=write_mode)
        except Exception as error:
            self.logger.exception(f"[TYPE={table_type.upper()}][TABLE={destination_table}] {error}")
        return child_df, exploded_schema

    @capture_log
    def explode_arrays(self,
                       df,
                       parent_destination_url,
                       parent_destination_table,
                       parent_array_column_struct,
                       is_destination_managed: bool=True,
                       table_type: str = 'EDFI',
                       required_columns = ['lakeId', 'DistrictId', 'SchoolYear', 'LastModifiedDate', 'rowIsActive'],
                       allow_partial_updates = False,
                       write_options=None,
                       write_mode='upsert'):
        try:
            temp_exploded_column = "__temp_exploded"
            if self.debug:
                self.oea_engine.compute.register_temporary_view(df, f'temp_vw_{table_type}_{parent_destination_table}_BEFORE_PROCESSING_{parent_array_column_struct.name}')
            child_destination_url = f"{parent_destination_url}_{parent_array_column_struct.name}"
            child_destination_table = f"{parent_destination_table}_{parent_array_column_struct.name}"
            if ('/assessments_period' in child_destination_url) and ('/assessments_periods' not in child_destination_url):
                child_destination_url = child_destination_url.replace('/assessments_period', '/assessments_periods')
            
            child_df, child_exploded_schema = self.process_child(parent_df = df,
                                                        parent_array_column_struct = parent_array_column_struct,
                                                        destination_table = child_destination_table,
                                                        destination_url = child_destination_url,
                                                        is_destination_managed=is_destination_managed,
                                                        select_columns = required_columns + [f'{temp_exploded_column}.*'],
                                                        temp_exploded_column=temp_exploded_column,
                                                        table_type = table_type,
                                                        write_options=write_options,
                                                        write_mode=write_mode,
                                                        nested_level=1)
            for child_array_column_struct in [x for x in parent_array_column_struct.dataType.elementType.fields if x.dataType.typeName() == 'array' ]:
                child_exploded_fields = self._select_child_columns_for_grandchild(allowed_array_column_struct=child_array_column_struct,
                                                                         child_exploded_schema=child_exploded_schema)                    
                grand_child_destination_url = f"{parent_destination_url}_{parent_array_column_struct.name}_{child_array_column_struct.name}"
                grand_child_destination_table = f"{parent_destination_table}_{parent_array_column_struct.name}_{child_array_column_struct.name}"
                grand_child_select_columns =  list(set(required_columns + child_exploded_fields + [f'{temp_exploded_column}.*']))
                _, _ = self.process_child(parent_df = child_df,
                                          parent_array_column_struct = child_array_column_struct,
                                          destination_table = grand_child_destination_table,
                                          destination_url = grand_child_destination_url,
                                          is_destination_managed=is_destination_managed,
                                          select_columns = grand_child_select_columns,
                                          temp_exploded_column=temp_exploded_column,
                                          table_type = table_type,
                                          write_options=write_options,
                                          write_mode=write_mode,
                                          nested_level=2)
        except Exception as error:
            if allow_partial_updates:
                self.logger.error(error)
                return df, False
            else:
                raise Exception(error)
        else:
            if self.debug:
                self.oea_engine.compute.register_temporary_view(df, f'temp_vw_{table_type}_{parent_destination_table}_AFTER_PROCESSING_{parent_array_column_struct.name}')
            return df, True
    
    def _promote_v7p1_to_v7p2(self, df, schema):
        pass
    
    def _promote_v7p2_to_v7p3(self, df, schema):
        pass

    def _return_edfi_table_name(self,
                                source_table):
        edfi_table = source_table.split('.')[-1] if '.' in source_table else source_table
        edfi_table = source_table.split('_')[-1] if '_' in source_table else source_table
        return edfi_table

    def _get_sanitized_dataframe(self,
                                 df,
                                 table: str,
                                 identity_columns: List[str],
                                 reference_column: Optional[str]=None,
                                 sanitize_natural_key: Optional[bool] = None,
                                 replace_inplace: bool = False):
        df_original = df
        sanitize_natural_key = self.edfi_options.get('sanitize_natural_key', False) if sanitize_natural_key is None else sanitize_natural_key 
        sanitization_map = {}
        sanitized_columns = []
        try:
            for component in identity_columns:
                full_column_name = f"{reference_column}.{component}" if reference_column else component                    
                target_column_name = '__temp_' + full_column_name if not replace_inplace else full_column_name
                if sanitize_natural_key:
                    if table.lower().endswith('descriptors'):
                        sanitization_map[target_column_name] = F.trim(F.col(full_column_name).cast("string"))
                    else:
                        sanitization_map[target_column_name] = F.lower(F.trim(F.col(full_column_name).cast("string")))
                else:
                    sanitization_map[target_column_name] = F.col(full_column_name)
                sanitized_columns.append(target_column_name)
            df = self.oea_engine.compute.apply_column_transformations(dataframe=df,
                                                        map=sanitization_map)
        except Exception as error:
            self.logger.exception(f"[SANITIZATION ERROR]: Error in the table {table} during sanitization, returning non sanitized table; Error Message: {error}")
            return {'dataframe': df,
                    'sanitized_columns': identity_columns}
        return {'dataframe': df,
                'sanitized_columns': sanitized_columns}
    
    def _add_unique_key(self,
                        df,
                        source_table,
                        use_natural_keys_for_edfi_id,
                        source_primary_key):
        edfi_table = self._return_edfi_table_name(source_table=source_table)
        if (use_natural_keys_for_edfi_id) or (source_primary_key not in df.columns):
            source_primary_key = '_SYNTHETIC_EDFI_' + source_primary_key.upper()
            identity_columns, _ = self.extract_primary_key(table_name=edfi_table,
                                                        spark_schema=None,
                                                        depluralize=True)  
            self.logger.info(f'Using natural keys {str(set(identity_columns))} of {source_table} to construct {source_primary_key}, which is the primary key')
            santization_result = self._get_sanitized_dataframe(df=df,
                                                    table=edfi_table,
                                                    identity_columns=identity_columns,
                                                    reference_column=None,
                                                    sanitize_natural_key=None,
                                                    replace_inplace=False)   
            df = santization_result['dataframe']       
            sanitized_identity_columns = santization_result['sanitized_columns']  
            # Keep include_metadata_columns=False since District Id and School Year are added in downstream
            df = self.add_edfi_composite_key(df=df,
                                            column_name=source_primary_key,
                                            components=sanitized_identity_columns,
                                            hash=self.edfi_options.get('hash_natural_key', True),
                                            reference_column_name=None,
                                            include_metadata_columns=False)
        df = self.add_lake_id(df = df,
                                table_name = edfi_table,
                                primary_key = source_primary_key)
        return df
    
    @capture_log
    def normalize(self,
                  source_root,
                  destination_root,
                  source_schema,
                  source_table,
                  source_primary_key: str,
                  edfi_extension: Optional[str],
                  source_filter: Optional[str]=None,
                  destination_filter: Optional[str]=None,
                  is_source_managed: bool=True,
                  is_destination_managed: bool=True,
                  is_schema_enabled: bool=False,
                  force_full_transfer:bool = False,
                  num_threads: int=1,
                  allow_partial_updates: bool=False,
                  use_natural_keys_for_edfi_id: bool=False,
                  apply_schema_to_nested_types: bool=True,
                  create_empty_table: bool = False,
                  write_options: Optional[Dict[str,Any]]=None,
                  write_mode: Literal['upsert', 'overwrite']='upsert'):
        edfi_extension = edfi_extension or ''
        if (source_schema is not None):
            source_context = self.get_table_context(lakehouse=self.source_lakehouse,
                                                    schema=source_schema,
                                                    table=source_table, 
                                                    is_table_managed=is_source_managed,
                                                    three_part_identifier_flag=is_schema_enabled,
                                                    remove_special_characters=False)  # Keep it false for source urls
            destination_context = self.get_table_context(lakehouse=self.destination_lakehouse,
                                                    schema=source_schema,
                                                    table=source_table,
                                                    is_table_managed=is_destination_managed,
                                                    three_part_identifier_flag=is_schema_enabled,
                                                    remove_special_characters=True)
            source_table = source_context['fully_qualified_table_name']
            destination_table = destination_context['fully_qualified_table_name']
        elif source_table.lower().startswith('edfi_') or source_table.lower().startswith('ed-fi_') or source_table.lower().startswith(f'{edfi_extension.lower()}_'):
            # FIXME: 2025-11-20: STOP-GAP Need re-evaluations
            source_schema = source_table.split('_')[0]
            source_table = source_table.split('_')[-1]
            source_context = self.get_table_context(lakehouse=self.source_lakehouse,
                                                    schema=source_schema,
                                                    table=source_table, 
                                                    is_table_managed=is_source_managed,
                                                    three_part_identifier_flag=is_schema_enabled,
                                                    remove_special_characters=False)  # Keep it false for source urls
            destination_context = self.get_table_context(lakehouse=self.destination_lakehouse,
                                                    schema=source_schema,
                                                    table=source_table,
                                                    is_table_managed=is_destination_managed,
                                                    three_part_identifier_flag=is_schema_enabled,
                                                    remove_special_characters=True)
            destination_table = destination_context['fully_qualified_table_name']
        else:
            source_context = {'fully_qualified_table_name': source_table,
                              'path_tail': source_table}
            destination_context = {'fully_qualified_table_name': source_table,
                                   'path_tail': source_table}
            destination_table = source_table

        last_watermark = None
        source_lakehouse_config = {'id': self.source_lakehouse} 
        destination_lakehouse_config = {'id': self.destination_lakehouse} 
        try:
            edfi_table = self._return_edfi_table_name(source_table=source_table)
            if edfi_table not in self.schemas:
                self.logger.error(f"Invalid Name - No Schema Found For The Table: {edfi_table}; Skipping Execution")
                return -1 
            target_schema = copy.deepcopy(self.schemas[edfi_table])
            # TODO: 2025-12-12 Do test runs 
            source_path = source_context['path_tail'] if is_source_managed else f"{source_root}/{source_context['path_tail']}"
            destination_path = destination_context['path_tail'] if is_destination_managed else f"{destination_root}/{destination_context['path_tail']}"
            
            source_url = self.oea_engine.to_url(path=source_path,
                                                lakehouse=source_lakehouse_config,
                                                workspace=self.source_workspace_id,
                                                url_type='source',
                                                external= not is_source_managed)
            destination_url = self.oea_engine.to_url(path=destination_path,
                                                    lakehouse=destination_lakehouse_config,
                                                    workspace=self.destination_workspace_id,
                                                    url_type='destination',
                                                    external= not is_destination_managed)
            column_school_year = self.column_school_year            
            if not force_full_transfer and self.oea_engine.platform_utils.fs_exists(source_url):
                df, last_watermark = self.oea_engine.get_incremental_changes(source=source_path,
                                                            destination=destination_path,
                                                            source_options={'lakehouse': source_lakehouse_config,
                                                                            'workspace': self.source_workspace_id,
                                                                            'url_type': 'source',
                                                                            'external': not is_source_managed},
                                                            destination_options={'lakehouse': destination_lakehouse_config,
                                                                                 'workspace': self.destination_workspace_id,
                                                                                'url_type': 'destination',
                                                                                'external': not is_destination_managed},
                                                            keys=[source_primary_key],
                                                            watermark_field=self.column_watermark,
                                                            drop_duplicates=True,
                                                            source_filter=source_filter,
                                                            destination_filter=destination_filter)
                num_records = self._populate_session_metrics(df=df,
                                                             table=destination_table)['numIncomingRecords']
                self.logger.info(f"[ALERT][TABLE={destination_table}] Number of incoming records: {num_records}")
                if num_records == 0:
                    return None
            elif force_full_transfer and self.oea_engine.platform_utils.fs_exists(source_url):
                df = self.oea_engine.load(source=source_path,
                                        source_options={'lakehouse': source_lakehouse_config,
                                                        'url_type': 'source',
                                                        'workspace': self.source_workspace_id,
                                                        'external': not is_source_managed})
                num_records = self._populate_session_metrics(df=df,
                                                             table=destination_table)['numIncomingRecords']              
                self.logger.info(f"[ALERT][TABLE={destination_table}] Number of incoming records: {num_records}")
                # if num_records == 0:
                #     return None
            elif create_empty_table:
                write_mode = write_mode if force_full_transfer and write_mode == 'overwrite' else 'append'
                df = self.session.createDataFrame([], self.schemas[edfi_table])
                df = df.withColumn('_META_RECORD_ACTIVE', F.lit(True))
                df = df.withColumn('_META_DISTRICT_ID', F.lit('<PLACEHOLDER>'))
                df = df.withColumn('_META_TENANT_ID', F.lit('<PLACEHOLDER>'))
                df = df.withColumn('_META_SOURCE_VERSION', F.lit('<PLACEHOLDER>'))
                df = df.withColumn('_META_SOURCE_ID', F.lit('<PLACEHOLDER>'))
                df = df.withColumn('_META_SCHOOL_YEAR', F.lit('<PLACEHOLDER>'))
                df = df.withColumn(self.column_tenant_id, F.lit('<PLACEHOLDER>'))
                df = df.withColumn(self.column_school_year, F.lit('<PLACEHOLDER>'))
                df = df.withColumn(self.column_watermark, F.lit('<PLACEHOLDER>'))
                df = df.withColumn(self.column_created_timestamp, F.lit(None).cast('timestamp'))
                df = df.withColumn(self.column_modified_timestamp, F.lit(None).cast('timestamp'))
            else:
                self.logger.info(f"{source_url} not present, skipping normalization for destination table {destination_table}")
                return None
            
            df = df.where(source_filter) if source_filter else df
            # NOTE: 2025-07-23: Temporary Fix
            df = df.withColumn(self.column_watermark, F.col(self.column_watermark).cast('string'))
            
            drop_duplicates = True if force_full_transfer else False            
            if source_table.endswith('schoolYearTypes'):
                df = self.add_metadata(df=df,
                                    metadata_map=self.metadata_map,
                                    rename_map={key: value for key, value in self.rename_map.items() if value.lower() != 'schoolyear'},
                                    keep_original=True)
            else:
                df = self.add_metadata(df=df,
                                    metadata_map=self.metadata_map,
                                    rename_map=self.rename_map,
                                    keep_original=True)
                df = self.filter_by_school_years(df=df,
                                                 school_years=self.school_years)
            df = self.filter_by_tenant_ids(df=df,
                                           tenant_ids=self.tenant_ids)
            # TODO: 2025-07-09: Naive logic (Won't Work till the Source DF have created timestamp)
            # if self.column_created_timestamp not in df.columns:
            #     df = df.withColumn(self.column_created_timestamp, F.lit(datetime.now(timezone.utc)))
            df = df.withColumn(self.column_modified_timestamp, F.lit(datetime.now(timezone.utc)))
            df, completed_with_success = self.transform_edfi(df=df,
                                                            target_schema=target_schema,
                                                            source_url=source_url,
                                                            destination_url=destination_url,
                                                            source_table=source_table,
                                                            destination_table=destination_table,
                                                            is_destination_managed=is_destination_managed,
                                                            use_natural_keys_for_edfi_id=use_natural_keys_for_edfi_id,
                                                            source_primary_key=source_primary_key,
                                                            table_type = 'EDFI',
                                                            edfi_extension = edfi_extension,
                                                            num_threads=num_threads,
                                                            allow_partial_updates=allow_partial_updates,
                                                            apply_schema_to_nested_types=apply_schema_to_nested_types,
                                                            add_unique_key=True,
                                                            drop_duplicates=drop_duplicates,
                                                            write_options=write_options,
                                                            write_mode=write_mode)

            if not completed_with_success and allow_partial_updates:
                self.logger.error(f"Partial failures detected for the {source_table}, using last watermark {last_watermark}")
                df = df.withColumn(self.column_watermark, F.lit(last_watermark).cast('string'))
            
            # FIXME schoolYearTypes TEMPORARY FIX
            if source_table.endswith('schoolYearTypes'):
                df = df.withColumnRenamed("schoolYear", column_school_year)
            self.upsert_and_register(df = df,
                        destination_url = destination_url,
                        destination_table = destination_table,
                        primary_key = self.edfi_map.get('lakeId', 'lakeId'),
                        is_destination_managed = is_destination_managed,
                        parent = True,
                        write_options=write_options,
                        write_mode=write_mode)
            if edfi_extension and '_ext' in df.columns:
                if not isinstance(edfi_extension, str):
                    raise ValueError('Argument edfi_extension cannot be anything but string when _ext is in column')
                target_schema = self.get_schema_of_edfi_extension(table_name = edfi_table,
                                                                  column_extension = '_ext',
                                                                  default_value = edfi_extension)
                if not target_schema:
                    self.logger.info(f"[ALERT] {edfi_table}: No schema found for extension: {edfi_extension}")
                    return None
                df = self.flatten_extension_column(df = df,
                                            column_extension = '_ext',
                                            edfi_extension = edfi_extension,
                                            extension_inner_elements = target_schema.fieldNames(),
                                            base_columns = self.required_columns)
                ext_destination_context = self.get_table_context(lakehouse=self.destination_lakehouse,
                                                                 schema=edfi_extension.lower(),
                                                                 table=source_table,
                                                                 is_table_managed=is_destination_managed,
                                                                 three_part_identifier_flag=is_schema_enabled,
                                                                 remove_special_characters=True)            
                ext_destination_table = ext_destination_context['fully_qualified_table_name']
                ext_destination_path = ext_destination_context['path_tail'] if is_destination_managed else f"{destination_root}/{ext_destination_context['path_tail']}"
                ext_destination_url = self.oea_engine.to_url(path=ext_destination_path,
                                                             lakehouse=destination_lakehouse_config,
                                                             workspace=self.destination_workspace_id,
                                                             url_type='destination',
                                                             external= not is_destination_managed)

                df, extension_completed_with_success = self.transform_edfi(df=df,
                                                                target_schema=target_schema,
                                                                source_url=source_url,
                                                                destination_url=ext_destination_url,
                                                                source_table=source_table,
                                                                destination_table=ext_destination_table,
                                                                is_destination_managed=is_destination_managed,
                                                                use_natural_keys_for_edfi_id=use_natural_keys_for_edfi_id,
                                                                source_primary_key=source_primary_key,
                                                                table_type = edfi_extension.upper(),
                                                                edfi_extension = edfi_extension,
                                                                num_threads = num_threads,
                                                                allow_partial_updates=allow_partial_updates,
                                                                add_unique_key=False,
                                                                apply_schema_to_nested_types=apply_schema_to_nested_types,
                                                                drop_duplicates=drop_duplicates,
                                                                write_options=write_options,
                                                                write_mode=write_mode)
                if not extension_completed_with_success and not completed_with_success and allow_partial_updates:
                    self.logger.error(f"Partial failures detected for the {source_table}, using last watermark {last_watermark}")
                    df = df.withColumn(self.column_watermark, F.lit(last_watermark).cast('string'))
                self.upsert_and_register(df = df,
                            destination_url = destination_url,
                            destination_table = destination_table,
                            primary_key = self.edfi_map.get('lakeId', 'lakeId'),
                            is_destination_managed = is_destination_managed,
                            parent = True,
                            write_options=write_options,
                            write_mode=write_mode)
                return None
        except Exception as error:
            self.logger.exception(f"[ERROR] {edfi_table}: {error}")
    
    def normalize_all(self, 
                    source_root, 
                    destination_root,
                    source_primary_key,
                    source_filter: Optional[str]=None,
                    destination_filter: Optional[str]=None,
                    is_source_managed: bool=True,
                    is_destination_managed: bool=True,
                    is_schema_enabled: bool=False,
                    source_schemas: Optional[List[str]]=None,
                    source_tables: Optional[List[str]]=None,
                    write_options: Optional[Dict[str,Any]]=None,
                    write_mode: Literal['upsert', 'overwrite']='upsert',
                    transfer_all: bool=True,
                    force_full_transfer: bool=True,
                    concurrency_type: str='inter',
                    num_threads: int=16,
                    allow_partial_updates: bool=False,
                    use_natural_key_as_primary: bool=False,  # Name Choice for backward compatibility
                    apply_schema_to_nested_types: bool=True,
                    create_empty_tables: bool=False,
                    edfi_extension: Optional[str]=None):
        def collect_tasks(source_schema, tables):
            tasks = []
            if concurrency_type == 'inter':
                normalize_num_threads = 1
            elif concurrency_type == 'intra':
                normalize_num_threads = num_threads
            else:
                self.logger.info('Defaulting to Single-Threaded Sequential Model. Expect performance degradation')
                normalize_num_threads = 1
            for table in tables:
                params = {
                    'source_root': source_root,
                    'destination_root': destination_root,
                    'source_schema': source_schema,
                    'source_table': table,
                    'source_primary_key': source_primary_key,
                    'edfi_extension': edfi_extension,
                    'source_filter': source_filter,
                    'destination_filter': destination_filter,
                    'is_source_managed': is_source_managed,
                    'is_schema_enabled': is_schema_enabled,
                    'is_destination_managed': is_destination_managed,
                    'force_full_transfer': force_full_transfer,
                    'num_threads': normalize_num_threads,
                    'allow_partial_updates': allow_partial_updates,
                    'use_natural_keys_for_edfi_id': use_natural_key_as_primary,
                    'apply_schema_to_nested_types': apply_schema_to_nested_types,
                    'create_empty_table': create_empty_tables,
                    'write_options': write_options,
                    'write_mode': write_mode
                }
                if num_threads <= 1:
                    self.normalize(**params)
                else:
                    tasks.append((self.normalize, params))
            return tasks
        func_param_pairs = []
        if transfer_all:
            if is_schema_enabled:
                source_schemas = self.oea_engine.get_folders(
                    path=source_root,
                    path_options={'lakehouse': {'name': None}, 'url_type': 'source', 'external': not is_source_managed}
                )
                for schema in source_schemas:
                    tables = self.oea_engine.get_folders(
                        path=f"{source_root}/{schema}",
                        path_options={'lakehouse': {'name': None}, 'url_type': 'source', 'external': not is_source_managed}
                    )
                    func_param_pairs.extend(collect_tasks(schema, tables))
            else:
                # TODO: 2025-11-17: Evaluate any side-effects
                #                   If source is not managed then it only accepts tables like /ed-fi/staffs (not edfi_staffs)
                if is_source_managed:
                    schema = None
                    tables = self.oea_engine.get_folders(
                        path=source_root,
                        path_options={'lakehouse': {'name': None}, 'url_type': 'source', 'external': not is_source_managed}
                    )
                    func_param_pairs.extend(collect_tasks(schema, tables))
                else:
                    source_schemas = self.oea_engine.get_folders(
                    path=source_root,
                    path_options={'lakehouse': {'name': None}, 'url_type': 'source', 'external': not is_source_managed})
                    for schema in source_schemas:
                        tables = self.oea_engine.get_folders(
                            path=f"{source_root}/{schema}",
                            path_options={'lakehouse': {'name': None}, 'url_type': 'source', 'external': not is_source_managed}
                        )
                        func_param_pairs.extend(collect_tasks(schema, tables))
        elif is_schema_enabled and isinstance(source_schemas, list) and not isinstance(source_tables, list):
            for schema in source_schemas:
                tables = self.oea_engine.get_folders(
                    path=f"{source_root}/{schema}",
                    path_options={'lakehouse': {'name': None}, 'url_type': 'source', 'external': True}
                )
                func_param_pairs.extend(collect_tasks(schema, tables))
        elif is_schema_enabled and not isinstance(source_schemas, list) and isinstance(source_tables, list):
            schema = None
            func_param_pairs.extend(collect_tasks(schema, source_tables))
        elif not is_schema_enabled and isinstance(source_tables, list):
            schema = None
            func_param_pairs.extend(collect_tasks(schema, source_tables))
        else:
            raise Exception('Invalid Args')

        if concurrency_type == 'inter' and num_threads > 1 and func_param_pairs:
            result = self.oea_concurrent.run(func_param_pairs=func_param_pairs,
                                             max_workers=num_threads)
        else:
            for func_param_pair in func_param_pairs:
                func_name = func_param_pair[0]
                func_params = func_param_pair[1]
                func_name(**func_params)

    refine = normalize_all
    
    def enforce_schema(self,
                         df,
                         table_name,
                         target_schema,
                         apply_schema_to_nested_types):
        target_schema = target_schema or copy.deepcopy(self.schemas[table_name])
        for column_name in target_schema.fieldNames():
            target_column_struct = target_schema[column_name]
            if target_column_struct.dataType.typeName() in self.primitive_datatypes:
                if column_name in df.columns:
                    df = df.withColumn(column_name, F.col(column_name).cast(target_column_struct.dataType))
                else:
                    df = df.withColumn(column_name, F.lit(None).cast(target_column_struct.dataType))
            else:
                if column_name not in df.columns:
                    df = df.withColumn(column_name, F.lit(None).cast(target_column_struct.dataType))
                else:                
                    if df.schema[column_name].dataType.simpleString() != 'string':    
                        df = df.withColumn(f"{column_name}_json", F.to_json(col=F.col(column_name), 
                                                                            options={"mode": "FAILFAST"}
                                                                            ))
                    else:
                        df = df.withColumn(f"{column_name}_json", F.col(column_name))
                    if apply_schema_to_nested_types:
                        df = df.withColumn(column_name, f.from_json(F.col(f"{column_name}_json"), target_column_struct.dataType))
                    df = df.drop(f"{column_name}_json")
        return df

    @capture_log
    def transform_edfi(self,
                       df,
                       target_schema,
                       source_url,
                       destination_url,
                       source_table,
                       destination_table,
                       is_destination_managed,
                       use_natural_keys_for_edfi_id,
                       source_primary_key,
                       table_type: str = 'EDFI',
                       edfi_extension = None,
                       allow_partial_updates=False,
                       num_threads=1,
                       apply_schema_to_nested_types:bool=True,
                       add_unique_key: bool = True,
                       drop_duplicates: bool = False,
                       write_options=None,
                       write_mode='upsert'):
        self.logger.info(f'[TYPE={table_type.upper()}][TABLE={destination_table}] Processing')
        array_columns = []
        reference_columns = []
        descriptor_columns = []
        completed_with_success = True
        for column_name in target_schema.fieldNames():
            try:
                if self.debug:
                    self.oea_engine.compute.register_temporary_view(df, f'temp_vw_{table_type}_{destination_table}_BEFORE_PROCESSING_{column_name}')
                target_column_struct = target_schema[column_name]
                if target_column_struct.dataType.typeName() in self.primitive_datatypes:
                    if re.search('Descriptor$', column_name) is not None:
                        df = self.modify_descriptor_value(df=df, 
                                                          descriptor_column=column_name,
                                                          keep_original_column=True)  # Keep it false since unique key can have descriptor component
                        descriptor_columns.append(column_name)
                    else:
                        if column_name in df.columns:
                            df = df.withColumn(column_name, F.col(column_name).cast(target_column_struct.dataType))
                        else:
                            df = df.withColumn(column_name, F.lit(None).cast(target_column_struct.dataType))
                else:
                    if column_name == '_ext' and not edfi_extension:
                        continue # NOTE: 2025-11-28: Skip casting _ext column when edfi_extension is not present
                    elif column_name not in df.columns:
                        df = df.withColumn(column_name, F.lit(None).cast(target_column_struct.dataType))
                    else:
                        # Generate JSON column as a Complex Type
                        if ((source_table.lower()) and column_name.lower() == 'period') and (target_column_struct.dataType.typeName() != 'array'):
                            # NOTE: Legacy Fix to deal with assessments_periods
                            df = df.withColumn(column_name, F.array(F.col(column_name)))
                            target_column_struct.dataType = ArrayType(target_column_struct.dataType)
                        
                        if df.schema[column_name].dataType.simpleString() != 'string':    
                            df = df.withColumn(f"__temp_{column_name}_json", F.to_json(col=F.col(column_name), 
                                                                                options={"mode": "FAILFAST"}
                                                                                ))
                        else:
                            df = df.withColumn(f"__temp_{column_name}_json", F.col(column_name))
                        if apply_schema_to_nested_types:
                            df = df.withColumn(column_name, f.from_json(F.col(f"__temp_{column_name}_json"), target_column_struct.dataType))

                    # Modify the links with surrogate keys
                    if re.search('Reference$', column_name) is not None:
                        reference_key = self.extract_reference_key(target_column_struct)
                        df = self.flatten_reference_column(df=df, 
                                                           destination_table=destination_table,
                                                           reference_column_struct=target_column_struct,
                                                           reference_key=reference_key,
                                                           use_href_reference=self.edfi_options.get('use_href_reference', True),
                                                           hash_key=self.edfi_options.get('hash_natural_key', True))

                        reference_columns.append(target_column_struct.name)
                    if target_column_struct.dataType.typeName() == 'array':
                        if target_column_struct.name not in df.columns:
                            df = df.withColumn(
                                target_column_struct.name,
                                F.lit(None).cast(target_column_struct.dataType)
                            )
                        array_columns.append(target_column_struct)
            except Exception as error:
                if allow_partial_updates:
                    completed_with_success = False
                    self.logger.error(error)
                else:
                    completed_with_success = False
                    raise Exception(error)
            else:
                if self.debug:
                    self.oea_engine.compute.register_temporary_view(df, f'temp_vw_{table_type}_{destination_table}_AFTER_PROCESSING_{column_name}')
        if add_unique_key:
            df=self._add_unique_key(df=df,
                                    source_table=source_table,
                                    use_natural_keys_for_edfi_id=use_natural_keys_for_edfi_id,
                                    source_primary_key=source_primary_key)
        if drop_duplicates:
            df = self.oea_engine.drop_duplicates(dataframe=df,
                                                 keys= self.edfi_map.get('lakeId', 'lakeId'),
                                                 drop_method='latest',
                                                 ordering_column=self.column_watermark)
        if num_threads <= 1:
            result = []
            for array_column_struct in array_columns:
                df, _ = self.explode_arrays(df = df,
                                    parent_destination_url = destination_url,
                                    parent_destination_table=destination_table,
                                    parent_array_column_struct = array_column_struct,
                                    is_destination_managed=is_destination_managed,
                                    table_type = table_type,
                                    required_columns = self.required_columns, #['lakeId', 'validationRecordId', column_tenant_id, column_school_year, 'LastModifiedDate', 'rowIsActive', 'rundate'],
                                    write_options=write_options,
                                    write_mode=write_mode)
                result.append((None, _))
        else:
            func_param_pairs = []
            result = []
            for array_column_struct in array_columns:
                func_param_pair = {'df': df,
                        'parent_destination_url': destination_url,
                        'parent_destination_table': destination_table,
                        'parent_array_column_struct': array_column_struct,
                        'is_destination_managed': is_destination_managed,
                        'table_type': table_type,
                        'required_columns': self.required_columns,
                        'allow_partial_updates': allow_partial_updates,
                        'write_options': write_options,
                        'write_mode': write_mode} 
                func_param_pairs.append((self.explode_arrays, func_param_pair))
            result = self.oea_concurrent.run(func_param_pairs=func_param_pairs,
                                             max_workers=num_threads)
        completed_with_success = completed_with_success and all([element[1] for element in result])
        
        ### CLEANUP ROUTINES                
        reference_columns = set(reference_columns) if self.edfi_options['drop_reference_columns'] else set()
        descriptor_columns = set(descriptor_columns)
        array_columns = {x.name for x in array_columns}
        columns_to_drop = (
            reference_columns
            | descriptor_columns
            | array_columns
            | ({'_ext'} if not edfi_extension else set())
            | {col for col in df.columns if col.startswith('__temp_') or 'reference.' in col.lower()}
        )
        df = self._drop_columns(df=df,
                                columns_to_drop=columns_to_drop)
        return df, completed_with_success
        
    def get_schema_of_edfi_extension(self,
                                table_name = 'staffs',
                                column_extension = '_ext',
                                default_value = 'TPDM'):
        target_schema = copy.deepcopy(self.schemas[table_name])
        for column_name in target_schema.fieldNames():
            target_col = target_schema[column_name]
            if target_col.name == column_extension:
                if target_col.dataType[0].name.lower() == default_value.lower():
                    return target_col.dataType[0].dataType


    def flatten_extension_column(
        self,
        df,
        column_extension,
        edfi_extension,
        extension_inner_elements,
        base_columns:List[str]=[]):
        # Get actual field names from the extension column schema
        ext_schema = df.schema[column_extension].dataType

        # Normalize all keys for matching
        if hasattr(ext_schema, 'fieldNames'):
            ext_keys = ext_schema.fieldNames()
        else:
            raise ValueError(f"{column_extension} must be a StructType column.")

        # Try to find the actual key in a case-insensitive way
        match = next((key for key in ext_keys if key.lower() == edfi_extension.lower()), None)

        if not match:
            raise KeyError(f"No matching key found in '{column_extension}' for '{edfi_extension}' (case-insensitive).")

        complex_element = F.col(column_extension)[match]

        # Filter only existing keys in the nested struct
        inner_struct_schema = ext_schema[match].dataType
        inner_keys = inner_struct_schema.fieldNames() if hasattr(inner_struct_schema, 'fieldNames') else []
        
        exprs = [complex_element.getItem(key).alias(key) for key in extension_inner_elements if key in inner_keys]
        
        return df.select(exprs + [F.col(c) for c in base_columns])


    def sink_path_cleanup(self,destination_path):
        pattern = re.compile(r'DistrictId=.*?/|SchoolYear=.*?/')
        destination_path = re.sub(pattern, '', destination_path)

        return destination_path

    def non_common_elements(self, list1, list2):
        unique_in_list1 = set(list1) - set(list2)
        unique_in_list2 = set(list2) - set(list1)

        result = list(unique_in_list1) + list(unique_in_list2)
        return result

    def non_empty_elements(self, emptyList, nonEmptyList):
        unique_in_list1 = set(emptyList) - set(nonEmptyList)
        result = list(unique_in_list1)
        return result

    def return_entities_without_extension(self):
        table_names = list(self.schemas.keys())
        non_extended_entities = []
        for table_name in table_names:
            if 'extension' not in table_name.lower():
                non_extended_entities.append(table_name)
        return non_extended_entities