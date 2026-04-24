from typing import Dict, Any, Optional, List, Tuple, Callable, Literal, get_args, Union
from oea.core.oea_core import capture_log, logger, OEACoreEngine
import json
import threading
from pyspark.sql import functions as F
try:
    from delta.tables import DeltaTable
except Exception as error:
    logger.info(f'Library not available, skipping installation: {error}')

DAG_VALID_ENTITY_TYPE = Literal['map', 'model', 'hybrid']
DAG_VALID_SOURCE_STAGE = Literal['raw', 'bronze', 'silver']
DAG_VALID_DESTINATION_STAGE = Literal['bronze', 'silver', 'gold']
DAG_VALID_CONFLICT_RESOLUTION_MODES = Optional[Literal['warn', 'fix', 'WARN', 'FIX']]

class ETLModelEngine:
    def __init__(self,
                 oea_engine,
                 logger,
                 utilities):
        self.oea_engine = oea_engine
        self.logger = logger
        self.utilities = utilities
        self.thread_local = threading.Local() # TODO: Is Thread Locality respected here?

    def _get_thread_local_oea_engine(self):
        configs = self.oea_engine.configs
        kernel = self.oea_engine.kernel
        if not hasattr(self.thread_local, 'oea_engine'):
            self.thread_local.oea_engine = OEACoreEngine(configs=configs,
                                                         kernel=kernel)
        return self.thread_local.oea_engine

    
    def _create_entity_view(self,
                            view_config: str,
                            query: str):
        lakehouse = view_config['lakehouse']
        schema = view_config['schema']
        view = view_config['view']
        query = self.utilities._resolve_sql_references(query=query)
        query = self.utilities._resolve_python_references(text=query, 
                                                params=self.substitution_map.get('sql_params'))
        oea_engine = self._get_thread_local_oea_engine()
        oea_engine.catalog.create_schema_if_not_exists(schema=schema)
        oea_engine.catalog.register_view(lakehouse=lakehouse,
                                         schema=schema,
                                         view=view,
                                         sql=query)

    def _get_old_checkpoint(self, 
                           checkpoint_url: str,
                           watermark_column: Optional[str]=None):
        watermark = None
        days_since_no_watermark_change = 0
        if watermark_column is None or watermark_column == '':
            return None, 0
        try:
            checkpoint = self.oea_engine.platform_utils.fs_read(checkpoint_url)
            watermark = checkpoint['lastSuccessfulWatermark']
            days_since_no_watermark_change = checkpoint.get('daysSinceNoWatermarkChange', 0)
        except Exception as error:
            # self.logger.error(error)
            watermark = None
            days_since_no_watermark_change = 0
        return watermark, days_since_no_watermark_change
    
    def _get_new_checkpoint(self,
                            df: Any,
                            watermark_column: Optional[str]=None):
        if watermark_column is None:
            return None
        try:
            new_watermark = df.select(F.max(df[watermark_column]).alias('NewWatermark')).first()['NewWatermark']
            new_watermark = new_watermark #str(new_watermark).strftime('%Y%m%d%H%M%S%f')[:-3]
            return new_watermark
        except Exception as error:
            self.logger.info(error)
            return None
    
    _get_old_watermark = _get_old_checkpoint
    _get_new_watermark = _get_new_checkpoint
    
    def _set_checkpoint(self,
                        checkpoint_url: str,
                        checkpoint: str,
                        prev_checkpoint: Optional[str]=None,
                        days_since_no_watermark_change: Optional[int]=None):
        if prev_checkpoint and str(prev_checkpoint) == str(checkpoint):
            days_since_no_watermark_change = (days_since_no_watermark_change or 0) + 1
        else:
            days_since_no_watermark_change = 0
        checkpoint = json.dumps({"lastSuccessfulWatermark": checkpoint,
                                 "daysSinceNoWatermarkChange": days_since_no_watermark_change})
        self.oea_engine.platform_utils.fs_put(content=checkpoint,
                                              path=checkpoint_url,
                                              overwrite=True)
    
    def _filter_by_watermark(self,
                             *args,
                             **kwargs):
        return self.oea_engine.compute.filter_by_watermark(*args,
                                                           **kwargs)

    
    def _write_data(self, 
                    df: Any, 
                    destination_url: str, 
                    config: Dict[str, Any],
                    node_type: DAG_VALID_ENTITY_TYPE='map') -> Optional[Dict[Any,Any]]:
        watermark_column = config['watermark.column']
        watermark_type = config['watermark.type']
        watermark_format = config['watermark.format']
        force_full_transfer = config['force_full_transfer']
        force_overwrite = config['force_overwrite']
        write_type = config['write_type']
        write_options = config['write_options']
        primary_key = config['primary_key']
        upsert_extra_args = config['upsert_extra_args']
        overwrite_extra_args = config['overwrite_extra_args']
        surrogate_key = config['surrogate_key']
        create_surrogate_key = config['create_surrogate_key']
        destination_schema_enabled = config["destination_schema_enabled"]
        buffer_period_days = config['buffer_period_days']
        bypass_buffering = config['bypass_buffering']
        checkpoint_url = config['checkpoint_url']
        overwrite_protection_rules = config['overwrite_protection_rules'] or {}
        lakehouse = config['lakehouse']
        schema = config['schema']
        table = config['table']
        external = config['external']
        overwrite_external_table = config['overwrite_external_table']
        save_as_table = True if not external else False
        fully_qualified_table_name = self._get_fully_qualified_table_name(catalog={'lakehouse': lakehouse,
                                                                                   'schema': schema,
                                                                                   'table': table},
                                                                          is_three_part_namespace=destination_schema_enabled)
        if isinstance(self.platform_name, str) and self.platform_name.lower() == 'fabric':
            save_as_table = False # NOTE: 2025-11-12: For cross-workspace reads and writes in Fabric
        # FIXME: 2025-07-31: Buggy
        # if isinstance(overwrite_protection_rules, dict) and not overwrite_protection_rules.get('pattern'):
        #     overwrite_protection = self._is_full_regex_match(pattern=overwrite_protection_rules.get('pattern'), 
        #                                                      input_string=fully_qualified_table_name, 
        #                                                      flags=overwrite_protection_rules.get('flags'))
        # else:
        #     overwrite_protection = False
        overwrite_protection = False
        if force_overwrite and not overwrite_protection:
            write_type = 'overwrite'
        new_watermark = self._get_new_checkpoint(df=df,
                                                 watermark_column=watermark_column)
        old_watermark, days_since_no_watermark_change = self._get_old_checkpoint(checkpoint_url, watermark_column)
        if force_full_transfer or watermark_column is None:
            if new_watermark:
                df = df.where(f" {watermark_column} <= '{new_watermark}'")
            else:
                pass
        elif watermark_column and old_watermark and new_watermark:
           df = self._filter_by_watermark(dataframe=df,
                                          watermark_column=watermark_column,
                                          watermark_type=watermark_type,
                                          watermark_format=watermark_format,
                                          old_watermark=old_watermark,
                                          new_watermark=new_watermark,
                                          buffer_period_days=buffer_period_days,
                                          bypass_buffering=bypass_buffering,
                                          days_since_no_watermark_change=days_since_no_watermark_change)
        if self.debug:
            self.logger.info(f"{{destination_url: '{destination_url}', config: {config}}}")
            return None
        if node_type:
            if write_type not in ['overwrite','append', 'upsert']:
                raise Exception('Not Supported for mapping framework')
        try:
            df = self.utilities._generate_surrogate_key(df=df,
                                              primary_key=primary_key,
                                              surrogate_key=surrogate_key,
                                              create_surrogate_key=create_surrogate_key)
            num_records = df.count()
            # STORING SESSION METRICS
            self.utilities._populate_session_metrics(table=fully_qualified_table_name,
                                           metric_name='numIncomingRecords',
                                           metric_value=num_records)
            self.utilities._populate_session_metrics(table=fully_qualified_table_name,
                                           metric_name='oldWatermark',
                                           metric_value=old_watermark)
            self.utilities._populate_session_metrics(table=fully_qualified_table_name,
                                           metric_name='newWatermark',
                                           metric_value=new_watermark)
            
            # UPSERT / OVERWRITE / APPEND
            # TODO: Fabric: Need the support of cross-workspace writes / reads
            self.logger.info(f"Destination: {destination_url}; Number of Incoming Records: {num_records}")
            if num_records <= 0:
                self.logger.info(f"No new record found for destination: {config['lakehouse']}.{config['schema']}.{config['table']}")
            if write_options.get('overwriteSchema') not in ['true', True] and num_records <= 0 and config['format'] == 'delta' and DeltaTable.isDeltaTable(self.oea_engine.compute.spark, destination_url):
                # TODO: 2025-07-28: Make it more general
                pass
            elif write_type == 'upsert':
                if config['format'] != 'delta':
                    raise ValueError("Upsert is only supported for delta format")
                self.oea_engine.upsert(
                    dataframe=df,
                    destination= fully_qualified_table_name if save_as_table else destination_url,
                    keys=config['primary_key'],
                    format=config['format'],
                    partitioned=True,
                    partition_keys=config['partition_keys'],
                    prune_expr=upsert_extra_args.get('prune_expr'),
                    enable_surrogate_key=upsert_extra_args.get('enable_surrogate_key', False),
                    surrogate_key=upsert_extra_args.get('surrogate_key', '_META_SURROGATE_KEY'),
                    compare_hash=upsert_extra_args.get('compare_hash', False),
                    drop_duplicates=True,
                    compare_fields=upsert_extra_args.get('compare_fields', None),
                    update_fields=upsert_extra_args.get('update_fields', "*"),
                    insert_fields=upsert_extra_args.get('insert_fields', "*"),
                    ignore_fields=None,
                    save_as_table=save_as_table, 
                    obfuscation_flag = False,
                    obfuscation_fields_map = None
                )
            elif write_type == 'overwrite':
                self.logger.info(f"Destination: {destination_url}; Number of Incoming Records: {num_records}")
                self.oea_engine.overwrite(
                    dataframe=df,
                    destination=fully_qualified_table_name if save_as_table else destination_url,
                    format=config['format'],
                    partitioned=True,
                    partition_keys=config['partition_keys'],
                    save_as_table=save_as_table, 
                    options=write_options,
                    obfuscation_flag = False,
                    obfuscation_fields_map = None
                )
            elif write_type == 'append':
                self.logger.info(f"Destination: {destination_url}; Number of Incoming Records: {num_records}")
                self.oea_engine.append(
                    dataframe=df,
                    destination=fully_qualified_table_name if save_as_table else destination_url,
                    format=config['format'],
                    partitioned=True,
                    partition_keys=config['partition_keys'],
                    save_as_table=save_as_table, 
                    obfuscation_flag = False,
                    obfuscation_fields_map = None
                )
            else:
                raise NotImplementedError(f"Write type '{write_type}' not implemented")
        except Exception as error:
            raise(error)
        if new_watermark:
            self._set_checkpoint(checkpoint_url=checkpoint_url,
                                 checkpoint=new_watermark,
                                 prev_checkpoint=old_watermark,
                                 days_since_no_watermark_change=days_since_no_watermark_change)
        if table and external:
            self.oea_engine.register_external_table(identifier = fully_qualified_table_name, 
                                                    location = destination_url,
                                                    overwrite = overwrite_external_table) # TODO: 2025-11-13: Under Review
        return None

    
    def resolve_definition(self, 
                            source_node,
                            dest_node,
                            control_node,
                            checkpoint_node,
                            session_defaults,
                            yaml_dataflow_path_params,
                            source_root_details,
                            dest_root_details,
                            checkpoint_root_details,
                            allow_yaml_path_params: bool=False):        
        catalog_and_urls_dict = self.utilities.get_catalog_and_urls_context(source_node=source_node,
                                       dest_node=dest_node,
                                       checkpoint_node=checkpoint_node,
                                       control_node=control_node,
                                       session_defaults=session_defaults,
                                       yaml_dataflow_path_params=yaml_dataflow_path_params,
                                       source_root_details=source_root_details,
                                       dest_root_details=dest_root_details,
                                       checkpoint_root_details=checkpoint_root_details,
                                       allow_yaml_path_params=allow_yaml_path_params)
    
        if catalog_and_urls_dict['destination_catalog']["view"]:
            return {"lakehouse": catalog_and_urls_dict['destination_catalog']["lakehouse"],
                    "schema": catalog_and_urls_dict['destination_catalog']["schema"],
                    "view": catalog_and_urls_dict['destination_catalog']["view"],
                    "execution_type": "create_view"}
        force_full_transfer = self.utilities._get_with_fallback("force_full_transfer", control_node, session_defaults, default=False)
        force_overwrite = self.utilities._get_with_fallback("force_overwrite", control_node, session_defaults, default=False)
        buffer_period_days = self.utilities._get_with_fallback("buffer_period_days", control_node, session_defaults)
        bypass_buffering = self.utilities._get_with_fallback("bypass_buffering", control_node, session_defaults, default=False)
        write_data = self.utilities._get_with_fallback("write_data", control_node, session_defaults, default=True)
        overwrite_external_table = self.utilities._get_with_fallback("overwrite_external_table", control_node, session_defaults, default=False)

        watermark = self.utilities._resolve_watermark(dest_node, session_defaults)
        partition_keys = self.utilities._get_with_fallback("partition_keys", dest_node, session_defaults)
        primary_key = self.utilities._get_with_fallback("primary_key", dest_node, session_defaults)
        surrogate_key = self.utilities._get_with_fallback("surrogate_key", dest_node, session_defaults, default='_META_SURROGATE_KEY')
        create_surrogate_key = self.utilities._get_with_fallback("create_surrogate_key", dest_node, session_defaults, default=False)
        
        upsert_extra_args = self.utilities._get_with_fallback("upsert_extra_args", dest_node, session_defaults, default=None)
        upsert_extra_args = self.utilities._resolve_upsert_extra_args(upsert_extra_args=upsert_extra_args)

        overwrite_extra_args = self.utilities._get_with_fallback("overwrite_extra_args", dest_node, session_defaults, default=None)
        overwrite_extra_args = self.utilities._resolve_overwrite_extra_args(overwrite_extra_args=overwrite_extra_args)

        write_type = self.utilities._get_with_fallback("write_type", dest_node, session_defaults)
        write_options = self.utilities._get_with_fallback("write_options", dest_node, session_defaults)
        destination_format = self.utilities._get_with_fallback("format", dest_node, session_defaults)
        cast_rules = self.utilities._get_with_fallback("cast_rules", dest_node, session_defaults, default=None)
        
        overwrite_protection_rules = self.utilities._get_with_fallback("overwrite_protection_rules", dest_node, session_defaults, default={})
        
        # NOTE: 2025-10-13: Experimental Reference Resoluton for primary_key, partition_keys
        primary_key = self.utilities.resolved_references.get(primary_key) if isinstance(primary_key, str) and primary_key.startswith('$') else primary_key
        partition_keys = self.utilities.resolved_references.get(partition_keys) if isinstance(partition_keys, str) and partition_keys.startswith('$') else partition_keys

        return {
            "partition_keys": partition_keys,
            "primary_key": primary_key,
            "upsert_extra_args": upsert_extra_args,
            "overwrite_extra_args": overwrite_extra_args,
            "surrogate_key": surrogate_key,
            "create_surrogate_key": create_surrogate_key,
            "write_type": write_type,
            "write_options": write_options,
            "format": destination_format,
            "watermark.column": watermark["column"],
            "watermark.type": watermark["type"],
            "watermark.format": watermark["format"],
            "destination_url": catalog_and_urls_dict['destination_url'],
            "destination_schema_enabled": catalog_and_urls_dict['destination_schema_enabled'],
            "lakehouse": catalog_and_urls_dict['destination_catalog']["lakehouse"],
            "schema": catalog_and_urls_dict['destination_catalog']["schema"],
            "table": catalog_and_urls_dict['destination_catalog']["table"],
            "schema_enabled": catalog_and_urls_dict['destination_schema_enabled'],
            "external": catalog_and_urls_dict['destination_external'],
            "checkpoint_url": catalog_and_urls_dict['checkpoint_url'],
            "destination_stage": dest_root_details['stage'],
            "force_full_transfer": force_full_transfer,
            "force_overwrite": force_overwrite,
            "buffer_period_days": buffer_period_days,
            "bypass_buffering": bypass_buffering,
            "write_data": write_data,
            "cast_rules": cast_rules,
            "overwrite_protection_rules": overwrite_protection_rules,
            "overwrite_external_table": overwrite_external_table,
            "execution_type": "write_data"
        }

    @capture_log
    def execute_entity(self,
                              entity: str,
                              sql_steps: Dict[str,Any],
                              entity_type: DAG_VALID_ENTITY_TYPE,
                              entity_resolved_params: Any, 
                              source_lakehouse_name: str,
                              destination_lakehouse_name: str,
                              options: Optional[Dict[str,Any]]=None
                              ):
        # TODO: 2025-11-06: Plan the deprecation of args: source_lakehouse_name, destination_lakehouse_name
        write_config = entity_resolved_params
        if entity_resolved_params['execution_type'] == 'create_view':
            if len(sql_steps) > 1:
                raise RuntimeError("To create a view, only 1 sql step is allowed in the node")
            for step_name, step_specification in sql_steps.items():
                return self._create_entity_view(view_config=entity_resolved_params,
                                              query=step_specification['statement'])
        
        df, metadata = self.utilities._execute_sql_steps(entity=entity,
                                                   source_lakehouse_name=source_lakehouse_name,
                                                   destination_lakehouse_name=destination_lakehouse_name,
                                                   sql_steps=sql_steps, 
                                                   options=options)
        if df is not None:
            df = self.utilities._apply_post_transform_steps(entity=entity,
                                            df=df,
                                            config=write_config)
            self.oea_engine.compute.register_temporary_view(dataframe=df, view=entity)
        destination_url = write_config['destination_url']
        if self.schemas:
            self.logger.info(f'[ALERT] Attempting to enforce schema to {entity}')
            df = self.utilities._enforce_schema(df=df,
                                        table=entity,
                                        apply_schema_to_nested_types=True)
        if write_config.get('write_data', True):
            self._write_data(df=df, 
                            destination_url=destination_url, 
                            config=write_config, 
                            node_type=entity_type)
        self.utilities._apply_post_write_steps(entity=entity,
                                config={'metadata': metadata})
    
    

