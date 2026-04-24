import re
from typing import Dict, Any, Optional, List, Tuple, Callable, Literal, get_args, Union

from pyspark.sql import functions as F
from datetime import datetime, timezone
import json
import copy
import time
import random
from oea.core.oea_core import capture_log, logger, OEACoreEngine

try:
    from delta.tables import DeltaTable
except Exception as error:
    logger.info(f'Library not available, skipping installation: {error}')

class ETLDAGUtilities:
    DEFAULT_WATERMARK_TYPE = 'datetime'
    DEFAULT_WATERMARK_FORMAT = 'yyyyMMddHHmmssSSS'
    DEFAULT_PATH_PARAM_TYPES = ['source_params', 'destination_params', 'checkpoint_params']
    def __init__(self,
                 oea_engine: Any,
                 logger: Any,
                 standard: Optional[str]=None,
                 resolved_references: Optional[Dict[str,Any]]=None,
                 substitution_map: Optional[Dict[str, Any]] = None):
        self.oea_engine = oea_engine
        self.logger = logger
        self.standard = standard
        self.primitive_datatypes = ['timestamp', 'date', 'decimal', 'boolean', 'integer', 'string', 'long']
        self.resolved_references = resolved_references
        self.substitution_map = substitution_map
        self.platform_name = self.oea_engine.configs.get('platform')
        self.catalog_type = self.oea_engine.configs.get('catalog', {}).get('type', 'spark')
        self.resolved_query_steps = {}
    
    def _add_delay(self, 
                   min_jitter:Optional[Union[int,float]]=1.0, 
                   max_jitter:Optional[Union[int,float]]=5.0,
                   log: bool=False):
        if min_jitter is None or max_jitter is None:
            return
        delay = random.uniform(min_jitter, max_jitter)
        if log:
            self.logger.info(f"Adding delay of {delay}")
        time.sleep(delay)
    
    def _current_utc_datetime_str(self) -> str:
        dt = datetime.now(timezone.utc)
        return dt.strftime('%Y%m%d%H%M%S') + f"{dt.microsecond // 1000:03d}"
    
    def _populate_session_metrics(self, 
                                  table,
                                  metric_name,
                                  metric_value):
        table_metrics = {metric_name: metric_value}
        self.session_metrics[metric_name][table] = metric_value
        return table_metrics

    def _enforce_schema(self,
                        df,
                        table,
                        target_schema: Optional[Any]=None,
                        apply_schema_to_nested_types: bool=False,
                        standard: Optional[str]=None):
        standard = standard or self.standard
        if standard and standard.lower() == 'ed-fi':
            table = table.lower().split('_')[-1]
            table = table.lower().split('.')[-1]
        if target_schema is None:
            self.logger.info(f'[ALERT] Schema Enforcement skipped for the table {table}')
            return df
        else:
            self.logger.info(f'[ALERT] Enforcing schema for the {table}')
        
        df = self.oea_engine.compute.enforce_schema(dataframe=df, 
                                                    schema=target_schema,
                                                    apply_schema_to_nested_fields=apply_schema_to_nested_types,
                                                    behavior='new')
        return df

    def _get_resolved_sql_step(self,
                               step_obj: Any,
                               conflicted_sql_step_map: Any):
        sql_statement = step_obj.get('statement','')
        for old_name, new_name in conflicted_sql_step_map.items():
            sql_statement = sql_statement.replace(old_name, new_name)
            step_obj = {**step_obj, 'statement': sql_statement}
        return step_obj
    
    def _apply_post_transform_steps(self,
                                entity,
                                df,
                                config: Dict[str,Any]):
        cast_rules = config.get('cast_rules')
        if isinstance(cast_rules, list):
            for rule in cast_rules:
                if isinstance(rule, dict):
                    pattern = rule.get("pattern")
                    datatype = rule.get("datatype")
                    flags = rule.get("flags", 0)
                    ignore_tables = rule.get("ignore_tables", None)
                else:
                    pattern = datatype = flags = ignore_tables = None
                if (ignore_tables is None) or (entity not in ignore_tables):
                    df = self._cast_matching_columns(df=df,
                                                    column_name_pattern=pattern,
                                                    target_datatype=datatype,
                                                    flags=flags)
        return df
    
    def _apply_post_write_steps(self,
                           entity,
                           config):
        metadata = config['metadata']
        for step, detail in  metadata['cache'].items():
            if isinstance(detail, dict) and 'dataframe' in detail and 'invalidate_cache' in detail:
                if detail['invalidate_cache']:
                    self.logger.info(f"Invalidating cache of entity: {entity} and step {step}")
                    detail['dataframe'].unpersist()
    
    def _execute_sql_step(self,
                          entity,
                          source_lakehouse_name: Optional[str],
                          destination_lakehouse_name: Optional[str],
                          step_name: str,
                          step_specification: Any,
                          options: Optional[Dict[str,Any]]):
        # TODO: 2025-11-06: Plan the deprecation of args: source_lakehouse_name, destination_lakehouse_name
        session_defaults = options
        metadata = {}
        query = step_specification.get('statement','')
        query = self._resolve_sql_references(query=query,
                                             source_lakehouse_name=source_lakehouse_name,
                                             destination_lakehouse_name=destination_lakehouse_name)
        self.resolved_query_steps[step_name] = query
        df = self.oea_engine.compute.sql(query)
        if 'standard' in step_specification:
            df = self._enforce_schema(df=df,
                                      table=entity,
                                      target_schema=None,
                                      apply_schema_to_nested_types=True,
                                      standard=step_specification['standard'])
        if step_specification.get('cacheable', False):
            df = self.oea_engine.compute.cache_dataframe(dataframe=df)
            invalidate_cache = session_defaults.get('invalidate_cache', False)
            metadata['cache'] = {'dataframe': df,
                                 'invalidate_cache': invalidate_cache}
        self.oea_engine.compute.register_temporary_view(dataframe=df, view=step_name)
        return df, metadata
    
    def _execute_sql_steps(self,
                           entity: str,
                           source_lakehouse_name: Optional[str], 
                           destination_lakehouse_name: Optional[str],
                           sql_steps: Dict[str, Dict[str, Any]], 
                           options: Dict[str,Any]):
        # TODO: 2025-11-06: Plan the deprecation of args: source_lakehouse_name, destination_lakehouse_name
        metadata = {'cache': {}}
        df = None
        for step_name, step_specification in sql_steps.items():
            df, step_metadata = self._execute_sql_step(entity=entity,
                                                  source_lakehouse_name=source_lakehouse_name,
                                                  destination_lakehouse_name=destination_lakehouse_name,
                                                  step_name=step_name,
                                                  step_specification=step_specification,
                                                  options=options)
            for key in step_metadata.keys():
                if isinstance(metadata.get(key), dict):
                    metadata[key][step_name] = step_metadata[key]
        return df, metadata
    
    def _get_nested_value(self, 
                          *sources: Dict[str, Any], 
                          key_path: str, 
                          default: Any = None) -> Any:
        for source in sources:
            value = source
            for part in key_path.split('.'):
                if not isinstance(value, dict):
                    break
                value = value.get(part)
            if value is not None:
                return value
        return default
    
    def _get_with_fallback(self, 
                           key: Any, 
                           main_dict: Dict[Any, Any], 
                           fallback_dict: Dict[Any, Any], 
                           default=None):
        return main_dict.get(key) or fallback_dict.get(key, default)
    
    def _resolve_sql_references(self,
                                query: str,
                                source_lakehouse_name: Optional[str]=None,
                                destination_lakehouse_name: Optional[str]=None):
        query = self._resolve_python_references(text=query, 
                                                params=self.substitution_map.get('sql_params'))
        if source_lakehouse_name is not None:
            query = self._resolve_dollar_reference(sql=query,
                                                match_substring='source_lakehouse_name',
                                                replacement=source_lakehouse_name)
        if destination_lakehouse_name is not None:
            query = self._resolve_dollar_reference(sql=query,
                                                match_substring='destination_lakehouse_name',
                                                replacement=destination_lakehouse_name)
        for key, value in self.resolved_references.items():
            # Pattern should match $(...)
            dollar_reference = key[1:] if key.startswith("$") else key
            query = self._resolve_symbolic_reference(pattern = r'[$]\(([^)]+)\)',
                                                     sql=query,
                                                     match_substring=dollar_reference,
                                                     replacement=str(value))
        return query
    
    def _resolve_symbolic_reference(self,
                                    pattern,
                                    sql: str, 
                                    match_substring: str, 
                                    replacement: str):
        def replacer(match: re.Match) -> str:
            var_name = match.group(1).strip()
            if var_name.lower() == match_substring.lower():
                return replacement
            else:
                return match.group(0)  # keep original @(...)

        return re.sub(pattern, replacer, sql)
    
    def _resolve_dollar_reference(self,
                                  sql: str, 
                                  match_substring: str, 
                                  replacement: str) -> str:
        pattern = r'\$([a-zA-Z_]\w*)'
        return self._resolve_symbolic_reference(pattern=pattern,
                                                sql=sql,
                                                match_substring=match_substring,
                                                replacement=replacement)

    
    def _resolve_watermark(self, 
                           dest, 
                           defaults):
        wm = dest.get('watermark') or {'column': None, 'type': None, 'format': None}
        return {
            "column": wm.get('column') or self._get_with_fallback("watermark.column", dest, defaults),
            "type": wm.get('type') or self._get_with_fallback("watermark.type", dest, defaults, ETLDAGUtilities.DEFAULT_WATERMARK_TYPE),
            "format": wm.get('format') or self._get_with_fallback("watermark.format", dest, defaults, ETLDAGUtilities.DEFAULT_WATERMARK_FORMAT)
        }

    def _get_catalog_details(self, 
                         node, 
                         root_details,
                         lowercase_name: bool=False):
        """
            Returns dict with the following keys: 
                * workspace  (Not a primary catalog namespace - marked for review)
                * lakehouse
                * schema
                * table
                * view
        """
        node = node or {}
        table = node.get("catalog", {}).get("table")
        view = node.get("catalog", {}).get("view")
        if table and view:
            raise ValueError("Table and View node cannot have non-null value at the same time")
        resolved = {
            "workspace": root_details.get('workspace_name'),
            "lakehouse":  node.get("catalog", {}).get("lakehouse") or root_details.get('lakehouse_name'),
            "schema": node.get("catalog", {}).get("schema"),
            "table": table,
            "view": view
        }
        if lowercase_name:
            _temp_resolved = copy.deepcopy(resolved)
            for key, value in _temp_resolved.items():
                if isinstance(value,str):
                    resolved[key] = value.lower()
                else:
                    resolved[key] = value
        if isinstance(self.platform_name, str) and self.platform_name.lower() == 'synapse' and self.catalog_type.lower() == 'spark':
            # FIXME: 2025-11-12: Create database if not exists (Relocate the snippet to a meaninful func)
            self.oea_engine.catalog.create_database(resolved['lakehouse']) 
        return resolved
    
    def _build_archive_url(self,
                           url: str):
        if '/_checkpoints/' in url:
            archive_url = url.replace('/_checkpoints/', '/_checkpoints/_archive/')
            archive_url = archive_url + f"/timestamp={self._current_utc_datetime_str()}"
        else:
            archive_url = url + f"/_archive/timestamp={self._current_utc_datetime_str()}"
        return archive_url
    
    def _get_fully_qualified_table_name(self, 
                                        catalog: Dict[str, Any], 
                                        is_three_part_namespace: bool) -> str:
        
        if isinstance(self.platform_name, str) and self.platform_name.lower() == 'synapse' and is_three_part_namespace:
            self.logger.info('[ALERT] Synapse Implementation only accepts Two-Part Table Identifier in Lake Database but a Three-Part Identifier passed. Falling Back to Two-Part Naming Scheme')
            is_three_part_namespace = False
        lakehouse = catalog['lakehouse']
        schema = catalog['schema']
        table = catalog['table']
        if schema:
            fully_qualified_table_name = f"{lakehouse}.{schema}.{table}" if is_three_part_namespace else f"{lakehouse}.{schema}_{table}"
        else:
            fully_qualified_table_name = f"{lakehouse}.dbo.{table}" if is_three_part_namespace else f"{lakehouse}.{table}"
        return fully_qualified_table_name
    
    def _build_path(self,
                    path_head: str,
                    relative_path: Optional[str],
                    path_type: Literal['source', 'destination','checkpoint', 'checkpoints'],
                    schema: str,
                    table: str,
                    dag_type: str,
                    table_external_flag: bool,
                    schema_enabled: Optional[bool]=False):
        if isinstance(self.platform_name, str) and self.platform_name == 'synapse' and schema_enabled:
            self.logger.info('[ALERT] Synapse Implementation only accepts Two-Part Table Identifier in Lake Database, Disabling Schema Enablement')
            schema_enabled = False
        if path_type == 'source' and not table_external_flag:
            if dag_type == 'transfer':
                raise Exception('Non-null relative path is necessary for source')
            else:
                path = ""
        if table_external_flag:
            path = f"{path_head}/{relative_path}"
        else:
            if path_type == 'checkpoint':
                path = f"{path_head}/{schema}/{table}"
            else:
                # NOTE: For Destination Managed Tables
                if schema:
                    table = f"{schema}/{table}" if (schema_enabled is None or schema_enabled) else f"{schema}_{table}"
                path = table
        return path 
    
    def _build_url(self,
                   path_head,
                   path_type,
                   relative_path,
                   schema: str,
                   table: Optional[str],
                   schema_enabled: bool,
                   lakehouse_name: str,
                   workspace_name: Optional[str]=None):
        if not table and not relative_path:
            return ''
        external = bool('' if relative_path and relative_path == '' else relative_path)
        path = self._build_path(path_head=path_head,
                                path_type=path_type,
                                relative_path=relative_path,
                                schema=schema,
                                table=table,
                                table_external_flag=external,
                                schema_enabled=schema_enabled)
        url =  self.oea_engine.to_url(path=path,
                                      workspace=workspace_name,  # None will default to the workspace passed to oea_engine
                                      lakehouse={"name": lakehouse_name},
                                      url_type=path_type,
                                      external=external if path_type != 'checkpoint' else True)
        return url

    def _validate_node_details(self, node_details, node_name, keys):
        absent_keys = []
        for key in keys:
            if key not in node_details:
                absent_keys.append(key)
        if len(absent_keys) > 0:
            raise Exception(f'Incomplete details in the {node_name}, absent keys: {absent_keys}')

    def _resolve_entity_path_params(self,
                                    yaml_override_params: Dict[str,str],
                                    ignore_session_values: bool=False):
        
        param_types = ETLDAGUtilities.DEFAULT_PATH_PARAM_TYPES
        resolved_path_params = {}
        for param_type in param_types:
            resolved_fallback_params = self.substitution_map.get(param_type)
            if ignore_session_values:
                resolved_path_params[param_type] = yaml_override_params
                self.logger.info(f"[ALERT] Ignoring session-level substitution map for paths and considering YAML params; [PARAM_TYPE={param_type}]: {yaml_override_params}")
            else:
                resolved_path_params[param_type] = resolved_fallback_params
        return resolved_path_params
    
    def _get_catalog_and_urls_context(self,
                                    source_node,
                                    dest_node,
                                    control_node,
                                    checkpoint_node,
                                    session_defaults,
                                    yaml_dataflow_path_params,
                                    source_root_details,
                                    dest_root_details,
                                    checkpoint_root_details,
                                    allow_yaml_path_params): 
        """
            Returns dict with the following keys:
                * destination_url
                * source_url
                * checkpoint_url
                * destination_external
                * destination_schema_enabled
                * destination_catalog
                * source_catalog
                * checkpoint_catalog
        """
        if allow_yaml_path_params:
            ignore_session_values = yaml_dataflow_path_params.get('ignore_session_values', False)
            yaml_override_params_raw = yaml_dataflow_path_params.get('override_params', [])
            yaml_override_params = {
                                        p.get('name'): p.get('value')
                                        for p in yaml_override_params_raw
                                        if isinstance(p, dict) and 'name' in p and 'value' in p
                                   }
        else:
            ignore_session_values = False
            yaml_override_params = {}
        source_catalog = self._get_catalog_details(node=source_node, 
                                               root_details=source_root_details,
                                               lowercase_name=session_defaults.get('lowercase_catalog', False))
        checkpoint_catalog = self._get_catalog_details(node=checkpoint_node, 
                                                   root_details=checkpoint_root_details,
                                                   lowercase_name=session_defaults.get('lowercase_catalog', False))
        destination_catalog = self._get_catalog_details(node=dest_node,
                                                    root_details=dest_root_details, 
                                                    lowercase_name=session_defaults.get('lowercase_catalog', False))
        
        resolved_path_params = self._resolve_entity_path_params(yaml_override_params=yaml_override_params,
                                                                ignore_session_values=ignore_session_values)
        source_root = self._resolve_python_references(
            text=source_root_details['root'],
            params=resolved_path_params['source_params']
        )
        destination_root = self._resolve_python_references(
            text=dest_root_details['root'],
            params=resolved_path_params['destination_params']
        )

        destination_relative_path = dest_node.get("relative_path")
        source_relative_path = source_node.get("relative_path")
        checkpoint_relative_path = checkpoint_node.get("relative_path")
        
        destination_schema_enabled = dest_root_details.get("lakehouse_options", {}).get("schema_enabled") or session_defaults.get("schema_enabled")
        destination_external = bool('' if destination_relative_path and destination_relative_path == '' else destination_relative_path)

        checkpoint_path_head = self._resolve_python_references(
            text=checkpoint_root_details['head'],
            params=resolved_path_params['checkpoint_params']
        )
        checkpoint_path_tail = checkpoint_url_tail = self._resolve_python_references(
            text=checkpoint_root_details['tail'],
            params=resolved_path_params['checkpoint_params']
        )
        source_url = self._build_url(path_head=source_root,
                                        schema=source_catalog['schema'],
                                        table=source_catalog['table'],
                                        path_type='source',
                                        schema_enabled= None,
                                        relative_path=source_relative_path,
                                        lakehouse_name=source_root_details['lakehouse_name'],
                                        workspace_name=source_root_details['workspace_name'])
        destination_url = self._build_url(path_head=destination_root,
                                          schema=destination_catalog['schema'],
                                          table=destination_catalog['table'],
                                          path_type='destination',
                                          schema_enabled=destination_schema_enabled,
                                          relative_path=destination_relative_path,
                                          lakehouse_name=dest_root_details['lakehouse_name'],
                                          workspace_name=dest_root_details['workspace_name'])
        checkpoint_url_head = self._build_url(path_head=checkpoint_path_head,
                                          schema=destination_catalog['schema'],   # Needed to consturct checkpoint_tail
                                          table=destination_catalog['table'],     # Needed to consturct checkpoint_tail
                                          path_type='checkpoint',
                                          schema_enabled=None,
                                          relative_path=checkpoint_relative_path,
                                          lakehouse_name=checkpoint_root_details['lakehouse_name'],
                                          workspace_name=checkpoint_root_details['workspace_name'])
        return {'destination_url': destination_url,
                'source_url': source_url,
                'checkpoint_url': self._construct_checkpoint_url(checkpoint_url_head=checkpoint_url_head,
                                                                 checkpoint_url_tail=checkpoint_url_tail),
                'destination_external': destination_external,
                'destination_schema_enabled': destination_schema_enabled,
                'destination_catalog': destination_catalog,
                'source_catalog': source_catalog,
                'checkpoint_catalog': checkpoint_catalog}

    def _resolve_overwrite_extra_args(self,
                                      overwrite_extra_args: Optional[Dict[str,Any]]):
        if overwrite_extra_args is None:
            return overwrite_extra_args
        prune_expr = overwrite_extra_args.get('prune_expr')
        prune_expr = self.resolved_references[prune_expr] if isinstance(prune_expr, str) and prune_expr.startswith('$') else prune_expr
        prune_expr = self._resolve_python_references(text=str(prune_expr or ''),
                                                     params=self.substitution_map.get('prune_params', {}))   
        prune_expr = prune_expr.replace('[', '(').replace(']', ')') 
        return overwrite_extra_args    
    
    def _resolve_upsert_extra_args(self, 
                                   upsert_extra_args: Optional[Dict[str,Any]]):
        if upsert_extra_args is None:
            return upsert_extra_args
        prune_expr = upsert_extra_args.get('prune_expr')
        prune_expr = self.resolved_references[prune_expr] if isinstance(prune_expr, str) and prune_expr.startswith('$') else prune_expr
        prune_expr = self._resolve_python_references(text=str(prune_expr or ''),
                                                     params=self.substitution_map.get('prune_params', {}))   
        prune_expr = prune_expr.replace('[', '(').replace(']', ')')     

        surrogate_key = upsert_extra_args.get('surrogate_key')
        surrogate_key = surrogate_key[0] if isinstance(surrogate_key, list) else surrogate_key
        surrogate_key = self.resolved_references[surrogate_key] if isinstance(surrogate_key, str) and surrogate_key.startswith('$') else surrogate_key

        upsert_extra_args['prune_expr'] = prune_expr
        upsert_extra_args['surrogate_key'] = surrogate_key

        return upsert_extra_args
        
    def _resolve_location_root_details(self, 
                               node_type: str,
                               pipeline_dict: Optional[Dict[str, Any]]=None,
                               default_dict: Optional[Dict[str, Any]]=None) -> Dict[str,Any]:
        default_node_details = default_dict or {}
        pipeline_node_details = pipeline_dict or {}
        lakehouse_options = pipeline_node_details.get('lakehouse_options') or default_node_details.get('lakehouse_options')
        lakehouse_name = pipeline_node_details.get('lakehouse_name') or default_node_details.get('lakehouse_name')
        workspace_name = pipeline_node_details.get('workspace_name') or default_node_details.get('workspace_name')
        if node_type != 'checkpoint':
            root = pipeline_node_details.get('root') or default_node_details.get('root')
            stage = pipeline_node_details.get('stage') or default_node_details.get('stage')
            return {"root": root, 
                    "stage": stage, 
                    "lakehouse_name": lakehouse_name,
                    "lakehouse_options": lakehouse_options,
                    "workspace_name": workspace_name}
        else:
            head = pipeline_node_details.get('head') or default_node_details.get('head')
            tail = pipeline_node_details.get('tail') or default_node_details.get('tail')
            return {"head": head, 
                    "tail": tail, 
                    "lakehouse_name": lakehouse_name,
                    "lakehouse_options": lakehouse_options,
                    "workspace_name": workspace_name}
    
    def _construct_checkpoint_url(self,
                                  checkpoint_url_head: str,
                                  checkpoint_url_tail: str) -> str:
        return f"{checkpoint_url_head}/{checkpoint_url_tail}"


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
            self._log(error)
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
    
        
    def _generate_surrogate_key(self, 
                                df, 
                                primary_key: Optional[Union[str, List[str]]]=None, 
                                surrogate_key: Union[List[str],str]='_META_SURROGATE_KEY',
                                create_surrogate_key: bool = False):
        if not create_surrogate_key:
            return df
        if isinstance(surrogate_key, list):
            surrogate_key = surrogate_key[0]
        if (not primary_key) or (primary_key == ['']):
            self._log(f'[ALERT] No valid primary key ({primary_key}) found, skipping surrogate key generation')
            return df
        return self.oea_engine.compute.generate_surrogate_key(dataframe=df,
                                                        keys=primary_key,
                                                        surrogate_key=surrogate_key)

    def _is_full_regex_match(self, 
                             pattern: Optional[str], 
                             input_string: Optional[str], 
                             flags=0) -> bool:
        return bool(re.fullmatch(pattern, input_string, flags=flags))


    def _cast_matching_columns(self,
                               df: Any,
                               column_name_pattern: Any,
                               target_datatype: Optional[str],
                               flags: Any):
        if column_name_pattern is None or target_datatype is None or flags is None:
            return df
        df_original = df
        try:
            matching_columns = []
            for col_name in df.columns:
                if self._is_full_regex_match(pattern=column_name_pattern, 
                                             input_string=col_name,
                                             flags=flags):
                    matching_columns.append(col_name)

            metadata_map = {
                col: F.col(col).cast(dataType=target_datatype) for col in matching_columns
            }
            # self.logger.info(f'Casting following columns: {metadata_map}')
            df = self.oea_engine.compute.add_metadata(dataframe=df, 
                                                      metadata_map=metadata_map)
        except Exception as error:
            self.logger.error(f'Pattern based casting failure for {metadata_map}')
            return df_original
        return df    

    def _resolve_python_references(self, 
                            text: Optional[str], 
                            params: Optional[Dict[str,str]]=None) -> str:
        text = text or ''
        text = re.sub(r"\{\{(.*?)\}\}", lambda m: m.group(1).strip(), text)
        if isinstance(params, dict):
            for key, value in params.items():
                text = text.replace(f"{{{key}}}", str(value))
        return text