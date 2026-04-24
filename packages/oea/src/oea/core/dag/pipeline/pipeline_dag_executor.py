import re
import threading
from typing import Dict, Any, Optional, List, Tuple, Callable, Literal, get_args, Union
import networkx as nx
from concurrent.futures import ThreadPoolExecutor, as_completed

from datetime import datetime, timezone
import base64
import json
import time
import random
import traceback

from oea.core.oea_core import capture_log

class PipelineDAGExecutor:
    DEFAULT_WATERMARK_TYPE = 'datetime'
    DEFAULT_WATERMARK_FORMAT = 'yyyyMMddHHmmssSSS'
    def __init__(self,
                 graph: nx.DiGraph,
                 oea_engine: Any,
                 engine_class: Any,
                 engine_context: Dict[str,Any],
                 logger: Any,
                 default_workspace_id: str,
                 num_concurrent_pipelines: int = 1,
                 num_concurrent_stages: int = 4,
                 nodes: Optional[List[str]]=None,
                 skip_nodes: Optional[List[str]]=None,
                 yaml_configs: Optional[Dict[str,Any]]=None,
                 resolved_references: Optional[Dict[str,Any]]=None,
                 debug: bool = False):
        self.main_graph = graph
        self.pipeline_graphs = {'_default': nx.DiGraph()}
        self.oea_engine = oea_engine
        self.logger = logger
        self.engine_class = engine_class
        self.engine_context = engine_context
        self.num_concurrent_pipelines = num_concurrent_pipelines
        self.num_concurrent_stages = num_concurrent_stages
        self.default_workspace_id = default_workspace_id
        self.nodes = nodes
        self.skip_nodes = skip_nodes
        self.yaml_configs = yaml_configs
        self.resolved_references = resolved_references
        self.debug = debug
        self.primitive_datatypes = ['timestamp', 'datetime', 'date', 'decimal', 'double', 'float', 'boolean', 'bool', 'int','integer', 'string', 'long', 'short']

        self.session_metrics = {'numIncomingRecords': {},
                                'oldWatermark': {},
                                'newWatermark': {}}
        self.traceback_map = {'pipeline': {},
                              'stage': {}}
        self.lock = threading.Lock()
        self.logs = {'stages': {}}
        self.thread_local = threading.local()
    
    def _get_reference_value(self,
                             map: Dict[str,Any],
                             key: Any,
                             default: Optional[Any]=None,
                             case_sensitive: bool=False):
        if not isinstance(key, str):
            return key
        if not case_sensitive:
            key = key.lower()
            bracketed_key = f"$({key[1:]})"
            fallback = map.get(bracketed_key, map.get(key, default))
        else:
            bracketed_key = f"$({key[1:]})"
            fallback = map.get(bracketed_key, map.get(key, default))
        return map.get(key, fallback)

    def _add_delay(self, 
                   min_jitter: Optional[Union[int,float]]=1.0, 
                   max_jitter: Optional[Union[int,float]]=5.0,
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

    def _build_pipeline_dag(self,
                            name,
                            pipeline_stages):
        self.pipeline_graphs[name] = nx.DiGraph()
        for stage_name, stage_specifications in pipeline_stages.items():
            self.pipeline_graphs[name].add_node(stage_name, **stage_specifications)
            dependencies = stage_specifications.get("depends_on", [])
            for dependency in dependencies:
                self.pipeline_graphs[name].add_edge(dependency, stage_name)

    def _get_execution_engine(self, 
                              engine_class, 
                              engine_context):
        if not hasattr(self.thread_local, "execution_engine"):
            self.thread_local.execution_engine = engine_class(**engine_context)
        return self.thread_local.execution_engine
    
    def execute(self, 
                options: Optional[Dict[str,Any]]=None,
                allow_session_overrides: bool = True,
                enabled_disabled_map: Optional[Dict[str,Any]]=None):  
        options = options or {}
        if allow_session_overrides:
            enabled_disabled_map = enabled_disabled_map or {}
        else:
            enabled_disabled_map = {}
        for level in nx.topological_generations(self.main_graph):
            with ThreadPoolExecutor(max_workers=self.num_concurrent_pipelines) as executor:
                futures = {}
                for node in level:
                    if (self.nodes is None) or (node in self.nodes and node not in self.skip_nodes):
                        pipeline_context = self.main_graph.nodes[node]
                        pipeline_active = pipeline_context.get('active', False)
                        if node in enabled_disabled_map:
                            if enabled_disabled_map[node] == True:
                                pipeline_active = True
                            else:
                                self.logger.info(f"Skipping execution of the pipeline {node}")
                                pipeline_active = False
                        elif allow_session_overrides:
                            self.logger.info(f"Skipping execution of the pipeline {node} since it was not passed to enabled_disabled_map while allow_session_overrides is true")
                            pipeline_active = False
                        else:
                            pass # YAML DEFINED
                        
                        future = executor.submit(
                            self._execute_logical_pipeline_with_logs,
                            pipeline=node,
                            context=pipeline_context,
                            active=pipeline_active,
                            options=options,
                            stage_activtion_map=enabled_disabled_map.get(node, {})
                        )
                        futures[future] = node
                for future in as_completed(futures):
                    if future is not None:
                        future.result()
        return {"session_metrics": self.session_metrics,
                "traceback_map": self.traceback_map} 

    def _execute_logical_pipeline_with_logs(self,
                                  pipeline: str,
                                  context: Optional[Dict[str,Any]]=None,
                                  active: bool=True,
                                  options: Optional[Dict[str,Any]]=None,
                                  stage_activtion_map: Optional[Dict[str,Any]]=None):
        context = context or {}
        try:
            self._execute_logical_pipeline(pipeline=pipeline,
                                   context=context,
                                   active=active,
                                   options=options,
                                   stage_activtion_map=stage_activtion_map)
        except Exception as error:
            trace = traceback.format_exc() 
            self.traceback_map['pipeline'][pipeline] = {"error": str(error),
                                            "traceback": trace}
            self.logger.error(f"Completed node with error: {pipeline}; [NODE][ERROR][NODE={pipeline}]: {error}")
        else:
            self.logger.info(f"Completed node with success: {pipeline}")
    
    @capture_log
    def _execute_logical_pipeline(self, 
                          pipeline: str,
                          context: Optional[Dict[str,Any]]=None,
                          active: bool=True,
                          options: Optional[Dict[str,Any]]=None,
                          stage_activtion_map: Optional[Dict[str,Any]]=None):
        self.logger.info(f"Starting node: {pipeline}")
        context = context or {}
        pipeline_definition = context.get('definition', {})
        stages = pipeline_definition['stages']
        encoding = pipeline_definition.get('encoding', None)
        if isinstance(encoding, str) and encoding.lower() == 'base64' and isinstance(stages, str):
            stages = base64.b64decode(stages).decode("utf-8")
            stages = json.loads(stages)
        self._build_pipeline_dag(name=pipeline,
                                 pipeline_stages=stages)
        if not active:
            self.logger.info(f"Skipping execution of the pipeline: {pipeline}")
            return {"operation": "execute_pipeline", 
                    "metrics": {}}
        curr_level_stage_success_map = {}
        for level in nx.topological_generations(self.pipeline_graphs[pipeline]):
            with ThreadPoolExecutor(max_workers=self.num_concurrent_stages) as executor:
                futures = {}
                for stage in level:
                    stage_definition = self.pipeline_graphs[pipeline].nodes[stage]
                    stage_active = stage_definition.get('active', True)
                    stage_depends_on = stage_definition.get('depends_on', [])
                    for dependency in stage_depends_on:
                        if not curr_level_stage_success_map[dependency]:
                            raise Exception(f"Dependency {dependency} Failed") 
                    if isinstance(stage_activtion_map, dict):
                        if stage in stage_activtion_map and stage_activtion_map[stage] == False:
                            self.logger.info(f"Skipping execution of the stage {stage}")
                            stage_active = False
                        else:
                            pass # YAML DEFINED
                    else:
                        pass # YAML DEFINED
                    self.logger.info(f"Started execution of stage '{stage}' in pipeline '{pipeline}'")
                    future = executor.submit(self._execute_logical_stage, 
                                             stage = stage, 
                                             definition = stage_definition, 
                                             active = stage_active)
                    futures[future] = stage
                for future in as_completed(futures):
                    if future is not None:
                        stage = futures[future]
                        curr_level_stage_success_map[stage] = future.result()
                        self.logger.info(f"Completed execution of stage '{stage}' in pipeline '{pipeline}'")

        return {"operation": "execute_pipeline", 
                "metrics": {}}

    @capture_log
    def _execute_logical_stage(self,
                       stage,
                       definition: Optional[Dict[str,Any]]=None,
                       active: bool=True)->bool:
        try:
            definition = definition or {}
            parameters = definition.get('parameters', {})
            parameters, sensitivity_labels = self._resolve_parameters(parameters=parameters)
            self.logs['stages'][stage] = {'parameters': parameters, 'sensitivity_labels': sensitivity_labels}
            item = definition.get('item')
            timeout_seconds = definition.get('timeout_seconds', 5)
            poll_interval_seconds = definition.get('poll_interval_seconds', 5)
            max_num_polls = definition.get('max_num_polls', 1000)
            configs = item.get('configs', {}) or {}
            workspace_id = configs.get('workspace_id', self.default_workspace_id)
            workspace_id = self._get_reference_value(map=self.resolved_references,
                                                    key=workspace_id,
                                                    default=workspace_id,
                                                    case_sensitive=False)  # self.resolved_references.get(workspace_id, workspace_id)
            if not active:
                self.logger.info(f"Execution of stage {stage} skipped since it's inactive")
                return True
            if item is None or (isinstance(item, dict) and 'name' not in item and 'type' not in item):
                raise ValueError(f'Invalid item: {item} in the pipeline; execution of stage {stage} skipped')
            resolved_configs = self._resolve_stage_configs(configs=configs)
            if not self.debug:
                execution_engine = self._get_execution_engine(engine_class=self.engine_class,
                                                            engine_context=self.engine_context)
                response_details = execution_engine.run_job(workspace_id = workspace_id,
                                                item_id = item.get('id', None),
                                                item_name = item['name'],
                                                item_type = item['type'],
                                                parameters=parameters,
                                                configs=resolved_configs,
                                                poll=True,
                                                timeout_seconds=timeout_seconds,
                                                poll_interval_seconds=poll_interval_seconds,
                                                max_num_polls=max_num_polls)
                status = response_details['status']
                fatal_error = response_details['__fatal_error']
                if status and status == 'failed':
                    raise Exception(f'[STAGE={stage}] Failed; Error: {fatal_error}')
                elif status and status == 'cancelled':
                    raise Exception(f'[STAGE={stage}] Cancelled; Error: {fatal_error}')
            else:
                non_sensitive_parameters = {}
                for name, sensitivity_label in sensitivity_labels.items():
                    if isinstance(sensitivity_label, str) and sensitivity_label.lower() in ['sensitive']:
                        pass
                    else:
                        non_sensitive_parameters[name] = parameters[name]
                self.logger.info(non_sensitive_parameters)
        except Exception as error:
            self.logger.exception(error)
            trace = traceback.format_exc() 
            self.traceback_map['stage'][stage] = {"error": str(error),
                                                  "traceback": trace} 
            return False
        return True
    
    def _resolve_stage_configs(self,
                               configs: Dict[Any,Any]):
        resolved_configs = {}
        for name, value in configs.items():
            resolved_configs[name] = self._get_reference_value(map=self.resolved_references,
                                                               key=value,
                                                               default=value,
                                                               case_sensitive=False) # self.resolved_references.get(value, value)
        return resolved_configs

    def _cast_value(self,
                    parameter,
                    value,
                    datatype: str):
        if value is None:
            pass
        elif datatype in self.primitive_datatypes:
            if datatype.lower() in ['bool', 'boolean']:
                value = bool(value)
            elif datatype.lower() in ['int', 'integer','short', 'long']:
                value = int(value)
            elif datatype.lower() in ['float', 'decimal', 'double']:
                value = float(value)
            elif (isinstance(value, dict) or isinstance(value, list)) and datatype.lower() in ['string', 'str']:
                value = json.dumps(value)
            elif not (isinstance(value, dict) or isinstance(value, list)) and datatype.lower() in ['string', 'str']:
                value = str(value).replace('"', "'")
            else:
                raise ValueError(f'Invalid data type: {datatype}')
        else:
            if datatype.lower() in ['object', 'dict', 'json', 'list']:
                if not isinstance(value, str):
                    value = json.dumps(value).replace('"', "'")
                elif value is not None:
                    if not self.debug:
                        raise ValueError(f'[Parameter={parameter}] Invalid parameter value for complex type: {type(value)}')
                    else:
                        raise ValueError(f'[Parameter={parameter}] Invalid parameter value: {value}')
            else:
                raise ValueError(f'[Parameter={parameter}] Invalid data type: {datatype}')
        execution_engine = self._get_execution_engine(engine_class=self.engine_class,
                                                      engine_context=self.engine_context)
        datatype = execution_engine.return_valid_datatype(datatype=datatype)
        return value, datatype                          

    def _resolve_parameters(self,
                            parameters: Dict[str, Any]):
        resolved_parameters = {}
        sensitivity_labels = {}
        for parameter, value in parameters.items():
            if '@' in parameter:
                name, datatype = parameter.split('@')
                value = self._get_reference_value(map=self.resolved_references,
                                                  key=value,
                                                  default=value,
                                                  case_sensitive=False) # self.resolved_references.get(value, value)
                value, datatype = self._cast_value(parameter=parameter,
                                                   value=value,
                                                   datatype=datatype)
                resolved_parameters[name]={'value': value,
                                           'type': datatype}
                sensitivity_labels[name]={'sensitivity_label', None}
            elif isinstance(value, dict):
                name = parameter
                value = value['value']
                datatype = value['datatype']
                sensitivity_label = value.get('sensitivity_label', None)
                resolved_parameters[name]={'value': value,
                                           'type': datatype}
                sensitivity_labels[name]={'sensitivity_label', sensitivity_label}
            else:
                raise TypeError(f'Invalid parameter {parameter} or value type: {type(value)}')
        return resolved_parameters, sensitivity_labels
            

    def _resolve_dollar_reference(self,
                                  sql: str, 
                                  match_substring: str, 
                                  replacement: str) -> str:
        pattern = r'\$([a-zA-Z_]\w*)'
        def replacer(match: re.Match) -> str:
            var_name = match.group(1)
            if var_name == match_substring:
                return replacement
            else:
                return match.group(0)  # keep original ($variable)
        return re.sub(pattern, replacer, sql)
    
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
    
    def _get_with_fallback(self, key, data, pipeline_fallback_params, defaults, default=None):
        return data.get(key) or pipeline_fallback_params.get(key) or defaults.get(key, default)

    def _resolve_references(self, 
                            text: str, 
                            params: Optional[Dict[str,str]]=None) -> str:
        text = re.sub(r"\{\{(.*?)\}\}", lambda m: m.group(1).strip(), text)
        if isinstance(params, dict):
            for key, value in params.items():
                text = text.replace(f"{{{key}}}", value)
        return text

    def _log(self, message: str):
        with self.lock:
            self.logger.info(message)