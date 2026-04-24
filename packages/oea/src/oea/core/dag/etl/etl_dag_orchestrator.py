from typing import Dict, Any, Optional, List, Tuple, Callable, Literal

from oea.core.dag.etl.etl_dag_builder import ETLDAGBuilder
from oea.core.dag.etl.etl_dag_executor import ETLDAGExecutor

import os
from pathlib import Path

class ETLDAGOrchestrator:
    def __init__(self, 
                 yaml_path: str, 
                 oea_engine: Any, 
                 logger: Any,
                 max_workers: int = 4,
                 notebook_default: Optional[Dict[str,Any]] = None, # Planned for deprecation
                 standard: Optional[str]=None,
                 schemas: Optional[Dict[str,Any]] = None
                 ):
        self.yaml_path = yaml_path
        self.oea_engine = oea_engine
        self.logger = logger
        self.max_workers = max_workers
        self.standard = standard
        self.schemas = schemas
        self.results = {}
        self.logger.info("[ALERT] Object argument 'notebook_default' is no longer used and will be removed from initialization in the future iterations")

    def run(self, 
            dag_identifier: str,
            dag_type: Literal['map', 'model', 'transfer'],
            nodes: Optional[List[str]]=None,
            skip_nodes: Optional[List[str]]=None,
            conflict_resolution_mode: str='warn',
            session_override_config: Optional[Dict[str,Any]]=None,
            options: Optional[Dict[str,Any]]=None,
            substitution_map: Optional[Dict[str,Any]]=None,
            allow_session_overrides: bool = False,
            plugin_init_context: Any=None,
            debug: bool = False):
        substitution_map = substitution_map or {}
        config = self.oea_engine.platform_utils.fs_read(self.oea_engine.to_url(self.yaml_path,
                                                                               url_type = 'system', 
                                                                               external=True,
                                                                               lakehouse=None))
        # FIXME: 2026-02-09: Not stable: The code only picks up the immediate parent directory. Extension to take root till lakehouse container is pending
        root_path = Path(self.yaml_path)
        definitions_root_dir = (
            root_path.name if root_path.is_dir()
            else root_path.parent.name
        )
        builder = ETLDAGBuilder(config=config, 
                                oea_engine=self.oea_engine, 
                                logger=self.logger,
                                dag_identifier=dag_identifier,
                                dag_type=dag_type,
                                definitions_root_dir=definitions_root_dir,
                                debug=debug)
        dag_config = builder.build()
        executor = ETLDAGExecutor(graph = dag_config['graph'], 
                                  oea_engine = dag_config['oea_engine'], 
                                  logger=self.logger,
                                  dag_type = dag_type,
                                  max_workers = self.max_workers,
                                  substitution_map=substitution_map,
                                  schemas = self.schemas,
                                  yaml_global = dag_config['yaml_global'],
                                  yaml_dataflow_path_config = dag_config['yaml_dataflow_path_config'],
                                  resolved_references = dag_config['resolved_references'],
                                  standard=self.standard,
                                  nodes=nodes,
                                  skip_nodes=skip_nodes,
                                  conflict_resolution_mode=conflict_resolution_mode,
                                  session_override_config=session_override_config,
                                  allow_session_overrides=allow_session_overrides,
                                  plugin_init_context=plugin_init_context,
                                  debug = debug)
        
        try:
            self.results = executor.execute(options=options)            
        except Exception as error:
            self.logger.error(error)
        return builder, executor