import re
from typing import Dict, Any, Optional, List, Tuple, Union
import networkx as nx
from oea.core.oea_core import OEACoreEngine
from py4j.protocol import Py4JJavaError

class ETLDAGBuilder:
    def __init__(self, 
                 config: Dict[str, Any],
                 dag_identifier: str, 
                 dag_type: str,
                 oea_engine, 
                 logger,
                 definitions_root_dir: str,
                 debug: bool = False):
        self.oea_engine = oea_engine
        self.graph = nx.DiGraph()
        self.config = config
        self.dag_identifier = dag_identifier
        self.dag_type = dag_type
        self.definitions_root_dir = definitions_root_dir
        self.debug = debug
        self.logger = logger

    def _get_dag_oea_engine(self,
                            cloud_config: Dict[str, Any]):
        default_config = {'catalog.type': self.oea_engine.configs['catalog']['type'],
                          'catalog.config': self.oea_engine.configs['catalog']['init_config']['config'],
                          'platform': self.oea_engine.configs['platform'],
                          'provider': self.oea_engine.configs['cloud_provider'],
                          'key_vault.type': self.oea_engine.configs['key_vault']['type'],
                          'key_vault.config': self.oea_engine.configs['key_vault']['init_config']['config']}
        oea_engine = OEACoreEngine(configs=self.oea_engine.configs,
                           kernel='spark')        
        oea_engine.configs['catalog']['type'] = cloud_config.get('catalog', {}).get('type', default_config['catalog.type'])
        oea_engine.configs['catalog']['init_config']['config'] = cloud_config.get('catalog', {}).get('config', default_config['catalog.config'])
        oea_engine.configs['key_vault']['type'] = cloud_config.get('key_vault', {}).get('type', default_config['key_vault.type'])
        oea_engine.configs['key_vault']['init_config']['config'] = cloud_config.get('key_vault', {}).get('config', default_config['key_vault.config'])
        oea_engine.configs['cloud_provider'] = cloud_config.get('provider', default_config['provider'])
        oea_engine.configs['platform'] = cloud_config.get('platform', default_config['platform'])
        return oea_engine

    def _normalize_nodes(self, nodes: Any) -> Dict[str, Dict[str, Any]]:
        """
        Support both dict-based and list-based nodes.
        """
        if isinstance(nodes, dict):
            return nodes
        elif isinstance(nodes, list):
            return {node['name']: {k: v for k, v in node.items() if k != 'name'} for node in nodes}
        return {}

    def _normalize_items(self, items: Any, key_field: str = "name") -> Dict[str, Any]:
        """Normalize dict or list into dictionary keyed by key_field."""
        if items is None:
            return {}
        if isinstance(items, dict):
            return items
        if isinstance(items, list):
            result = {}
            for entry in items:
                if isinstance(entry, dict):
                    key = entry.get(key_field)
                    if key:
                        result[key] = {k: v for k, v in entry.items() if k != key_field}
            return result
        return {}
    
    def _resolve_definitions_root_and_lakehouse(self,
                                           global_dict: Optional[Dict[str, Any]]):
        if not isinstance(global_dict, dict) or 'definition' not in global_dict:
            return {'root': self.definitions_root_dir,
                    'lakehouse': None}  # This will default to system lakehouse
        else:
            definitions_root_config = global_dict['definition'] if isinstance(global_dict, dict) else {}
            return {'root': definitions_root_config.get('root', self.definitions_root_dir),
                    'lakehouse': definitions_root_config.get('lakehouse_name')}
    
    def _get_entity_definition(self,
                               yaml_global,
                               entity_name,
                               entity_specification: Any):
        try:
            entity_definition = entity_specification.get('definition')
            definitions_dict = self._resolve_definitions_root_and_lakehouse(global_dict=yaml_global)
            definitions_root = definitions_dict['root']
            definitions_lakehouse = definitions_dict['lakehouse']
            if 'definition_relative_path' in entity_specification:
                definition_url = self.oea_engine.to_url(path=f"{definitions_root}/{entity_specification['definition_relative_path']}",
                                                        url_type = 'system',
                                                        lakehouse={'name': definitions_lakehouse} if isinstance(definitions_lakehouse, str) else None,
                                                        external=True)
            else:
                definition_url = None
            entity_definition = entity_definition or self.oea_engine.platform_utils.fs_read(definition_url, format="yaml")
            return entity_definition or {}
        except Py4JJavaError as error:
            if "FileNotFoundException" in str(error):
                self.logger.error(f"[NODE={entity_name}]: File not found - {definition_url}")
            else:
                self.logger.exception(f"[NODE={entity_name}]: {error}")
            return {}
        except Exception as error:
            self.logger.exception(f"[NODE={entity_name}]: {error}")
            return {}
    
    def _add_explicit_deps_to_graph(self,
                                    node_name: str,
                                    explicit_deps: Union[Dict[str,List[str]],List[str]]):        
        if 'transformed_tables' in explicit_deps:
            # TODO: 2026-02-26: Safely deprecate
            #                   For now, this takes prioritiy over 'nodes' key
            for dep in explicit_deps.get('transformed_tables', []):
                self.graph.add_edge(dep, node_name)
        elif 'nodes' in explicit_deps:
           for dep in explicit_deps.get('nodes', []):
                self.graph.add_edge(dep, node_name)
        return 
    
    def _add_sql_inline_deps_to_graph(self,
                                      node_name: str,
                                      sql_steps: Optional[Any]):
        if not sql_steps:
            return 
        for step in sql_steps.values():
            query = step.get("statement")
            if query:
                referenced = re.findall(r"\{\{(.*?)\}\}", query)
                for ref in referenced:
                    self.graph.add_edge(ref.strip(), node_name)
        return 
    
    def _build_references_dict(self,
                               definitions_root_config: Dict[str,Any],
                               allow_external_reference: bool=True,
                               unresolved_references: Optional[Any]=None):
        unresolved_references = unresolved_references or {}
        resolved_references = {}

        for node_name, node_specification in unresolved_references.items():
            if not isinstance(node_specification, dict):
                self.logger.info(f"No valid specifications found for the node {node_name}: {node_specification}")
                continue

            primary_file_references = node_specification.get('values', {})
            secondary_file_references = {}

            if 'relative_path' in node_specification and allow_external_reference:
                secondary_file_url = self.oea_engine.to_url(
                    path=f"{definitions_root_config['root']}/{node_specification['relative_path']}",
                    url_type='system',
                    lakehouse={'name': definitions_root_config['lakehouse']} if isinstance(definitions_root_config['lakehouse'], str) else None,
                    external=True
                )
                secondary_file_references = self.oea_engine.platform_utils.fs_read(secondary_file_url, format="yaml") or {}

            try:
                for key, value in primary_file_references.items():
                    resolved_references[f"${node_name}.values.{key}"] = value
                for key, value in secondary_file_references.items():
                    resolved_references[f"${node_name}.file.{key}"] = value
                    resolved_references[f"${node_name}.relative_path.{key}"] = value
            except Exception as error:
                self.logger.info(f'[WARNING]: {error}')

        return resolved_references

    def build(self) -> Dict[str, Any]:
        master_dict = self.config
        yaml_config = master_dict.get('config', {})
        yaml_global = yaml_config.get('global', {})
        yaml_dataflow_path_config = self._normalize_items(yaml_config.get('dataflow_path_config'), key_field="name")
        yaml_references = self._normalize_items(master_dict.get('references'), key_field="name")
        
        resolved_references = self._build_references_dict(
            allow_external_reference=True,
            unresolved_references=yaml_references,
            definitions_root_config=self._resolve_definitions_root_and_lakehouse(global_dict=yaml_global)
        )

        dag_section = self.config.get('dag', {}).get(self.dag_identifier, {})
        dag_oea_engine = self._get_dag_oea_engine(cloud_config=dag_section.get('cloud', {}))
        raw_nodes = dag_section.get('nodes', {})
        nodes = self._normalize_nodes(raw_nodes)

        for node_name, node_specification in nodes.items():
            if not isinstance(node_specification, dict):
                self.logger.info(f"No valid specifications found for the node {node_name}: {node_specification}")
                continue
            node_type = node_specification.get('node_type', self.dag_type)
            node_definition = self._get_entity_definition(entity_name=node_name,
                                                          entity_specification=node_specification,
                                                          yaml_global=yaml_global)

            node_definition = node_definition or {}
            node_specification['definition'] = node_definition
            node_specification.pop('definition_relative_path', None)
            self.graph.add_node(node_name, **node_specification)
            # TODO 2025-10-16: Deprecate depends_on in definition; in case of duplicates, currently, node_definition deps take priority
            explicit_deps = {
                **node_specification.get("depends_on", {}),
                **node_definition.get("depends_on", {})
                }
            self._add_explicit_deps_to_graph(node_name=node_name,
                                             explicit_deps=explicit_deps)
            if node_type in {'model', 'transform_sql'}: 
                sql_steps = node_specification.get("sql", {})
                self._add_sql_inline_deps_to_graph(node_name=node_name,
                                                sql_steps=sql_steps)
        return {'oea_engine': dag_oea_engine,
                'graph': self.graph,
                'yaml_global': yaml_global,
                'yaml_dataflow_path_config': yaml_dataflow_path_config,
                'resolved_references': resolved_references}
