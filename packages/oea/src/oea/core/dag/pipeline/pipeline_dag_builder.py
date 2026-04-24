import re
from typing import Dict, Any, Optional, List, Tuple, Callable
import networkx as nx
import base64
import json
import copy

class PipelineDAGBuilder:
    def __init__(self, 
                 config: Dict[str, Any], 
                 oea_engine, 
                 logger,
                 debug: bool = False):
        self.oea_engine = oea_engine
        self.graph = nx.DiGraph()
        self.config = config
        self.debug = debug
        self.logger = logger

    def decode_base64_json(self,
                           encoded_str: str, 
                           field_name: str) -> dict:
        try:
            decoded = base64.b64decode(encoded_str.strip()).decode("utf-8")
            return json.loads(decoded)
        except (base64.binascii.Error, UnicodeDecodeError, json.JSONDecodeError) as e:
            self.logger.error(f"Failed to decode base64 JSON for '{field_name}': {e}")
            return {}

    def _assign_null(self,
                     nested_obj: Dict[Any, Any]):
        if isinstance(nested_obj, dict):
            null_obj = {}
            for key, value in nested_obj.items():
                if isinstance(value, (dict, list)):
                    null_obj[key] = self._assign_null(value)
                else:
                    null_obj[key] = None
            return null_obj
                
        elif isinstance(nested_obj, list):
            null_obj = []
            for value in nested_obj:
                if isinstance(value, (dict, list)):
                    null_obj.append(self._assign_null(value))
                else:
                    null_obj.append(None)
            return null_obj 
        else:
            return None
    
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

    def _build_references_dict(self,
                               allow_external_reference: bool=True,
                               unresolved_references: Optional[Any]=None,
                               definition_dict: Optional[Dict[str,Any]]=None):
        unresolved_references = self._normalize_items(unresolved_references, key_field="name")
        definition_dict = definition_dict or {}
        resolved_references = {}

        for node_name, node_specification in unresolved_references.items():
            if not isinstance(node_specification, dict):
                self.logger.info(f"No valid specifications found for the node {node_name}: {node_specification}")
                continue

            primary_file_references = {}
            secondary_file_references = {}

            if 'values' in node_specification:
                primary_file_references = node_specification['values']

            if 'relative_path' in node_specification and allow_external_reference:
                secondary_file_url = self.oea_engine.to_url(
                    path=f"{definition_dict['root']}/{node_specification['relative_path']}",
                    url_type='system',
                    lakehouse={
                        'name': node_specification.get('definition_lakehouse_name') or definition_dict.get('lakehouse_name')
                    },
                    external=True
                )
                secondary_file_references = self.oea_engine.platform_utils.fs_read(secondary_file_url, format="yaml")

            try:
                for key, value in (primary_file_references or {}).items():
                    resolved_references[f"${node_name}.values.{key}"] = value
                    resolved_references[f"${node_name.lower()}.values.{key.lower()}"] = value
                for key, value in (secondary_file_references or {}).items():
                    resolved_references[f"${node_name}.file.{key}"] = value
                    resolved_references[f"${node_name.lower()}.file.{key.lower()}"] = value
            except Exception as error:
                self.logger.info(f'[WARNING]: {error}')

        return resolved_references

    def _get_pipeline_definition(self,
                                 pipeline_specification: Optional[Dict[str,Any]]=None,
                                 yaml_configs: Optional[Dict[str,Any]]=None,
                                 allow_external_reference:bool=True):
        yaml_configs = yaml_configs or {}
        pipeline_specification = pipeline_specification or {}
        pipeline_definition = pipeline_specification.get('definition')
        if 'definition_relative_path' in pipeline_specification and allow_external_reference:
            definition_url = self.oea_engine.to_url(path=f"{yaml_configs['definition']['root']}/{pipeline_specification['definition_relative_path']}",
                                                    url_type = 'system',
                                                    lakehouse={
                                                                'name': yaml_configs['definition'].get('lakehouse_name')
                                                            },
                                                    external=True)
            pipeline_definition = pipeline_definition or self.oea_engine.platform_utils.fs_read(definition_url, format="yaml")
        pipeline_definition = pipeline_definition or {}
        return pipeline_definition

    def _modify_master_template(self, 
                                template: Dict[Any,Any],
                                pipeline_name: str,
                                pipeline_definition: Dict[Any,Any]):
        if isinstance(template['pipelines'], dict):
            template['pipelines'][pipeline_name]['definition'] = self._assign_null(nested_obj=pipeline_definition)
        elif isinstance(template['pipelines'], list):
            for index, pipeline in enumerate(template['pipelines']):
                if 'name' in pipeline and pipeline['name'] == pipeline_name:
                    template['pipelines'][index]['definition'] = self._assign_null(nested_obj=pipeline_definition)
        return template

    def build(self,
              options: Optional[Dict[str, Any]]=None) -> Tuple[nx.DiGraph, Dict[str, Any], Dict[str, Any]]:
        options = options or {}
        allow_external_reference = options.get('allow_external_reference', True)
        master_dict = self.config
        yaml_configs = master_dict.get('configs', {})
        yaml_pipelines = self._normalize_items(master_dict.get('pipelines'), key_field="name")
        yaml_references = self._normalize_items(master_dict.get('references'), key_field="name")
        master_template = copy.deepcopy(self.config)

        encoding = master_dict.get('encoding', None)
        if isinstance(encoding, str) and encoding.lower() == 'base64':
            if isinstance(yaml_pipelines, str):
                yaml_pipelines = self.decode_base64_json(yaml_pipelines, "pipelines")
            if isinstance(yaml_references, str):
                yaml_references = self.decode_base64_json(yaml_references, "references")

        yaml_pipelines = yaml_pipelines or {}
        yaml_references = yaml_references or {}

        for node_name, node_specification in yaml_pipelines.items():
            if not isinstance(node_specification, dict):
                self.logger.info(f"No valid specifications found for the node {node_name}: {node_specification}")
                continue

            node_definition = self._get_pipeline_definition(pipeline_specification=node_specification,
                                                            yaml_configs=yaml_configs,
                                                            allow_external_reference=options.get('allow_external_reference', True))

            # TODO 2025-10-16: Deprecate depends_on in definition; in case of duplicates, currently, node_definition deps take priority
            definition_dependencies = node_specification.get("depends_on")
            specification_dependencies = node_definition.get("depends_on")
            dependencies = definition_dependencies if definition_dependencies is not None else specification_dependencies
            dependencies = dependencies or []
            node_specification['definition'] = node_definition
            node_specification.pop('definition_relative_path', None)
            self.graph.add_node(node_name, **node_specification)
            for dependency in dependencies:
                self.graph.add_edge(dependency, node_name)

            master_template = self._modify_master_template(template=master_template,
                                                           pipeline_name=node_name,
                                                           pipeline_definition=node_definition)
        if 'references' in master_template:
            master_template['references'] = self._assign_null(master_template['references'])
        resolved_references = self._build_references_dict(
            allow_external_reference=allow_external_reference,
            unresolved_references=yaml_references,
            definition_dict=yaml_configs.get('definition', {})
        )

        return self.graph, yaml_configs, resolved_references, master_template
