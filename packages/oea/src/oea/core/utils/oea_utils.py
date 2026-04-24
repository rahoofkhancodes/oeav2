from typing import Any, Dict, Optional, List
import ast
import json
import re
import subprocess
import sys

class OEAUtils:
    @staticmethod
    def install_package(package_name: str, 
                        version: Optional[str]=None, 
                        extras: Optional[List[str]]=None, 
                        upgrade: bool=False):
        """
        Dynamically install a pip package.

        Args:
            package_name (str): Name of the package (e.g., "pandas")
            version (str, optional): Version string (e.g., "1.5.0")
            extras (list[str], optional): Extras list (e.g., ["spark", "sql"])
            upgrade (bool, optional): Whether to force upgrade to the latest version.
        """
        pkg = package_name
        if version:
            pkg = f"{pkg}=={version}"
        if extras:
            pkg = f"{pkg}[{','.join(extras)}]"
        
        cmd = [sys.executable, "-m", "pip", "install", pkg]
        if upgrade and not version:
            # If user didn’t specify version, allow `--upgrade`
            cmd.append("--upgrade")
        
        print(f"Running command: {' '.join(cmd)}")
        subprocess.check_call(cmd)

    @staticmethod
    def check_max_depth(s: str, max_depth: int) -> bool:
        depth = 0
        for ch in s:
            if ch in '{[':
                depth += 1
                if depth > max_depth:
                    return False
            elif ch in '}]':
                depth -= 1
        return True

    @staticmethod
    def convert_to_python_object(s: str, max_length: int = 5000, max_depth: int = 50) -> Any:
        if not isinstance(s, str):
            return s

        s = s.strip()

        if "<<DOUBLE_QUOTE>>" in s:
            # NOTE: Dangerous zone
            if len(s) > max_length:
                raise ValueError("Input too large")
            if not OEAUtils.check_max_depth(s, max_depth):
                raise ValueError("Input too deeply nested")

            s = s.replace("<<DOUBLE_QUOTE>>", '"')
            s = re.sub(r'\btrue\b', 'True', s)
            s = re.sub(r'\bfalse\b', 'False', s)
            s = re.sub(r'\bnull\b', 'None', s)

            try:
                data = ast.literal_eval(s)
            except (ValueError, RecursionError, MemoryError, SyntaxError) as e:
                raise ValueError(f"Invalid or dangerous input: {e}")

            return json.loads(json.dumps(data))

        if (s.startswith('{') and s.endswith('}')) or (s.startswith('[') and s.endswith(']')):
            return json.loads(s.replace("'", '"'))

        return s

    @staticmethod
    def construct_oea_configs(configs: Dict[str, Any],
                              workspace_id: str,
                              system_lakehouse_id: str,
                              source_lakehouse_id: str,
                              destination_lakehouse_id: str,
                              checkpoints_lakehouse_id: str,
                              key_vault: Optional[str],
                              platform_name: Optional[str]='fabric',
                              catalog_type: Optional[str]='onelake',
                              storage_protocol: str='abfss',
                              prefer_platform_utils: bool = True) -> Dict[str, Any]:
        configs['platform'] = platform_name
        configs['catalog']['type'] = catalog_type
        if isinstance(platform_name, str) and platform_name.lower() == 'fabric':
            from oea.azure.platform.fabric.utilities.notebook_utils import FabricPlatformUtils
            platform_utils = FabricPlatformUtils()
        elif isinstance(platform_name, str) and platform_name.lower() == 'synapse':
            from oea.azure.platform.synapse.utilities.notebook_utils import SynapsePlatformUtils
            platform_utils = SynapsePlatformUtils()
        else:
            platform_utils = None
            
        configs['key_vault']['init_config']['config'] = {'key_vault': key_vault} 
        configs['key_vault']['init_config']['platform_utils'] = platform_utils
        configs['key_vault']['init_config']['prefer_platform_utils'] = prefer_platform_utils
        
        configs['storage']['init_config']['config'] = {}
        configs['storage']['init_config']['platform_utils'] = platform_utils
        configs['storage']['init_config']['prefer_platform_utils'] = prefer_platform_utils
        configs['storage']['init_config']['protocol'] = storage_protocol

        for config_type in ['default', 'checkpoints', 'system', 'source', 'destination']:
            configs['storage']['url_config'][config_type]['root_level'] = workspace_id
            if config_type in ['default', 'source']:
                configs['storage']['url_config'][config_type]['sub_level'] = source_lakehouse_id
            elif config_type == 'system':
                configs['storage']['url_config'][config_type]['sub_level'] = system_lakehouse_id
            elif config_type == 'checkpoints':
                configs['storage']['url_config'][config_type]['sub_level'] = checkpoints_lakehouse_id
            elif config_type == 'destination':
                configs['storage']['url_config'][config_type]['sub_level'] = destination_lakehouse_id

        return configs

    @staticmethod
    def generate_starter_oea_configs() -> Dict[str, Any]:
        """
        Generates a starter OEA configuration template with null placeholders.
        """
        return {
            'cloud_provider': 'azure',
            'platform': None,
            'compute': {
                'type': 'spark',
                'init_config': {
                    'config': {
                        'spark_conf': {
                            'spark.databricks.delta.schema.autoMerge.enabled': 'true'
                        }
                    }
                }
            },
            'key_vault': {
                'type': 'az_key_vault',
                'init_config': {
                    'config': {}
                }
            },
            'storage': {
                'init_config': {
                    'config': {},
                    'protocol': 'abfss'
                },
                'url_config': {
                    'default': {
                        'root_level': None,
                        'sub_level': None   
                    },
                    'system': {
                        'root_level': None,
                        'sub_level': None
                    },
                    'checkpoints': {
                        'root_level': None,
                        'sub_level': None
                    },
                    'source': {
                        'root_level': None,
                        'sub_level': None
                    },
                    'destination': {
                        'root_level': None,
                        'sub_level': None
                    }
                }
                
            },
            'catalog': {
                'type': 'onelake',
                'init_config': {
                    'config': {
                        'enable_schema': None
                    }
                }
            },
            'lakehouses': {}
        }
