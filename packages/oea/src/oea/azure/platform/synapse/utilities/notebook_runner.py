import requests
import time
from requests.exceptions import RequestException
from typing import Dict, Any, Optional, List, Tuple, Callable, Literal, get_args, Union
try:
    from notebookutils import mssparkutils
except Exception as error:
    raise error

class SynapseNotebookRunner:
    DEFAULT_TIMEOUT_SECONDS = 240
    def __init__(self, 
                 platform_utils: Any,
                 logger,
                 access_token: Optional[str]=None, 
                 tenant_id: Optional[str]=None,
                 client_id: Optional[str]=None,
                 client_secret: Optional[str]=None,
                 refresh_interval_seconds: int=900):
        self.platform_utils = platform_utils
        self.refresh_interval_seconds = refresh_interval_seconds
        self.logger = logger
        self.start_time = time.time()
        self.tenant_id = tenant_id
        self.client_id = client_id
        self.client_secret = client_secret
        self.session = requests.Session()
        self.access_token = access_token
        self.workspace_items_map = {}
    
    def return_valid_datatype(self,
                               datatype:str):
        datatype = datatype.lower()
        if datatype in ['bool', 'boolean']:
            datatype = 'bool'
        elif datatype in ['int', 'short', 'long']:
            datatype = 'int'
        elif datatype in ['float', 'decimal', 'double']:
            datatype = 'float'
        elif datatype in ['str', 'string']:
            datatype = 'string'
        elif datatype in ['object', 'dict', 'json', 'list']:
            datatype = 'string'
        else:
            raise ValueError(f'Invalid data type: {datatype}')
        return datatype
    
    def run_notebook(self, 
                     notebook_path: Optional[str],
                     parameters: Optional[Dict[str,Any]]=None, 
                     timeout_seconds: int=1800):
        status = None
        response_details = {'status': None,
                            '__fatal_error': None}
        parameters = {name: value['value'] for name, value in parameters.items()}
        try:
            mssparkutils.notebook.run(path=notebook_path, 
                                    timeout_seconds=timeout_seconds, 
                                    arguments=parameters)
        except Exception as error:
            response_details = {'status': 'failed',
                                '__fatal_error': error}
        else:
            response_details = {'status': 'succeeded',
                                '__fatal_error': None}

        return response_details 

    
    def run_job(self,
                item_id: Optional[str],
                item_name: Optional[str],
                item_type: str,
                workspace_id: str,
                parameters: Optional[Dict[str,Any]]=None, 
                configs: Optional[Dict[str,Any]]=None,
                poll: bool=False, 
                poll_interval_seconds: int=5,
                max_num_polls: int=1000,
                timeout_seconds: int=1800):
        item_type = item_type.upper()
        status = None
        if item_type == 'NOTEBOOK':
            if item_id and item_name:
                raise ValueError('Args item_id and item_name cannot be non-null at the same time')
            response_details = self.run_notebook(notebook_path=item_id or item_name,
                                                           parameters=parameters,
                                                           timeout_seconds=timeout_seconds)
            
        elif item_type == 'PIPELINE':
            raise ValueError(f"Item Type {item_type} not supported in Synapse")
        else:
            raise ValueError(f"Invalid Item Type Passed {item_type}")
        return response_details