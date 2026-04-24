import requests
import time
from datetime import datetime, timezone
from requests.exceptions import RequestException
from typing import Dict, Any, Optional, List, Tuple, Callable, Literal, get_args, Union
from azure.identity import ClientSecretCredential
import uuid
import base64
import json

class FabricRESTClient:
    AUDIENCE = 'https://api.fabric.microsoft.com/'
    BASE_URL = "https://api.fabric.microsoft.com/v1"
    BASE_SCOPE = "https://api.fabric.microsoft.com/.default"
    DEFAULT_TIMEOUT_SECONDS = 240
    DEFAULT_MIN_NUM_POLLS = 500
    DEFAULT_MAX_NUM_POLLS = 10000
    DEFAULT_POLL_FLAG = True
    DEFAULT_POLL_INTERVAL_SECONDS = 5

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
        self.access_token = self.get_or_refresh_token(access_token=access_token,
                                                      tenant_id=tenant_id,
                                                      client_id=client_id,
                                                      client_secret=client_secret,
                                                      refresh_interval_seconds=refresh_interval_seconds)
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
    
    def get_or_refresh_token(self,
                            access_token: Any = None,
                            tenant_id: Optional[str] = None,
                            client_id: Optional[str] = None,
                            client_secret: Optional[str] = None,
                            refresh_interval_seconds: Optional[int] = None) -> str:
        refresh_interval_seconds = refresh_interval_seconds or self.refresh_interval_seconds
        if not hasattr(self, "start_time"):
            self.start_time = 0

        # PLATFORM UTILS PATH
        if self.platform_utils is not None:
            elapsed_time = time.time() - self.start_time
            if access_token is None or elapsed_time >= refresh_interval_seconds:
                access_token = self.platform_utils.get_token(FabricRESTClient.AUDIENCE)
                self.start_time = time.time()

        # SERVICE PRINCIPAL PATH
        elif client_id and client_secret:
            elapsed_time = time.time() - self.start_time
            if access_token is None or elapsed_time >= refresh_interval_seconds:
                credential = ClientSecretCredential(
                    tenant_id=tenant_id,
                    client_id=client_id,
                    client_secret=client_secret
                )
                token_obj = credential.get_token(FabricRESTClient.BASE_SCOPE)  # must be ".default" scope
                access_token = token_obj.token  # string form
                self.start_time = time.time()
        self.access_token = access_token
        return access_token

    def get_session(self,
                    access_token: Any = None) -> requests.Session:
        access_token = access_token or self.access_token
        access_token = self.get_or_refresh_token(
            access_token=access_token,
            tenant_id=self.tenant_id,
            client_id=self.client_id,
            client_secret=self.client_secret,
            refresh_interval_seconds=self.refresh_interval_seconds
        )
        if not hasattr(self, 'session'):
            self.session = requests.Session()
        self.session.headers.update({
            "Authorization": f"Bearer {access_token}"
        })
        session = self.session
        return session
    
    def get_workspace_items(self,
                            workspace_id: str):
        if workspace_id not in self.workspace_items_map:
            self.workspace_items_map[workspace_id] = self._get_all_items(workspace_id=workspace_id)
        return self.workspace_items_map[workspace_id]

    def _get_all_items(self, workspace_id: str):
        try:
            url = f"{FabricRESTClient.BASE_URL}/workspaces/{workspace_id}/items"
            response = self.get_session().get(url)
            response.raise_for_status()
            return response.json()["value"]
        except Exception as error:
            self.logger.error(error)
            return []

    def _poll_status(self,
                     item_name: Optional[str],
                     item_type: Optional[str],
                     response,
                     poll: bool=False, 
                     poll_interval_seconds: int=5,
                     max_num_polls: int=1000,
                     timeout_seconds: int=1800):
        status = None
        error_code = None
        timeout_flag = False
        poll_url = response.headers.get("Location")
        self.logger.info(f"[{item_type.upper()}={item_name}] item run started.")
        if not poll or not poll_url:
            return {'status': 'Started', 
                    'poll_url': poll_url,
                    'timeout_flag': timeout_flag,
                    'poll_url': poll_url,
                    'location_url': poll_url}
        
        start_time = time.perf_counter()
        num_status_checks = 0
        status_resp = None
        for _ in range(max_num_polls):
            try:
                status_resp = self.get_session().get(poll_url, timeout=30)
                status_resp.raise_for_status()
            except RequestException as exc:
                self.logger.warning(f"Request failed: {exc}. retrying...")
                time.sleep(poll_interval_seconds)
                continue

            status = str(status_resp.json().get("status","")).lower()
            http_status_code = status_resp.status_code
            error_code = status_resp.json().get('failureReason', {})
            if isinstance(error_code, dict):
                error_code = str(error_code.get("errorCode","")).lower()
            self.logger.info(f"[{item_type.upper()}={item_name}] Current status: {status}; Current Timestamp: {datetime.now(timezone.utc)}")
            if status in ("completed", "failed", "cancelled") or http_status_code >= 400:
                if (http_status_code >= 400
                        or (
                            status == 'failed'
                            and (
                                (error_code == 'notfound' and item_type == 'NOTEBOOK')
                                or (error_code == 'requestexecutionfailed' and item_type == 'PIPELINE')
                            )
                        )
                    ) and num_status_checks <= 5:
                    time.sleep(2)   # To prevent instantaneous notebook run that raises error status
                    num_status_checks = num_status_checks + 1
                else:
                    self.logger.info("Final run details: %s", status_resp.json())
                    break
            elif (time.perf_counter() - start_time) >= timeout_seconds:
                timeout_flag = True
                self.logger.error(f"Polling timeout reached after {timeout_seconds} seconds")
                break

            time.sleep(poll_interval_seconds)
        else:
            self.logger.error(
                f"Reached max iterations ({max_num_polls}) without a terminal status"
            )
        return {'status': status,
                'timeout_flag': timeout_flag,
                'poll_url': poll_url,
                'location_url': poll_url,
                '__raw_response': status_resp
                }
    
    def _encode_to_base64(self,
                          text: str):
        json_bytes = text.encode("utf-8")
        base64_bytes = base64.b64encode(json_bytes)
        return base64_bytes.decode("utf-8")
    
    def get_item_definition(self,
                            item_id: str,
                            workspace_id: str):
        url = f"{FabricRESTClient.BASE_URL}/workspaces/{workspace_id}/items/{item_id}/getDefinition"
        response = self.get_session().post(url=url)
        response.raise_for_status()
        response_details = self._poll_status(item_name=None,
                                        item_type='JOB',
                                        response=response,
                                        poll=FabricRESTClient.DEFAULT_POLL_FLAG,
                                        poll_interval_seconds=FabricRESTClient.DEFAULT_POLL_INTERVAL_SECONDS,
                                        max_num_polls=FabricRESTClient.DEFAULT_MAX_NUM_POLLS // 50,
                                        timeout_seconds=FabricRESTClient.DEFAULT_TIMEOUT_SECONDS*2)
        response = response_details['__raw_response']
        if response:
            item_definition = response.json()['definition']
            return item_definition
            
    def get_item_by_name(self, 
                         display_name: str,
                         workspace_id: str, 
                         item_type: str,
                         items: Optional[List[str]]=None):
        items = items or self.get_workspace_items(workspace_id=workspace_id)
        return next((i for i in items if i["displayName"] == display_name and i["type"] == item_type), None)

    def get_notebook_by_name(self, 
                             workspace_id: str, 
                             display_name: str,
                             items: Optional[List[str]]=None):
        items = items or self.workspace_items_map[workspace_id]
        return next((i for i in items if i["displayName"] == display_name and i["type"] == "Notebook"), None)

    def get_environment_by_name(self, 
                                display_name: str,
                                workspace_id: str, 
                                items: Optional[List[str]]=None):        
        items = items or self.workspace_items_map[workspace_id]
        return next((i for i in items if i["displayName"] == display_name and i["type"] == "Environment"), None)

    def get_lakehouse_by_name(self, 
                              display_name: str, 
                              workspace_id: str, 
                              items: Optional[List[str]]=None):        
        items = items or self.workspace_items_map[workspace_id]
        return next((i for i in items if i["displayName"] == display_name and i["type"] == "Lakehouse"), None)

    def _clean_pipeline_parameters(self,
                                   parameters: Dict[str,Any]):
        cleaned_parameters = {}
        for key, value in parameters.items():
            if isinstance(value, dict) and set(value) == {'type', 'value'}:
                cleaned_parameters[key] = value['value']
            else:
                cleaned_parameters[key] = value
        return cleaned_parameters
    
    def _create_notebook(self,
                         notebook_name: str,
                         notebook_definition: str,
                         workspace_id: str):
        url = f"{FabricRESTClient.BASE_URL}/workspaces/{workspace_id}/items"
        payload = {
                "displayName": notebook_name,
                "type":"Notebook",
                "definition" : notebook_definition
        }
        response = self.get_session().post(url=url,
                                           json=payload)
        response.raise_for_status()
        return self._poll_status(item_name=notebook_name,
                                 item_type='NOTEBOOK',
                                 response=response,
                                 poll=FabricRESTClient.DEFAULT_POLL_FLAG,
                                 poll_interval_seconds=FabricRESTClient.DEFAULT_POLL_INTERVAL_SECONDS,
                                 max_num_polls=FabricRESTClient.DEFAULT_MAX_NUM_POLLS // 100,
                                 timeout_seconds=FabricRESTClient.DEFAULT_TIMEOUT_SECONDS)
        
    def create_notebook(self,
                        notebook_name: str,
                        notebook_definition: Any,
                        workspace_id: str,
                        force_create: bool = False):
        if force_create or not self.get_notebook_by_name(workspace_id=workspace_id,
                                         display_name=notebook_name):
            return self._create_notebook(notebook_name=notebook_name,
                                         notebook_definition=notebook_definition,
                                         workspace_id=workspace_id)
    
    def run_notebook(self, 
                     notebook_id: Optional[str],
                     notebook_name: Optional[str], 
                     workspace_id: str, 
                     environment=None, 
                     lakehouse=None,                      
                     parameters=None, 
                     poll: bool=False, 
                     poll_interval_seconds: int=5,
                     max_num_polls: int=1000,
                     timeout_seconds: int=1800):
        self.get_workspace_items(workspace_id=workspace_id)
        max_num_polls = min(max(max_num_polls, FabricRESTClient.DEFAULT_MIN_NUM_POLLS), FabricRESTClient.DEFAULT_MAX_NUM_POLLS)
        if not notebook_id:
            notebook_details = self.get_notebook_by_name(workspace_id=workspace_id,
                                                         display_name=notebook_name)
            if not notebook_details:
                raise ValueError(f"Notebook '{notebook_name}' not found")
            notebook_id = notebook_details["id"]
            self.logger.info(f"Resolved notebook ID: {notebook_id}")

        run_url = f"{FabricRESTClient.BASE_URL}/workspaces/{workspace_id}/items/{notebook_id}/jobs/instances?jobType=RunNotebook"
        execution_data = {
            "parameters": parameters or {}
        }

        configuration = {}

        if environment:
            configuration["environment"] = {
                "id": environment["id"],
                "name": environment["name"]
            }

        if lakehouse:
            configuration["defaultLakehouse"] = {
                "id": lakehouse["id"],
                "name": lakehouse["name"],
                "workspaceId": workspace_id
            }

        if configuration:
            execution_data["configuration"] = configuration
     
        
        payload = {"executionData": execution_data}
        self.logger.info(f"[NOTEBOOK={notebook_name}] Triggering notebook run...")
        response = self.get_session().post(run_url, json=payload)
        response.raise_for_status()
        return self._poll_status(item_name=notebook_name,
                                 item_type='NOTEBOOK',
                                 response=response,
                                 poll=poll,
                                 poll_interval_seconds=poll_interval_seconds,
                                 max_num_polls=max_num_polls,
                                 timeout_seconds=timeout_seconds)

    def run_pipeline(self, 
                     pipeline_id: Optional[str],
                     pipeline_name: Optional[str], 
                     workspace_id: str, 
                     owner_email: str, 
                     owner_object_id: str,
                     parameters = None, 
                     poll: bool=False, 
                     poll_interval_seconds: int=5,
                     max_num_polls: int=1000,
                     timeout_seconds: int=1800):
        self.get_workspace_items(workspace_id=workspace_id)
        parameters = parameters or {}
        parameters = self._clean_pipeline_parameters(parameters=parameters)
        if not pipeline_id:
            pipeline_details = self.get_item_by_name(workspace_id=workspace_id,
                                            display_name=pipeline_name,
                                            item_type="DataPipeline",
                                            items=None)
            if not pipeline_details:
                raise ValueError(f"Pipeline '{pipeline_name}' not found")

            pipeline_id = pipeline_details["id"]
            self.logger.info(f"Resolved pipeline ID: {pipeline_id}")
        run_url = f"{FabricRESTClient.BASE_URL}/workspaces/{workspace_id}/items/{pipeline_id}/jobs/instances?jobType=Pipeline"
        payload = {
            "executionData": {
                "pipelineName": pipeline_name,
                "OwnerUserPrincipalName": owner_email,
                "OwnerUserObjectId": owner_object_id,
                "parameters": parameters
            }
        }

        self.logger.info("Triggering pipeline run...")
        response = self.get_session().post(run_url, json=payload)
        response.raise_for_status()

        poll_url = response.headers.get("Location")
        self.logger.info(f"Pipeline run started. Poll URL: {poll_url}")
        return self._poll_status(item_name=pipeline_name,
                                 item_type='PIPELINE',
                                 response=response,
                                 poll=poll,
                                 poll_interval_seconds=poll_interval_seconds,
                                 max_num_polls=max_num_polls,
                                 timeout_seconds=timeout_seconds)
    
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
        configs = configs or {}
        item_type = item_type.upper()
        status = None
        fatal_error = None
        try:
            self.get_workspace_items(workspace_id=workspace_id)
            if item_type == 'NOTEBOOK':
                environment = configs.get('environment')
                lakehouse = configs.get('lakehouse')
                response_details = self.run_notebook(workspace_id = workspace_id,
                                                        notebook_id=item_id,
                                                        notebook_name = item_name,
                                                        parameters=parameters,
                                                        environment=environment,
                                                        lakehouse=lakehouse,
                                                        poll=poll,
                                                        timeout_seconds=timeout_seconds,
                                                        poll_interval_seconds=poll_interval_seconds,
                                                        max_num_polls=max_num_polls)
                status = response_details['status']
                timeout_flag = response_details['timeout_flag']
                location_url = response_details['location_url']
            elif item_type == 'PIPELINE':
                owner_email = configs.get('owner_email')
                owner_object_id = configs.get('owner_object_id')
                response_details =  self.run_pipeline(workspace_id = workspace_id,
                                                        pipeline_id=item_id,
                                                        pipeline_name = item_name,
                                                        parameters=parameters,
                                                        owner_email=owner_email,
                                                        owner_object_id=owner_object_id,
                                                        poll=poll,
                                                        timeout_seconds=timeout_seconds,
                                                        poll_interval_seconds=poll_interval_seconds,
                                                        max_num_polls=max_num_polls)
                status = response_details['status']
                timeout_flag = response_details['timeout_flag']
                location_url = response_details['location_url']
            else:
                raise ValueError(f"Invalid Item Type Passed {item_type}")
            
            if timeout_flag:
                response_details = self.cancel_job(url=location_url,
                                            item_id=None,
                                            workspace_id=None,
                                            job_instance_id=None)
                status = response_details['status']
                if status == 'cancelled':
                    status = 'aborted_timeout'
        except Exception as error:
            fatal_error = error
        return {'status': status,
                'timeout_flag': timeout_flag,
                'location_url': location_url,
                '__raw_response': response_details['__raw_response'],
                '__fatal_error': fatal_error}

    def cancel_job(self,
                   url: Optional[str],
                   item_id: Optional[str],
                   workspace_id: Optional[str],
                   job_instance_id: Optional[str]):
        url = url or f"{FabricRESTClient.BASE_URL}/workspaces/{workspace_id}/items/{item_id}/jobs/instances/{job_instance_id}"
        if not url.lower().endswith('/cancel'):
            url = f"{url}/cancel"
        self.logger.info("Canceling job instance...")
        response = self.get_session().post(url)
        response.raise_for_status()
        poll_url = response.headers.get("Location")
        self.logger.info(f"Job run cancellation request made. Poll URL: {poll_url}")
        return self._poll_status(item_name=item_id,
                                 item_type='JOB',
                                 response=response,
                                 poll=FabricRESTClient.DEFAULT_POLL_FLAG,
                                 poll_interval_seconds=FabricRESTClient.DEFAULT_POLL_INTERVAL_SECONDS,
                                 max_num_polls=FabricRESTClient.DEFAULT_MAX_NUM_POLLS // 100,
                                 timeout_seconds=FabricRESTClient.DEFAULT_TIMEOUT_SECONDS)
    
    # def schedule_job(self,
    #                  item_id: Optional[str],
    #                  item_name: Optional[str],
    #                  item_type: str,
    #                  workspace_id: str,
    #                  parameters: Optional[Dict[str,Any]]=None, 
    #                  payload: Optional[Dict[str,Any]]=None):
    #     if not item_id:
    #         item_details = self.get_item_by_name(workspace_id=workspace_id,
    #                                             display_name=item_name,
    #                                             item_type=item_type,
    #                                             items=None)
    #         item_id = item_details['id']
    #     item_definition = self.get_item_definition(item_id=item_id,
    #                                                workspace_id=workspace_id,
    #                                                base64_encode=False)
    #     if 'configuration' in payload:
    #         start_datetime_str = payload['configuration'].get('startDateTime')
    #         end_datetime_str = payload['configuration'].get('endDateTime')
            
    #         start_dt = datetime.fromisoformat(start_datetime_str)
    #         end_dt = datetime.fromisoformat(end_datetime_str)
            
    #         start_date_str = start_dt.strftime("%Y%m%d")
    #         end_date_str = end_dt.strftime("%Y%m%d")
        
    #     scheduled_instance_name = f'schedule_{start_date_str}_{end_date_str}_{uuid.uuid4()}'