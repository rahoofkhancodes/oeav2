# All data paths start with data_. Therefore, search for /data_{ in the codebase

import requests
import json
import uuid
import hashlib
from requests.auth import HTTPBasicAuth
import logging
import csv
import pandas as pd
from io import StringIO
import time
from typing import List, Union, Dict, Any, Optional, Literal

from datetime import datetime, timedelta
import threading
from threading import Event

from requests.adapters import HTTPAdapter
from requests.packages.urllib3.util.retry import Retry
import concurrent.futures
from itertools import repeat
import time
import random
import pyarrow
import math

from requests.exceptions import RequestException, RetryError, ConnectTimeout, HTTPError
from urllib3.exceptions import MaxRetryError
import queue
class EdFiClient:
    def __init__(self, 
                 workspace, 
                 oea_engine,
                 logger,
                 kvName, 
                 landing_root: str,
                 authUrl: str, 
                 dataManagementUrl: str, 
                 changeQueriesUrl: str, 
                 dependenciesUrl: str, 
                 apiVersion: Union[str, int], 
                 dataModelVersion: Optional[str],
                 batchLimit, 
                 single_district: bool =True,
                 minChangeVer="", 
                 maxChangeVer="", 
                 landingDateTimeFormat = "yyyyMMddHHmmss", 
                 schoolYear=None, 
                 districtId=None, 
                 kvSecret_clientId = None, 
                 kvSecret_clientSecret = None, 
                 retry_strategy = None, 
                 connectTimeout = None, 
                 readTimeout = None, 
                 timeout = 3600,
                 threadMode = False, 
                 etl_raw_logs_root_path = '', 
                 pool_maxsize = 32 , 
                 workersMaxLimit = 30, 
                 workersMinLimit = 1, 
                 workerTimeThreshold = 5,
                 datetime_granularity: bool = True):
        # self.dataModelVersion = dataModelVersion
        self.oea_engine = oea_engine
        self.data_platform = self.oea_engine.configs.get('platform')
        self.landing_root = landing_root
        self.workspace = workspace
        self.single_district = single_district
        self.logger = logger
        self.pool_maxsize = pool_maxsize
        self.workersMaxLimit = workersMaxLimit
        self.workersMinLimit = workersMinLimit
        self.workerTimeThreshold = workerTimeThreshold
        if retry_strategy is None:
            self.retry_strategy = Retry(total = 3,
                                        backoff_factor = 1,
                                        status_forcelist = [429, 500, 502, 503, 504],
                                        allowed_methods = ["HEAD", "GET", "OPTIONS", "POST", "DELETE"])
        else:
            self.retry_strategy = retry_strategy
        self.adapter = HTTPAdapter(max_retries = self.retry_strategy, 
                                   pool_connections = 16, 
                                   pool_maxsize = pool_maxsize)
        self.threadMode = threadMode
        if self.threadMode:
            self.thread_local = threading.local()
        if kvName is None:
            kvName = self.oea_engine.configs['key_vault']['init_config']['config']['key_vault']

        formatter = logging.Formatter('%(asctime)s - %(name)s - %(levelname)s - %(message)s')
        for handler in logging.getLogger().handlers:
            handler.setFormatter(formatter)
        # Customize log level for all loggers
        logging.getLogger().setLevel(logging.INFO)
        self.logger.info(f"[LANDING]: minChangeVersion={minChangeVer} and maxChangeVersion={maxChangeVer}")

        if not kvName and workspace == "dev":
            self.logger.info("defaulting to test data")
            self.clientId = ""
            self.clientSecret = ""
        else:
            try:
                #try to get the credentials from keyvault
                self.clientId = self.oea_engine.get_secret(kvSecret_clientId[len('key-vault-prefix-'):]) if kvSecret_clientId.lower().startswith('key-vault-prefix-') else kvSecret_clientId
                self.clientSecret = self.oea_engine.get_secret(kvSecret_clientSecret[len('key-vault-prefix-'):]) if kvSecret_clientSecret.lower().startswith('key-vault-prefix-') else kvSecret_clientSecret
            except Exception as e:
                #if there was an error getting the credentials
                #if this is the dev instance proceed with test data, otherwise raise the Exception
                self.logger.info(f"failed to retrieve clientId and clientSecret from keyvault with exception: {str(e)}")
                if workspace == "dev":
                    self.logger.info("defaulting to test data")
                    self.clientId = ""
                    self.clientSecret = ""
                else:
                    raise

        self.authUrl = authUrl
        self.dataManagementUrl = dataManagementUrl
        self.changeQueriesUrl = changeQueriesUrl
        self.dependenciesUrl = dependenciesUrl
        from datetime import datetime
        if landingDateTimeFormat == 'yyyyMMddHHmmss':
            self.sessionTimestamp = datetime.utcnow().strftime('%Y%m%d%H%M%S')
        elif landingDateTimeFormat == 'yyyyMMddHHmmssSSS':
            utc_now = datetime.utcnow()
            self.sessionTimestamp = utc_now.strftime('%Y%m%d%H%M%S') + f"{int(utc_now.microsecond / 1000):03d}"
        else:
            self.sessionTimestamp = datetime.utcnow().strftime(landingDateTimeFormat)
        self.authTime = None
        self.expiresIn = None
        self.accessToken = None
        self.districtId = districtId if districtId != None else "All"
        self.schoolYear = schoolYear if schoolYear != None else "All"
        self.batchLimit = batchLimit
        self.minChangeVer = minChangeVer
        self.maxChangeVer = maxChangeVer
        self.failedBatchUrls = dict()
        self.lock = threading.Lock()
        self.logsRandomSuffix = uuid.uuid4()
        self.requests_timeout = (connectTimeout, readTimeout)
        self.timeout = timeout  # Timeout in seconds
        self.start_time = time.time()
        self.stop_event = Event()
        self.entityRunTypesList=[]
        self.sharedEntityBatches = dict()
        self.threadEntityBatches = dict()
        self.number_of_workers_avg = []
        self.lakeType = None
        self.etl_raw_logs_root_path = etl_raw_logs_root_path
        self.entityCountsDataJsonLines = []
        self.entityCountsChangeVersionsJsonLines = []
        self.access_token_queue = queue.Queue()
        self.session_queue = queue.Queue() 
        self.thread_pool_num = 1
        self.datetime_granularity = datetime_granularity
        # OEA-v2: Multi-Tenant Implementation
        self._set_defaults()
        self.framework_mode = 'oea-v1' if single_district else 'oea-v2'
        # dataModelVersion = dataModelVersion if dataModelVersion else f'api-{apiVersion}'
        if self.single_district:
            self.transactional_root = f"{self.landing_root}/{self.column_district_id}={self.districtId}/{self.column_school_year}={self.schoolYear}"
        else:
            self.logger.info("[ALERT] Implementation for multi-tenant landing zone is not stable. Do not use in production")
            self.transactional_root = f"{self.landing_root}/{self.column_school_year}={self.schoolYear}"
    
    def _set_defaults(self):
        self.column_landing_datetime = 'rundate'
        self.column_school_year = 'SchoolYear'
        self.column_district_id = 'DistrictId'
        # self._set_defaults_by_lake_type() # Do not call here since self.lakeType is None during init

    def _get_table_partition(self,
                             mode: Literal['oea-v1', 'legacy', 'oea-v2']='oea-v1',
                             path_type: Literal[None, 'data', 'checkpoints']=None):
        if mode in ['oea-v1', 'legacy']:
            return f"/{self.column_landing_datetime}={self.sessionTimestamp}" # replaces /rundate={self.sessionTimestamp}
        elif mode == 'oea-v2' and (not self.datetime_granularity or path_type == 'checkpoints'):
            # TODO: 2025-11-03: Add self.sessionTimestamp as a column level metadata information in the ingested JSON Lines
            #                   Requires Deserialization and Looping
            return f"/{self.column_district_id}={self.districtId}" 
        elif mode == 'oea-v2' and self.datetime_granularity:
            return f"/{self.column_district_id}={self.districtId}/{self.column_landing_datetime}={self.sessionTimestamp}" 
                
    def copy_config_to_temp(self, configs_url, file_type):
        self.oea_engine.storage.copy(source_path=configs_url,
                                     destination_path=f"file:/tmp/{file_type}_conf.json")

    def increment_thread_pool_num(self):
        self.thread_pool_num = self.thread_pool_num  + 1
    
    def set_params(self, **kwargs):
        for key, value in kwargs.items():
            if (not hasattr(self, key)) or (hasattr(self, key) and getattr(self, key) is None):
                setattr(self, key, value)
            else:
                self.logger.info(f"[SET PARAMS]: Cannot dynamically overwrite existing parameter for the key: {key}")

    def _set_defaults_by_lake_type(self):
        if self.lakeType is None or self.lakeType == 'relational-db':
            pass
        elif self.lakeType.lower() == 'recordcount' or self.lakeType.lower() == 'relational-db-and-recordcount':
            self.transactional_root_of_counts = f"{self.transactional_root}/lakeType=RecordCount"
    
    def init_thread_local_vars(self):
        if self.threadMode:
            if not hasattr(self.thread_local, "authTime"):
                self.thread_local.authTime = None
            if not hasattr(self.thread_local, "expiresIn"):
                self.thread_local.expiresIn = None
            if not hasattr(self.thread_local, "accessToken"):
                self.thread_local.accessToken = None
            if not hasattr(self.thread_local, "session"):
                self.getSession()
            if not hasattr(self.thread_local, "changeDataVersions"):
                self.thread_local.changeDataVersions = dict()

    def getSession(self):
        if self.threadMode:
            if (not hasattr(self.thread_local, "session")) or (hasattr(self.thread_local, "session") and self.thread_local.session is None):
                self.thread_local.session = requests.Session()

                self.thread_local.session.mount("https://", self.adapter)
                self.thread_local.session.mount("http://", self.adapter)
                self.session_queue.put(self.thread_local.session)
            return self.thread_local.session
        else:
            if not hasattr(self, "session"):
                self.session = requests.Session()
                self.session.mount("https://", self.adapter)
                self.session.mount("http://", self.adapter)
                self.session_queue.put(self.session)
            return self.session
    
    def closeSession(self, requests_session = None):
        if requests_session is not None:
            requests_session.close()
            del requests_session
        elif self.threadMode:
            if hasattr(self.thread_local, "session"):
                self.thread_local.session.close()  # Close the thread-local session
                del self.thread_local.session  # Remove the session attribute to free resources
        else:
            if hasattr(self, "session"):
                self.session.close()  # Close the shared session
                del self.session  # Remove the session attribute to free resources

    def closeAllSessions(self):
        while not self.session_queue.empty():
            session = self.session_queue.get()
            session.close()

    #Method to get the access token for the test data set
    def authenticateWithAuthorization(self):
        requests_session = self.getSession()
        result = requests_session.post("https://api.ed-fi.org/v5.2/api/oauth/token",
                                       {"grant_type":"client_credentials"},
                                       headers = {"Authorization":"Basic UnZjb2hLejl6SEk0OkUxaUVGdXNhTmY4MXh6Q3h3SGZib2xrQw=="},
                                       timeout = self.timeout)
        return result

    #Method to get the access token for a production system with basic auth    
    def authenticateWithBasic(self):
        authHeader = HTTPBasicAuth(self.clientId, self.clientSecret)
        retry_count = 5  # Number of retries
        authTimeout = self.timeout

        for attempt in range(retry_count):
            try:
                if isinstance(authTimeout, tuple):
                    timeout1, timeout2 = authTimeout
                    authTimeout = (timeout1 + 20, timeout2 + 20) 
                else:
                    authTimeout += 20
                requests_session = self.getSession()
                result = requests_session.post(self.authUrl,
                                            data={"grant_type": "client_credentials"},
                                            auth=authHeader,
                                            timeout=authTimeout)

                # Raise an exception if the response contains an HTTP error code
                result.raise_for_status()
                return result  # Exit loop on success
            
            except RequestException as e:
                # Check if result is defined to avoid UnboundLocalError
                if isinstance(e, ConnectTimeout) or ((isinstance(e, RetryError) or isinstance(e, MaxRetryError)) and '429 error responses' in str(e)) or (hasattr(e, 'response') and e.response is not None and e.response.status_code == 429):
                    self.logger.info(f"[AUTH WITH BASIC] Attempt {attempt + 1} failed with error: {e}")
                    self.closeSession()
                    # Exponential backoff (2^attempt seconds)
                    time.sleep(3 ** attempt)
                    
                    if attempt == retry_count - 1:
                        self.logger.info(f"[AUTH WITH BASIC] Max retries reached. Failing the request.")
                        raise  # Raise the exception if it's the last attempt
                
                else:
                    self.logger.info(f"[AUTH WITH BASIC] An unexpected error occurred: {e}")
                    raise

            except HTTPError as e:
                # Handle HTTP errors specifically (e.g., 4XX, 5XX codes)
                self.logger.info(f"[AUTH WITH BASIC] HTTP error occurred: {e}")
                raise
            finally:
                self.closeSession()  # Ensure session is closed after attempts
        self.logger.info(f"[AUTH WITH BASIC] All attempts are exhausted - unknown error")

    def isAccessTokenActive(self, result):
        currentTime = datetime.now()
        access_token = result['access_token']
        auth_time = result['auth_time']
        expires_in = result["expires_in"]
        
        if not access_token or (currentTime - auth_time).total_seconds() > expires_in - 300:
            return False
        return True

    def authenticate(self):
        active_status = False
        result = None
        
        if self.access_token_queue.qsize() > 0:
            result = self.access_token_queue.get()
            try:
                if result['thread_pool_num'] != self.thread_pool_num:
                    if self.threadMode:
                        self.thread_local.authTime = result['auth_time']
                        self.thread_local.expiresIn = result["expires_in"]
                        self.thread_local.accessToken = result["access_token"]
                    else:
                        self.authTime = result['auth_time']
                        self.expiresIn = result["expires_in"]
                        self.accessToken = result["access_token"]
                    active_status = self.isAccessTokenActive(result)
                else:
                    # Return token if not usable for current pool
                    if self.isAccessTokenActive(result):
                        self.access_token_queue.put(result)
            except Exception as error:
                self.logger.error(f"[AUTH]: {error}")
                if self.isAccessTokenActive(result):
                    self.access_token_queue.put(result)
        
        if not active_status:
            # Authenticate and assign token to thread
            if self.threadMode:
                self.thread_local.authTime = datetime.now()
                with self.lock:
                    result = self.authenticateWithBasic().json() if self.clientId and self.clientSecret else self.authenticateWithAuthorization().json()
                self.thread_local.expiresIn = result["expires_in"]
                self.thread_local.accessToken = result["access_token"]
                result['auth_time'] = self.thread_local.authTime
            else:
                self.authTime = datetime.now()
                result = self.authenticateWithBasic().json() if self.clientId and self.clientSecret else self.authenticateWithAuthorization().json()
                self.expiresIn = result["expires_in"]
                self.accessToken = result["access_token"]
                result['auth_time'] = self.authTime
            
        result['thread_pool_num'] = self.thread_pool_num
        
        # Ensure no expired token is reinserted into the queue
        if self.isAccessTokenActive(result):
            self.access_token_queue.put(result)


    #This method manages the access token, refreshing it when required
    def getAccessToken(self):
        # IMPLEMENT THREADING
        # Get a new access token if none exists, or if the expires time is within 5 minutes of expiry
        currentTime = datetime.now()
        if self.threadMode:
             if self.thread_local.accessToken == None or (currentTime-self.thread_local.authTime).total_seconds() > self.thread_local.expiresIn - 300:
                self.authenticate()
                return self.thread_local.accessToken
             else:
                return self.thread_local.accessToken
        else:
            if self.accessToken == None or (currentTime-self.authTime).total_seconds() > self.expiresIn - 300:
                self.authenticate()
                return self.accessToken
            else:
                return self.accessToken

    def getChangeQueryVersion(self):
        access_token = self.getAccessToken()
        requests_session = self.getSession()
        response = requests_session.get(self.changeQueriesUrl + "/availableChangeVersions",
                                        headers = {"Authorization":"Bearer " + access_token},
                                        timeout = self.requests_timeout)
        return response.json(), response.status_code

    def construct_entities_dict(self, entities: Union[List[str], List[Dict[str,str]]]):
        entities_dict_list = []
        for entity in entities:
            if isinstance(entity, dict):
                entity['entityRunType'] = 'short'
                entities_dict_list.append(entity)
            elif isinstance(entity, str):
                entity_dict = {entity: {'entityRunType': 'short'}}
                entities_dict_list.append(entity_dict)
        return entities_dict_list

    def getEntities(self):
        modifiedEntities = []
        requests_session = self.getSession()
        entities = requests_session.get(self.dependenciesUrl,
                                        timeout = self.requests_timeout).json()
        try:
            for entity in entities:
                _, resource_domain, resource_name = entity['resource'].split('/') 
                entity['resource'] = f"{_}/{resource_domain.lower()}/{resource_name}"
                modifiedEntities.append(entity)
        except Exception as error:
            self.logger.exception(f'[GET ENTITIES][ENTITIES MODIFICATION]: Defaulting to original entities from API: {error}')
            return entities
        return modifiedEntities
    
    def landDeletesBatchOrPageDump(self, resource, partitionUrl, batch_number, partitionMinChangeVersion):
        total_count = None
        output = []
        try:
            if batch_number == 0:
                url = f"{partitionUrl}&limit={self.batchLimit}&offset={batch_number * self.batchLimit}&totalCount=true"
            else:
                url = f"{partitionUrl}&limit={self.batchLimit}&offset={batch_number * self.batchLimit}"
            requests_session = self.getSession()
            data = requests_session.get(url,
                                        headers = {"Authorization": f"Bearer {self.getAccessToken()}"},
                                        timeout = self.requests_timeout)

            if data.status_code == 404:
                self.logger.info(f"[LANDING DELETES] {resource} RESOURCE NOT FOUND")
                return output, -1
            elif data.status_code < 400:
                output = json.loads(data.text)
                if total_count is None and batch_number == 0:
                    total_count = int(data.headers["Total-Count"])
                    self.logger.info(f"[LANDING DELETES] {resource} Expected Number of Deletes: {total_count}")
                return output, 0
            else:
                self.logger.error(f'[LANDING DELETES] {resource} ERROR - {data.status_code}')
                return output, -1
        except Exception as error:
            self.logger.error(f"[LANDING DELETES] {resource}; ERROR MESSAGE: {error}")
            return output, -1
        # try:
        #     deletes = json.dumps(output)
        #     if len(output) > 0:
        #         self.logger.info(f"[LANDING DELETES] {resource} DELETES: Writing deletes for the resource: {resource}; BATCH NUMBER: {batch_number}")
        #         self.writeToDeletesFile(resource, deletes)
        # except Exception as error:
        #     self.logger.error(f"[LANDING DELETES] {resource}; ERROR MESSAGE: {error}")
        #     return -1
        # else:
        #     return 0

    def getDeletesStandardOffset(self,resource, minChangeVersion, maxChangeVersion):
        self.init_thread_local_vars()
        offset = 0
        total_count = None
        total_data_size = 0
        self.logger.info(f"[LANDING DELETES][STANDARD] initiating {resource}")
        failedBatchUrls = list()
        start_time = time.time()
        time_limit = 10 * 60  # 10 minutes in seconds
        increment = self.batchLimit
        output = ''
        if self.single_district:
            changeFilePath = f"{self.transactional_root}{resource}/changeFile.json"
        else:
            changeFilePath = f"{self.transactional_root}/_checkpoints{resource}{self._get_table_partition(mode=self.framework_mode, path_type='checkpoints')}/changeFile.json"

        if self.oea_engine.storage.exists(self.oea_engine.to_url(path=changeFilePath, 
                                                         external=True, 
                                                         url_type='destination', 
                                                         lakehouse=None)
                                 ):
            changeFileMinChangeVersion = json.loads(self.oea_engine.storage.read_file_chunk(self.oea_engine.to_url(path=changeFilePath, 
                                                                                                external=True, 
                                                                                                url_type='destination', 
                                                                                                lakehouse=None)
                                                                        )
                                                    )['changeVersion']
        else:
            changeFileMinChangeVersion = minChangeVersion
        if self.single_district:
            changeDeletesFilePath = f"{self.transactional_root}{resource}/deletesChangeFile.json"
        else:
            changeDeletesFilePath = f"{self.transactional_root}/_checkpoints{resource}{self._get_table_partition(mode=self.framework_mode, path_type='checkpoints')}/deletesChangeFile.json"               

        if self.oea_engine.storage.exists(self.oea_engine.to_url(path=changeDeletesFilePath, 
                                                         external=True, 
                                                         url_type='destination', 
                                                         lakehouse=None)
                                  ):
            minChangeVersion = min(int(changeFileMinChangeVersion), int(json.loads(self.oea_engine.storage.read_file_chunk(self.oea_engine.to_url(path=changeDeletesFilePath, 
                                                                                                                               external=True, 
                                                                                                                               url_type='destination', 
                                                                                                                               lakehouse=None)
                                                                                                        )
                                                                                   )['changeVersion']))
        else:
            minChangeVersion = minChangeVersion
        try:
            temp_output = "PLACEHOLDER"
            while temp_output != []:
                if self.stop_event.is_set():
                    entityRunError = f"[LANDING ENTITY][TIMEOUT][DELETES][STANDARD] {resource}: Timeout reached during fetch"
                    self.logger.error(f"{entityRunError}")
                    break
                if time.time() - self.start_time >= self.timeout:
                    self.logger.error(f"[LANDING ENTITY][TIMEOUT][DELETES][STANDARD] {resource}: Timeout reached during fetch.")
                    self.stop_event.set()
                    break
                if offset == 0:
                    if minChangeVersion is None and maxChangeVersion is None:
                        url = f"{self.dataManagementUrl}{resource}/deletes?limit={self.batchLimit}&offset={offset}&totalCount=true"
                    else:
                        url = f"{self.dataManagementUrl}{resource}/deletes?MinChangeVersion={minChangeVersion}&MaxChangeVersion={maxChangeVersion}&limit={self.batchLimit}&offset={offset}&totalCount=true"
                else:
                    if minChangeVersion is None and maxChangeVersion is None:
                        url = f"{self.dataManagementUrl}{resource}/deletes?limit={self.batchLimit}&offset={offset}"
                    else:
                        url = f"{self.dataManagementUrl}{resource}/deletes?MinChangeVersion={minChangeVersion}&MaxChangeVersion={maxChangeVersion}&limit={self.batchLimit}&offset={offset}"
                temp_access_token = self.getAccessToken()
                requests_session = self.getSession()
                data = requests_session.get(url,
                                            headers = {"Authorization": f"Bearer {temp_access_token}"},
                                            timeout = self.requests_timeout)

                if data.status_code == 404:
                    self.logger.info(f"[LANDING DELETES][STANDARD] {resource} RESOURCE NOT FOUND")
                    break

                elif data.status_code < 400:
                    if temp_output == "PLACEHOLDER":
                        temp_output = json.loads(data.text)
                        output = temp_output
                        if total_count is None and offset == 0:
                            total_count = int(data.headers.get("Total-Count", -1))
                            self.logger.info(f"[LANDING DELETES][STANDARD] {resource} Expected Number of Deletes: {total_count}")
                    else:
                        temp_output = json.loads(data.text)
                        output = output + temp_output
                    if temp_output == dict():
                      break
                    total_data_size = total_data_size + len(temp_output)
                else:
                    self.logger.error(f'[LANDING DELETES][STANDARD] {resource} ERROR - {data.status_code}')
                    failedBatchUrls.append(url)
                    break
                offset += increment
        except Exception as e:
            self.logger.error(f"[LANDING DELETES][STANDARD] {resource} ERROR Occurred - {e}")
        else:
            # if total_count is not None and total_data_size != total_count:
            #     self.logger.error(f"[LANDING DELETES][STANDARD] {resource} NUM DELETES Mismatch; Received: {total_data_size}; Expected: {total_count}")
            # else:
            deletes = json.dumps(output)
            try:
                if len(output) > 0:
                    self.logger.info(f"[LANDING DELETES][STANDARD] {resource} DELETES: Writing deletes for the resource: {resource}")
                    self.writeToDeletesFile(resource, deletes)
                else:
                  self.logger.info(f"[LANDING DELETES][STANDARD] {resource} DELETES: No deletes found for the resource: {resource}")
            except Exception as inner_error:
                self.logger.error(f"[LANDING DELETES][STANDARD] {resource}; ERROR MESSAGE: {inner_error}")
            else:
                changeData = {"changeVersion": maxChangeVersion}
                self.oea_engine.storage.write(self.oea_engine.to_url(path=changeDeletesFilePath, 
                                                           external=True, 
                                                           url_type='destination', 
                                                           lakehouse=None), 
                                               json.dumps(changeData), 
                                               True)
     
    def getDeletes(self,resource, minChangeVersion, maxChangeVersion):
        # FIXME: 2024-07-30: [FUTURE CHANGE] Merge with processPartitions to incorporate batching
        self.init_thread_local_vars()
        entityRunError = 'NA'
        entityRunStatus = 'success'
        total_count = None
        total_data_size = 0
        self.logger.info(f"[LANDING DELETES] initiating {resource}")
        start_time = datetime.now() # time.time()
        requests_session = self.getSession()
        output = []
        partitionMinChangeVersion = minChangeVersion
        changeData = {"changeVersion": partitionMinChangeVersion}
        
        if self.single_district:
            changeFilePath = f"{self.transactional_root}{resource}/changeFile.json"
        else:
            changeFilePath = f"{self.transactional_root}/_checkpoints{resource}{self._get_table_partition(mode=self.framework_mode, path_type='checkpoints')}/changeFile.json"
        if self.oea_engine.storage.exists(self.oea_engine.to_url(path=changeFilePath, 
                                                         external=True, 
                                                         url_type='destination', 
                                                         lakehouse=None)):
            changeFileMinChangeVersion = int(json.loads(self.oea_engine.storage.read_file_chunk(self.oea_engine.to_url(path=changeFilePath, 
                                                                                                    external=True, 
                                                                                                    url_type='destination', 
                                                                                                    lakehouse=None)
                                                                            )
                                                        )['changeVersion'])
        else:
            changeFileMinChangeVersion = int(minChangeVersion)
        
        changeFileMinChangeVersion = min(minChangeVersion, changeFileMinChangeVersion)
        if self.single_district:
            changeDeletesFilePath = f"{self.transactional_root}{resource}/deletesChangeFile.json"
        else:
            changeDeletesFilePath = f"{self.transactional_root}/_checkpoints{resource}{self._get_table_partition(mode=self.framework_mode, path_type='checkpoints')}/deletesChangeFile.json"               

        changeDeletesFileUrl = self.oea_engine.to_url(path=changeDeletesFilePath, 
                                                      external=True, 
                                                      url_type='destination', 
                                                      lakehouse=None)
        if self.oea_engine.storage.exists(self.oea_engine.to_url(path=changeDeletesFilePath, 
                                                         external=True, 
                                                         url_type='destination', 
                                                         lakehouse=None)):
            minChangeVersion = min(int(changeFileMinChangeVersion), int(json.loads(self.oea_engine.storage.read_file_chunk(changeDeletesFileUrl))['changeVersion']))
        else:
            minChangeVersion = int(minChangeVersion)
            
        partitionUrl = self.constructUrl(resource, minChangeVersion, maxChangeVersion, 'deletes')
        partitionResponse = requests_session.get(partitionUrl + "&totalCount=True", headers={"Authorization": f"Bearer {self.getAccessToken()}"}, timeout=self.requests_timeout)
        totalCount = int(partitionResponse.headers.get("Total-Count", -1))
        if totalCount == -1:
            if partitionResponse.status_code < 400: 
                self.logger.error(f"[LANDING ENTITY][DELETES] {resource}: Either the resource is not configured for changeRecordQueries or it's an unknown error (Check API Docs); [STATUS CODE]: {partitionResponse.status_code}")
            else:
                self.logger.error(f"[LANDING ENTITY][DELETES] {resource}: [STATUS CODE]: {partitionResponse.status_code}; [ERROR MESSAGE]: {partitionResponse.text}")
            self.logger.info(f"[LANDING ENTITY][DELETES][FALLBACK] {resource}: Fallback to standard offset based landing")
            try:
              self.getDeletesStandardOffset(resource, minChangeVersion, maxChangeVersion)
            except Exception as error:
              self.logger.error(f"[LANDING ENTITY][DELETES][FALLBACK] {resource}: {error}")
        elif totalCount == 0:
            self.logger.info(f"[LANDING ENTITY][DELETES] {resource}: No Deletes found")
        else:
            partitions, partitionSize = self.calculatePartitions(totalCount) # TODO: 2024-07-30: Can these variables be hardcoded for when the API does not return 'Total-Count' ???
            rangeSize = math.ceil(int(maxChangeVersion) / partitions) if partitions != 0 else 0
            partitionMaxChangeVersion = minChangeVersion
            for i in range(partitions + 1):
                try:
                    if self.stop_event.is_set():
                        entityRunError = f"[LANDING ENTITY][TIMEOUT][DELETES] {resource}: Timeout reached during fetch"
                        self.logger.error(f"{entityRunError}")
                        break
                    if partitionMaxChangeVersion < maxChangeVersion:
                        partitionMinChangeVersion, partitionMaxChangeVersion = self.updatePartitionVersions(partitionMinChangeVersion, partitionMaxChangeVersion, maxChangeVersion, rangeSize)
                        partitionMaxChangeVersion = min(partitionMaxChangeVersion, maxChangeVersion)
                        self.logger.info(f"[LANDING ENTITY][PROCESS PARTITIONS][IN PROGRESS] {resource} - Processing from {partitionMinChangeVersion} to {partitionMaxChangeVersion}")
                        changeData = {"changeVersion": partitionMinChangeVersion}
                        self.oea_engine.storage.write(changeDeletesFileUrl, json.dumps(changeData), True)
                        
                        partitionUrl = self.constructUrl(resource, partitionMinChangeVersion, partitionMaxChangeVersion, 'deletes')
                        partitionResponse = requests_session.get(f"{partitionUrl}&totalCount=True", headers={"Authorization": f"Bearer {self.getAccessToken()}"}, timeout=self.requests_timeout)
                        partitionTotalCount = int(partitionResponse.headers["Total-Count"])
                        batches = partitionTotalCount // self.batchLimit

                        # if debugMode:
                        #     self.logDebugInfo(resource, i, partitionMinChangeVersion, partitionMaxChangeVersion, batches, partitionTotalCount)
                        for j in range(batches + 1):
                            if not self.stop_event.is_set():
                                if time.time() - self.start_time >= self.timeout:
                                    self.logger.error(f"[LANDING ENTITY][TIMEOUT] {resource} - Batch Number {j}: Timeout reached during fetch. Executing cleanup.")
                                    self.stop_event.set()
                                    break
                                else:
                                    temp_output, errorFlag = self.landDeletesBatchOrPageDump(resource, partitionUrl, j, partitionMinChangeVersion)
                                    output = output + temp_output
                                    if errorFlag == -1:
                                        self.logger.error(f"[LANDING ENTITY] {resource} - Batch Number {j}: Unknown Error")
                                        raise Exception(f"[LANDING ENTITY] {resource} - Batch Number {j}: Unknown Error")
                        try:
                            deletes = json.dumps(output)
                            if len(output) > 0:
                                self.logger.info(f"[LANDING DELETES] {resource} Writing deletes; PARTITION: {partitionMinChangeVersion}")
                                self.writeToDeletesFile(resource, deletes)
                        except Exception as inner_error:
                            self.logger.error(f"[LANDING DELETES] {resource}; ERROR MESSAGE: {inner_error}")
                            raise Exception(f"[LANDING DELETES] {resource}; ERROR MESSAGE: {inner_error}")
                        partitionMaxChangeVersion += 1
                except Exception as error:
                    self.oea_engine.storage.write(changeDeletesFileUrl, json.dumps(changeData), True)
                    entityRunError = f"[LANDING ENTITY][DELETES] - {error}"
                    entityRunStatus = 'failed'
                    self.logger.exception(entityRunError)
                    break
                except KeyboardInterrupt:
                    self.oea_engine.storage.write(changeDeletesFileUrl, json.dumps(changeData), True)
                    entityRunError = f"[LANDING ENTITY][PROCESS PARTITIONS][KEYBOARD INTERRUPT] - {error}"
                    entityRunStatus = 'failed'
                    self.logger.error(entityRunError)
                    if self.single_district:
                        keyboardInterruptErrorPath = f"{self.transactional_root}{resource}/_landingLogs{self._get_table_partition(mode=self.framework_mode)}/keyboardInterrupt.json"
                    else:
                        path_split = path.split('/')
                        schema = path_split[-2]
                        table = path_split[-1]
                        path_root = "/".join(path_split[:-2])
                        keyboardInterruptErrorPath = f"{path_root}/_landingLogs/{schema}/{table}{self._get_table_partition(mode=self.framework_mode)}/keyboardInterrupt.json"
                    keyboardInterruptErrorMsg = entityRunError + "; [EXTRA-DETAILS]: " + str(changeData)
                    keyboardInterruptErrorMsg = {'KeyboardInterrupt': keyboardInterruptErrorMsg}
                    self.oea_engine.storage.write(self.oea_engine.to_url(keyboardInterruptErrorPath,
                                                               external=True,
                                                               lakehouse=None,
                                                               url_type='destination'), 
                                        json.dumps(keyboardInterruptErrorMsg), 
                                        True)
                    break
            if self.stop_event.is_set():
                entityRunStatus = 'failed'
                entityRunError = entityRunError + f"; [EXPECTED]: minChangeVersion = {minChangeVersion}, maxChangeVersion = {maxChangeVersion}"
        
        
        # TODO: 2025-07-04: Refactor for logging
        # raw_logs_url = self.error_logger.etl_logging_utilities.to_logs_url(
        #     f'{self.etl_raw_logs_root_path}/log_type=stageEntity/pipelineExecutionId={self.pipelineExecutionId}/rawLogs-landing-{self.logsRandomSuffix}.json')
        # self.error_logger.consolidate_logs(log_data = log_data, 
        #                                    log_type = 'stageEntity',
        #                                    raw_logs_path = raw_logs_url)

    def writeToDeletesFile(self, resource, deletes):
        if self.single_district:
            path = f"{self.transactional_root}{resource}/delete_batch_data{self._get_table_partition(mode=self.framework_mode)}/data_{self.sessionTimestamp}_{self.districtId}_{uuid.uuid4().hex[:12]}.json"
        else:
            path = f"{self.transactional_root}/delete_batch_data{resource}{self._get_table_partition(mode=self.framework_mode)}/data_{self.sessionTimestamp}_{self.districtId}_{uuid.uuid4().hex[:12]}.json"
        self.oea_engine.storage.write(self.oea_engine.to_url(path=path, 
                                                   external=True, 
                                                   url_type='destination', 
                                                   lakehouse=None),
                            deletes,
                            True)

    def landEntityWithChangeVersion(self, input_tuple):
        self.init_thread_local_vars()
        entity, minChangeVersion, maxChangeVersion, debugMode, fetchHistory, landType, requestedUrls,intra_threading = input_tuple
        resource = entity['resource']
        relationalResourceMinChangeVersion, countResourceMinChangeVersion = self.getChangeVersion(resource, minChangeVersion) if self.minChangeVer is None else minChangeVersion
        
        if self.lakeType is None or self.lakeType.lower() == 'relational-db' or self.lakeType.lower() == 'relational-db-and-recordcount':            
            resourceMinChangeVersion = relationalResourceMinChangeVersion
            if fetchHistory:
                resourceMinChangeVersion = "0"
            if landType == 'delta_and_delete' or landType == 'delta':
              self.landEntity(resource, resourceMinChangeVersion, maxChangeVersion, debugMode, requestedUrls,intra_threading)
            if landType == 'delta_and_delete' or landType == 'delete' or landType == 'delete_history':
                if landType == 'delete_history':
                    resourceMinChangeVersion = "0"
                self.getDeletes(resource, resourceMinChangeVersion, maxChangeVersion)
                # if len(deletes.json()):
                #     self.logger.info(f"[LANDING WITH CHANGE VERSION] DELETES: Writing deletes for the resource: {entity.get('resource')}")
                #     self.writeToDeletesFile(resource, deletes)
        elif self.lakeType.lower() == 'recordcount' or self.lakeType.lower() == 'relational-db-and-recordcount':
            resourceMinChangeVersion = countResourceMinChangeVersion
            self.landEntityCounts(resource, resourceMinChangeVersion, maxChangeVersion)
            
    def writeToChangeFile(self, changeVersionLine, changeVersionResourceName):
        try:
            if self.single_district:
                changeFilePath = f"{self.transactional_root_of_counts}/_changeFiles{changeVersionResourceName}/changeFile.json"
            else:
                changeFilePath = f"{self.transactional_root_of_counts}/_checkpoints{changeVersionResourceName}{self._get_table_partition(mode=self.framework_mode, path_type='checkpoints')}/changeCountFile.json"
            self.oea_engine.storage.write(self.oea_engine.to_url(path=changeFilePath, 
                                                         external=True, 
                                                         url_type='destination', 
                                                         lakehouse=None), 
                                json.dumps(changeVersionLine), 
                                True)
        except Exception as error:
            raise Exception(error)
    
    def landEntities(self, entities_dict = 'All', debugMode = False, fetchHistory = False, thread_max_workers = None, landType = 'delta_and_delete',requestedUrls = dict()):
        if entities_dict == 'All':
            entities_dict = self.getEntities()
            entities = entities_dict = self.construct_entities_dict(entities=entities_dict)
            entities = self.getSpecifiedEntities(entities_dict)
        elif requestedUrls != dict():
            entities = list(requestedUrls.keys())
            entities = self.getSpecifiedEntities(entities_dict)
        else:
            entities_dict = self.construct_entities_dict(entities=entities_dict)
            entities = self.getSpecifiedEntities(entities_dict)
        self._set_defaults_by_lake_type()
        self.init_thread_local_vars()
        changeVersion, changeVersionResponseStatus = self.getChangeQueryVersion()
        if changeVersionResponseStatus < 400:
            # FIXME - Temporary fix for oldestChangeVersion casing
            try:
                minChangeVersion = changeVersion['OldestChangeVersion'] if self.minChangeVer == None else int(self.minChangeVer)
                maxChangeVersion = changeVersion['NewestChangeVersion'] if self.maxChangeVer == None else int(self.maxChangeVer)
            except:
                minChangeVersion = changeVersion['oldestChangeVersion'] if self.minChangeVer == None else int(self.minChangeVer)
                maxChangeVersion = changeVersion['newestChangeVersion'] if self.maxChangeVer == None else int(self.maxChangeVer)
        else:
            minChangeVersion = None
            maxChangeVersion = None
        if (self.lakeType is not None) and (self.lakeType.lower() == 'recordcount'):
            self.entityRunTypesList = inter_entities = entities
            intra_entities = []
        else:
            # Use 'odsMaxConcurrency' if it exists, otherwise default to 4
            self.setEntitiesRunTypes(entities_dict, getattr(self, 'odsMaxConcurrency', 4))
            inter_entity_list = [list(item.keys())[0] for item in self.entityRunTypesList if list(item.values())[0] != 'long']
            intra_entity_list = [list(item.keys())[0] for item in self.entityRunTypesList if list(item.values())[0] == 'long']
            inter_entities = [item for item in entities if item[0]['resource'] in inter_entity_list]
            intra_entities = [item for item in entities if item[0]['resource'] in intra_entity_list]

        if self.threadMode:
            #Inter Entity Threading Implementation
            try:
                with concurrent.futures.ThreadPoolExecutor(max_workers = thread_max_workers) as tpe:
                    # FIXME: 2024-05-27: No Performance Gain (Thread Pool Automatically Allocates Tasks Efficiently)
                    self.logger.info(f"[LANDING ENTITIES WITH THREADS] Entered Thread Pool")
                    self.init_thread_local_vars()
                    futures = list()
                    for entity, entityRunType in inter_entities:
                            future = tpe.submit(self.landEntityWithChangeVersion,(entity, minChangeVersion, maxChangeVersion,debugMode, fetchHistory, landType, requestedUrls.get(entity['resource'], []),False))
                            futures.append(future)
                    for future in concurrent.futures.as_completed(futures):
                        try:
                            future.result()  # If there was an exception in the thread, it will be raised here
                        except Exception as e:
                            self.logger.exception(f"Error in thread execution: {e}")
            except Exception as thread_pool_error:
                self.logger.exception(f"Thread Pool Error: {thread_pool_error}")
            finally:
                self.increment_thread_pool_num()
                self.closeAllSessions()
            #Intra Entity Threading Implementation
            for entity, RunType in intra_entities:
                input_tuple = entity, minChangeVersion, maxChangeVersion,debugMode, fetchHistory, landType, requestedUrls.get(entity['resource'], []),True
                self.landEntityWithChangeVersion(input_tuple)

        if (self.lakeType is not None) and (self.lakeType.lower() == 'recordcount' or self.lakeType.lower() == 'relational-db-and-recordcount'):
            path = self.transactional_root_of_counts
            if self.single_district:
                filepath = f"{path}/delta_batch_data{self._get_table_partition(mode=self.framework_mode)}/data_{self.sessionTimestamp}_{self.districtId}_{uuid.uuid4().hex[:12]}.json"
            else:
                path_split = path.split('/')
                schema = path_split[-2]
                table = path_split[-1]
                path_root = "/".join(path_split[:-2])
                filepath = f"{path_root}/delta_batch_data/{schema}/{table}{self._get_table_partition(mode=self.framework_mode)}/data_{self.sessionTimestamp}_{self.districtId}_{uuid.uuid4().hex[:12]}.json"                
            try:
                self.logger.info(f"[LANDING ENTITIES COUNTS]: Dumping Actual Data")
                entityCountsDataJsonLinesStr = "".join([json.dumps(line) + "\n" for line in self.entityCountsDataJsonLines])
                self.oea_engine.storage.write(self.oea_engine.to_url(path=filepath, 
                                                         external=True, 
                                                         url_type='destination', 
                                                         lakehouse=None), entityCountsDataJsonLinesStr, True)
            except Exception as error:
                self.logger.exception(error)
            else:
                try:
                    self.logger.info(f"[LANDING ENTITIES COUNTS]: Dumping Change Data")
                    if len(self.entityCountsChangeVersionsJsonLines) > 0:
                        try:
                            with concurrent.futures.ThreadPoolExecutor(max_workers = 16) as tpe:
                                for changeVersionLine in self.entityCountsChangeVersionsJsonLines:
                                    changeVersionResourceName = changeVersionLine['edfiResourceName']
                                    tpe.submit(self.writeToChangeFile, changeVersionLine, changeVersionResourceName)
                        except Exception as thread_pool_error:
                            self.logger.exception(thread_pool_error)
                        finally:
                            self.increment_thread_pool_num()
                            self.closeAllSessions()
                except Exception as error:
                    self.logger.exception(error)

    def getChangeVersion(self, resource, default):
        relationalChangeVersion = -1
        countsChangeVersion = -1
        if self.lakeType is None or self.lakeType.lower() == 'relational-db' or self.lakeType.lower() == 'relational-db-and-recordcount':
            if self.single_district:
                path = f"{self.transactional_root}{resource}/changeFile.json"
            else:
                path = f"{self.transactional_root}/_checkpoints{resource}{self._get_table_partition(mode=self.framework_mode, path_type='checkpoints')}/changeFile.json"               
            if self.oea_engine.storage.exists(self.oea_engine.to_url(path=path, 
                                                             external=True, 
                                                             url_type='destination', 
                                                             lakehouse=None)):
                relationalChangeVersion = json.loads(self.oea_engine.storage.read_file_chunk(self.oea_engine.to_url(path=path, 
                                                         external=True, 
                                                         url_type='destination', 
                                                         lakehouse=None)))['changeVersion']
            else:
                relationalChangeVersion = default
        if (self.lakeType is not None) and (self.lakeType.lower() == 'recordcount' or self.lakeType.lower() == 'relational-db-and-recordcount'):
            if self.single_district:
                path = f"{self.transactional_root_of_counts}/_changeFiles{resource}/changeFile.json"
            else:
                path = f"{self.transactional_root_of_counts}/_checkpoints{resource}{self._get_table_partition(mode=self.framework_mode, path_type='checkpoints')}/changeCountFile.json"

            if self.oea_engine.storage.exists(self.oea_engine.to_url(path=path, 
                                                             external=True, 
                                                             url_type='destination', 
                                                             lakehouse=None)
                                     ):
                countsChangeVersion = json.loads(self.oea_engine.storage.read_file_chunk(self.oea_engine.to_url(path=path, 
                                                         external=True, 
                                                         url_type='destination', 
                                                         lakehouse=None)))['changeVersion']
            else:
                countsChangeVersion = default
        return relationalChangeVersion, countsChangeVersion

    def getCurrentSchoolYear(self, resource, path):
        if self.oea_engine.storage.exists(self.oea_engine.to_url(path=path, 
                                                         external=True, 
                                                         url_type='destination', 
                                                         lakehouse=None)):
            return json.loads(self.oea_engine.storage.read_file_chunk(self.oea_engine.to_url(path=path, 
                                                         external=True, 
                                                         url_type='destination', 
                                                         lakehouse=None)))['currentSchoolYear']
        else:
            return None

    def processCurrentSchoolYear(self, output, path, resource):
        tempDf = pd.DataFrame(output)
        tempDf = tempDf[tempDf['currentSchoolYear'] == True]
        currentSchoolYearTag = {}
        currentSchoolYearTag['currentSchoolYear'] = str(tempDf['schoolYear'].values[0])
        if self.single_district:
            currentSchoolYearLogsPath = f"{path}/_landingLogs{self._get_table_partition(mode=self.framework_mode)}/currentSchoolYear.json"
        else:
            path_split = path.split('/')
            schema = path_split[-2]
            table = path_split[-1]
            path_root = "/".join(path_split[:-2])
            currentSchoolYearLogsPath = f"{path_root}/_landingLogs/{schema}/{table}{self._get_table_partition(mode=self.framework_mode)}/currentSchoolYear.json"
        self.oea_engine.storage.write(self.oea_engine.to_url(path=currentSchoolYearLogsPath, 
                                                   external=True, 
                                                   url_type='destination', 
                                                   lakehouse=None), 
                            json.dumps(currentSchoolYearTag), 
                            True)
        if self.single_district:
            currentSchoolYearPath = f"{self.transactional_root}{resource}/currentSchoolYear.json"
        else:
            currentSchoolYearPath = f"{self.transactional_root}/_checkpoints{resource}{self._get_table_partition(mode=self.framework_mode, path_type='checkpoints')}/currentSchoolYear.json"               

        currentSchoolYear = self.getCurrentSchoolYear(resource=resource, path=currentSchoolYearPath)
        return currentSchoolYear, currentSchoolYearPath, currentSchoolYearTag

    
    def landEntityCounts(self, resource, minChangeVersion, maxChangeVersion,intra_threading=False):
        self.logger.info(f"[LANDING ENTITY] initiating {resource}")
        # self.logger.info(f"[LANDING ENTITY] HERE with IntraThreading = {intra_threading}")
        self.init_thread_local_vars()
        start_time = datetime.now()
        entityRunError = 'NA'
        entityRunStatus = 'success'
        total_data_size = 0
        errorFlag = False
        
        path = f"{self.transactional_root_of_counts}{resource}"
        requests_session = self.getSession()

        incremental_count_url = self.constructUrl(resource, minChangeVersion, maxChangeVersion)
        full_count_url = self.constructUrl(resource, 0, maxChangeVersion)
        
        incremental_count_response = self.getTotalCountResponse(requests_session, incremental_count_url)
        full_count_response = self.getTotalCountResponse(requests_session, full_count_url)
        try:
            if incremental_count_response.status_code == 404:
                error_msg = f'[RESOURCE NOT FOUND][404] {resource} not found; URL: {incremental_count_url}'
                self.logger.error(error_msg)
                raise Exception(error_msg)
            incremental_total_count = int(incremental_count_response.headers["Total-Count"])
            full_total_count = int(full_count_response.headers["Total-Count"])
            self.logger.info(f'[LANDING ENTITY] {resource}: TOTAL RECORD COUNT (EXPECTED) - {incremental_total_count} b/w the following versions {str(minChangeVersion)} and {str(maxChangeVersion)}')
            self.logger.info(f'[LANDING ENTITY] {resource}: TOTAL RECORD COUNT (EXPECTED) - {full_total_count} b/w the following versions {str(0)} and {str(maxChangeVersion)}')

        except Exception as error:
            self.logger.error(f"{incremental_count_url}:::{error}")
            errorFlag = True
        else:
            try:
                # FIXME: 2024-09-26: Under Review
                temp_entityType = resource.split('/')[1].lower()
                temp_entityName = resource.split('/')[-1]
                resource = f"/{temp_entityType}/{temp_entityName}"
                data_dict = {
                             'system': 'Ed-Fi',
                             "edfiInstanceIdHash": getattr(self, "edfiInstanceIdHash", "NA"),
                             'edfiResourceName': resource,
                             'edfiEntityType': resource.split('/')[1],
                             'edfiEntityName': resource.split('/')[-1],
                             'originalEntityName': resource.split('/')[-1],
                             'minChangeVersion': str(minChangeVersion),
                             'maxChangeVersion': str(maxChangeVersion),
                             'numCurrentRecords': str(full_count_response.headers.get("Total-Count", -999)),
                             'numModifiedOrDeletedRecords': str(incremental_count_response.headers.get("Total-Count", -999)),
                             'timestamp': datetime.utcnow().strftime('%Y%m%d%H%M%S')
                             }
                self.entityCountsDataJsonLines.append(data_dict)  
            except Exception as error:
                self.logger.error(f"[LAND ENTITY][COUNTS][DUMPING] {resource}: {error}")
                errorFlag = True
        if errorFlag == True:
            changeVersionToLog = minChangeVersion
        else:
            changeVersionToLog = maxChangeVersion
        changeData = {"system": 'Ed-Fi',
                        "edfiResourceName": resource,
                        "edfiEntityType": resource.split('/')[1],
                        "edfiEntityName": resource.split('/')[-1],
                        "originalEntityName": resource.split('/')[-1],
                        "timestamp": datetime.utcnow().strftime('%Y%m%d%H%M%S'),
                        "changeVersion": changeVersionToLog,
                        }
        self.entityCountsChangeVersionsJsonLines.append(changeData)
            
    def landEntity(self, resource, minChangeVersion, maxChangeVersion, debugMode=False, requestedUrls=list(),intra_threading=False):
        self.logger.info(f"[LANDING ENTITY] initiating {resource}")
        self.logger.info(f"[LANDING ENTITY] HERE with IntraThreading = {intra_threading}")
        self.init_thread_local_vars()
        start_time = datetime.now()
        entityRunError = 'NA'
        entityRunStatus = 'success'
        path = f"{self.transactional_root}{resource}"
        requests_session = self.getSession()
        minWriteBatchSize = self.batchLimit
        outputStringsBatch = str()
        batchedDataSize = 0
        total_count = -1
        partitionMinChangeVersion = minChangeVersion

        url = self.constructUrl(resource, minChangeVersion, maxChangeVersion)
        total_count_response = self.getTotalCountResponse(requests_session, url)
        failedBatchUrls = []
        total_data_size = 0

        if requestedUrls:
            total_data_size, failedBatchUrls = self.processRequestedUrls(requests_session = requests_session,
                                                                           resource = resource,
                                                                           path = path,
                                                                           requestedUrls = requestedUrls,
                                                                           failedBatchUrls = failedBatchUrls)
        else:
            try:
                if total_count_response.status_code == 404:
                    error_msg = f'[RESOURCE NOT FOUND][404] {resource} not found; URL: {url}'
                    self.logger.error(error_msg)
                    raise Exception(error_msg)
                # total_count = int(total_count_response.headers["Total-Count"])
                total_count = int(total_count_response.headers.get("Total-Count", -1))
                if total_count == -1:
                    raise Exception(f"Total-Count not found in headers; HEADER: {str(total_count_response.headers)}")
                self.logger.info(f'[LANDING ENTITY] {resource}: TOTAL RECORD COUNT (EXPECTED) - {total_count} b/w the following versions {str(minChangeVersion)} and {str(maxChangeVersion)}')
                minWriteBatchSize = self.determineMinWriteBatchSize(total_count)
                outputStringsBatch = str()
            except Exception as error:
                entityRunError, entityRunStatus, total_data_size = self.handleTotalCountError(resource, error)
            if entityRunStatus == 'success' or resource == '/ed-fi/schoolYearTypes':
                try:
                    partitionMinChangeVersion, partitionMaxChangeVersion = minChangeVersion, minChangeVersion
                    partitions, partitionSize = self.calculatePartitions(total_count)
                    if total_count == 0 and partitions == 0:
                        self.logger.info(f'[LANDING ENTITY] {resource}: No new / updated items b/w the following versions {str(minChangeVersion)} and {str(maxChangeVersion)}')
                    else:
                        total_data_size, partitionMinChangeVersion, failedBatchUrls, entityRunStatus, entityRunError = self.processPartitions(
                                                                                                    requests_session = requests_session,
                                                                                                    resource = resource,
                                                                                                    path = path,
                                                                                                    partitions = partitions,
                                                                                                    partitionSize = partitionSize,
                                                                                                    resourceTotalCount = total_count,
                                                                                                    minChangeVersion = minChangeVersion,
                                                                                                    maxChangeVersion = maxChangeVersion,
                                                                                                    partitionMinChangeVersion = partitionMinChangeVersion,
                                                                                                    partitionMaxChangeVersion = partitionMaxChangeVersion,
                                                                                                    debugMode = debugMode,
                                                                                                    minWriteBatchSize = minWriteBatchSize,
                                                                                                    outputStringsBatch = outputStringsBatch,
                                                                                                    failedBatchUrls = failedBatchUrls,
                                                                                                    intra_threading = intra_threading)
                except ZeroDivisionError as error:
                    entityRunError, entityRunStatus, total_data_size = self.handleZeroDivisionError(resource, error)
                except Exception as error:
                    if resource == '/ed-fi/schoolYearTypes':
                        total_data_size, failedBatchUrls, entityRunStatus, entityRunError = self.handleSchoolYearTypesFallback(resource, minChangeVersion, maxChangeVersion, path, outputStringsBatch, failedBatchUrls, error)
                    else:
                        entityRunError, entityRunStatus, total_data_size = self.handleGenericError(resource, error, minChangeVersion, maxChangeVersion, partitionMinChangeVersion, path, total_data_size, failedBatchUrls)

        with self.lock:
            self.failedBatchUrls[resource] = failedBatchUrls

        end_time = datetime.now()
        entityRunError = self.updateFinalChangeVersion(resource, entityRunStatus, entityRunError,total_data_size, path, minChangeVersion, maxChangeVersion, partitionMinChangeVersion)
        # self.recordVersioningInfo(resource, path, total_count, total_data_size, minChangeVersion, maxChangeVersion, entityRunStatus, partitionMinChangeVersion)
        self.logExecutionDetails(resource, total_count, total_data_size, entityRunStatus, entityRunError, start_time, end_time)

    def constructUrl(self, resource, minChangeVersion, maxChangeVersion, operationsType = 'delta'):
        if self.dataManagementUrl.endswith('/'):
            self.dataManagementUrl = self.dataManagementUrl[:-1]
        if operationsType == 'deletes':
            if minChangeVersion is None and maxChangeVersion is None:
                return f"{self.dataManagementUrl}{resource}/deletes?MinChangeVersion=0"
            else:
                return f"{self.dataManagementUrl}{resource}/deletes?MinChangeVersion={minChangeVersion}&MaxChangeVersion={maxChangeVersion}"
        else:
            if minChangeVersion is None and maxChangeVersion is None:
                return f"{self.dataManagementUrl}{resource}?totalCount=true"
            else:
                return f"{self.dataManagementUrl}{resource}?MinChangeVersion={minChangeVersion}&MaxChangeVersion={maxChangeVersion}&totalCount=true"

    def getTotalCountResponse(self, requests_session, url):
        return requests_session.get(url, headers={"Authorization": f"Bearer {self.getAccessToken()}"}, timeout=self.requests_timeout)

    def processRequestedUrls(self, requests_session, resource, path, requestedUrls, failedBatchUrls):
        total_data_size = 0
        self.logger.info(f"[LANDING ENTITY]: Landing data for the urls - {len(requestedUrls)}")
        for url in requestedUrls:
            data = requests_session.get(url, headers={"Authorization": f"Bearer {self.getAccessToken()}"}, timeout=self.requests_timeout)
            if data.status_code < 400:
                total_data_size = self.write_data_to_file(path, data.text, total_data_size)
            else:
                self.logger.error(f"[LANDING ENTITY] There was an error retrieving batch data for {resource}")
                failedBatchUrls.append(url)
        return total_data_size, failedBatchUrls

    def handleTotalCountError(self, resource, error):
        self.logger.error(f"[LANDING ENTITY] {resource}: 404 or Total-Count not present")
        entityRunError = str(error)
        entityRunStatus = 'failed'
        total_data_size = -1
        return entityRunError, entityRunStatus, total_data_size

    def determineMinWriteBatchSize(self, total_count):
        if total_count < 100000:
            return 10000
        elif total_count > 2000000:
            return 200000
        else:
            return total_count // 10

    def calculatePartitions(self, total_count):
        if total_count >= 0 and total_count <= 1000:
            partitionSize = 200
        elif total_count > 1000 and total_count <= 10000:
            partitionSize = 1000
        elif total_count > 10000 and total_count <= 20000:
            partitionSize = 5000
        elif total_count > 20000 and total_count <= 100000:
            partitionSize = 10000
        elif total_count > 100000 and total_count <= 1000000:
            partitionSize = 25000
        else:
            partitionSize = 50000
        partitions = math.ceil(int(total_count) / partitionSize)
        return partitions, partitionSize

    def returnBatchedDataMaxDuration(self, resourceTotalCount):
        if resourceTotalCount > 1000000:
            return 600
        else:
            return 300

    def processPartitions(self, requests_session, resource, path, partitions, partitionSize, resourceTotalCount, minChangeVersion, maxChangeVersion, partitionMinChangeVersion, partitionMaxChangeVersion, debugMode, minWriteBatchSize, outputStringsBatch, failedBatchUrls , intra_threading):
        if not hasattr(self.thread_local, 'accessToken'):
            self.thread_local.accessToken = self.getAccessToken()
        #self.init_thread_local_vars()
        self.number_of_workers_avg = []
        total_data_size = 0
        batchedDataSize = 0
        entityRunError = 'NA'
        entityRunStatus = 'success'
        if self.single_district:
            changeFilePath = f"{path}/changeFile.json"
        else:
            path_split = path.split('/')
            schema = path_split[-2]
            table = path_split[-1]
            path_root = "/".join(path_split[:-2])
            changeFilePath = f"{path_root}/_checkpoints/{schema}/{table}{self._get_table_partition(mode=self.framework_mode, path_type='checkpoints')}/changeFile.json"


        rangeSize = math.ceil(int(maxChangeVersion) / partitions)
        partitionStateClockStartTime = time.time()
        partitionStateClockTimeout = self.returnBatchedDataMaxDuration(resourceTotalCount)
        if intra_threading == False:
            self.number_of_workers_avg.append(1)
            self.sharedEntityBatches[resource] = {'outputStringsBatch': outputStringsBatch,
                                                  'batchedDataSize': batchedDataSize}

            self.threadEntityBatches[resource] = {'data': dict(), 
                                                  'metadata': dict()}
            
            for i in range(partitions + 1):
                try:
                    if self.stop_event.is_set():
                        entityRunError = f"[LANDING ENTITY][TIMEOUT] {resource} - Successfully landed data till changeVersion: {partitionMinChangeVersion}: Timeout reached during fetch"
                        entityRunError = f"[LANDING ENTITY][TIMEOUT] {resource} - Total Records Landed = (Complete Landing Till {partitionMinChangeVersion} + Partial Landing Till {partitionMaxChangeVersion}) = {total_data_size}"
                        self.logger.error(f"{entityRunError}. Executing cleanup.")
                        break
                    if partitionMaxChangeVersion < maxChangeVersion:
                        partitionMinChangeVersion, partitionMaxChangeVersion = self.updatePartitionVersions(partitionMinChangeVersion, partitionMaxChangeVersion, maxChangeVersion, rangeSize)
                        partitionMaxChangeVersion = min(partitionMaxChangeVersion, maxChangeVersion)
                        self.threadEntityBatches[resource]['data'][partitionMinChangeVersion] = {'outputStringsBatch': str(), 'batchedDataSize': 0}
                        self.threadEntityBatches[resource]['metadata'][partitionMinChangeVersion] = {'partitionStartTotalCount': 0}
                        
                        self.logger.info(f"[LANDING ENTITY][PROCESS PARTITIONS][IN PROGRESS] {resource} - Processing from {partitionMinChangeVersion} to {partitionMaxChangeVersion}")
                        changeData = {"changeVersion": partitionMinChangeVersion}
                        
                        self.thread_local.changeDataVersions[resource] = changeData
                        if time.time() - partitionStateClockStartTime >= partitionStateClockTimeout:
                            outputStringsBatch, batchedDataSize = self.dumpBufferToFileWithChangeVersion(resource = resource,
                                                                                                        path = path,
                                                                                                        outputStringsBatch = outputStringsBatch,
                                                                                                        changeData = changeData,
                                                                                                        changeFilePath = changeFilePath,
                                                                                                        batchedDataSize = batchedDataSize,
                                                                                                        bufferTimeout = True,
                                                                                                        bufferMaxSize = False,
                                                                                                        partitionStateClockTimeout = partitionStateClockTimeout)
                            partitionStateClockStartTime = time.time()
                        partitionUrl = self.constructUrl(resource, partitionMinChangeVersion, partitionMaxChangeVersion)
                        partitionResponse = requests_session.get(partitionUrl, headers={"Authorization": f"Bearer {self.getAccessToken()}"}, timeout=self.requests_timeout)
                        partitionTotalCount = int(partitionResponse.headers["Total-Count"])
                        batches = partitionTotalCount // self.batchLimit

                        if debugMode:
                            self.logDebugInfo(resource, i, partitionMinChangeVersion, partitionMaxChangeVersion, batches, partitionTotalCount)
                        for j in range(batches + 1):
                            if not self.stop_event.is_set():
                                if time.time() - self.start_time >= self.timeout:
                                    self.logger.error(f"[LANDING ENTITY][TIMEOUT] {resource} - Batch Number {j}: Timeout reached during fetch. Executing cleanup.")
                                    self.stop_event.set()
                                    break
                                else:
                                    total_data_size, outputStringsBatch, batchedDataSize, failedBatchUrls = self.landBatchOrPageAndDump(requests_session, resource, path, partitionUrl, j, outputStringsBatch, minWriteBatchSize, total_data_size, batchedDataSize, failedBatchUrls, partitionMinChangeVersion)
                        
                        batchUrl = f"{partitionUrl}&totalCount=True"
                        partitionStartTotalCountResponse = requests_session.get(batchUrl, headers={"Authorization": f"Bearer {self.getAccessToken()}"}, timeout=self.requests_timeout)
                        partitionStartTotalCount = partitionStartTotalCountResponse.headers.get('Total-Count', -1)
                        if self.threadEntityBatches[resource]['metadata'][partitionMinChangeVersion]['partitionStartTotalCount'] == partitionStartTotalCount:
                            self.logger.info(f'[LANDING ENTITY][PROCESS PARTITIONS][TOTAL COUNT MATCH]: partitionMinChangeVersion: {partitionMinChangeVersion}; [IS MATCHED]: True')
                        else:
                            partitionTotalCountMisMatchErrorMsg = f'[LANDING ENTITY][PROCESS PARTITIONS][TOTAL COUNT MATCH]: partitionMinChangeVersion: {partitionMinChangeVersion}; [IS MATCHED]: False'
                            self.logger.error(partitionTotalCountMisMatchErrorMsg)
                            raise Exception(partitionTotalCountMisMatchErrorMsg)

                        partitionMaxChangeVersion += 1
                except Exception as error:
                    self.oea_engine.storage.write(self.oea_engine.to_url(path=changeFilePath, 
                                                   external=True, 
                                                   url_type='destination', 
                                                   lakehouse=None), json.dumps(changeData), True)
                    entityRunError = f"[LANDING ENTITY][PROCESS PARTITIONS] - {error}"
                    entityRunStatus = 'failed'
                    self.logger.exception(entityRunError)
                    break
                except KeyboardInterrupt:
                    self.oea_engine.storage.write(self.oea_engine.to_url(path=changeFilePath, 
                                                   external=True, 
                                                   url_type='destination', 
                                                   lakehouse=None), json.dumps(changeData), True)
                    entityRunError = f"[LANDING ENTITY][PROCESS PARTITIONS][KEYBOARD INTERRUPT] - {error}"
                    entityRunStatus = 'failed'
                    self.logger.error(entityRunError)
                    if self.single_district:
                        keyboardInterruptErrorPath = f"{path}/_landingLogs{self._get_table_partition(mode=self.framework_mode)}/keyboardInterrupt.json"
                    else:
                        path_split = path.split('/')
                        schema = path_split[-2]
                        table = path_split[-1]
                        path_root = "/".join(path_split[:-2])
                        keyboardInterruptErrorPath = f"{path_root}/_landingLogs/{schema}/{table}{self._get_table_partition(mode=self.framework_mode)}/keyboardInterrupt.json"
                    keyboardInterruptErrorMsg = entityRunError + "; [EXTRA-DETAILS]: " + str(changeData)
                    keyboardInterruptErrorMsg = {'KeyboardInterrupt': keyboardInterruptErrorMsg}
                    self.oea_engine.storage.write(self.oea_engine.to_url(path=keyboardInterruptErrorPath, 
                                                   external=True, 
                                                   url_type='destination', 
                                                   lakehouse=None), json.dumps(keyboardInterruptErrorMsg), True)
                    break
            if outputStringsBatch:
                self.dumpBufferToFile(path, outputStringsBatch)
            if self.stop_event.is_set():
                entityRunStatus = 'failed'
                entityRunError = entityRunError + f"; [EXPECTED]: minChangeVersion = {minChangeVersion}, maxChangeVersion = {maxChangeVersion}"
            return total_data_size, partitionMinChangeVersion, failedBatchUrls, entityRunStatus, entityRunError
        elif intra_threading == True:
            self.logger.info("[LANDING ENTITY][PROCESS PARTITIONS] ENTERED INTRA THREADING")

            outputStringsBatch =  str()
            shared_data = [outputStringsBatch, total_data_size, batchedDataSize, failedBatchUrls]
            self.logger.info(f"[LANDING ENTITY][PROCESS PARTITIONS] Shared data : OS:{shared_data[0]},TDS:{shared_data[1]},BDS:{shared_data[2]},FBU:{shared_data[3]}")
            condition = threading.Condition()
            #self.workersMaxLimit = 32
            threads = [CustomThread(condition, i, self.init_thread_local_vars) for i in range(self.workersMaxLimit)]
            try:
                thread_map = {i: thread for i, thread in enumerate(threads)}

                for thread in threads:
                    thread.start()

                task_durations = [0] * self.workersMaxLimit
                offset = 0
                workers = 3
                self.threadEntityBatches[resource] = {'data': dict(), 
                                                      'metadata': dict()}
                for i in range(partitions + 1):
                    try:
                        # outputStringsBatch = outputStringsBatch or str()
                        # shared_data = [outputStringsBatch, total_data_size, batchedDataSize, failedBatchUrls]
                        if self.stop_event.is_set():
                            entityRunError = f"[LANDING ENTITY][TIMEOUT] {resource} - Successfully landed data till changeVersion: {partitionMinChangeVersion}: Timeout reached during fetch"
                            entityRunError = f"[LANDING ENTITY][TIMEOUT] {resource} - Total Records Landed = (Complete Landing Till {partitionMinChangeVersion} + Partial Landing Till {partitionMaxChangeVersion}) = {total_data_size}"
                            self.logger.error(f"{entityRunError}. Executing cleanup.")
                            for thread in threads:
                                thread.shutdown()
                                thread.join()
                            break

                        if partitionMaxChangeVersion < maxChangeVersion:
                            partitionMinChangeVersion, partitionMaxChangeVersion = self.updatePartitionVersions(partitionMinChangeVersion, partitionMaxChangeVersion, maxChangeVersion, rangeSize)
                            partitionMaxChangeVersion = min(partitionMaxChangeVersion, maxChangeVersion)
                            self.logger.info(f"[LANDING ENTITY][PROCESS PARTITIONS][IN PROGRESS] {resource} - Processing from {partitionMinChangeVersion} to {partitionMaxChangeVersion}")
                            changeData = {"changeVersion": partitionMinChangeVersion}

                            self.thread_local.changeDataVersions[resource] = changeData

                            if time.time() - partitionStateClockStartTime >= partitionStateClockTimeout:
                                # TODO: 2024-07-24: Evaluate - Potential reason for duplicates
                                outputStringsBatch, batchedDataSize = self.dumpBufferToFileWithChangeVersion(resource=resource,
                                                                                                            path=path,
                                                                                                            outputStringsBatch=outputStringsBatch,
                                                                                                            changeData=changeData,
                                                                                                            changeFilePath=changeFilePath,
                                                                                                            batchedDataSize=batchedDataSize,
                                                                                                            bufferTimeout=True,
                                                                                                            bufferMaxSize=False,
                                                                                                            partitionStateClockTimeout=partitionStateClockTimeout)
                                partitionStateClockStartTime = time.time()

                            partitionUrl = self.constructUrl(resource, partitionMinChangeVersion, partitionMaxChangeVersion)
                            partitionResponse = requests_session.get(partitionUrl, headers={"Authorization": f"Bearer {self.getAccessToken()}"}, timeout=self.requests_timeout)
                            partitionTotalCount = int(partitionResponse.headers["Total-Count"])
                            batches = partitionTotalCount // self.batchLimit

                            if debugMode:
                                self.logDebugInfo(resource, i, partitionMinChangeVersion, partitionMaxChangeVersion, batches, partitionTotalCount)
                            self.sharedEntityBatches[resource] = {'outputStringsBatch': outputStringsBatch,
                                                                  'batchedDataSize': batchedDataSize}
                            self.threadEntityBatches[resource]['data'][partitionMinChangeVersion] = {'outputStringsBatch': str(), 'batchedDataSize': 0}
                            self.threadEntityBatches[resource]['metadata'][partitionMinChangeVersion] = {'partitionStartTotalCount': 0}
                            j = 0
                            if not self.stop_event.is_set():
                                if time.time() - self.start_time >= self.timeout:
                                    self.logger.error(f"[LANDING ENTITY][TIMEOUT] {resource} - Batch Number {j}: Timeout reached during fetch. Executing cleanup.")
                                    self.stop_event.set()
                                    break
                                else:
                                    with condition:
                                        worker_id = 0
                                        while (j < batches + 1):
                                            task = self.worker_function(requests_session, resource, path, partitionUrl, j, shared_data, minWriteBatchSize, worker_id, task_durations, changeData, partitionMinChangeVersion)
                                            thread_map[worker_id].assign_task(task)
                                            # batchUrl = f"{partitionUrl}&limit={self.batchLimit}&offset={j * self.batchLimit}"
                                            worker_id = worker_id + 1
                                            if worker_id == workers:
                                                worker_id = 0
                                            j = j + 1
                                        all_tasks_done = False
                                        while not all_tasks_done:
                                            self.logger.info(f"[LANDING ENTITY][NUM WORKERS] {resource}: {workers}")
                                            condition.wait(timeout = 10) # FIXME: 2024-07-05: @Harsh, @Viraj - TBR
                                            all_tasks_done = all(not thread.task_event.is_set() and len(thread.task_queue) == 0 for thread in threads)

                                        self.number_of_workers_avg.append(workers)
                                        avg_duration = sum(task_durations) / workers
                                        #FIXME Scaling issue
                                        task_durations = [0] * self.workersMaxLimit
                                        if avg_duration < self.workerTimeThreshold:
                                            workers = min(self.workersMaxLimit - 1, workers + 1)
                                        else:
                                            workers = max(self.workersMinLimit, workers - 1)
                            # FIXME: 2024-07-08: Under Review
                            bufferedPartitions = self.threadEntityBatches[resource]['data'].keys()
                            tempEntityRunError = self.sharedEntityBatches[resource].get('entityRunError', None)
                            if tempEntityRunError is not None:
                                raise Exception(tempEntityRunError)
                            for bufferedPartition in bufferedPartitions:
                                # TODO: 2024-07-24: Evaluate - Potential reason for duplicates (Unlikely)
                                try: 
                                    self.sharedEntityBatches[resource]['outputStringsBatch'] =  self.sharedEntityBatches[resource]['outputStringsBatch'] + self.threadEntityBatches[resource]['data'][bufferedPartition]['outputStringsBatch']
                                    self.sharedEntityBatches[resource]['batchedDataSize'] =  self.sharedEntityBatches[resource]['batchedDataSize'] + self.threadEntityBatches[resource]['data'][bufferedPartition]['batchedDataSize']
                                except Exception as sharedEntityError:
                                    self.logger.error(f"[LANDING ENTITY][PROCESS PARTITIONS] Error while updating sharedEntityBatches: {sharedEntityError}")
                                else:
                                    self.threadEntityBatches[resource]['data'][bufferedPartition]['outputStringsBatch'] = str()
                                    self.threadEntityBatches[resource]['data'][bufferedPartition]['batchedDataSize'] = 0

                            outputStringsBatch = self.sharedEntityBatches[resource]['outputStringsBatch']
                            batchedDataSize = self.sharedEntityBatches[resource]['batchedDataSize']

                            shared_data[0] = self.sharedEntityBatches[resource]['outputStringsBatch']
                            shared_data[2] = self.sharedEntityBatches[resource]['batchedDataSize']
                            batchUrl = f"{partitionUrl}&totalCount=True"
                            partitionStartTotalCountResponse = requests_session.get(batchUrl, headers={"Authorization": f"Bearer {self.getAccessToken()}"}, timeout=self.requests_timeout)
                            partitionStartTotalCount = partitionStartTotalCountResponse.headers.get('Total-Count', -1)
                            if self.threadEntityBatches[resource]['metadata'][partitionMinChangeVersion]['partitionStartTotalCount'] == partitionStartTotalCount:
                                self.logger.info(f'[LANDING ENTITY][PROCESS PARTITIONS][TOTAL COUNT MATCH]: partitionMinChangeVersion: {partitionMinChangeVersion}; [IS MATCHED]: True')
                            else:
                                partitionTotalCountMisMatchErrorMsg = f'[LANDING ENTITY][PROCESS PARTITIONS][TOTAL COUNT MATCH]: partitionMinChangeVersion: {partitionMinChangeVersion}; [IS MATCHED]: False'
                                self.logger.error(partitionTotalCountMisMatchErrorMsg)
                                raise Exception(partitionTotalCountMisMatchErrorMsg)

                            self.logger.info(f"[LANDING ENTITY][PROCESS PARTITIONS][INITIATING DUMP] {resource} - Processing from {partitionMinChangeVersion} to {partitionMaxChangeVersion}; Current Batch Size: {batchedDataSize}")
                            if batchedDataSize >= minWriteBatchSize:
                                outputStringsBatch, batchedDataSize = self.dumpBufferToFileWithChangeVersion(resource=resource,
                                                                                                                path=path,
                                                                                                                outputStringsBatch=outputStringsBatch,
                                                                                                                changeData=changeData,
                                                                                                                changeFilePath=changeFilePath,
                                                                                                                batchedDataSize=batchedDataSize,
                                                                                                                bufferTimeout=False,
                                                                                                                bufferMaxSize=True,
                                                                                                                partitionStateClockTimeout=partitionStateClockTimeout)
                            partitionMaxChangeVersion += 1 # TODO: 2024-07-24: Evaluate - Potential reason for duplicates
                    except Exception as error:
                        for thread in threads:
                            thread.shutdown()
                            thread.join()
                        self.oea_engine.storage.write(self.oea_engine.to_url(path=changeFilePath, 
                                                   external=True, 
                                                   url_type='destination', 
                                                   lakehouse=None), json.dumps(changeData), True)
                        entityRunError = f"[LANDING ENTITY][PROCESS PARTITIONS] - {error}"
                        entityRunStatus = 'failed'
                        self.logger.exception(entityRunError)

                        break
                    except KeyboardInterrupt:
                        self.oea_engine.storage.write(self.oea_engine.to_url(path=changeFilePath, 
                                                   external=True, 
                                                   url_type='destination', 
                                                   lakehouse=None), json.dumps(changeData), True)
                        entityRunError = f"[LANDING ENTITY][PROCESS PARTITIONS][KEYBOARD INTERRUPT] - {error}"
                        entityRunStatus = 'failed'
                        self.logger.error(entityRunError)
                        if self.single_district:
                            keyboardInterruptErrorPath = f"{path}/_landingLogs{self._get_table_partition(mode=self.framework_mode)}/keyboardInterrupt.json"
                        else:
                            path_split = path.split('/')
                            schema = path_split[-2]
                            table = path_split[-1]
                            path_root = "/".join(path_split[:-2])
                            keyboardInterruptErrorPath = f"{path_root}/_landingLogs/{schema}/{table}{self._get_table_partition(mode=self.framework_mode)}/keyboardInterrupt.json"
                        keyboardInterruptErrorMsg = entityRunError + "; [EXTRA-DETAILS]: " + str(changeData)
                        keyboardInterruptErrorMsg = {'KeyboardInterrupt': keyboardInterruptErrorMsg}
                        self.oea_engine.storage.write(self.oea_engine.to_url(path=keyboardInterruptErrorPath, 
                                                   external=True, 
                                                   url_type='destination', 
                                                   lakehouse=None), json.dumps(keyboardInterruptErrorMsg), True)
                        break
            finally:
                for thread in threads:
                    thread.shutdown()
                    thread.join()

            if outputStringsBatch != str():
                outputStringsBatch, batchedDataSize = self.dumpBufferToFileWithChangeVersion(resource=resource,
                                                                                            path=path,
                                                                                            outputStringsBatch=outputStringsBatch,
                                                                                            changeData=changeData,
                                                                                            changeFilePath=changeFilePath,
                                                                                            batchedDataSize=batchedDataSize,
                                                                                            bufferTimeout=False,
                                                                                            bufferMaxSize=False,
                                                                                            partitionStateClockTimeout=partitionStateClockTimeout)


            # if shared_data[0]:
            #     self.dumpBufferToFile(path, shared_data[0])
            if self.stop_event.is_set():
                entityRunStatus = 'failed'
                entityRunError = entityRunError + f"; [EXPECTED]: minChangeVersion = {minChangeVersion}, maxChangeVersion = {maxChangeVersion}"
            return total_data_size, partitionMinChangeVersion, failedBatchUrls, entityRunStatus, entityRunError





    def updatePartitionVersions(self, partitionMinChangeVersion, partitionMaxChangeVersion, maxChangeVersion, rangeSize):
        partitionMinChangeVersion = partitionMaxChangeVersion
        partitionMaxChangeVersion += rangeSize
        return partitionMinChangeVersion, partitionMaxChangeVersion

    def logDebugInfo(self, resource, partition_number, partitionMinChangeVersion, partitionMaxChangeVersion, batches, partitionTotalCount):
        self.logger.info(f"[LANDING ENTITY][DEBUG] {resource}: --- Partition Number         : {partition_number}")
        self.logger.info(f"[LANDING ENTITY][DEBUG] {resource}: --- Partition MinChangeVer   : {partitionMinChangeVersion}")
        self.logger.info(f"[LANDING ENTITY][DEBUG] {resource}: --- Partition MaxChangeVer   : {partitionMaxChangeVersion}")
        self.logger.info(f"[LANDING ENTITY][DEBUG] {resource}: --- Number of batches        : {batches}")
        self.logger.info(f"[LANDING ENTITY][DEBUG] {resource}: --- Number of partitions     : {partitionTotalCount}")

    def landBatchOrPageAndDump(self, requests_session, resource, path, partitionUrl, batch_number, outputStringsBatch, minWriteBatchSize, total_data_size, batchedDataSize,failedBatchUrls, partitionMinChangeVersion):
        # NOTE: 2025-11-12: Here, path is path to entity directory like .../ed-fi/staffs (Not full filepath)
        startTime = time.time()
        self.logger.info(f"[LANDING ENTITY][LAND BATCH OR PAGE DUMP][INITIATING]: Min Partition ID: {partitionMinChangeVersion}; BATCH NUMBER: {batch_number}; THREAD ID: {threading.get_ident()}; START TIME: {startTime}")
        tempOutputStringsBatch = outputStringsBatch
        tempBatchedDataSize = batchedDataSize
        try:
            if outputStringsBatch is None and batchedDataSize is None:
                pass
                # self.logger.info(f'[WARNING][NONE FOUND][1] - {resource}')
            if batch_number == 0:
                batchUrl = f"{partitionUrl}&limit={self.batchLimit}&offset={batch_number * self.batchLimit}&totalCount=True"
            else:
                batchUrl = f"{partitionUrl}&limit={self.batchLimit}&offset={batch_number * self.batchLimit}"
            data = requests_session.get(batchUrl, headers={"Authorization": f"Bearer {self.getAccessToken()}"}, timeout=self.requests_timeout)
            if data.status_code < 400:
                if batch_number == 0:
                    partitionStartTotalCount = data.headers["Total-Count"]
                    self.threadEntityBatches[resource]['metadata'][partitionMinChangeVersion]['partitionStartTotalCount'] = partitionStartTotalCount
                    self.logger.info(f"[LANDING ENTITY][LAND BATCH OR PAGE DUMP][PARTITION SIZE]: Min Partition ID: {partitionMinChangeVersion}; BATCH NUMBER: {batch_number}; [PARTITION DATA SIZE]: {partitionStartTotalCount}")
                total_data_size, outputStringsBatch, batchedDataSize = self.bufferBatchBeforeDump(path, data.text, resource, outputStringsBatch, minWriteBatchSize, total_data_size, batchedDataSize)
                self.logger.info(f"[LANDING ENTITY][LAND BATCH OR PAGE DUMP][IN PROGRESS]: Min Partition ID: {partitionMinChangeVersion}; BATCH NUMBER: {batch_number}; THREAD ID: {threading.get_ident()}; CURRENT TOTAL SIZE: {total_data_size}")
            else:
                self.logger.error(f"[LANDING ENTITY] There was an error retrieving batch data for {resource}")
                failedBatchUrls.append(batchUrl)

            if tempOutputStringsBatch is None and tempBatchedDataSize is None:
                with self.lock:
                    # [LOCK]: self.logger.info(f'[LANDING ENTITY][LAND BATCH OR PAGE DUMP]: {resource} Thread Lock acquired')
                    self.threadEntityBatches[resource]['data'][partitionMinChangeVersion]['outputStringsBatch'] = self.threadEntityBatches[resource]['data'][partitionMinChangeVersion]['outputStringsBatch'] + outputStringsBatch
                    self.threadEntityBatches[resource]['data'][partitionMinChangeVersion]['batchedDataSize'] = self.threadEntityBatches[resource]['data'][partitionMinChangeVersion]['batchedDataSize'] + batchedDataSize
                # [LOCK]: self.logger.info(f'[LANDING ENTITY][LAND BATCH OR PAGE DUMP]: {resource} Thread Lock released')
            self.logger.info(f"[LANDING ENTITY][LAND BATCH OR PAGE DUMP][COMPLETED]: Min Partition ID: {partitionMinChangeVersion}; BATCH NUMBER: {batch_number}; THREAD ID: {threading.get_ident()}; END TIME: {time.time()}")
        except Exception as error:
            raise Exception(error)
        return total_data_size, outputStringsBatch, batchedDataSize, failedBatchUrls


    def bufferBatchBeforeDump(self, path, data_text, resource, outputStringsBatch, minWriteBatchSize, total_data_size, batchedDataSize):
        # NOTE: 2025-11-12: Here, path is path to entity directory like .../ed-fi/staffs (Not full filepath)
        if self.single_district:
            changeFilePath = f"{path}/changeFile.json"
        else:
            path_split = path.split('/')
            schema = path_split[-2]
            table = path_split[-1]
            path_root = "/".join(path_split[:-2])
            changeFilePath = f"{path_root}/_checkpoints/{schema}/{table}{self._get_table_partition(mode=self.framework_mode, path_type='checkpoints')}/changeFile.json"
        output = json.loads(data_text)
        partition_data_size = len(output)
        if outputStringsBatch is None and batchedDataSize is None:
            # self.logger.info(f'[WARNING][INTRA-ENTITY FLAG]: {resource}')
            changeData = self.thread_local.changeDataVersions.get(resource, None)
            if changeData is None:
                # FIXME: 2024-07-04: To Be Reviewed
                self.logger.info(f"[WARNING][BUFFER BATCH] changeData is None for resource {resource}. Initializing empty dict.")
                changeData = {'changeVersion': 0}
            partitionMinChangeVersion = changeData['changeVersion']
            total_data_size = total_data_size + partition_data_size
            output_string = "".join([json.dumps(line) + "\n" for line in output])
            outputStringsBatch = output_string
            batchedDataSize = partition_data_size
        else:
            total_data_size += partition_data_size
            batchedDataSize += partition_data_size
            output_string = "".join([json.dumps(line) + "\n" for line in output])
            outputStringsBatch += output_string
            changeData = self.thread_local.changeDataVersions.get(resource, None)
            if changeData is None:
                self.logger.warning(f"[BUFFER BATCH] changeData is None for resource {resource}. Initializing empty dict.")
                changeData = {'changeVersion': 0}
            if batchedDataSize >= minWriteBatchSize:
                outputStringsBatch, batchedDataSize = self.dumpBufferToFileWithChangeVersion(resource = resource,
                                                                                             path = path,
                                                                                             outputStringsBatch = outputStringsBatch,
                                                                                             changeData = changeData,
                                                                                             changeFilePath = changeFilePath,
                                                                                             batchedDataSize = batchedDataSize,
                                                                                             bufferTimeout = False,
                                                                                             bufferMaxSize = True,
                                                                                             partitionStateClockTimeout = -1)
        return total_data_size, outputStringsBatch, batchedDataSize

    def dumpBufferToFile(self, path, outputStringsBatch):
        # NOTE: 2025-11-12: Here, path is path to entity directory like .../ed-fi/staffs (Not full filepath)
        if self.single_district:
            filepath = f"{path}/delta_batch_data{self._get_table_partition(mode=self.framework_mode)}/data_{self.sessionTimestamp}_{self.districtId}_{uuid.uuid4().hex[:12]}.json"
        else:
            path_split = path.split('/')
            schema = path_split[-2]
            table = path_split[-1]
            path_root = "/".join(path_split[:-2])
            filepath = f"{path_root}/delta_batch_data/{schema}/{table}{self._get_table_partition(mode=self.framework_mode)}/data_{self.sessionTimestamp}_{self.districtId}_{uuid.uuid4().hex[:12]}.json"
        self.oea_engine.storage.write(self.oea_engine.to_url(path=filepath, 
                                                   external=True, 
                                                   url_type='destination', 
                                                   lakehouse=None), 
                                      outputStringsBatch,
                                      True)

    def dumpBufferToFileWithChangeVersion(self, resource, path, outputStringsBatch, changeData, changeFilePath, batchedDataSize, bufferTimeout = False, bufferMaxSize = False, partitionStateClockTimeout = -1):
        # NOTE: 2025-11-12: Here, path is path to entity directory like .../ed-fi/staffs (Not full filepath)
        partitionMinChangeVersion = changeData['changeVersion'] if changeData else None
        tempBatchedDataSize = batchedDataSize
        try:
            # tempLength = len(outputStringsBatch.split('\n'))
            # [EXPERIMENTAL] self.logger.info(f"[WARNING][EXPERIMENTAL][BUFFER DUMP][2] resource: {resource}; Thread ID: {threading.get_ident()}; Batch Data Size: {batchedDataSize} == {self.sharedEntityBatches[resource]['batchedDataSize']} == {tempLength}")
            self.dumpBufferToFile(path, outputStringsBatch)
        except Exception as error:
            self.logger.error(f"[LANDING ENTITY][DUMP BUFFER WITH CHANGE VERSION] {resource} - Error while dumping buffer {error}")
            self.oea_engine.storage.write(self.oea_engine.to_url(path=changeFilePath, 
                                                   external=True, 
                                                   url_type='destination', 
                                                   lakehouse=None), 
                                                   json.dumps(changeData), 
                                                   True)
            entityRunError = f"[LANDING ENTITY][DUMP BUFFER WITH CHANGE VERSION] {resource}; [ERROR MESSAGE] Error while dumping buffer {error}"
            entityRunStatus = 'failed'
            self.logger.error(entityRunError)
        else:
            with self.lock:
                # [LOCK]: self.logger.info(f'[LANDING ENTITY][DUMP BUFFER WITH CHANGE VERSION]: {resource} Thread Lock acquired')
                self.sharedEntityBatches[resource]['outputStringsBatch'] = outputStringsBatch = str()
                self.sharedEntityBatches[resource]['batchedDataSize'] = batchedDataSize = 0
                self.threadEntityBatches[resource]['data'] = dict()
                if bufferTimeout:
                    changeData['_fileUpdateReason'] = f'Batch Timeout Reached ({partitionStateClockTimeout} seconds)'
                    self.logger.info(f"[LANDING ENTITY][PROCESS PARTITIONS][CHANGE DATA] {resource} - Last Version State: {partitionMinChangeVersion}; Batch Timeout Reached ({partitionStateClockTimeout} seconds)")
                    self.oea_engine.storage.write(self.oea_engine.to_url(path=changeFilePath, 
                                                   external=True, 
                                                   url_type='destination', 
                                                   lakehouse=None), json.dumps(changeData), True)
                elif bufferMaxSize:
                    if changeData is not None:
                        changeData['_fileUpdateReason'] = f'Batch Size Reached ({tempBatchedDataSize} rows)'
                        self.logger.info(f"[LANDING ENTITY][WRITE BATCH DATA FILE][CHANGE DATA] {resource} - Last Version State: {changeData['changeVersion']}; Batch Size Reached ({tempBatchedDataSize} rows)")
                        self.oea_engine.storage.write(self.oea_engine.to_url(path=changeFilePath, 
                                                   external=True, 
                                                   url_type='destination', 
                                                   lakehouse=None), json.dumps(changeData), True)
                else:
                    pass
            # [LOCK]: self.logger.info(f'[LANDING ENTITY][DUMP BUFFER WITH CHANGE VERSION]: {resource} Thread Lock released')
        return outputStringsBatch, batchedDataSize

    def handleZeroDivisionError(self, resource, error):
        entityRunError = str(error)
        entityRunStatus = 'failed'
        total_data_size = -1
        self.logger.error(f'[LANDING ENTITY][DIVIDE BY ZERO] An Error Occured - {error}; Landing of the resource - {resource} skipped')
        return entityRunError, entityRunStatus, total_data_size

    def handleSchoolYearTypesFallback(self, resource, minChangeVersion, maxChangeVersion, path, outputStringsBatch, failedBatchUrls, error):
        self.logger.info(f'[LANDING ENTITY][WARNING] {resource}: Landing fallback to offset based GET requests. Keyset API Calls Error: {error}')
        try:
            output, total_count, returned_failedBatchUrls = self.returnEntityData(resource=resource, minChangeVersion=None, maxChangeVersion=None)
            currentSchoolYear, currentSchoolYearPath, currentSchoolYearTag = self.processCurrentSchoolYear(output=output, path=path, resource=resource)
            if currentSchoolYear is None or currentSchoolYear != currentSchoolYearTag['currentSchoolYear']:
                self.logger.info(f'[LANDING ENTITY][WARNING] {resource}: currentSchoolYear mismatch - Initiating Landing')
                self.oea_engine.storage.write(self.oea_engine.to_url(path=currentSchoolYearPath, 
                                                   external=True, 
                                                   url_type='destination', 
                                                   lakehouse=None), json.dumps(currentSchoolYearTag), True)
                total_data_size = len(output)
                self.dumpBufferToFile(path,  "".join([json.dumps(line) + "\n" for line in output])) # NOTE: 2025-04-24: Bug Fix
                failedBatchUrls += returned_failedBatchUrls
                entityRunStatus = 'success'
                entityRunError = f'[WARNING][NON-ERROR] FALLBACK TO NON-CHANGE VERSION QUERIES + {str(error)}'
            else:
                self.logger.info(f'[LANDING ENTITY][WARNING] {resource}: currentSchoolYear same - landing skipped')
                total_data_size = 0
                entityRunStatus = 'success'
                entityRunError = f'[WARNING][NON-ERROR] FALLBACK TO NON-CHANGE VERSION QUERIES + {str(error)}'
        except Exception as error:
            self.logger.error(f'[LANDING ENTITY] An error occured - {error}')
            total_data_size = -1
            failedBatchUrls = []
            entityRunStatus = 'failed'
            entityRunError = error
        return total_data_size, failedBatchUrls, entityRunStatus, entityRunError

    def handleGenericError(self, resource, error, minChangeVersion, maxChangeVersion, partitionMinChangeVersion, path, total_data_size, failedBatchUrls):
        entityRunError = str(error)
        entityRunStatus = 'failed'
        self.logger.exception(f'[LANDING ENTITY] An Error Occured - {error}; Landing of the resource - {resource} skipped')
        with self.lock:
            self.failedBatchUrls[resource] = failedBatchUrls
        entityRunError = self.updateFinalChangeVersion(resource, entityRunStatus, entityRunError, total_data_size, path, minChangeVersion, maxChangeVersion, partitionMinChangeVersion)
        return entityRunError, entityRunStatus, total_data_size

    def updateFinalChangeVersion(self, resource, entityRunStatus, entityRunError, total_data_size, path, minChangeVersion, maxChangeVersion, partitionMinChangeVersion):
        if entityRunStatus == 'success':
            if self.single_district:
                changeFilePath = f"{path}/changeFile.json"
            else:
                path_split = path.split('/')
                schema = path_split[-2]
                table = path_split[-1]
                path_root = "/".join(path_split[:-2])
                changeFilePath = f"{path_root}/_checkpoints/{schema}/{table}{self._get_table_partition(mode=self.framework_mode, path_type='checkpoints')}/changeFile.json"
            changeData = {"changeVersion": maxChangeVersion}
            changeData['_fileUpdateReason'] = f'Successful Run'
            self.oea_engine.storage.write(self.oea_engine.to_url(path=changeFilePath, 
                                                   external=True, 
                                                   url_type='destination', 
                                                   lakehouse=None), json.dumps(changeData), True)
            self.logger.info(f"[LANDING ENTITY] Completed {resource}")
            self.logger.info(f'[LANDING ENTITY] {resource}: TOTAL RECORD COUNT (RECEIVED): {total_data_size} b/w the following versions {str(minChangeVersion)} and {str(maxChangeVersion)}')
            entityRunError = 'NA'
        else:
            entityRunError = f"{entityRunError} [EXTRA-DETAILS]: SUCCEEDED b/w the following versions {str(minChangeVersion)} and ({str(partitionMinChangeVersion)}-1);"
            entityRunError = f"{entityRunError} FAILED b/w the following versions {str(partitionMinChangeVersion)} and {str(maxChangeVersion)}"
            if self.single_district:
                changeFilePath = f"{path}/changeFile.json"
            else:
                path_split = path.split('/')
                schema = path_split[-2]
                table = path_split[-1]
                path_root = "/".join(path_split[:-2])
                changeFilePath = f"{path_root}/_checkpoints/{schema}/{table}{self._get_table_partition(mode=self.framework_mode, path_type='checkpoints')}/changeFile.json"

            changeData = {"changeVersion": partitionMinChangeVersion}
            changeData['_fileUpdateReason'] = f'Failed Run'
            changeData['_lastFailureReason'] = entityRunError
            self.oea_engine.storage.write(self.oea_engine.to_url(path=changeFilePath, 
                                                   external=True, 
                                                   url_type='destination', 
                                                   lakehouse=None), 
                                                   json.dumps(changeData), 
                                                   True)
            self.logger.info(f"[LANDING ENTITY] Completed {resource} with error from minChangeVersion = {partitionMinChangeVersion}")
            self.logger.info(f'[LANDING ENTITY][WARNING] {resource}: TOTAL RECORD COUNT (RECEIVED) - {total_data_size} b/w the following versions {str(minChangeVersion)} and ({str(partitionMinChangeVersion)}-1)')
            self.logger.error(f'[LANDING ENTITY][WARNING] {resource}: FAILED b/w the following versions {str(partitionMinChangeVersion)} and {str(maxChangeVersion)}')
            self.logger.info(f'[LANDING ENTITY] {resource}: TOTAL RECORD COUNT (RECEIVED): -1 b/w the following versions {str(minChangeVersion)} and {str(maxChangeVersion)}')
            # FIXME: 2024-07-08: Under Review
            if resource in self.sharedEntityBatches.keys():
                self.sharedEntityBatches[resource]['outputStringsBatch'] = str()
                self.sharedEntityBatches[resource]['batchedDataSize'] = 0
            if resource in self.threadEntityBatches.keys():
                self.threadEntityBatches[resource]['data'] = dict()
        return entityRunError

    def recordVersioningInfo(self, resource, path, total_count, total_data_size, minChangeVersion, maxChangeVersion, entityRunStatus, partitionMinChangeVersion):
        try:
            if self.single_district:
                landingLogsFilePath = f"{path}/_landingLogs{self._get_table_partition(mode=self.framework_mode)}/logFile.json"
            else:
                path_split = path.split('/')
                schema = path_split[-2]
                table = path_split[-1]
                path_root = "/".join(path_split[:-2])
                landingLogsFilePath = f"{path_root}/_landingLogs/{schema}/{table}{self._get_table_partition(mode=self.framework_mode)}/logFile.json"
            landingLogsData = {
                "maxChangeVersion": str(maxChangeVersion) if entityRunStatus == 'success' else str(partitionMinChangeVersion),
                "minChangeVersion": str(minChangeVersion),
                "expectedNumRecords": str(total_count),
                "receivedNumRecords": str(total_data_size)
            }
            self.oea_engine.storage.write(self.oea_engine.to_url(path=landingLogsFilePath, 
                                                   external=True, 
                                                   url_type='destination', 
                                                   lakehouse=None), 
                                          json.dumps(landingLogsData), 
                                          True)
        except Exception as error:
            self.logger.info(f'[LANDING ENTITY][WARNING][NON-CRITICAL] Error while recording versioning info for the entity - {resource} under _landingLogs/')

    def logExecutionDetails(self, resource, total_count, total_data_size, entityRunStatus, entityRunError, start_time, end_time):
        # TODO: 2025-07-04: Refactor for OEA v2
        pass

    def parse_text_to_dataframe(self, text_content, delimiter=','):
        csv_file = StringIO(text_content)
        df = pd.read_csv(csv_file, delimiter=delimiter)

        return df

    def extract_entities_for_etl(self, df):
        concat_list = []
        entity_names_list = []

        for index, row in df.iterrows():
            entity_type = row['entity_type']
            entity_name = row['entity_name']

            if entity_type != 'ed-fi':
                concat_list.append(f'/{entity_type}/{entity_name}')

            concat_list.append(f'/ed-fi/{entity_name}')
            entity_names_list.append(entity_name)

        return concat_list, list(set(entity_names_list))


    def getSpecifiedEntities(self, entities_dict_list):
        data = self.getEntities()
        edfi_entities = dict()
        for item in data:
            resource_name = item['resource']
            edfi_entities[resource_name] = item
        entities = list()
        for entity_dict in entities_dict_list:
            if 'resource' in entity_dict:
                resource_name = entity_dict['resource']
                entity_type = 'short'
            else:            
                resource_name = list(entity_dict.keys())[0]
                entity_type = list(entity_dict.values())[0]['entityRunType']
            if resource_name != '/ed-fi/schoolYearTypes':
                edfi_domain = resource_name.split('/')[1]
                edfi_entity = edfi_entities.get(resource_name, None)
                if edfi_entity is not None:
                    entities.append((edfi_entity, entity_type))
                else:
                    self.logger.info(f"[GET SPECIFIED ENTITIES] Invalid Resource Name: {resource_name}")
        return entities

    def listSpecifiedEntities(self, path):
        fullpath = path + '/entities-to-extract.csv'
        fullUrl = self.oea_engine.to_url(path=fullpath,
                                         url_type='destination',
                                         external=True,
                                         lakehouse=None)
        pathExists = self.oea_engine.path_exists(fullUrl)
        if pathExists:
            csv_str = self.oea_engine.storage.read(fullUrl)
            csv_pd_df = self.parse_text_to_dataframe(csv_str, delimiter=',')
            api_entities, entities = self.extract_entities_for_etl(csv_pd_df)
        else:
            api_entities = list()
            entities = list()
        return api_entities, entities

    def returnEntityData(self,
                        resource,
                        minChangeVersion=None,
                        maxChangeVersion=None,
                        increment=50):
        self.init_thread_local_vars()
        offset = 0
        total_count = None
        self.logger.info(f"[LANDING W/O CHANGE VERSION] initiating {resource}")
        failedBatchUrls = list()
        start_time = time.time()
        time_limit = 10 * 60  # 10 minutes in seconds

        try:
            temp_output = "PLACEHOLDER"
            while temp_output != []:
                # Check elapsed time
                elapsed_time = time.time() - start_time
                if elapsed_time > time_limit and resource == '/ed-fi/schoolYearTypes':
                    # FIXME: 2024-05-31: Stop Gap Solution (To Be Reviewed)
                    self.logger.info("[LANDING W/O CHANGE VERSION][WARNING] Time limit exceeded for /ed-fi/schoolYearTypes")
                    break

                url = f"{self.dataManagementUrl}{resource}?limit={self.batchLimit}&offset={offset}&totalCount=true"
                temp_access_token = self.getAccessToken()
                requests_session = self.getSession()
                data = requests_session.get(url,
                                            headers = {"Authorization": f"Bearer {temp_access_token}"},
                                            timeout = self.requests_timeout)

                if data.status_code == 404:
                    self.logger.info("[LANDING W/O CHANGE VERSION] RESOURCE NOT FOUND")
                    return None, None, None

                if data.status_code < 400:
                    if temp_output == "PLACEHOLDER":
                        temp_output = json.loads(data.text)
                        output = temp_output
                        if total_count is None:
                            total_count = int(data.headers["Total-Count"])
                    else:
                        temp_output = json.loads(data.text)
                        output = output + temp_output
                else:
                    self.logger.error(f'[LANDING W/O CHANGE VERSION] ERROR - {data.status_code}')
                    failedBatchUrls.append(url)
                    return None, None, None

                offset += increment
        except Exception as e:
            self.logger.error(f"[LANDING W/O CHANGE VERSION] ERROR Occurred - {e}")
        return output, total_count, failedBatchUrls

    def getMinMaxChangeVersions(self, changeVersion, changeVersionResponseStatus):
        # changeVersion, changeVersionResponseStatus = self.getChangeQueryVersion()
        if changeVersionResponseStatus < 400:
            try:
                minChangeVersion = changeVersion['OldestChangeVersion'] if self.minChangeVer == None else int(self.minChangeVer)
                maxChangeVersion = changeVersion['NewestChangeVersion'] if self.maxChangeVer == None else int(self.maxChangeVer)
            except:
                minChangeVersion = changeVersion['oldestChangeVersion'] if self.minChangeVer == None else int(self.minChangeVer)
                maxChangeVersion = changeVersion['newestChangeVersion'] if self.maxChangeVer == None else int(self.maxChangeVer)
        else:
            minChangeVersion = None
            maxChangeVersion = None
        return minChangeVersion, maxChangeVersion


    def setEntityRunType(self, input_tuple):
        try:
            entity, minChangeVersion, maxChangeVersion = input_tuple
            self.init_thread_local_vars()
            entity, _ = entity

            resource = entity['resource']
            requests_session = self.getSession()
            minChangeVersion, _ = self.getChangeVersion(resource, minChangeVersion) if self.minChangeVer is None else minChangeVersion
            url = self.constructUrl(resource, minChangeVersion, maxChangeVersion)
            total_count_response = self.getTotalCountResponse(requests_session, url)
            total_count = int(total_count_response.headers.get("Total-Count", -1))
            if total_count == -1:
                entityRunTypePair = {resource: 'undetermined'}
            elif total_count >= 0 and total_count <= 50:
                entityRunTypePair = {resource: 'short'}
            elif total_count >= 50 and total_count <= 100:
                entityRunTypePair = {resource: 'moderate'}
            elif total_count >= 1000000:
                entityRunTypePair = {resource: 'long'}
            else:
                entityRunTypePair = {resource: 'undetermined'}
            self.entityRunTypesList.append(entityRunTypePair)
        except Exception as e:
            self.logger.exception(f"Error setting run type for entity {entity['resource']}: {e}")

    def setEntitiesRunTypes(self, entities_dict, thread_max_workers=5):
        try:
            if entities_dict == 'All':
                entities = self.getEntities()
            else:
                entities = self.getSpecifiedEntities(entities_dict)
            self.init_thread_local_vars()
            changeVersion, changeVersionResponseStatus = self.getChangeQueryVersion()
            minChangeVersion, maxChangeVersion = self.getMinMaxChangeVersions(changeVersion, changeVersionResponseStatus)
            try:
                with concurrent.futures.ThreadPoolExecutor(max_workers=thread_max_workers) as tpe:
                    self.logger.info(f"[SET ENTITIES RUN TYPES WITH THREADS] Entered Thread Pool")
                    self.init_thread_local_vars()
                    futures = [tpe.submit(self.setEntityRunType, (entity, minChangeVersion, maxChangeVersion)) for entity in entities]
                    for future in concurrent.futures.as_completed(futures):
                        try:
                            future.result()  # If there was an exception in the thread, it will be raised here
                        except Exception as e:
                            self.logger.exception(f"Error in thread execution: {e}")
            except Exception as thread_pool_error:
                self.logger.exception(thread_pool_error)
            finally:
                self.increment_thread_pool_num()
                self.closeAllSessions()
        except Exception as e:
            self.logger.exception(f"Error setting run types for entities: {e}")

    def worker_function(self, requests_session, resource, path, partitionUrl, batch_number, shared_data, minWriteBatchSize, worker_id, task_durations, changeData, partitionMinChangeVersion):
        def task():
            try:
                self.thread_local.changeDataVersions[resource] = changeData
                if shared_data is None:
                    self.logger.error(f"[LANDING ENTITY][WORKER FUNCTION][WARNING] shared_data is None in worker_id {worker_id}; returning control")
                    return

                start_time = time.time()
                new_total_data_size, new_outputStringsBatch, new_batchedDataSize, new_failedBatchUrls   = self.landBatchOrPageAndDump(
                    requests_session, resource, path, partitionUrl, batch_number, None, minWriteBatchSize,
                    shared_data[1], None, shared_data[3], partitionMinChangeVersion
                )


                with self.lock:
                    shared_data[0] = new_outputStringsBatch
                    shared_data[1] = new_total_data_size
                    shared_data[2] = new_batchedDataSize
                    shared_data[3] = new_failedBatchUrls
                end_time = time.time()
                task_durations[worker_id] = end_time - start_time
            except Exception as e:
                with self.lock:
                    if self.single_district:
                        changeFilePath = f"{path}/changeFile.json"
                    else:
                        path_split = path.split('/')
                        schema = path_split[-2]
                        table = path_split[-1]
                        path_root = "/".join(path_split[:-2])
                        changeFilePath = f"{path_root}/_checkpoints/{schema}/{table}{self._get_table_partition(mode=self.framework_mode, path_type='checkpoints')}/changeFile.json"
                    self.oea_engine.storage.write(self.oea_engine.to_url(path=changeFilePath, 
                                                   external=True, 
                                                   url_type='destination', 
                                                   lakehouse=None), 
                                                  json.dumps(changeData),
                                                  True)
                    entityRunError = f"[LANDING ENTITY][WORKER FUNCTION][SHARED DATA]: {resource}; [ERROR MESSAGE]: {e}"
                    entityRunStatus = 'failed'
                    self.sharedEntityBatches[resource]['entityRunError'] = entityRunError
                    self.logger.exception(entityRunError)
        return task