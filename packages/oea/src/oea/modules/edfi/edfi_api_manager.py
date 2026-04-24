import requests

class EdFiAPIManager:
    def __init__(self, api_url, instance_id, school_year):
        self.api_url = api_url
        self.instance_id = instance_id if instance_id is not None else ''
        self.school_year = school_year
        self.base_response = self.fetch_json_from_api(api_url)
        self.api_version = self.base_response.get('version', api_url.split('/')[-3] if api_url.split('/')[-3].startswith('v') else api_url.split('/')[-2])
        self.data_model_version = None
        try:
            data_models = self.base_response['dataModels']
            for data_model in data_models:
                if data_model['name'].lower() == 'ed-fi':
                    self.data_model_version = data_model['version']
                    break
        except Exception as error:
            print(f'Error in accessing data model version: {error}')
        self.urls = self.base_response['urls']
        self.process_api_school_year()

    def fetch_json_from_api(self, api_url):
        try:
            response = requests.get(api_url)
            response.raise_for_status()
            return response.json()
        except requests.exceptions.RequestException as e:
            print(f"An error occurred: {e}")
            return None

    def process_api_school_year(self):
        openApiMetadata = self.urls['openApiMetadata'] 
        if '{schoolYearFromRoute}' in openApiMetadata:
            return 
        else:
            lastComponent = openApiMetadata.split('/')[-1]
            try:
                lastComponent = int(lastComponent)
            except:
                print(f'[WARNING]: URLs do not include School Year component - defaulting it to empty string')
                self.school_year = ''

    def replace_url_component(self, url, index, new_component, num_parts):
        url_parts = url.split('/') 
        if len(url_parts) == num_parts:
            url_parts[index] = new_component
            return "/".join(url_parts)
        else:
            return url

    def update_urls(self):
        # TODO: 2024-08-28: Under Review
        schoolYearPresent = 0
        for key, url in self.urls.items():
            if "{schoolYearFromRoute}" in self.urls[key]:
                schoolYearPresent = 1
            url = url.replace('{instance}', self.instance_id)
            url = url.replace('{tenantIdentifier}', self.instance_id)
            url = url.replace('{schoolYearFromRoute}', self.school_year)
            self.urls[key] = url

        if schoolYearPresent:
            self.dependencies_url = self.urls['dependencies']
            self.openapi_metadata_url = self.urls['openApiMetadata']
            self.data_management_url = self.urls['dataManagementApi']
            self.auth_url = self.urls['oauth']
        else:
            self.dependencies_url = self.replace_url_component(self.urls['dependencies'], -2, self.school_year, len(self.urls['dependencies'].split('/'))) if not(self.urls['dependencies'].split('/')[-2].startswith('v')) else self.urls['dependencies']
            self.openapi_metadata_url = self.replace_url_component(self.urls['openApiMetadata'], -1, self.school_year, len(self.urls['openApiMetadata'].split('/')))
            self.data_management_url = self.replace_url_component(self.urls['dataManagementApi'], -1, self.school_year, len(self.urls['dataManagementApi'].split('/')))
            self.auth_url = self.urls['oauth']
    
    def set_other_metadata(self):
        self.other_metadata = self.fetch_json_from_api(self.openapi_metadata_url)
    
    def get_referenced_url(self,url_type):
        other_metadata = self.other_metadata
        for item in other_metadata:
            if item['name'] == url_type:
                return item['endpointUri']
        return None