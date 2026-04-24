import requests
import json
import re
from typing import Any, Dict, List, Optional, Tuple, Union
from pyspark.sql.types import StructField, StringType, StructType, IntegerType, FloatType, LongType, TimestampType, BooleanType, BinaryType, DateType, DecimalType, ArrayType

class EdFiSwaggerUtils:
    """
    A Utility class to help processing transformations using Open API (Swagger).

    Parameters:
        1) swagger_url: URL to the OpenAPI Swaggern endpoint

    Methods:
        1) create_spark_schemas(): returns a dictionary of Spark schemas of all endpoints with entity name as the Key.
        2) create_metadata(): returns list of dictionaries containing metadata of each field in every endpoint.
        3) write_oea_metadata(destination_path): Writes out the OEA Metadata CSV file at the destination directory.
    """

    def __init__(self, swagger_url, oea_engine, allow_nullable_primary_key:bool=False):
        self.swagger_url = swagger_url
        self.swagger_json = json.loads(requests.get(swagger_url).text)
        self.oea_engine = oea_engine
        self.allow_nullable_primary_key = allow_nullable_primary_key
        self.metadata_headers = ['table_name', 'column_name', 'type', 'format', 'maxLength', 'required', 'items', '$ref', 'pseudonymization']
        self.definitions = {}
        self.metadata = {}
        self.tables = []
        self.schemas = {}
        self.dependency_dict = {}
        self.dependency_order = []
        self.visited = {}
        self.pluralization_mappings = dict()
        self.reference_to_natural_key = {}
        if oea_engine.kernel != 'spark':
            raise ValueError('Only Spark Kernel Supported. Other Kernel are under plan')
        print("[WARNING] FORCING NULLABILITY FOR EACH COLUMN")

    def reinitialize(self, swagger_url):
        self.swagger_url = swagger_url
        self.swagger_json = json.loads(requests.get(swagger_url).text)

    def get_reference(self, row):
        if(row['type'] == 'array'):
            reference = row['items']['$ref']
        elif(row['$ref'] != None):
           reference = row['$ref']
        else:
            return None
        reference = reference.split('/')[-1].split('_')[-1]
        return reference

    def pluralize(self, noun):
        if noun == 'person' : return 'people'
        if noun == 'survey' : return 'surveys'
        if re.search('[sxz]$', noun):
            return re.sub('$', 'es', noun)
        if re.search('y$', noun):
            return re.sub('y$', 'ies', noun)
        return noun + 's'

    def get_data_type(self, dtype, format):
        if(dtype == 'string'):
            if(format == 'date'):
                return DateType()
            if(format == 'date-time'):
                return TimestampType()
            return StringType()
        if(dtype == 'integer'):
            return IntegerType()
        if(dtype == 'number'):
            return DecimalType(precision = 16, scale = 4)
        if(dtype == 'boolean'):
            return BooleanType()

    def depluralize(self, noun):
        if noun == 'people':
            return 'person'
        if noun == 'surveys':
            return 'survey'
        if re.search('[sxz]es$', noun):
            return re.sub('es$', '', noun)
        if re.search('ies$', noun):
            return re.sub('ies$', 'y', noun)
        if re.search('s$', noun):
            return re.sub('s$', '', noun)
        return noun
    
    def create_definitions(self, url: Optional[str]=None):
        if url is not None:
            swagger_json = json.loads(requests.get(url).text)
        else:
            swagger_json = self.swagger_json
        swagger_json['definitions'] = swagger_json.get('definitions', swagger_json.get('components', {'schemas': None})['schemas'])
        
        for entity in swagger_json['definitions']:
            properties = swagger_json['definitions'][entity]['properties']
            table_name = entity.split('_')[-1]
            table_schema = {}
            
            for prop in properties:
                if 'description' in properties[prop].keys():
                    properties[prop].pop('description')
                field_info = properties[prop]
                if re.search('Reference$', entity) is not None:
                    # TODO: 2026-01-05: For table with suffix Reference; Added to support DS v3.3.x since x-Ed-Fi-isIdentity is missing
                    entity_without_prefix = entity.split('_')[-1]
                    if 'required' in swagger_json['definitions'][entity].keys() and prop in swagger_json['definitions'][entity]['required']:
                        if entity not in self.reference_to_natural_key:
                            self.reference_to_natural_key[entity_without_prefix]=[prop]
                        else:
                            self.reference_to_natural_key[entity_without_prefix].append(prop)

                if 'required' in swagger_json['definitions'][entity].keys():
                    if prop in swagger_json['definitions'][entity]['required']:
                        # TODO: 2026-01-05: Added to support DS v3.3.x
                        if re.search('Reference$', entity) is not None:
                            if entity not in self.reference_to_natural_key:
                                self.reference_to_natural_key[entity]=[prop]
                            else:
                                self.reference_to_natural_key[entity].append(prop)

                        if self.allow_nullable_primary_key:
                            if re.search('Reference$', prop):
                                field_info['required'] = True
                            else:
                                field_info['required'] = False
                        else:
                            field_info['required'] = True
                    else:
                        field_info['required'] = False
                else:
                    field_info['required'] = False
                field_info['table_name'] = entity.split('_')[-1]
                field_info['column_name'] = prop
                if 'x-Ed-Fi-pseudonymization' in field_info:
                    field_info['pseudonymization'] = field_info['x-Ed-Fi-pseudonymization']
                    field_info.pop('x-Ed-Fi-pseudonymization')
                for header in [x for x in self.metadata_headers if x not in field_info] : field_info[header] = None
                table_schema[prop] = field_info

            self.definitions[table_name] = table_schema
            if table_name.lower() not in self.definitions:
                self.definitions[table_name.lower()] = table_schema
        self.tables = [x for x in self.definitions.keys()]
    
    def create_spark_schemas_from_definitions(self):
        for entity in self.dependency_order:
            table_schema = self.definitions[entity]
            spark_schema = []
            for col_name in table_schema:
                col_metadata = {}
                # TODO: 2025-07-16: Under Review [If entity is in fact a reference definition]
                if re.search('Reference$', entity) is not None:
                    if('x-Ed-Fi-isIdentity' in table_schema[col_name]):
                        if entity not in self.reference_to_natural_key:
                            self.reference_to_natural_key[entity]=[col_name]
                        else:
                            self.reference_to_natural_key[entity].append(col_name)
                if('pseudonymization' in table_schema[col_name]): 
                    col_metadata['pseudonymization'] = table_schema[col_name]['pseudonymization']
                if('x-Ed-Fi-isIdentity' in table_schema[col_name]): 
                    col_metadata['x-Ed-Fi-isIdentity'] = table_schema[col_name]['x-Ed-Fi-isIdentity']
                col_metadata['required'] = table_schema[col_name]['required']
                referenced_table = self.get_reference(table_schema[col_name])
                # TODO: 2025-07-16: Under Review
                if referenced_table is not None and re.search('Reference$', col_name) is not None:
                    if col_name not in self.reference_to_natural_key:
                        self.reference_to_natural_key[col_name]=self.reference_to_natural_key[referenced_table]
                if table_schema[col_name]['type'] == 'array':
                    datatype = ArrayType(self.schemas[self.pluralize(referenced_table)])
                    if('x-Ed-Fi-explode' in table_schema[col_name]):
                        col_metadata['x-Ed-Fi-explode'] = table_schema[col_name]['x-Ed-Fi-explode']
                elif table_schema[col_name]['$ref'] != None:
                    datatype = self.schemas[self.pluralize(referenced_table)]
                    if('x-Ed-Fi-fields-to-pluck' in table_schema[col_name]):
                        col_metadata['x-Ed-Fi-fields-to-pluck'] = table_schema[col_name]['x-Ed-Fi-fields-to-pluck']
                else:
                    datatype = self.get_data_type(table_schema[col_name]['type'], table_schema[col_name]['format'])
                col_spark_schema = StructField(col_name, datatype, not(table_schema[col_name]['required']))
                col_spark_schema.metadata = col_metadata
                spark_schema.append(col_spark_schema)
            self.pluralization_mappings[self.pluralize(entity)] = entity
            entity_lower = entity.lower()
            self.schemas[self.pluralize(entity)] = StructType(spark_schema)
            if entity_lower not in self.schemas:
                self.schemas[self.pluralize(entity_lower)] = StructType(spark_schema)
                self.pluralization_mappings[self.pluralize(entity_lower)] = entity_lower

    def write_oea_metadata(self, destination_path):
        if(self.metadata == []):
            self.create_metadata()
        oea_metadata = []
        for table_name in self.metadata:
            oea_metadata.append([table_name, None, None, None])
            for col_metadata in self.metadata[table_name]:
                oea_metadata.append([None] + col_metadata)
        metadata_df = self.oea_engine.compute.session.createDataFrame(oea_metadata, ['Entity Name','Attribute Name','Attribute Data Type','Pseudonymization'])
        metadata_df.coalesce(1).write.format('csv').save(destination_path)

    def create_dependency_dict(self):
        for table_name in self.definitions:
            for column_name in self.definitions[table_name]:
                column_info = self.definitions[table_name][column_name]
                referenced_table = self.get_reference(column_info)
                if(referenced_table is None):
                    continue
                if table_name not in self.dependency_dict:
                    self.dependency_dict[table_name] = [referenced_table]
                elif referenced_table not in self.dependency_dict[table_name]:
                    self.dependency_dict[table_name].append(referenced_table)

    def dfs(self, table_name):
        self.visited[table_name] = True
        if table_name not in self.dependency_dict:
            self.dependency_order.append(table_name)
            return

        for dependent_table in self.dependency_dict[table_name]:
            if(self.visited[dependent_table] is False):
                self.dfs(dependent_table)
            if(self.visited[dependent_table] is False):
                self.dependency_order.append(dependent_table)

        self.dependency_order.append(table_name)

    def create_dependency_order(self):
        for table_name in self.tables:
            self.visited[table_name] = False
        for table_name in self.tables:
            if(self.visited[table_name] is False):
                self.dfs(table_name)

    def create_spark_schemas(self, swagger_url: Optional[str]=None):
        if(len(self.schemas) == 0) or swagger_url is not None:
            self.create_definitions(url=swagger_url)
            self.create_dependency_dict()
            self.create_dependency_order()
            self.create_spark_schemas_from_definitions()
        return self.schemas