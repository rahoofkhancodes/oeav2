import requests
from typing import List, Any, Optional, Dict, Tuple, Literal
import json
import logging
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    IntegerType,
    LongType,
    DoubleType,
    BooleanType,
    DateType,
    TimestampType,
)

logger = logging.getLogger()
logger.setLevel(logging.INFO)

class EdFiFlattenedSchemaExtractor:
    def __init__(self, 
                 swagger_url: str):
        response = requests.get(swagger_url)
        self.swagger_json = json.loads(response.text)

    def resolve_identity(schema_name, schemas, visited, reference_path=None):
        """
        Recursively resolve identity fields, flattening nested references.
        
        Args:
            schema_name: Current schema being processed
            schemas: All available schemas
            visited: Set of already visited schemas (prevents infinite recursion)
            reference_path: Current path prefix for nested references (e.g., "parent.child")
        
        Returns:
            List of flattened identity field paths
        """
        if schema_name in visited:
            return []

        visited.add(schema_name)
        identities = []

        schema = schemas.get(schema_name, {})
        properties = schema.get("properties", {})

        for prop, details in properties.items():
            # Build the full path for this property
            if reference_path:
                full_path = f"{reference_path}.{prop}"
            else:
                full_path = prop

            # Direct identity field
            if details.get("x-Ed-Fi-isIdentity"):
                identities.append(full_path)
            
            # Reference → recurse with the new path
            if "$ref" in details:
                ref_name = details["$ref"].split("/")[-1]
                # Pass the current property as the new reference path
                identities.extend(
                    self.resolve_identity(ref_name, schemas, visited, full_path)
                )

        return identities


    def extract_identity_json(self,
                              swagger_json: Optional[Dict[str,Any]]):
        """
        Extract all identity fields from schemas, with nested references flattened.
        
        Returns:
            Dictionary mapping schema names to their flattened identity field paths
        """
        swagger_json = swagger_json or self.swagger_json
        schemas = swagger_json["components"]["schemas"]
        identity_json = {}

        for entity in schemas:
            identities = self.resolve_identity(entity, schemas, set(), None)
            if identities:
                identity_json[entity] = sorted(set(identities))

        return identity_json

    def get_identity_fields_with_details(self,
                                         schema_name, 
                                         schemas, 
                                         reference_path=None):
        """
        Extract identity fields from a schema with their full details, preserving reference paths.
        
        Args:
            schema_name: Schema to extract identity fields from
            schemas: All available schemas
            reference_path: Current reference path prefix
        
        Returns:
            Dictionary of {field_path: field_details}
        """
        schema = schemas.get(schema_name, {})
        properties = schema.get("properties", {})
        required_fields = schema.get("required", [])
        identity_fields = {}
        
        # If no required fields, return all identity fields
        has_required = len(required_fields) > 0
        
        for prop, details in properties.items():
            # Build full path
            if reference_path:
                full_path = f"{reference_path}.{prop}"
            else:
                full_path = prop
                
            if details.get("x-Ed-Fi-isIdentity"):
                # Include if: no required list OR prop is in required
                if not has_required or prop in required_fields:
                    field_info = {k: v for k, v in details.items() if k != "$ref"}
                    field_info["required"] = prop in required_fields
                    identity_fields[full_path] = field_info
                
            # Check nested references for identity fields
            if "$ref" in details:
                ref_name = details["$ref"].split("/")[-1]
                if ref_name.lower() == "link":
                    continue
                # Recurse if: no required list OR reference is required
                if not has_required or prop in required_fields:
                    nested_identities = self.get_identity_fields_with_details(ref_name, schemas, full_path)
                    # Mark all nested identities as required if the reference itself is required
                    for nested_path, nested_details in nested_identities.items():
                        if prop in required_fields:
                            nested_details["required"] = True
                        identity_fields[nested_path] = nested_details

        return identity_fields


    def resolve_schema(self,
                       schema_name, 
                       schemas, 
                       visited, 
                       reference_path=None, 
                       parent_name=None, 
                       parent_identity_fields=None, 
                       parent_hierarchy=None):
        """
        Recursively resolve and flatten schema properties, expanding nested references.
        
        Args:
            schema_name: Current schema being processed
            schemas: All available schemas
            visited: Set of already visited schemas (prevents infinite recursion)
            reference_path: Current path prefix for nested references
            parent_name: Name of the parent schema (for prefixing identity columns)
            parent_identity_fields: Dictionary of parent identity fields with full paths
            parent_hierarchy: List of parent schema names for building hierarchical names
        
        Returns:
            Tuple of (flattened_properties, array_relationships, parent_identity_col_names)
        """
        if schema_name in visited:
            return {}, [], []

        visited.add(schema_name)
        flattened_properties = {}
        array_relationships = []
        parent_identity_col_names = []

        schema = schemas.get(schema_name, {})
        properties = schema.get("properties", {})
        required_fields = schema.get("required", [])

        if parent_identity_fields and parent_name:
            for field_path, field_details in parent_identity_fields.items():
                # Prefix with parent schema name
                prefixed_field = f"{parent_name}.{field_path}"
                flattened_properties[prefixed_field] = field_details.copy()
                parent_identity_col_names.append(prefixed_field)

        for prop, details in properties.items():
            # Build the full path for this property
            if reference_path:
                full_path = f"{reference_path}.{prop}"
            else:
                full_path = prop

            # Handle array types - track parent-child relationship
            if details.get("type") == "array":
                items = details.get("items", {})
                if "$ref" in items:
                    ref_name = items["$ref"].split("/")[-1]
                    
                    # Skip link references
                    if ref_name.lower() == "link":
                        continue
                    
                    # Build hierarchical child name
                    if parent_hierarchy:
                        child_full_name = "_".join(parent_hierarchy + [ref_name])
                    else:
                        child_full_name = f"{schema_name}_{ref_name}"
                    
                    # Get identity columns of current schema with full paths
                    parent_identity_fields_dict = self.get_identity_fields_with_details(schema_name, schemas)
                    
                    # Store parent-child relationship
                    array_relationships.append({
                        "child": ref_name,
                        "child_full_name": child_full_name,
                        "parent": schema_name,
                        "parent_hierarchy": parent_hierarchy,
                        "identity_col": list(parent_identity_fields_dict.keys()),
                        "array_property": full_path
                    })
                    
                    # Build new hierarchy for nested children
                    if parent_hierarchy:
                        new_hierarchy = parent_hierarchy + [ref_name]
                    else:
                        new_hierarchy = [schema_name, ref_name]
                    
                    all_parent_fields = {}
                    for field_path, field_details in flattened_properties.items():
                        if field_details.get("x-Ed-Fi-isIdentity"):
                            all_parent_fields[field_path] = field_details

                    # Recursively process the array's item schema with all parent identity fields
                    nested_props, nested_arrays, _ = self.resolve_schema(
                        ref_name, 
                        schemas, 
                        visited.copy(), 
                        None,  # Reset path for new entity
                        schema_name,  # Pass parent name
                        all_parent_fields,  # Pass all identity fields from current context
                        new_hierarchy  # Pass hierarchy
                    )
                continue

            # If this property is a reference (non-array), recurse and flatten
            if "$ref" in details:
                ref_name = details["$ref"].split("/")[-1]
                
                # Skip link references
                if ref_name.lower() == "link":
                    continue
                
                # Get all nested properties from the referenced schema
                nested_props, nested_arrays, _ = self.resolve_schema(
                    ref_name, 
                    schemas, 
                    visited.copy(), 
                    full_path,  # Pass the property name as path
                    None,  # Don't pass parent name for inline references
                    None,   # Don't pass parent fields for inline references
                    parent_hierarchy  # Pass through hierarchy
                )
                
                # Check if this reference itself is required
                is_ref_required = prop in required_fields
                
                # Add nested properties with required flag
                for nested_path, nested_details in nested_props.items():
                    nested_with_required = nested_details.copy()
                    # If the reference is required and nested field doesn't have required flag, set it
                    if is_ref_required and "required" not in nested_with_required:
                        nested_with_required["required"] = True
                    elif "required" not in nested_with_required:
                        nested_with_required["required"] = False
                    flattened_properties[nested_path] = nested_with_required
                
                array_relationships.extend(nested_arrays)
            else:
                # It's a regular property, add it with its full path
                field_with_required = {
                    k: v for k, v in details.items() if k != "$ref"
                }
                # Add required flag
                field_with_required["required"] = prop in required_fields
                flattened_properties[full_path] = field_with_required

        return flattened_properties, array_relationships, parent_identity_col_names

    def extract_flattened_schemas(self,
                                  swagger_json: Optional[Any]=None):
        """
        Extract all schemas with flattened properties and parent-child relationships.
        
        Returns:
            Dictionary with:
            - schemas: Flattened schemas with parent keys injected (using hierarchical names)
            - relationships: Array/parent-child relationships
        """
        swagger_json = swagger_json or self.swagger_json
        all_schemas = swagger_json["components"]["schemas"]
        schemas = {"edFi_studentAssessment": all_schemas["edFi_studentAssessment"]}
        schemas = swagger_json["components"]["schemas"]
        flattened_schemas = {}
        all_relationships = []
        resolved_children = {}  # Store resolved child schemas
        
        # First pass: collect all relationships
        for entity in schemas:
            _, relationships, _ = self.resolve_schema(
                entity, schemas, set(), None, None, None, None
            )
            all_relationships.extend(relationships)
        
        # Build a map of all child schemas with their hierarchical names and parent info
        child_schemas_map = {}
        for rel in all_relationships:
            child_full_name = rel["child_full_name"]
            if child_full_name not in child_schemas_map:
                child_schemas_map[child_full_name] = {
                    "original_name": rel["child"],
                    "parent": rel["parent"],
                    "parent_hierarchy": rel["parent_hierarchy"],
                    "identity_cols": rel["identity_col"]
                }
        
        # Get all child original names to identify root schemas
        child_original_names = {info["original_name"] for info in child_schemas_map.values()}
        
        # Process all root schemas (those not appearing as children)
        for entity in schemas.keys():
            # Skip if this schema appears as a child
            if entity in child_original_names:
                continue
                
            flattened_props, _, _ = self.resolve_schema(
                entity, schemas, set(), None, None, None, None
            )
            
            if flattened_props:
                base_required = schemas.get(entity, {}).get("required", [])
                
                schema_output = {
                    "type": "object",
                    "properties": flattened_props,
                    "schema_name": entity
                }

                own_identity_fields = [
                    field_path 
                    for field_path, field_details in flattened_props.items() 
                    if field_details.get("x-Ed-Fi-isIdentity") 
                    and (len(base_required) == 0 or field_path.split('.')[0] in base_required or field_details.get("required"))
                ]
                
                if own_identity_fields:
                    schema_output["identity_fields"] = own_identity_fields
                
                base_required = schemas.get(entity, {}).get("required", [])
                if base_required:
                    schema_output["required_fields"] = base_required
                flattened_schemas[entity] = schema_output
                resolved_children[entity] = flattened_props  # Store for use by children
        
        # Process children level by level
        max_depth = max((len(info.get("parent_hierarchy") or []) for info in child_schemas_map.values()), default=0) + 1
        
        for depth in range(max_depth + 1):
            for child_full_name, child_info in child_schemas_map.items():
                original_name = child_info["original_name"]
                parent_name = child_info["parent"]
                parent_hierarchy = child_info.get("parent_hierarchy") or []
                
                # Only process children at current depth
                if len(parent_hierarchy) != depth:
                    continue
                
                # Get parent's resolved properties (which include grandparent fields if parent is a child)
                if parent_hierarchy:
                    parent_full_name = "_".join(parent_hierarchy + [parent_name])
                    parent_flattened_props = resolved_children.get(parent_full_name, {})
                else:
                    parent_flattened_props = resolved_children.get(parent_name, {})
                
                # Extract identity fields from parent's flattened properties
                parent_identity_fields_dict = {
                    field_path: field_details
                    for field_path, field_details in parent_flattened_props.items()
                    if field_details.get("x-Ed-Fi-isIdentity")
                }
                
                # If no parent flattened props available, fall back to base schema
                if not parent_identity_fields_dict:
                    parent_identity_fields_dict = self.get_identity_fields_with_details(parent_name, schemas)
                
                # Resolve the child schema with parent fields
                flattened_props, _, parent_cols = self.resolve_schema(
                    original_name, schemas, set(), None, parent_name, parent_identity_fields_dict, parent_hierarchy
                )
                
                if flattened_props:
                    base_required = schemas.get(original_name, {}).get("required", [])
                    
                    # Add parent name suffix to child_full_name
                    if parent_hierarchy:
                    # Has hierarchy, build full path
                        schema_name_with_parent = "_".join(parent_hierarchy + [parent_name, original_name])
                    else:
                        # Direct child
                        schema_name_with_parent = f"{parent_name}_{original_name}"
                    
                    schema_output = {
                        "type": "object",
                        "properties": flattened_props,
                        "schema_name": schema_name_with_parent
                    }
                    
                    parent_prefix = f"{parent_name}."
                    
                    own_identity_fields = [
                        field_path 
                        for field_path, field_details in flattened_props.items() 
                        if field_details.get("x-Ed-Fi-isIdentity") 
                        and not field_path.startswith(parent_prefix)
                    ]

                    base_required = schemas.get(entity, {}).get("required", [])
                    if base_required:
                        schema_output["required_fields"] = base_required
                    logger.debug(f"Schema: {schema_name_with_parent}")
                    logger.debug(f"Parent prefix: {parent_prefix}")
                    logger.debug(f"Own identity fields: {own_identity_fields}")               
                    if own_identity_fields:
                        schema_output["identity_fields"] = own_identity_fields
                    
                    if parent_cols:
                        schema_output["parent_identity_fields"] = parent_cols
                    
                    flattened_schemas[schema_name_with_parent] = schema_output
                    resolved_children[child_full_name] = flattened_props  # Store for grandchildren

        return {
            "schemas": flattened_schemas,
            "relationships": all_relationships
        }

    def _map_type(self, col_def: dict):
        """
        Map Ed-Fi/OpenAPI type definitions to PySpark DataTypes.
        Case-sensitive handling.
        """
        t = col_def.get("type")
        fmt = col_def.get("format")

        if t == "string":
            if fmt == "date":
                return DateType()
            if fmt == "date-time":
                return TimestampType()
            return StringType()

        if t == "integer":
            if fmt == "int64":
                return LongType()
            return IntegerType()

        if t == "number":
            if fmt == "double":
                return DoubleType()
            return DoubleType()

        if t == "boolean":
            return BooleanType()

        # Default fallback
        return StringType()


    def schema_dict_to_pyspark_struct(
        self,
        schema_dict: dict,
        force_nullable: bool = False,
    ) -> StructType:
        """
        Convert Ed-Fi style schema dictionary to a PySpark StructType.

        Parameters
        ----------
        schema_dict : dict
            Dictionary where keys are column names (including dotted names
            which must remain flat column names, NOT nested structs).

        force_nullable : bool
            If True → all columns are nullable.
            If False → nullable is determined from 'required' flag
                    (required=True → nullable=False).

        Returns
        -------
        StructType
        """

        fields = []

        for col_name, col_def in schema_dict.items():
            spark_type = self._map_type(col_def)

            if force_nullable:
                nullable = True
            else:
                # required=True → NOT nullable
                nullable = not col_def.get("required", False)

            fields.append(
                StructField(
                    col_name,  # Keep dotted names as-is (flat column)
                    spark_type,
                    nullable,
                )
            )

        return StructType(fields)

    def create_spark_schemas(self,
                             input_schemas: Optional[Dict[str,Any]]):
        spark_schemas = {}
        for table_name in input_schemas.keys():
            input_schema = input_schemas[table_name]['properties']
            spark_schema = self.schema_dict_to_pyspark_struct(input_schema, 
                                                        force_nullable=False)
            spark_schemas[table_name] = spark_schema
        return spark_schemas