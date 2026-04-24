from typing import Any, Dict, List, Optional
from pyspark.sql import SparkSession
from oea.core.interfaces.catalog import AbstractDataCatalog
from oea.core.interfaces.secret import AbstractSecretsManager


class OneLakeCatalog(AbstractDataCatalog):
    """
    Spark-SQL–backed catalog for OneLake (Fabric Lakehouse).
    Interacts with Delta tables via SparkSession.
    """

    def __init__(
        self,
        config: Optional[Dict[str, Any]] = None,
        key_vault_manager: Optional[AbstractSecretsManager] = None,
        spark: Optional[SparkSession] = None        # OneLake Catalog Specific Parameter
    ) -> None:
        super().__init__(config)
        # Use provided SparkSession or grab the active one
        self.key_vault_manager = key_vault_manager
        self.spark = spark or SparkSession.builder.getOrCreate()
        self.enable_schema = self.config.get("enable_schema", True)
        # Default catalog and schema (database) names
        # self.default_catalog = self.config.get("default_catalog", "hive_metastore")
        # self.default_schema  = self.config.get("default_schema", "dbo")

    @staticmethod
    def _parse_identifier(identifier: str, enable_schema: bool) -> Dict[str, Optional[str]]:
        parts = identifier.split(".")
        if len(parts) == 3:
            catalog, schema, table = parts
        elif len(parts) == 2 and not enable_schema:
            catalog, table = parts
            schema = None
        else:
            raise ValueError(
                "Identifier must be 'catalog.schema.table', 'catalog.table'"
            )
        return {"catalog": catalog, "schema": schema, "table": table}

    def register_external_table(
        self,
        identifier: str,
        location: str,
        table_definition: Optional[Dict[str, Any]]=None,
        table_properties: Optional[Dict[str, Any]]=None,
        overwrite: bool = False) -> None:
        """
        Register an external Delta table in OneLake.
        """
        # Build the CREATE EXTERNAL TABLE statement
        if overwrite: # TODO: 2025-11-13: Under Review
            self.drop_table(identifier=identifier)
        if table_definition is not None:
            cols = ", ".join(f"{col} {typ}" for col, typ in table_definition.items())
            sql = (
                f"CREATE TABLE IF NOT EXISTS {identifier}"
                f"({cols}) "
                f"USING DELTA "
                f"LOCATION '{location}'"
            )
        else:
            sql = (
                f"CREATE TABLE IF NOT EXISTS {identifier} "
                f"USING DELTA "
                f"LOCATION '{location}'"
            )
        if table_properties:
            opts = " ".join(f"{k}='{v}'" for k, v in table_properties.items())
            sql += f" TBLPROPERTIES ({opts})"
        self.spark.sql(sql)  # executes registration :contentReference[oaicite:6]{index=6}

    def table_exists(self, identifier: str) -> bool:
        return self.spark.catalog.tableExists(identifier)
    
    def get_table(self, identifier: str) -> Dict[str, Any]:
        """
        Retrieve table metadata via DESCRIBE EXTENDED.
        """
        desc = self.spark.sql(
            f"DESCRIBE EXTENDED {identifier}"
        ).collect()
        # Convert rows to a dict
        return {row.col_name: row.data_type or row.comment for row in desc}  # :contentReference[oaicite:7]{index=7}

    def list_tables(self, namespace: str) -> List[str]:
        """
        List tables in a given namespace (schema).
        """
        # namespace may be 'catalog.schema' or 'schema'
        parts = namespace.split(".")
        if len(parts) == 2:
            catalog, schema = parts
            df = self.spark.sql(f"SHOW TABLES IN {catalog}.{schema}")
        elif len(parts) == 1:
            catalog = parts[0]
            df = self.spark.sql(f"SHOW TABLES IN {catalog}")
        else:
           raise ValueError(
                "Identifier must be 'catalog.schema.table', 'catalog.table'"
            )
        # Use SHOW TABLES IN
        return [row.tableName for row in df.collect()]

    def update_table(
        self,
        identifier: str,
        location: Optional[str]=None,
        table_definition: Optional[Dict[str, Any]]=None,
        options: Optional[Dict[str, Any]]=None
    ) -> None:
        """
        Update schema or location of an existing table.
        """
        ids = self._parse_identifier(identifier, self.enable_schema)
        if table_definition:
            cols = ", ".join(f"{col} {typ}" for col, typ in table_definition.items())
            self.spark.sql(
                f"ALTER TABLE {identifier} REPLACE COLUMNS ({cols})"
            )  # :contentReference[oaicite:9]{index=9}

        if location:
            self.spark.sql(
                f"ALTER TABLE {identifier} SET LOCATION '{location}'"
            )  # :contentReference[oaicite:10]{index=10}

        if options:
            props = ", ".join(f"'{k}'='{v}'" for k, v in options.items())
            self.spark.sql(
                f"ALTER TABLE {identifier} SET TBLPROPERTIES ({props})"
            )

    def drop_table(self, identifier: str) -> None:
        """
        Drop a table from the catalog.
        """
        ids = self._parse_identifier(identifier, self.enable_schema)
        self.spark.sql(
            f"DROP TABLE IF EXISTS {identifier}"
        )  # :contentReference[oaicite:11]{index=11}

    def drop_database(self, database):
        self.spark.sql(f"DROP DATABASE IF EXISTS {database}")
    
    def create_database(self, database):
        pass