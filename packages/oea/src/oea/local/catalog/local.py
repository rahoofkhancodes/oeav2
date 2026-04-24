from typing import Any, Dict, List, Optional

from oea.core.interfaces.catalog import AbstractDataCatalog
from pyspark.sql import SparkSession, DataFrame


class LocalCatalog(AbstractDataCatalog):
    """
    Local Spark catalog for development.

    Registers Delta tables into Spark's built-in (Hive-compatible) catalog
    so SQL like `SELECT * FROM db.table` works in local mode.

    No external metastore, no Fabric, no Glue.
    """

    def __init__(
        self,
        config: Optional[Dict[str, Any]] = None,
        key_vault_manager: Any = None,
        spark: Any = None,
    ) -> None:
        super().__init__(config)
        self.key_vault_manager = key_vault_manager
        self.spark = spark or SparkSession.builder.getOrCreate()

        if self.spark is None:
            raise ValueError("LocalCatalog requires a SparkSession")

    # ------------------------------------------------------------------
    # Core helpers
    # ------------------------------------------------------------------

    def _split_identifier(self, identifier: str):
        """
        Split identifier into database and table.
        Expected format: database.table
        """
        if "." not in identifier:
            raise ValueError(
                f"Invalid identifier '{identifier}'. Expected format 'database.table'"
            )
        return identifier.split(".", 1)

    # ------------------------------------------------------------------
    # Catalog APIs (LOCAL IMPLEMENTATION)
    # ------------------------------------------------------------------

    def create_database(self, database: str) -> None:
        self.spark.sql(f"CREATE DATABASE IF NOT EXISTS {database}")

    def create_schema_if_not_exists(self, schema: str) -> None:
        # Spark treats schema == database
        self.create_database(schema)

    def register_external_table(
        self,
        identifier: str,
        location: str,
        table_definition: Optional[Dict[str, Any]] = None,
        table_properties: Optional[Dict[str, Any]] = None,
        overwrite: bool = False,
    ) -> None:
        """
        Register an existing Delta table location into Spark catalog.
        """
        database, table = self._split_identifier(identifier)

        # Ensure database exists
        self.create_database(database)

        if overwrite:
            self.spark.sql(f"DROP TABLE IF EXISTS {database}.{table}")

        self.spark.sql(
            f"""
            CREATE TABLE IF NOT EXISTS {database}.{table}
            USING DELTA
            LOCATION '{location}'
            """
        )

    def table_exists(self, identifier: str) -> bool:
        database, table = self._split_identifier(identifier)
        result = self.spark.sql(f"SHOW TABLES IN {database} LIKE '{table}'").collect()
        return len(result) > 0

    def get_table(self, identifier: str) -> Dict[str, Any]:
        database, table = self._split_identifier(identifier)
        if not self.table_exists(identifier):
            return {}
        return {"database": database, "table": table}

    def list_tables(self, namespace: str) -> List[str]:
        self.create_database(namespace)
        rows = self.spark.sql(f"SHOW TABLES IN {namespace}").collect()
        return [row.tableName for row in rows]

    def update_table(
        self,
        identifier: str,
        location: Optional[str] = None,
        table_definition: Optional[Dict[str, Any]] = None,
        options: Optional[Dict[str, Any]] = None,
    ) -> None:
        # Local mode: no-op (re-registration handled via overwrite)
        return None

    def drop_table(self, identifier: str) -> None:
        database, table = self._split_identifier(identifier)
        self.spark.sql(f"DROP TABLE IF EXISTS {database}.{table}")

    def drop_database(self, database: str) -> None:
        self.spark.sql(f"DROP DATABASE IF EXISTS {database} CASCADE")
