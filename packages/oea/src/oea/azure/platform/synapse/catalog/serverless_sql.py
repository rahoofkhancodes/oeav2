from typing import Any, Dict, List, Optional, Tuple
import pyodbc  # or any DB-API driver for Synapse serverless SQL
from oea.core.interfaces.catalog import AbstractDataCatalog
from oea.core.interfaces.secret import AbstractSecretsManager


class SynapseServerlessSQLCatalog(AbstractDataCatalog):
    def __init__(self, 
                 config: Optional[Dict[str, Any]] = None,
                 key_vault_manager: Optional[AbstractSecretsManager] = None) -> None:
        super().__init__(config)
        """
            config: Dict[str, Any]
                server: str
                database: str
                key_vault: Optional[str]
                auth: Dict[str, Any]
                    user_name: Optional[str] 
                    user_secret_name: Optional[str]
                    password_secret_name: str
                data_source: str
                driver: Optional[str]
            key_vault_manager: key_vault_manager object
        """
        self.key_vault_manager = key_vault_manager
        self.config = config or {}
        self.conn_str = self._get_connection_string(config=self.config)
        self.default_data_source = self.config['data_source']
        self.default_catalog = self.config.get("default_catalog")
        self.default_schema = self.config.get("default_schema", "dbo")
        if self.conn_str is None:
            raise ValueError("connection_string must be provided in config")
        self._conn = pyodbc.connect(self.conn_str, autocommit=True)

    @staticmethod
    def _parse_identifier(identifier: str) -> Tuple[str, str, str]:
        """
        Parses 'catalog.schema.table' or 'schema.table' or 'table'
        Returns (catalog, schema, table)
        """
        parts = identifier.split('.')
        if len(parts) == 3:
            return parts[0], parts[1], parts[2]
        elif len(parts) == 2:
            catalog = None
            schema, table = parts
            return catalog, schema, table
        elif len(parts) == 1:
            return None, None, parts[0]
        else:
            raise ValueError(f"Invalid identifier: {identifier}")

    def _get_connection_string(self, config: Dict[str,Any]):
        key_vault = config.get('key_vault', self.key_vault_manager.config['key_vault'])
        server = config['server']
        database = config['database']
        driver = config.get('driver', 'ODBC Driver 18 for SQL Server')
        auth_details = config.get('auth', {}) 

        password_secret_name = auth_details['password_secret_name']        
        user_name = auth_details.get('user_name')
        user_secret_name = auth_details.get('user_secret_name')
        if user_name and user_secret_name:
            raise ValueError('[ERROR] user_name and user_secret_name cannot be non-null at the same time')
        user = self.key_vault_manager.get_secret(key_vault=key_vault, name=user_secret_name) if user_secret_name is not None else user_name
        password = self.key_vault_manager.get_secret(key_vault=key_vault, name=password_secret_name)
        connection_string = f"DRIVER={{{driver}}};SERVER={server};DATABASE={database};UID={user};PWD={password};"
        return connection_string

    def _execute_query(self, 
                       sql: str, 
                       fetch_one: bool=False):
        with self._conn.cursor() as cur:
            cur.execute(sql)
            result = cur.fetchone() if fetch_one else None
        return result
    
    def register_view(self,
                      lakehouse: Optional[str],
                      schema: str,
                      view: str,
                      sql: str):
        sql = sql.strip()
        if not (sql.lower().startswith('create view') or sql.lower().startswith('create or alter view')):
            sql = f"CREATE OR ALTER VIEW {schema}.{view} AS {sql}"
        with self._conn.cursor() as cur:
            cur.execute(sql)
        
    def register_external_table(
        self,
        identifier: str,
        location: str,
        table_definition: Dict[str, str],
        table_properties: Optional[Dict[str, Any]] = None,
        overwrite: bool = False,
        data_source: str = None,
        file_format: str = None
    ) -> None:
        catalog, schema, table = self._parse_identifier(identifier)
        schema = schema or self.default_schema
        # Optionally drop existing
        if overwrite:
            self.drop_table(identifier)

        cols = ",\n  ".join(f"[{col}] {dtype}" for col, dtype in table_definition.items())
        ddl = f"CREATE EXTERNAL TABLE [{schema}].[{table}] (\n  {cols}\n) WITH (\n"
        ddl += f"  LOCATION = '{location}',\n"
        data_source = data_source or self.default_data_source
        if not data_source:
            raise ValueError("data_source name must be provided for external table")
        ddl += f"  DATA_SOURCE = {data_source},\n"
        if file_format:
            ddl += f"  FILE_FORMAT = {file_format}\n"
        ddl += ");"
        with self._conn.cursor() as cur:
            cur.execute(ddl)

    def get_table(self, identifier: str) -> Dict[str, Any]:
        _, schema, table = self._parse_identifier(identifier)
        schema = schema or self.default_schema
        sql = f"""
        SELECT *
        FROM INFORMATION_SCHEMA.TABLES
        WHERE TABLE_SCHEMA = '{schema}' AND TABLE_NAME = '{table}'
        """
        with self._conn.cursor() as cur:
            cur.execute(sql)
            row = cur.fetchone()
            if not row:
                raise ValueError(f"Table {identifier} not found")
            return dict(zip([c[0] for c in cur.description], row))

    def list_tables(self, namespace: str) -> List[str]:
        # namespace could be 'schema' or 'catalog.schema'
        parts = namespace.split('.')
        if len(parts) == 2:
            catalog, schema = parts
        else:
            catalog = None
            schema = parts[0]
        schema = schema or self.default_schema
        sql = f"""
        SELECT TABLE_SCHEMA, TABLE_NAME
        FROM INFORMATION_SCHEMA.TABLES
        WHERE TABLE_SCHEMA = '{schema}'
        """
        with self._conn.cursor() as cur:
            cur.execute(sql)
            return [f"{r.TABLE_SCHEMA}.{r.TABLE_NAME}" for r in cur.fetchall()]

    def update_table(
        self,
        identifier: str,
        table_definition: Optional[Dict[str, Any]] = None,
        location: Optional[str] = None,
        options: Optional[Dict[str, Any]] = None
    ) -> None:
        # Serverless SQL external tables don’t support ALTER EXTERNAL TABLE MODIFY columns
        # So simplest way: drop + recreate
        if table_definition is None and location is None:
            return
        old = None
        try:
            old = self.get_table(identifier)
        except ValueError:
            raise
        # For simplicity, require full re-definition
        if table_definition is None:
            # Can't introspect existing columns easily — raise
            raise NotImplementedError("Updating external table without new definition is not supported")
        loc = location or ''  # user may supply same or new
        # Reuse previous data_source / file_format if passed in options
        data_source = options.get("data_source") if options else None
        file_format = options.get("file_format") if options else None
        self.register_external_table(
            identifier,
            loc,
            table_definition,
            overwrite=True,
            data_source=data_source,
            file_format=file_format
        )

    def drop_table(self, identifier: str) -> None:
        _, schema, table = self._parse_identifier(identifier)
        schema = schema or self.default_schema
        sql = f"DROP EXTERNAL TABLE IF EXISTS [{schema}].[{table}];"
        with self._conn.cursor() as cur:
            cur.execute(sql)
    
    def create_database(self, database: str):
        pass # stub

    def drop_database(self, database: str):
        pass # stub
    
    def create_schema_if_not_exists(self, schema):
        sql = f"SELECT count(*) FROM sys.schemas WHERE name = N'{schema}';"
        is_schema_present = self._execute_query(sql=sql, 
                                       fetch_one=True)
        if is_schema_present[0] == 0:
            sql = f"CREATE SCHEMA [{schema}] AUTHORIZATION [dbo]"
            self._execute_query(sql=sql, 
                                fetch_one=False)


