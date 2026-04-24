from typing import Any, Dict, List, Optional
from oea.core.interfaces.catalog import AbstractDataCatalog

class DummyCatalog(AbstractDataCatalog):
    def __init__(self, config: Optional[Dict[str, Any]] = None) -> None:
        super().__init__(config)
        self.tables = {}

    def register_table(self, identifier: str, schema: Dict[str, Any], location: str, options: Optional[Dict[str, Any]] = None) -> None:
        self.tables[identifier] = {
            "schema": schema,
            "location": location,
            "options": options or {}
        }

    def get_table(self, identifier: str) -> Dict[str, Any]:
        return self.tables.get(identifier, {})

    def list_tables(self, namespace: str) -> List[str]:
        return [k for k in self.tables if k.startswith(namespace)]

    def update_table(self, identifier: str, schema: Optional[Dict[str, Any]] = None, location: Optional[str] = None, options: Optional[Dict[str, Any]] = None) -> None:
        if identifier in self.tables:
            if schema:
                self.tables[identifier]["schema"] = schema
            if location:
                self.tables[identifier]["location"] = location
            if options:
                self.tables[identifier]["options"] = options

    def delete_table(self, identifier: str) -> None:
        if identifier in self.tables:
            del self.tables[identifier]
