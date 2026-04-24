import pytest
from oea.tests.dummy_catalog import DummyCatalog

@pytest.fixture(scope="function")
def dummy_catalog():
    return DummyCatalog()

def test_register_and_get_table(dummy_catalog):
    schema = {"id": "int", "name": "string"}
    dummy_catalog.register_table("default.sales.customers", schema, "s3://path")
    result = dummy_catalog.get_table("default.sales.customers")
    assert result["schema"] == schema
    assert result["location"] == "s3://path"

def test_list_tables(dummy_catalog):
    dummy_catalog.register_table("default.sales.orders", {"id": "int"}, "s3://orders")
    dummy_catalog.register_table("default.sales.customers", {"id": "int"}, "s3://customers")
    tables = dummy_catalog.list_tables("default.sales")
    assert "default.sales.orders" in tables
    assert "default.sales.customers" in tables

def test_update_table(dummy_catalog):
    dummy_catalog.register_table("catalog.db.table", {"a": "int"}, "s3://old")
    dummy_catalog.update_table("catalog.db.table", location="s3://new")
    assert dummy_catalog.get_table("catalog.db.table")["location"] == "s3://new"

def test_delete_table(dummy_catalog):
    dummy_catalog.register_table("cat.db.tbl", {"a": "int"}, "loc")
    dummy_catalog.delete_table("cat.db.tbl")
    assert dummy_catalog.get_table("cat.db.tbl") == {}
