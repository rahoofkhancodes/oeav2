import pytest
from oea.tests.dummy_compute import DummyComputeEngine

@pytest.fixture(scope="function")
def dummy_engine(spark):
    return DummyComputeEngine(session=spark)

def test_load(dummy_engine):
    df = dummy_engine.load("dummy_source")
    assert df.count() == 1
    assert df.columns == ["id", "value"]

def test_unload(dummy_engine):
    df = dummy_engine.load("dummy_source")
    dummy_engine.unload(df, "dest", format="csv")
    assert dummy_engine._unloaded[0] == "dest"

def test_upsert(dummy_engine):
    df = dummy_engine.load("dummy_source")
    dummy_engine.upsert(df, "dest", keys="id", table_format="delta")
    assert dummy_engine._upserted

def test_append(dummy_engine):
    df = dummy_engine.load("dummy_source")
    dummy_engine.append(df, "dest", table_format="delta")
    assert dummy_engine._appended

def test_overwrite(dummy_engine):
    df = dummy_engine.load("dummy_source")
    dummy_engine.overwrite(df, "dest", table_format="delta")
    assert dummy_engine._overwritten

def test_delete(dummy_engine):
    dummy_engine.delete("dest", "id = 1", table_format="delta")
    assert dummy_engine._deleted == "id = 1"

def test_sql(dummy_engine):
    df = dummy_engine.sql("SELECT 1")
    assert df.collect()[0]["result"] == 1
