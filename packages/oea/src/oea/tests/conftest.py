import pytest
from pyspark.sql import SparkSession

@pytest.fixture(scope="session")
def spark():
    spark = SparkSession.builder \
        .appName("OEA Unit Tests") \
        .master("local[1]") \
        .getOrCreate()
    yield spark
    spark.stop()
