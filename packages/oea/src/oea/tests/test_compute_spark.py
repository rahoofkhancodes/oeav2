from oea.core.compute.spark import SparkComputeEngine

def test_simple_dataframe_count(spark):
    engine = SparkComputeEngine(session=spark)
    df = spark.createDataFrame([(1, "A"), (2, "B")], ["id", "value"])
    assert df.count() == 2
  
def test_dataframe_schema(spark):
    engine = SparkComputeEngine(session=spark)
    df = spark.createDataFrame([(1, "A")], ["id", "value"])
    expected_fields = ["id", "value"]
    actual_fields = df.schema.names
    assert actual_fields == expected_fields
