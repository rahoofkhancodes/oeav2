from oea.core.compute.abstract_compute import AbstractComputeEngine
from pyspark.sql import SparkSession

class DummyComputeEngine(AbstractComputeEngine):
    def __init__(self, session: SparkSession):
        self.spark = session
        self._uploaded = []
        self._unloaded = []
        self._upserted = False
        self._appended = False
        self._overwritten = False
        self._deleted = None

    def load(self, source, format=None, filter_expr=None, options=None):
        return self.spark.createDataFrame([(1, "A")], ["id", "value"])

    def unload(self, dataframe, destination, format=None, options=None):
        self._unloaded.append(destination)

    def upsert(self, *args, **kwargs):
        self._upserted = True
        return {"result": 1}

    def append(self, *args, **kwargs):
        self._appended = True
        return {"result": 1}

    def overwrite(self, *args, **kwargs):
        self._overwritten = True
        return {"result": 1}

    def delete(self, *args, **kwargs):
        if "filter_expr" in kwargs:
            self._deleted = kwargs["filter_expr"]
        elif len(args) > 1:
            self._deleted = args[1]
        else:
            self._deleted = None
        return {"result": 1}

    def sql(self, query):
        return self.spark.sql("SELECT 1 AS result")
