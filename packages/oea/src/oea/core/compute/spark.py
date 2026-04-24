import logging
import threading
from datetime import datetime, timezone
from typing import Any, Dict, List, Literal, Optional, Tuple, Union

from delta.tables import DeltaTable
from pyspark import StorageLevel
from pyspark.errors import AnalysisException
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.functions import col, concat_ws, desc, from_unixtime, sha2, when
from pyspark.sql.types import (
    BooleanType,
    ByteType,
    DateType,
    DecimalType,
    DoubleType,
    FloatType,
    IntegerType,
    LongType,
    ShortType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)
from pyspark.sql.window import Window

from oea.core.interfaces.compute import AbstractComputeEngine

logger = logging.getLogger(__name__)


class SparkComputeEngine(AbstractComputeEngine):
    DEFAULT_SYNTHETIC_KEY = "_SYNTHETIC_UNIQUE_KEY"

    TYPE_MAPPING = {
        "string": StringType(),
        "int": IntegerType(),
        "integer": IntegerType(),
        "long": LongType(),
        "short": ShortType(),
        "byte": ByteType(),
        "float": FloatType(),
        "double": DoubleType(),
        "boolean": BooleanType(),
        "timestamp": TimestampType(),
        "date": DateType(),
        "decimal": DecimalType(10, 2),  # fallback if precision/scale not provided
    }

    PRIMITIVE_DATATYPES = [
        "string",
        "binary",
        "boolean",
        "tinyint",
        "smallint",
        "integer",
        "bigint",
        "float",
        "double",
        "decimal",
        "date",
        "timestamp",
    ]

    def __init__(
        self, config: Optional[Dict[str, Any]] = None, session: Optional[Any] = None
    ) -> None:
        self.config = config or {}
        if session is not None:
            self.spark = session
        elif "enable_hive_support" in config and config["enable_hive_support"] == True:
            self.spark = (
                SparkSession.builder.appName("SparkComputeEngine")
                .enableHiveSupport()
                .config("spark.sql.catalogImplementation", "hive")
                .getOrCreate()
            )
        elif "use_delta_catalog" in config and config["use_delta_catalog"] == True:
            self.spark = (
                SparkSession.builder.appName("SparkComputeEngine")
                .config(
                    "spark.sql.catalog.spark_catalog",
                    "org.apache.spark.sql.delta.catalog.DeltaCatalog",
                )
                .config(
                    "spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension"
                )
                .getOrCreate()
            )
        else:
            self.spark = SparkSession.builder.appName(
                "SparkComputeEngine"
            ).getOrCreate()
        # Apply any Spark configurations provided
        for key, value in self.config.get("spark_conf", {}).items():
            self.spark.conf.set(key, value)
        self.lock = threading.Lock()

    def get_session(self) -> SparkSession:
        return self.spark

    @property
    def supported_formats(self) -> List[str]:
        return ["csv", "json", "delta", "parquet"]

    @property
    def supported_table_formats(self) -> List[str]:
        return ["delta", "iceberg", "hudi"]

    @property
    def default_format(self) -> str:
        return "delta"

    def parse_type(self, dtype: str):
        """
        Parse the input dtype string and return the correct Spark DataType.
        Supports decimal precision/scale syntax like 'decimal(10,2)'.
        """
        dtype = dtype.strip().lower()

        if dtype.startswith("decimal"):
            if "(" in dtype and ")" in dtype:
                inside = dtype[dtype.find("(") + 1 : dtype.find(")")]
                precision, scale = map(int, inside.split(","))
                return DecimalType(precision, scale)
            return DecimalType(10, 2)  # default decimal

        if dtype not in SparkComputeEngine.TYPE_MAPPING:
            raise ValueError(f"Unsupported data type: {dtype}")

        return SparkComputeEngine.TYPE_MAPPING[dtype]

    def build_schema(self, schema_dict: dict) -> StructType:
        """
        Build a Spark StructType schema from a dictionary format:
        {
            "col1": {"datatype": "int", "nullable": True},
            "col2": {"datatype": "string"}
        }
        """
        fields = []
        for col, meta in schema_dict.items():
            dtype = meta.get("datatype")
            if not dtype:
                raise ValueError(f"Missing datatype for column: {col}")
            if dtype == "unix":
                dtype = "double"
            nullable = meta.get("nullable", True)
            fields.append(StructField(col, self.parse_type(dtype), nullable))
        return StructType(fields)

    def _current_utc_datetime_str(self) -> str:
        dt = datetime.now(timezone.utc)
        return dt.strftime("%Y%m%d%H%M%S") + f"{dt.microsecond // 1000:03d}"

    def load(
        self,
        source: Union[str, List[str]],
        format: Optional[str] = None,
        filter_expr: Optional[str] = None,
        options: Optional[Dict[str, Any]] = None,
    ) -> DataFrame:
        fmt = format or self.default_format
        # self._validate_table_format(fmt)
        reader = self.spark.read.format(fmt)
        if options:
            reader = reader.options(**options)
        df = reader.load(source)
        if filter_expr:
            df = df.filter(filter_expr)
        return df

    def unload(
        self,
        dataframe: DataFrame,
        destination: Union[str, List[str]],
        format: Optional[str] = None,
        options: Optional[Dict[str, Any]] = None,
    ) -> None:
        fmt = format or self.default_format
        # self._validate_table_format(fmt)
        writer = dataframe.write.format(fmt)
        if options:
            writer = writer.options(**options)
        writer.save(destination)

    def read_stream(
        self,
        source: Union[str, List[str]],
        format: str,
        schema: Any = None,
        force_string_schema: bool = False,
        options: Dict[str, Any] = None,
    ):
        if force_string_schema:
            # FIXME: 2025-11-05: read_options here passed for .readStream, not .read, which can break the workloads
            inferred_schema = self.infer_schema_at_path(
                path=source, format=format, read_options=options
            )
            schema = StructType(
                [
                    StructField(f.name, StringType(), True)
                    for f in inferred_schema.schema.fields
                ]
            )
            streaming_df = (
                self.spark.readStream.format(format)
                .schema(schema)
                .load(source, **options)
            )
        elif schema:
            streaming_df = (
                self.spark.readStream.format(format)
                .schema(schema)
                .load(source, **options)
            )
            streaming_df = self._add_null_columns(dataframe=streaming_df, schema=schema)
        else:
            self.spark.sql("set spark.sql.streaming.schemaInference=true")
            streaming_df = self.spark.readStream.format(format).load(source, **options)
        return streaming_df

    def display(
        self,
        location: Optional[Union[str, List[str]]] = None,
        dataframe: Optional[DataFrame] = None,
        format: str = "delta",
        num_rows: int = 20,
        options: Optional[Dict[str, Any]] = None,
    ) -> DataFrame:
        if dataframe and location:
            raise ValueError(
                f"Both dataframe ({dataframe}) and location ({location}) are provided. Only one should be non-null."
            )
        if dataframe:
            df = dataframe
        elif location:
            df = self.load(location, format=format, options=options)
        df.show(num_rows)
        return df

    def upsert(
        self,
        dataframe: DataFrame,
        destination: Union[str, List[str]],
        save_as_table: bool,
        keys: Union[str, List[str]],
        format: str,
        partitioned: bool = False,
        partition_keys: Optional[Union[str, List[str]]] = None,
        prune_expr: Optional[str] = None,
        enable_surrogate_key: bool = False,
        surrogate_key: str = "_META_SURROGATE_KEY",
        compare_hash: bool = False,
        drop_duplicates: bool = False,
        compare_fields: Optional[Union[str, List[str]]] = None,
        update_fields: Optional[Union[str, List[str]]] = None,
        insert_fields: Optional[Union[str, List[str]]] = None,
        ignore_fields: Optional[Union[str, List[str]]] = None,
        merge_deletes: bool = False,
        obfuscation_flag: bool = False,
        obfuscation_fields_map: Optional[Dict[str, str]] = None,
        options: Optional[Dict[str, Any]] = dict(),
    ) -> Optional[Dict[Any, Any]]:
        self._validate_table_format(format)
        self._validate_keys(keys)
        if not update_fields:
            update_fields = "*"
        if not insert_fields:
            insert_fields = "*"
        if drop_duplicates:
            dataframe = self._drop_duplicates(dataframe, keys)
        if enable_surrogate_key:
            dataframe = self.generate_surrogate_key(
                dataframe=dataframe, keys=keys, surrogate_key=surrogate_key
            )
        if compare_hash:
            dataframe = self.get_new_or_updated_records(
                dataframe=dataframe,
                destination=destination,
                keys=keys,
                format=format,
                compare_fields=compare_fields,
                cache_result=None,
            )  # Introduce Arg
        if obfuscation_flag:
            dataframe = self.pseudonymize(dataframe, obfuscation_fields_map)

        if format == "delta":
            return self._delta_upsert(
                dataframe=dataframe,
                destination=destination,
                keys=keys,
                partitioned=partitioned,
                partition_keys=partition_keys,
                prune_expr=prune_expr,
                update_fields=update_fields,
                insert_fields=insert_fields,
                merge_deletes=merge_deletes,
                save_as_table=save_as_table,
                options=options,
            )
        elif format == "iceberg":
            return self._iceberg_upsert(
                dataframe=dataframe,
                destination=destination,
                keys=keys,
                partitioned=partitioned,
                partition_keys=partition_keys,
                prune_expr=prune_expr,
                update_fields=update_fields,
                insert_fields=insert_fields,
                merge_deletes=merge_deletes,
                save_as_table=save_as_table,
                options=options,
            )
        elif format == "hudi":
            return self._hudi_upsert(
                dataframe=dataframe,
                destination=destination,
                keys=keys,
                partitioned=partitioned,
                partition_keys=partition_keys,
                prune_expr=prune_expr,
                update_fields=update_fields,
                insert_fields=insert_fields,
                merge_deletes=merge_deletes,
                save_as_table=save_as_table,
                options=options,
            )
        else:
            raise ValueError(f"Unsupported format: {format}")

    def overwrite(
        self,
        dataframe: DataFrame,
        destination: Union[str, List[str]],
        save_as_table,
        format: str,
        partitioned: bool = False,
        partition_keys: Optional[Union[str, List[str]]] = None,
        prune_expr: Optional[str] = None,
        obfuscation_flag: bool = False,
        obfuscation_fields_map: Optional[Dict[str, str]] = None,
        options: Optional[Dict[str, Any]] = None,
    ) -> Optional[Dict[Any, Any]]:
        if obfuscation_flag:
            dataframe = self.pseudonymize(dataframe, obfuscation_fields_map)
        if format not in self.supported_table_formats:
            return self._generic_overwrite(
                dataframe=dataframe,
                destination=destination,
                format=format,
                partitioned=partitioned,
                partition_keys=partition_keys,
                options=options,
            )
        elif format == "delta":
            return self._delta_overwrite(
                dataframe=dataframe,
                destination=destination,
                partitioned=partitioned,
                partition_keys=partition_keys,
                save_as_table=save_as_table,
                prune_expr=prune_expr,
                options=options,
            )
        elif format == "iceberg":
            return self._iceberg_overwrite(
                dataframe=dataframe,
                destination=destination,
                partitioned=partitioned,
                partition_keys=partition_keys,
                save_as_table=save_as_table,
                options=options,
            )
        elif format == "hudi":
            return self._hudi_overwrite(
                dataframe=dataframe,
                destination=destination,
                partitioned=partitioned,
                partition_keys=partition_keys,
                save_as_table=save_as_table,
                options=options,
            )
        else:
            raise ValueError(f"Unsupported format: {format}")

    def append(
        self,
        dataframe: DataFrame,
        destination: Union[str, List[str]],
        save_as_table: bool,
        format: str,
        partitioned: bool = False,
        partition_keys: Optional[Union[str, List[str]]] = None,
        obfuscation_flag: bool = False,
        obfuscation_fields_map: Optional[Dict[str, str]] = None,
        options: Optional[Dict[str, Any]] = None,
    ) -> Optional[Dict[Any, Any]]:
        if obfuscation_flag:
            dataframe = self.pseudonymize(dataframe, obfuscation_fields_map)
        if format not in self.supported_table_formats:
            return self._generic_append(
                dataframe=dataframe,
                destination=destination,
                format=format,
                partitioned=partitioned,
                partition_keys=partition_keys,
                save_as_table=save_as_table,
                options=options,
            )
        elif format == "delta":
            return self._delta_append(
                dataframe=dataframe,
                destination=destination,
                partitioned=partitioned,
                partition_keys=partition_keys,
                save_as_table=save_as_table,
                options=options,
            )
        elif format == "iceberg":
            return self._iceberg_append(
                dataframe=dataframe,
                destination=destination,
                partitioned=partitioned,
                partition_keys=partition_keys,
                save_as_table=save_as_table,
                options=options,
            )
        elif format == "hudi":
            return self._hudi_append(
                dataframe=dataframe,
                destination=destination,
                partitioned=partitioned,
                partition_keys=partition_keys,
                options=options,
            )
        else:
            raise ValueError(f"Unsupported format: {format}")

    def delete(
        self,
        destination: Union[str, List[str]],
        delete_expr: str,
        format: str,
        options: Optional[Dict[str, Any]] = None,
    ) -> Optional[Dict[Any, Any]]:
        self._validate_table_format(format)
        if format == "delta":
            return self._delta_delete(destination, delete_expr, options)
        elif format == "iceberg":
            return self._iceberg_delete(destination, delete_expr, options)
        elif format == "hudi":
            return self._hudi_delete(destination, delete_expr, options)
        else:
            raise ValueError(f"Unsupported format: {format}")

    def sql(self, query: str) -> DataFrame:
        return self.spark.sql(query)

    def query(
        self,
        source: str = None,
        predicates: Union[str, List[str]] = None,
        sql_query: str = None,
        format: str = None,
    ) -> DataFrame:
        """Run a query against the compute engine."""
        if sql_query and source:
            raise ValueError(
                f"sql ({sql_query}) and source ({source}) cannot be non-null at the same time"
            )
        if source:
            if predicates and isinstance(predicates, str):
                predicates = [predicates]
            predicates_str = ""
            if predicates and len(predicates) > 0:
                predicates_str = " AND ".join(predicates)
            df = self.load(source=source, format=format)
            return df.filter(predicates_str)
        elif sql_query:
            if predicates:
                raise ValueError(
                    "Non-null predicates not allowed when non-null sql_query passed as arg"
                )
            return self.spark.sql(sql_query)
        else:
            raise ValueError("Non-supported args combination passed")

    def checkpointed_transfer(
        self,
        source: Union[str, List[str]],
        destination: Union[str, List[str]],
        checkpoint_location: str,
        source_format: str,
        destination_format: str,
        read_options: Optional[Dict[str, Any]],
        write_options: Optional[Dict[str, Any]],
        streaming_dataframe: Optional[Any] = None,
        synthetic_key_components: Optional[List[str]] = None,
        partition_keys: Union[str, List[str]] = [],
        data_column: Optional[str] = None,
        hash_fields: Optional[Union[str, List[str]]] = [],
        transform_exprs: Optional[List[Dict[str, str]]] = None,
        metadata_map: Dict[str, Any] = {},
        path_field_map: Union[Dict[str, str], List[Dict[str, str]]] = {},
        schema: Optional[Any] = None,
        force_string_schema: bool = False,
        select_columns: Optional[List[str]] = None,
        debug: bool = False,
        repartition: Optional[int] = None,
        parse_schema_dict: bool = False,
        foreach_batch_function: Any = None,
    ) -> Dict[Any, Any]:
        number_of_new_inbound_rows = -1
        if select_columns is None:
            select_columns = ["*"]
        if isinstance(select_columns, str):
            select_columns = select_columns.split(",")
            select_columns = [column.strip() for column in select_columns]

        def wrapped_function(df, batch_id):
            df.persist()  # cache the df so it doesn't get read in multiple times when we write to multiple destinations. See: https://spark.apache.org/docs/latest/structured-streaming-programming-guide.html#foreachbatch
            foreach_batch_function(
                df, batch_id
            )  # NOTE: 2025-05-20: 'foreachBatch' does not support partitioning.
            df.unpersist()

        if isinstance(streaming_dataframe, DataFrame):
            streaming_df = streaming_dataframe
        else:
            if force_string_schema:
                # FIXME: 2025-11-05: read_options here passed for .readStream, not .read, which can break the workloads
                inferred_schema = self.infer_schema_at_path(
                    path=source, format=source_format, read_options=read_options
                )
                schema = StructType(
                    [
                        StructField(f.name, StringType(), True)
                        for f in inferred_schema.schema.fields
                    ]
                )
                streaming_df = (
                    self.spark.readStream.format(source_format)
                    .schema(schema)
                    .load(source, **read_options)
                )
            elif schema:
                if isinstance(schema, dict):
                    schema = self.build_schema(schema_dict=schema)
                if data_column:
                    # TODO: 2026-03-02: Evaluate
                    inferred_schema = self.infer_schema_at_path(
                        path=source, format=source_format, read_options=read_options
                    )
                    schema = StructType(
                        [
                            StructField(
                                inferred_field.name,
                                schema
                                if inferred_field.name == data_column
                                else StringType(),
                                True,
                            )
                            for inferred_field in inferred_schema.schema.fields
                        ]
                    )
                streaming_df = (
                    self.spark.readStream.format(source_format)
                    .schema(schema)
                    .load(source, **read_options)
                )
                streaming_df = self._add_null_columns(
                    dataframe=streaming_df, schema=schema
                )
            else:
                self.spark.sql("set spark.sql.streaming.schemaInference=true")
                streaming_df = self.spark.readStream.format(source_format).load(
                    source, **read_options
                )
        if repartition:
            streaming_df = streaming_df.repartition(repartition)
        if debug:
            with self.lock:
                logger.info(f"SOURCE: {source}")
                streaming_df.printSchema()

        ### METADATA COLUMNS
        streaming_df = self.add_metadata(
            dataframe=streaming_df,
            metadata_map={
                "_META_LAST_MODIFIED_DATETIME": F.lit(datetime.now(timezone.utc)),
                "_META_SOURCE_FILE_URL": F.input_file_name(),
            },
        )

        if metadata_map != {}:
            streaming_df = self.add_metadata(
                dataframe=streaming_df, metadata_map=metadata_map
            )
        path_metadata_map = {}
        if isinstance(path_field_map, dict):
            for path_component, column in path_field_map.items():
                regex = rf"/{path_component}=([^/]+)/"
                path_metadata_map[column] = F.regexp_extract(
                    "_META_SOURCE_FILE_URL", regex, 1
                )
        elif isinstance(path_field_map, list):
            for path_field_pair in path_field_map:
                path_component = path_field_pair["key"]
                column = path_field_pair["value"]
                regex = rf"/{path_component}=([^/]+)/"
                path_metadata_map[column] = F.regexp_extract(
                    "_META_SOURCE_FILE_URL", regex, 1
                )

        if path_metadata_map != {}:
            streaming_df = self.add_metadata(
                dataframe=streaming_df, metadata_map=path_metadata_map
            )

        ### APPLY TRANSFORMATION TO ADD TRANSFORMED VERSION
        if isinstance(transform_exprs, list):
            for transform_expr in transform_exprs:
                streaming_df = self._apply_spark_exprs(
                    dataframe=streaming_df,
                    target_column=transform_expr["target_column"],
                    expr=transform_expr["expr"],
                )

        if (
            isinstance(synthetic_key_components, list)
            and len(synthetic_key_components) > 0
        ):
            if SparkComputeEngine.DEFAULT_SYNTHETIC_KEY not in streaming_df.columns:
                streaming_df = self.generate_record_hash(
                    dataframe=streaming_df,
                    algorithm="sha2",
                    target_field=SparkComputeEngine.DEFAULT_SYNTHETIC_KEY,
                    fields=synthetic_key_components,
                )

        streaming_df = self.generate_record_hash(
            dataframe=streaming_df,
            algorithm="sha2",
            target_field="_META_SHA2_HASH",
            fields=hash_fields,
        )
        streaming_df = streaming_df.select(*select_columns)

        if foreach_batch_function:
            # NOTE: 2025-05-20: 'foreachBatch' does not support partitioning.
            query = (
                streaming_df.writeStream.format(destination_format)
                .outputMode("append")
                .trigger(availableNow=True)
                .option("checkpointLocation", checkpoint_location)
                .foreachBatch(wrapped_function)
                .start(destination, **write_options)
            )
        else:
            query = (
                streaming_df.writeStream.format(destination_format)
                .partitionBy(partition_keys)
                .outputMode("append")
                .trigger(availableNow=True)
                .option("checkpointLocation", checkpoint_location)
                .start(destination, **write_options)
            )
        query.awaitTermination()
        number_of_new_inbound_rows = query.lastProgress.get("numInputRows", -1)
        return {
            "operation": "structured_streaming",
            "format": destination_format,
            "path": destination,
            "applied_schema": schema,
            "metrics": {"numInputRows": number_of_new_inbound_rows},
        }

    def get_incremental_changes(
        self,
        source: Union[str, List[str]],
        destination: str,
        keys: Union[str, List[str]],
        watermark_field: str,
        drop_duplicates: bool = False,
        fail_on_no_watermak_field: bool = True,
        source_filter: Optional[str] = None,
        destination_filter: Optional[str] = None,
    ) -> Tuple[DataFrame, str]:
        """Fetch incremental changes between source and destination."""
        last_watermark = None
        try:
            if destination_filter:
                sink_df = (
                    self.load(destination)
                    .where(destination_filter)
                    .select(F.max(watermark_field).alias("__temp_last_watermark_value"))
                )
            else:
                sink_df = self.load(destination).select(
                    F.max(watermark_field).alias("__temp_last_watermark_value")
                )
            last_watermark = sink_df.first()["__temp_last_watermark_value"]
        except AnalysisException:
            # logger.info(f'[OEA][GET LATEST CHANGES] No delta lake found at destination for table: {table_name} - attempting to create one')
            # This means that there is no delta table at the sink_path yet.
            # We'll assume that the sink delta table is being created for the first time, meaning that all of the source data should be returned.
            pass

        if source_filter:
            changes_df = self.load(source).where(source_filter)
        else:
            changes_df = self.load(source)
        if watermark_field not in changes_df.columns:
            if fail_on_no_watermak_field:
                raise Exception(f"Watermark Field '{watermark_field}' Absent")
            else:
                return changes_df

        if last_watermark:
            changes_df = changes_df.where(f"{watermark_field} > '{last_watermark}'")

        if drop_duplicates:
            changes_df = self.drop_duplicates(
                dataframe=changes_df,
                keys=keys,
                drop_method="latest",
                ordering_column=watermark_field,
            )
        return changes_df, last_watermark

    def has_column(self, dataframe: DataFrame, column: str):
        df = dataframe
        if column not in df.columns:
            return False
        else:
            return True

    def has_equivalent_schema(
        self, dataframe1: DataFrame, dataframe2: DataFrame
    ) -> bool:
        df1 = dataframe1
        df2 = dataframe2
        return sorted(df1.schema, key=lambda f: f.name) == sorted(
            df2.schema, key=lambda f: f.name
        )

    def augment_schema(self, schema: Any, column: str, dtype: Any, nullable: bool):
        return schema.add(F.StructField(column, dtype, nullable))

    def add_metadata(self, dataframe: DataFrame, metadata_map: Dict[str, Any]):
        for column, definition in metadata_map.items():
            if isinstance(definition, (int, float, str, bool)):
                metadata_map[column] = F.lit(definition)
        df = dataframe
        df = df.withColumns(metadata_map)
        return df

    def add_missing_columns(
        self, dataframe: DataFrame, field_datatype_map: Dict[str, str]
    ):
        df = dataframe
        null_map = {}
        df_columns = df.columns
        for field, datatype in field_datatype_map.items():
            if field not in df_columns:
                null_map[field] = F.lit(None).cast(datatype)
        if null_map != {}:
            return self.add_metadata(dataframe=df, metadata_map=null_map)
        return df

    def add_timestamp_column(
        self,
        dataframe: DataFrame,
        raw_column: str,
        raw_format: Optional[str],
        target_column: str,
    ):
        df = dataframe
        if raw_format and raw_format == "yyyyMMddHHmmssSSS":
            self.spark.conf.set("spark.sql.legacy.timeParserPolicy", "CORRECTED")
            ts_col = F.to_timestamp(
                F.concat(
                    F.substring(F.col(raw_column), 1, 8),
                    F.lit("T"),
                    F.substring(F.col(raw_column), 9, 9),
                ),
                "yyyyMMdd'T'HHmmssSSS",  # properly quoting 'T'
            )
        elif raw_format is not None:
            ts_col = F.to_timestamp(F.col(raw_column), raw_format)
        else:
            ts_col = F.col(raw_column)
        df = df.withColumn(target_column, ts_col)
        return df

    def optimize(
        self,
        identifier: Optional[str] = None,
        location: Optional[str] = None,
        format: Optional[str] = "delta",
        ordering_columns: Optional[List[str]] = None,
        force_full: Optional[bool] = False,
    ):
        if identifier and location:
            raise ValueError(
                f"Both identifier ({identifier}) and location ({location}) are provided. Only one should be non-null."
            )
        elif identifier:
            optimization_str = f"OPTIMIZE {identifier}"
        elif location:
            if format == "delta":
                optimization_str = f"OPTIMIZE delta.`{location}`"
            else:
                raise Exception(f"Optimization of the format {format} not supported")
        if force_full:
            optimization_str = f"{optimization_str} FULL"
        if ordering_columns and (
            isinstance(ordering_columns, list) and len(ordering_columns) > 0
        ):
            ordering_columns_str = ",".join(ordering_columns)
            optimization_str = f"{optimization_str} ZORDER BY {ordering_columns_str}"
        return optimization_str

    # Helper methods
    def pseudonymize(
        self, dataframe: DataFrame, obfuscation_fields_map: dict
    ) -> DataFrame:
        """
        Obfuscate DataFrame columns based on provided obfuscation configuration.
        Expects a dict like {"Column1": "hash", "Column2": "mask"}.
        """
        if not obfuscation_fields_map:
            return dataframe  # no columns to obfuscate

        for column, method in obfuscation_fields_map.items():
            if column not in dataframe.columns:
                continue
            if method == "hash":
                dtype = [
                    f.dataType for f in dataframe.schema.fields if f.name == column
                ][0]
                if dtype.simpleString() == "string":
                    dataframe = dataframe.withColumn(column, sha2(F.col(column), 256))
                elif dtype.simpleString() == "timestamp":
                    dataframe = dataframe.withColumn(
                        column,
                        sha2(F.date_format(F.col(column), "yyyy-MM-dd HH:mm:ss"), 256),
                    )
                else:
                    dataframe = dataframe.withColumn(
                        column, sha2(F.col(column).cast("string"), 256)
                    )
            elif method == "mask":
                dataframe = dataframe.withColumn(column, F.lit("********"))
            elif method == "null":
                dataframe = dataframe.withColumn(column, F.lit(None))
            else:
                raise ValueError(f"Unsupported obfuscation method: {method}")
        return dataframe

    def drop_duplicates(
        self,
        dataframe: Any,
        keys: Union[str, List[str]],
        drop_method: str = "default",
        ordering_column: Optional[str] = None,
        **params: Any,
    ) -> Any:
        """Drop duplicates by specified key(s), optionally within partitions."""
        df = dataframe
        if isinstance(keys, str):
            keys = [keys]
        if drop_method == "default":
            df = df.dropDuplicates(subset=keys)
        elif drop_method == "latest":
            date_column = ordering_column or "_META_RUNDATE"
            if not isinstance(date_column, str):
                raise TypeError(
                    f"Invalid datatype of argument date_column: {date_column}"
                )
            window = Window.partitionBy(*keys).orderBy(desc(date_column))
            df = df.withColumn("_TEMP_DROP_DUPL_ROW_NUM", F.row_number().over(window))
            df = df.filter(F.col("_TEMP_DROP_DUPL_ROW_NUM") == 1)
            df = df.drop("_TEMP_DROP_DUPL_ROW_NUM")
        else:
            raise ValueError(f"Invalid value of drop_method: {drop_method}")
        return df

    def infer_schema_at_path(
        self, path: Union[str, List[str]], format: str, read_options: Optional[Any]
    ):
        format = format.lower()
        inferred_schema = self.spark.read.format(format).load(path, **read_options)
        return inferred_schema

    def validate_schema_at_path(
        self,
        path: Union[str, List[str]],
        format: str,
        read_options: Optional[Any],
        schema: Any,
    ):
        format = format.lower()
        if format == "csv":
            # Assume read_options have header=True
            header = self.spark.read.options(**read_options).csv(path).columns
            # Validate header positions for required schema fields
            expected_fields = [f.name for f in schema.fields]
            if header[: len(expected_fields)] != expected_fields:
                raise RuntimeError(
                    f"Header mismatch. Expected first fields {expected_fields}, found {header}"
                )
        else:
            pass

    def extract_primitive_schema(self, schema: Optional[StructType]) -> StructType:
        """
        Return a StructType containing only primitive columns from the input schema.
        """
        if schema is None:
            return schema
        return StructType(
            [
                field
                for field in schema.fields
                if field.dataType.simpleString().split("(")[0]
                in SparkComputeEngine.PRIMITIVE_DATATYPES
            ]
        )

    def enforce_schema(
        self,
        dataframe: DataFrame,
        schema: Any,
        apply_schema_to_nested_fields: bool = False,
        force_json_serialize_fields: Optional[List[str]] = None,
        behavior: Literal["legacy", "new", None] = "legacy",
    ):
        df = dataframe
        target_schema = schema
        if target_schema is None:
            return dataframe
        if behavior and behavior == "legacy":
            for field in target_schema.fields:
                if field.name not in df.columns:
                    df = df.withColumn(field.name, F.lit(None).cast(field.dataType))
                else:
                    df = df.withColumn(
                        field.name, F.col(field.name).cast(field.dataType)
                    )
            return df

        for field in target_schema.fieldNames():
            target_column_struct = target_schema[field]
            if field in force_json_serialize_fields:
                if field not in df.columns:
                    df = df.withColumn(field, F.lit(None).cast("string"))
                else:
                    df = df.withColumn(
                        field, F.to_json(col=F.col(field), options={"mode": "FAILFAST"})
                    )
            elif (
                target_column_struct.dataType.typeName()
                in SparkComputeEngine.PRIMITIVE_DATATYPES
            ):
                if field in df.columns:
                    df = df.withColumn(
                        field, F.col(field).cast(target_column_struct.dataType)
                    )
                else:
                    df = df.withColumn(
                        field, F.lit(None).cast(target_column_struct.dataType)
                    )
            else:
                if field not in df.columns:
                    df = df.withColumn(
                        field, F.lit(None).cast(target_column_struct.dataType)
                    )
                else:
                    if apply_schema_to_nested_fields:
                        if df.schema[field].dataType.simpleString() == "string":
                            df = df.withColumn(f"{field}_json", F.col(field))
                        else:
                            df = df.withColumn(
                                f"{field}_json",
                                F.to_json(
                                    col=F.col(field), options={"mode": "FAILFAST"}
                                ),
                            )
                        df = df.withColumn(
                            field,
                            F.from_json(
                                F.col(f"{field}_json"), target_column_struct.dataType
                            ),
                        )
                        df = df.drop(f"{field}_json")
        return df

    def _apply_spark_exprs(
        self, dataframe: DataFrame, target_column: str, expr: Optional[str]
    ) -> DataFrame:
        df = dataframe
        if expr is None:
            return df
        df = df.withColumn(target_column, F.expr(expr))
        return df

    def _add_null_columns(self, dataframe: DataFrame, schema: Any):
        df = dataframe
        for field in schema.fields:
            if field.name not in df.columns:
                df = df.withColumn(field.name, F.lit(None).cast(field.dataType))
        return df

    def _validate_table_format(self, format: str) -> None:
        if format not in self.supported_table_formats:
            raise ValueError(f"Unsupported format: {format}")

    def _validate_keys(self, keys: Union[str, List[str]]) -> None:
        if not keys:
            raise ValueError("Primary keys must be provided for upsert operations.")

    def _drop_duplicates(
        self, dataframe: DataFrame, keys: Union[str, List[str]]
    ) -> DataFrame:
        return dataframe.dropDuplicates([keys] if isinstance(keys, str) else keys)

    def _apply_pruning(
        self, dataframe: DataFrame, prune_expr: Optional[str]
    ) -> DataFrame:
        if prune_expr:
            return dataframe.filter(prune_expr)
        return dataframe

    def rename_column(
        self, dataframe: Any, original_column: str, renamed_column: str
    ) -> DataFrame:
        df = dataframe
        df = df.withColumnRenamed(original_column, renamed_column)
        return df

    def drop_column(self, dataframe: Any, column: str) -> DataFrame:
        df = dataframe
        return df.drop(column)

    def select_except(self, dataframe: Any, exclude_columns: List[str]) -> DataFrame:
        exclude = set(exclude_columns)
        return dataframe.select(
            *[col(f"`{c}`") for c in dataframe.columns if c not in exclude]
        )

    def coalesce_column(
        self, dataframe: Any, target_column: str, source_columns: List[str]
    ) -> DataFrame:
        df = dataframe
        return df.withColumn(
            target_column,
            F.coalesce(*[df[col] for col in source_columns if col in df.columns]),
        )

    def generate_composite_key(
        self,
        dataframe: Any,
        components: List[str],
        column_name: str = "lakeId",
        hash: bool = False,
    ) -> Any:
        """Concatenate multiple columns into a single composite Key."""
        df = dataframe
        concatenated_cols = F.concat_ws("_", *[F.col(col) for col in components])
        if hash:
            df = df.withColumn(column_name, F.sha2(concatenated_cols, 256))
        else:
            df = df.withColumn(column_name, concatenated_cols)
        return df

    def apply_column_transformations(self, dataframe: DataFrame, map: Dict[Any, str]):
        df = dataframe
        df = df.withColumns(map)
        return df

    def apply_filter(self, dataframe: DataFrame, filter_expr: Optional[str]):
        df = dataframe
        if filter_expr is None:
            return df
        df = df.where(filter_expr)
        return df

    def check_table_exists_at_path(self, path: str, format: str):
        if format == "delta":
            if DeltaTable.isDeltaTable(self.spark, path):
                return True
            else:
                return False
        else:
            raise NotImplementedError("Only Delta Supported")

    def generate_surrogate_key(
        self,
        dataframe: DataFrame,
        keys: Union[str, List[str]],
        surrogate_key: str = "surrogate_key",
        integer_prefix: Optional[int] = None,
        target_num_digits: Optional[int] = None,
    ) -> DataFrame:
        """
        Generate a surrogate key for the DataFrame based on composite primary keys.

        Parameters:
            dataframe (DataFrame): The input PySpark DataFrame.
            keys (str or list): Primary key column(s).
            surrogate_key (str): Desired name for the surrogate key column.

        Returns:
            - Transformed DataFrame with the surrogate key.
        """
        if isinstance(keys, str):
            keys = [keys]
        df = dataframe
        temp_keys = []
        for col in keys:
            temp_key = "__temp_surrogate_" + col
            df = df.withColumn(
                temp_key, F.coalesce(F.col(col).cast("string"), F.lit("NULL"))
            )
            temp_keys.append(temp_key)
        concatenated_cols = F.concat_ws("||", *[F.col(col) for col in temp_keys])
        df = df.withColumn(
            "__temp_surrogate_hash_value", F.sha2(concatenated_cols, 256)
        )
        window_spec = Window.orderBy("__temp_surrogate_hash_value")
        df = df.withColumn(surrogate_key, F.row_number().over(window_spec))
        if (
            integer_prefix is not None
            and isinstance(target_num_digits, int)
            and target_num_digits > 0
        ):
            multiplier = 10**target_num_digits
            df = df.withColumn(
                surrogate_key,
                F.lit(integer_prefix) * F.lit(multiplier) + F.col(surrogate_key),
            )
        df = df.drop("__temp_surrogate_hash_value")
        for col in temp_keys:
            df = df.drop(col)
        return df

    def generate_record_hash(
        self,
        dataframe: DataFrame,
        algorithm: str,
        target_field: str,
        fields: Optional[Union[str, List[str]]],
        field_delimiter: str = "||",
        salt: Optional[str] = None,
    ) -> DataFrame:
        if fields:
            if not (
                isinstance(fields, (str, list))
                and (isinstance(fields, str) or all(isinstance(f, str) for f in fields))
            ):
                raise TypeError("`fields` must be a string or list of strings.")
            fields_list = [fields] if isinstance(fields, str) else fields
            fields_list = [F.col(field) for field in fields_list]
            fields_list = fields_list + [F.lit(salt)] if salt else fields_list
            if len(fields_list) == 0 and not salt:
                return dataframe.withColumn(target_field, F.lit("Not Specified"))
            elif len(fields_list) == 1 and salt:
                return dataframe.withColumn(target_field, F.lit("Not Specified"))
            if algorithm is None or algorithm.lower() in [
                "sha",
                "sha2",
                "sha-256",
                "sha2-256",
            ]:
                return dataframe.withColumn(
                    target_field, sha2(concat_ws(field_delimiter, *fields_list), 256)
                )
            else:
                raise NotImplementedError(
                    f"Hashing algorithm '{algorithm}' is not supported"
                )
        return dataframe

    def _filter_update_fields(
        self, dataframe: DataFrame, update_fields: Optional[Union[str, List[str]]]
    ) -> DataFrame:
        if update_fields:
            fields_list = (
                [update_fields] if isinstance(update_fields, str) else update_fields
            )
            return dataframe.select(*fields_list)
        return dataframe

    def register_temporary_view(self, dataframe: DataFrame, view: str) -> DataFrame:
        dataframe.createOrReplaceTempView(view)
        return dataframe

    def drop_temporary_view(self, view: str) -> bool:
        """
        Drop a local temporary view that was previously registered.

        :param view: the name of the temp view to drop
        :return: True if the view was dropped successfully, False otherwise
        """
        return self.spark.catalog.dropTempView(view)

    def cache_dataframe(
        self, dataframe: DataFrame, storage_level: Optional[str] = None
    ):
        df = dataframe
        if storage_level is None:
            return df.persist(StorageLevel.MEMORY_ONLY)
        elif storage_level.strip().upper() == "MEMORY_ONLY":
            return df.persist(StorageLevel.MEMORY_ONLY)
        elif storage_level.strip().upper() == "MEMORY_ONLY_2":
            return df.persist(StorageLevel.MEMORY_ONLY_2)
        elif storage_level.strip().upper() == "MEMORY_AND_DISK":
            return df.persist(StorageLevel.MEMORY_AND_DISK)
        elif storage_level.strip().upper() == "MEMORY_AND_DISK_2":
            return df.persist(StorageLevel.MEMORY_AND_DISK_2)
        else:
            raise ValueError("Invalid or non-supported storage level passed")

    def get_new_or_updated_records(
        self,
        dataframe: DataFrame,
        destination: str,
        keys: Union[str, List[str]],
        format: str,
        compare_fields: Union[str, List[str]],
        cache_result: Optional[bool] = False,
    ):
        df_destination = None
        try:
            df_destination = self.load(source=destination, format=format)
        except AnalysisException as error:
            logger.info(
                f"[ALERT] Error while loading from {destination} into a dataframe: {error}; returning fully loaded data"
            )
            return dataframe
        thread_id = threading.get_ident()
        source_view = f"temp_vw_cdc_source_{thread_id}"
        destination_view = f"temp_vw_cdc_destination_{thread_id}"
        df_source = dataframe
        df_source = self.generate_record_hash(
            dataframe=df_source,
            algorithm="sha2",
            target_field="_cdc_temp_source_key",
            fields=keys,
        )
        df_source = self.generate_record_hash(
            dataframe=df_source,
            algorithm="sha2",
            target_field="_cdc_temp_source_hash",
            fields=compare_fields,
        )
        self.register_temporary_view(df_source, source_view)
        # df_destination = self.load(source = destination,
        #                            format = table_format)
        df_destination = self.generate_record_hash(
            dataframe=df_destination,
            algorithm="sha2",
            target_field="_cdc_temp_destination_key",
            fields=keys,
        )
        df_destination = self.generate_record_hash(
            dataframe=df_destination,
            algorithm="sha2",
            target_field="_cdc_temp_destination_hash",
            fields=compare_fields,
        )
        self.register_temporary_view(df_destination, destination_view)
        query = f"""
                    SELECT {source_view}.* 
                    FROM {source_view}
                    LEFT JOIN {destination_view}
                        ON {source_view}._cdc_temp_source_key = {destination_view}._cdc_temp_destination_key
                    AND ({source_view}._cdc_temp_source_hash != {destination_view}._cdc_temp_destination_hash
                            OR {source_view}._cdc_temp_source_hash IS NULL )
                 """
        df = self.sql(query)
        df = df.drop("_cdc_temp_source_key")
        df = df.drop("_cdc_temp_source_hash")
        if cache_result:
            df = df.cache()
        self.drop_temporary_view(source_view)
        self.drop_temporary_view(destination_view)
        return df

    def filter_by_watermark(
        self,
        dataframe: DataFrame,
        watermark_column: str,
        watermark_type: str,
        watermark_format: Optional[str],
        old_watermark: Union[str, int],
        new_watermark: Union[str, int],
        buffer_period_days: Union[str, int],
        bypass_buffering: bool = False,
        days_since_no_watermark_change: Optional[int] = None,
    ):
        df = dataframe
        old_watermark = (
            str(old_watermark)
            if watermark_type.strip().lower() in {"string", "datetime", "timestamp"}
            else old_watermark
        )
        new_watermark = (
            str(new_watermark)
            if watermark_type.strip().lower() in {"string", "datetime", "timestamp"}
            else new_watermark
        )
        is_watermark_timestamp = watermark_type.strip().lower() in {
            "datetime",
            "timestamp",
        }
        if (
            days_since_no_watermark_change
            and days_since_no_watermark_change >= buffer_period_days
        ):
            bypass_buffering = True
        if not bypass_buffering and buffer_period_days and is_watermark_timestamp:
            if isinstance(watermark_format, str):
                if watermark_format == "yyyyMMddHHmmssSSS":
                    self.spark.conf.set(
                        "spark.sql.legacy.timeParserPolicy", "CORRECTED"
                    )

                    # Adjust column by injecting 'T'
                    ts_col = F.to_timestamp(
                        F.concat(
                            F.substring(F.col(watermark_column), 1, 8),
                            F.lit("T"),
                            F.substring(F.col(watermark_column), 9, 9),
                        ),
                        "yyyyMMdd'T'HHmmssSSS",  # properly quoting 'T'
                    )

                    # Adjust old/new watermark literals similarly
                    old_ts = F.to_timestamp(
                        F.concat(
                            F.lit(old_watermark[0:8]),
                            F.lit("T"),
                            F.lit(old_watermark[8:17]),
                        ),
                        "yyyyMMdd'T'HHmmssSSS",
                    )

                    new_ts = F.to_timestamp(
                        F.concat(
                            F.lit(new_watermark[0:8]),
                            F.lit("T"),
                            F.lit(new_watermark[8:17]),
                        ),
                        "yyyyMMdd'T'HHmmssSSS",
                    )
                    watermark_format = "yyyyMMdd'T'HHmmssSSS"
                else:
                    ts_col = F.to_timestamp(F.col(watermark_column), watermark_format)

                    old_ts = F.to_timestamp(F.lit(old_watermark), watermark_format)
                    new_ts = F.to_timestamp(F.lit(new_watermark), watermark_format)
            else:
                # Assume that the column is already stored as timestamp
                ts_col = F.col(watermark_column)
                old_ts = F.lit(old_watermark)
                new_ts = F.lit(new_watermark)

            lower_bound = old_ts - F.expr(f"INTERVAL {buffer_period_days} DAYS")
            df = (
                df.withColumn("_tmp_ts", ts_col)
                .filter((F.col("_tmp_ts") > lower_bound) & (F.col("_tmp_ts") <= new_ts))
                .drop("_tmp_ts")
            )
        else:
            if not is_watermark_timestamp:
                logger.info(
                    f"[WARNING] Buffering of data based on checkpoints not possible for column {watermark_column}"
                )
            else:
                logger.info(
                    f"[WARNING] Bypassing Buffering for timestamp watermark: {watermark_column}"
                )
            df = df.where(
                f"{watermark_column} > '{old_watermark}' AND {watermark_column} <= '{new_watermark}'"
            )
        return df

    def _delta_get_key_statement(
        self, keys: Union[str, List[str]], prune_expr: Optional[str] = None
    ) -> str:
        if isinstance(keys, str):
            keys = [keys]
        ks = " AND ".join(f"sink.{c} = updates.{c}" for c in keys)

        # Append prune expression if provided
        if prune_expr:
            return f"({prune_expr}) AND ({ks})"
        return ks

    # Delta Lake specific implementations
    def _delta_upsert(
        self,
        dataframe: DataFrame,
        destination: Union[str, List[str]],
        keys: Union[str, List[str]],
        partitioned: Optional[bool],
        partition_keys: Optional[Union[str, List[str]]],
        prune_expr: Optional[str],
        update_fields: Optional[Union[str, List[str]]],
        insert_fields: Optional[Union[str, List[str]]],
        merge_deletes: bool,
        save_as_table: bool,
        options: Optional[Dict[str, Any]],
    ) -> Optional[Dict[Any, Any]]:
        df = dataframe
        if not isinstance(update_fields, str):
            update_fields = list(set(update_fields).union(set(keys)))
            insert_fields = list(set(insert_fields).union(set(keys)))
        if DeltaTable.isDeltaTable(self.spark, destination):
            delta_table_sink = DeltaTable.forPath(self.spark, destination)
            key_statement = self._delta_get_key_statement(
                keys=keys, prune_expr=prune_expr
            )
            update_map = {
                f"sink.{column}": f"updates.{column}" for column in update_fields
            }
            insert_map = {
                f"sink.{column}": f"updates.{column}" for column in insert_fields
            }
            if merge_deletes:
                # NOTE: Prune expression used differently to merge deletes
                # TODO: 2026-02-19: Evaluate for any side-effects
                key_statement = self._delta_get_key_statement(
                    keys=keys, prune_expr=None
                )
                delta_table_sink.alias("sink").merge(
                    df.alias("updates"), key_statement
                ).whenMatchedDelete(condition=prune_expr).execute()
            elif isinstance(update_fields, str) and update_fields == "*":
                if isinstance(insert_fields, str) and insert_fields == "*":
                    delta_table_sink.alias("sink").merge(
                        df.alias("updates"), key_statement
                    ).whenMatchedUpdateAll().whenNotMatchedInsertAll().execute()
                else:
                    delta_table_sink.alias("sink").merge(
                        df.alias("updates"), key_statement
                    ).whenMatchedUpdateAll().whenNotMatchedInsert(
                        values=insert_map
                    ).execute()
            else:
                delta_table_sink.alias("sink").merge(
                    df.alias("updates"), key_statement
                ).whenMatchedUpdate(set=update_map).whenNotMatchedInsert(
                    values=insert_map
                ).execute()
            upsert_metrics = delta_table_sink.history(1).select("*").first()
            # convert the Row into a dict
            if upsert_metrics is not None:
                return {
                    "operation": "upsert",
                    "format": "delta",
                    "path": destination,
                    "metrics": upsert_metrics.asDict(),
                }
            else:
                return {
                    "operation": "upsert",
                    "format": "delta",
                    "path": destination,
                    "metrics": {},
                }
        else:
            overwrite_metrics = self._delta_overwrite(
                dataframe=df,
                destination=destination,
                partitioned=partitioned,
                partition_keys=partition_keys,
                save_as_table=save_as_table,
                prune_expr=None,  # Current Stop-gap (Issue - For initial load, concurrent writes not allowed)
                options=options,
            )
            return {
                "operation": "upsert",
                "format": "delta",
                "path": destination,
                "metrics": overwrite_metrics["metrics"],
            }

    def _iceberg_upsert(
        self,
        dataframe: Any,
        destination: Union[str, List[str]],
        keys: Union[str, List[str]],
        partitioned: bool,
        partition_keys: Optional[Union[str, List[str]]],
        prune_expr: Optional[str],
        update_fields: Optional[Union[str, List[str]]],
        insert_fields: Optional[Union[str, List[str]]],
        merge_deletes: bool,
        save_as_table: bool,
        options: Optional[Dict[str, Any]],
    ) -> Optional[Dict[Any, Any]]:
        """Apache Iceberg specific upsert implementation."""
        raise NotImplementedError("Not Implemented")

    def _hudi_upsert(
        self,
        dataframe: Any,
        destination: Union[str, List[str]],
        keys: Union[str, List[str]],
        partitioned: bool,
        partition_keys: Optional[Union[str, List[str]]],
        prune_expr: Optional[str],
        update_fields: Optional[Union[str, List[str]]],
        insert_fields: Optional[Union[str, List[str]]],
        merge_deletes: bool,
        save_as_table: bool,
        options: Optional[Dict[str, Any]],
    ) -> Optional[Dict[Any, Any]]:
        """Apache Hudi specific upsert implementation."""
        raise NotImplementedError("Not Implemented")

    def _generic_overwrite(
        self,
        dataframe: DataFrame,
        destination: Union[str, List[str]],
        format: str,
        partitioned: bool,
        partition_keys: Optional[Union[str, List[str]]],
        save_as_table: bool,
        options: Optional[Dict[str, Any]],
    ) -> Optional[Dict[Any, Any]]:
        writer = dataframe.write.format(format).mode(
            "overwrite"
        )  # use overwrite save mode :contentReference[oaicite:0]{index=0}
        if partitioned and partition_keys:
            cols = (
                [partition_keys] if isinstance(partition_keys, str) else partition_keys
            )
            writer = writer.partitionBy(*cols)
            # writer = writer.option("partitionOverwriteMode", "dynamic")  # dynamic mode avoids full‐table drop :contentReference[oaicite:2]{index=2}
        if options:
            writer = writer.options(**options)
        if not save_as_table:
            writer.save(destination)
        else:
            writer.saveAsTable(destination)
        return {"operation": "overwrite", "format": format, "path": destination}

    def _delta_overwrite(
        self,
        dataframe: DataFrame,
        destination: Union[str, List[str]],
        partitioned: bool,
        partition_keys: Optional[Union[str, List[str]]],
        save_as_table: bool,
        prune_expr: Optional[str],
        options: Optional[Dict[str, Any]],
    ) -> Optional[Dict[Any, Any]]:

        opts = dict(options) if options else {}

        df = dataframe.where(prune_expr) if prune_expr else dataframe

        if prune_expr and "overwriteSchema" in opts:
            df_dest = (
                self.spark.table(destination)
                if save_as_table
                else self.spark.read.format("delta").load(destination)
            )

            if self.has_equivalent_schema(df, df_dest):
                opts.pop("overwriteSchema", None)
            else:
                logger.info(
                    "[ALERT]: replaceWhere and overwriteSchema as mutually exclusive; attempting full overwrite with evolved schema"
                )
                opts.pop("replaceWhere", None)
                df_dest_filtered = df_dest.where(f"NOT ({prune_expr})")
                df = df_dest_filtered.unionByName(df, allowMissingColumns=True)
                prune_expr = None

        writer = df.write.format("delta").mode("overwrite")

        if partitioned and partition_keys:
            keys = (
                [partition_keys] if isinstance(partition_keys, str) else partition_keys
            )
            writer = writer.partitionBy(*keys)

        if prune_expr:
            writer = writer.option("replaceWhere", prune_expr)

        if opts:
            writer = writer.options(**opts)

        if save_as_table:
            writer.saveAsTable(destination)
            delta_table = DeltaTable.forName(self.spark, destination)
        else:
            writer.save(destination)
            delta_table = DeltaTable.forPath(self.spark, destination)

        last_metrics = {}
        try:
            hist_row = delta_table.history(1).first()
            last_metrics = hist_row.asDict() if hist_row else {}
        except AnalysisException:
            last_metrics = {}

        return {
            "operation": "overwrite",
            "format": "delta",
            "path": destination,
            "metrics": last_metrics,
        }

    def _iceberg_overwrite(
        self,
        dataframe: Any,
        destination: Union[str, List[str]],
        partitioned: bool,
        partition_keys: Optional[Union[str, List[str]]],
        options: Optional[Dict[str, Any]],
    ) -> Optional[Dict[Any, Any]]:
        """Apache Iceberg overwrite implementation."""
        raise NotImplementedError("Not Implemented")

    def _hudi_overwrite(
        self,
        dataframe: Any,
        destination: Union[str, List[str]],
        partitioned: bool,
        partition_keys: Optional[Union[str, List[str]]],
        options: Optional[Dict[str, Any]],
    ) -> Optional[Dict[Any, Any]]:
        """Apache Hudi overwrite implementation."""
        raise NotImplementedError("Not Implemented")

    def _generic_append(
        self,
        dataframe: DataFrame,
        destination: Union[str, List[str]],
        format: str,
        partitioned: bool,
        partition_keys: Optional[Union[str, List[str]]],
        save_as_table: bool,
        options: Optional[Dict[str, Any]],
    ) -> Optional[Dict[Any, Any]]:
        writer = dataframe.write.format(format).mode(
            "append"
        )  # append save mode for Delta :contentReference[oaicite:5]{index=5}

        if partitioned and partition_keys:
            cols = (
                [partition_keys] if isinstance(partition_keys, str) else partition_keys
            )
            writer = writer.partitionBy(*cols)
        if options:
            writer = writer.options(**options)
        if not save_as_table:
            writer.save(destination)
        else:
            writer.saveAsTable(destination)
        return {"operation": "append", "format": format, "path": destination}

    def _delta_append(
        self,
        dataframe: DataFrame,
        destination: Union[str, List[str]],
        partitioned: bool,
        partition_keys: Optional[Union[str, List[str]]],
        save_as_table: bool,
        options: Optional[Dict[str, Any]],
    ) -> Optional[Dict[Any, Any]]:
        """
        Append data to an existing Delta table or path.

        :param dataframe: Input PySpark DataFrame to append.
        :param destination: Path or table identifier.
        :param partitioned: Whether to partition output files.
        :param partition_keys: Column or list of columns to partition by.
        :param options: Additional write options.
        :returns: Dict with operation metadata.
        """
        df = dataframe
        writer = df.write.format("delta").mode(
            "append"
        )  # append save mode for Delta :contentReference[oaicite:5]{index=5}
        if partitioned and partition_keys:
            cols = (
                [partition_keys] if isinstance(partition_keys, str) else partition_keys
            )
            writer = writer.partitionBy(*cols)
            # writer = writer.option("partitionOverwriteMode", "dynamic")  # dynamic mode avoids full‐table drop :contentReference[oaicite:2]{index=2}
        if options:
            writer = writer.options(**options)

        if save_as_table:
            writer.saveAsTable(destination)
            delta_table = DeltaTable.forName(self.spark, destination)
        else:
            writer.save(destination)
            delta_table = DeltaTable.forPath(self.spark, destination)

        last_metrics = {}
        try:
            hist_row = delta_table.history(1).first()
            last_metrics = hist_row.asDict() if hist_row else {}
        except AnalysisException:
            last_metrics = {}

        return {
            "operation": "append",
            "format": "delta",
            "path": destination,
            "metrics": last_metrics,
        }

    def _iceberg_append(
        self,
        dataframe: Any,
        destination: Union[str, List[str]],
        partitioned: bool,
        partition_keys: Optional[Union[str, List[str]]],
        options: Optional[Dict[str, Any]],
    ) -> Optional[Dict[Any, Any]]:
        """Apache Iceberg append implementation."""
        raise NotImplementedError("Not Implemented")

    def _hudi_append(
        self,
        dataframe: Any,
        destination: Union[str, List[str]],
        partitioned: bool,
        partition_keys: Optional[Union[str, List[str]]],
        options: Optional[Dict[str, Any]],
    ) -> Optional[Dict[Any, Any]]:
        """Apache Hudi append implementation."""
        raise NotImplementedError("Not Implemented")

    def _delta_delete(
        self,
        destination: Union[str, List[str]],
        delete_expr: str,
        options: Optional[Dict[str, Any]] = None,
    ) -> Optional[Dict[Any, Any]]:
        """
        Deletes rows from a Delta table based on the provided predicate expression.

        Parameters:
        - destination: Path(s) to the Delta table(s).
        - delete_expr: SQL predicate string to identify rows for deletion.
        - options: Optional dictionary of additional options.

        Returns:
        - A dictionary with information about the deletion operation, such as the table path and predicate used.
        """
        destinations = [destination] if isinstance(destination, str) else destination
        results = {}
        for dest in destinations:
            try:
                delta_table = DeltaTable.forPath(self.spark, dest)
                delta_table.delete(delete_expr)
                if options.get("vacuum"):
                    delta_table.vacuum()
                results[dest] = f"Deleted rows where {delete_expr}"
            except Exception as e:
                results[dest] = f"Failed to delete rows: {str(e)}"
        return results

    def _iceberg_delete(
        self,
        destination: Union[str, List[str]],
        delete_expr: str,
        options: Optional[Dict[str, Any]],
    ) -> Optional[Dict[Any, Any]]:
        """Apache Iceberg delete implementation."""
        raise NotImplementedError("Not Implemented")

    def _hudi_delete(
        self,
        destination: Union[str, List[str]],
        delete_expr: str,
        options: Optional[Dict[str, Any]],
    ) -> Optional[Dict[Any, Any]]:
        """Apache Hudi delete implementation."""
        raise NotImplementedError("Not Implemented")

    def _normalize_unix_timestamps(self, df, timestamp_cols):
        for c in timestamp_cols:
            df = df.withColumn(
                c,
                when(col(c) > 1e12, from_unixtime(col(c) / 1000))
                .when(col(c) > 0, from_unixtime(col(c)))
                .otherwise(col(c)),
            )
        return df

    def dump_logs(
        self,
        data,
        schema_dict,
        lakehouse_name="system",
        table_name="etl_mapping_entity_log",
        format="delta",
    ):
        df = self.get_session().createDataFrame(
            data, schema=self.build_schema(schema_dict)
        )
        unix_cols = []
        for col, datatype in schema_dict.items():
            dtype = datatype.get("datatype")
            if dtype.lower() == "unix":
                unix_cols.append(col)
        df = self._normalize_unix_timestamps(df=df, timestamp_cols=unix_cols)
        return self.append(
            dataframe=df,
            format=format,
            destination=f"{lakehouse_name}.{table_name}",
            partitioned=False,
            partition_keys=None,
            save_as_table=True,
            options=None,
        )
