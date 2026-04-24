"""
streaming_transformation.py
Reusable processor to transform landed ADLS raw data into curated delta tables.
"""

import builtins
import traceback
import atexit
import json
import signal
import sys
import time
import threading
from functools import partial
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime as dt
import pandas as pd
from threading import Lock
import logging
from math import ceil
from pyspark.sql import SparkSession, Window, Row
from delta.tables import DeltaTable
from pyspark.sql.functions import collect_list, count, col, bround, when, expr, max, lit, regexp_extract, concat_ws, row_number, current_timestamp, explode, from_json, unbase64, from_unixtime, udf
from pyspark.sql.utils import AnalysisException
import pyspark.sql.functions as F
from concurrent.futures import ThreadPoolExecutor, as_completed
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, DecimalType, DateType, TimestampType, ShortType, BooleanType, LongType, DoubleType, FloatType, MapType, ArrayType

import base64
from decimal import Decimal

from oea.core.compute.spark import SparkComputeEngine
from oea.azure.platform.fabric.utilities.notebook_utils import FabricPlatformUtils

__all__ = ["StreamingTransformation"]

# Enhanced logging configuration
logging.basicConfig(
    level=logging.INFO, 
    format="%(asctime)s %(levelname)s [%(name)s]: %(message)s"
)
logger = logging.getLogger("StreamingTransformation")
metrics_logger = logging.getLogger("TransformationMetrics")
metrics_handler = logging.FileHandler('/tmp/Transformation_metrics.log')
metrics_handler.setFormatter(logging.Formatter("%(asctime)s METRICS: %(message)s"))
metrics_logger.addHandler(metrics_handler)
metrics_logger.setLevel(logging.INFO)

class StreamingTransformation:
    def __init__(self,
                 compute: SparkComputeEngine,
                 oea_engine,
                 logs_base_path: str):

        self.compute = compute
        self.oea_engine = oea_engine
        self.spark = compute.get_session()
        self.platform_utils = self.oea_engine.platform_utils
        self.logs_base_path = logs_base_path
        self.metadata_lock = Lock()

        def decode_decimal_base64(val, scale=2):
            if val is None:
                return None
            try:
                decoded = base64.b64decode(val)
                int_val = int.from_bytes(decoded, byteorder='big', signed=True)
                return Decimal(int_val).scaleb(-scale)
            except Exception:
                return None

        self.decode_decimal_udf = udf(lambda x: decode_decimal_base64(x, scale=2), DecimalType(10, 2))
        
        self.logs_base_path = logs_base_path
        self.metadata_lock = Lock() 
        self.safe_casts = {
            "IntegerType": ["LongType", "DoubleType", "StringType"],
            "LongType": ["DoubleType", "StringType"],
            "FloatType": ["DoubleType", "StringType"],
            "DoubleType": ["StringType"],
            "StringType": ["StringType"]
        }

        self.SQL_TYPE_TO_SPARK_TYPE = {
            "tinyint": ShortType(),
            "smallint": ShortType(),
            "int": IntegerType(),
            "integer": IntegerType(),
            "bigint": LongType(),
            "bit": BooleanType(),
            "decimal": DecimalType(38, 2),
            "numeric": DecimalType(38, 2),
            "money": DecimalType(19, 4),
            "smallmoney": DecimalType(10, 4),
            "float": DoubleType(),
            "real": FloatType(),
            "date": DateType(),
            "time": StringType(),
            "datetime2": TimestampType(),
            "datetimeoffset": StringType(),
            "datetime": TimestampType(),
            "smalldatetime": TimestampType(),
            "char": StringType(),
            "varchar": StringType(),
            "text": StringType(),
            "nchar": StringType(),
            "nvarchar": StringType(),
            "ntext": StringType(),
            "uniqueidentifier": StringType()
        }
        
        self.DATA_TYPE_PRIORITY = {
            "bit": 1,                  # Boolean values
            "tinyint": 2,              # Small integer, 1 byte
            "smallint": 3,             # Integer, 2 bytes
            "int": 4,                  # Integer, 4 bytes
            "integer": 4,              # Same as int
            "bigint": 5,               # Big integer, 8 bytes
            "real": 6,                 # Floating point, 4 bytes
            "float": 7,                # Floating point, 8 bytes
            "decimal": 8,              # Fixed precision, user-defined size
            "numeric": 8,              # Fixed precision, user-defined size (same as decimal)
            "money": 9,                # Monetary values, 8 bytes
            "smallmoney": 10,          # Small monetary values, 4 bytes
            "date": 11,                # Date without time
            "time": 12,                # Time without date
            "smalldatetime": 13,       # Date and time, with smaller range
            "datetime": 14,            # Date and time, with larger range
            "datetime2": 15,           # More precise datetime with larger range
            "datetimeoffset": 16,      # Date and time with time zone
            "char": 17,                # Fixed length string
            "varchar": 18,             # Variable length string
            "text": 19,                # Variable length text (deprecated in modern SQL)
            "nchar": 20,               # Fixed length Unicode string
            "nvarchar": 21,            # Variable length Unicode string
            "ntext": 22,               # Variable length Unicode text (deprecated in modern SQL)
            "uniqueidentifier": 23     # GUID (Globally Unique Identifier)
        }
 
    def write_log_to_delta(self, component, message, topic="None"):
        log_df = self.spark.createDataFrame([{
            "timestamp": dt.now(),
            "component": component,
            "message": message,
            "topic": topic or ""
        }])
        log_df.coalesce(1).write.mode("append").format("delta").save(f"{self.logs_base_path}/logs/info")
    def write_error_to_delta(self, component, log_type, message, stack_trace=None, topic=None, error_msg=None):
            
        error_df = self.spark.createDataFrame([{
            "timestamp": dt.now(),
            "component": component,
            "log_type" : log_type,
            "stack_trace": stack_trace or "",
            "message": message,
            "topic": topic or "",
            "error_msg": error_msg or ""
        }])
        error_df.coalesce(1).write.mode("append").format("delta").save(f"{self.logs_base_path}/logs/errors")

# -----------------------------Schema Evolution Handling & Processing------------------------------

    def _fetch_schema_changes(self, metadata_base_path, raw_base_path):
        column_schema = StructType([
            StructField("type", StringType()),
            StructField("id", StringType()),
            StructField("table", StructType([
                StructField("columns", ArrayType(StructType([
                    StructField("name", StringType()),
                    StructField("typeExpression", StringType()),
                    StructField("optional", StringType())
                ])))
            ]))
        ])
        logger.info("Reading schema changes from parquet at: %s", f"{raw_base_path}/schema_changes")
        topic = "schema_changes"

        metadata_path, last_processed_timestamp = self._get_last_processed_timestamp(metadata_base_path, topic)
        
        delta_history_df = self.spark.sql(f"""DESCRIBE HISTORY facts_raw_{topic}""")
        latest_commit_timestamp = delta_history_df.orderBy("timestamp", ascending=False).first()["timestamp"]
        logger.info(f"Latest commit timestamp (logical timestamp): {latest_commit_timestamp}")
        adjusted_start_timestamp = latest_commit_timestamp + pd.Timedelta(milliseconds=1)

        if pd.to_datetime(last_processed_timestamp) >= pd.to_datetime(latest_commit_timestamp):
            logger.info("No new schema changes to process.")
            self.write_log_to_delta(
                component="_fetch_schema_changes",
                message="No new ALTER schema changes since last processed timestamp.",
                topic="Distinct topics with schema change: 0"
            )
            return self.spark.createDataFrame([], schema=StructType([])), self.spark.createDataFrame([], schema=StructType([StructField("topic", StringType())]))

        df = self.spark.read.format("delta") \
            .option("readChangeData", "true") \
            .option("startingTimestamp", last_processed_timestamp) \
            .load(f"{raw_base_path}/schema_changes")
            
        with self.metadata_lock:
            self.spark.sql(f"""
                MERGE INTO delta.`{metadata_path}` AS target
                USING (SELECT '{adjusted_start_timestamp}' AS last_processed_timestamp, '{topic}' AS TopicName) AS source
                ON target.TopicName = source.TopicName
                WHEN MATCHED THEN
                    UPDATE SET target.last_processed_timestamp = source.last_processed_timestamp
                WHEN NOT MATCHED THEN
                    INSERT (TopicName, last_processed_timestamp) VALUES (source.TopicName, source.last_processed_timestamp)
                """)

        df_with_schema = df.withColumn("TableChanges", from_json(df["Table_Changes"], ArrayType(column_schema)))
        schema_changes_parsed = df_with_schema.select(
            explode(col("TableChanges")).alias("evolvedSchema") 
        ).select(
            col("evolvedSchema.type").alias("change_type"),
            regexp_extract(col("evolvedSchema.id"), r'"([^"]+)"', 1).alias("database_name"),
            concat_ws("_",regexp_extract(col("evolvedSchema.id"), r'"([^"]+)"\."([^"]+)"$', 1),regexp_extract(col("evolvedSchema.id"), r'"([^"]+)"\."([^"]+)"$', 2)).alias("topic"),
            explode(col("evolvedSchema.table.columns")).alias("column")
        ).select(
            col("change_type"),
            col("database_name"),
            col("topic"),
            col("column.name").alias("column_name"),
            col("column.typeExpression").alias("column_data_type"),
            col("column.optional").alias("nullable_flag")
        )
        schema_changes_parsed = schema_changes_parsed.filter(schema_changes_parsed.change_type == "ALTER")
        distinct_topics = schema_changes_parsed.select("topic").distinct()
        logger.info("Distinct topics with schema change: %s", distinct_topics.count())
        self.write_log_to_delta(
            component="_fetch_schema_changes",
            message="Reading schema changes for all changed schema",
            topic=f"Distinct topics with schema change: {distinct_topics}"
            )
        return schema_changes_parsed, distinct_topics
        
    def _map_sql_type_to_spark(self, sql_type):
        sql_type = sql_type.lower().strip()
        if sql_type in self.SQL_TYPE_TO_SPARK_TYPE:
            logger.debug(f"Mapping SQL type '{sql_type}' to Spark type")
            self.write_log_to_delta(
                component="_map_sql_type_to_spark",
                message=f"Mapped SQL type '{sql_type}' to Spark type"
                )
            return self.SQL_TYPE_TO_SPARK_TYPE[sql_type]
        else:
            self.write_log_to_delta(
                component="_map_sql_type_to_spark",
                message=f"Unsupported SQL type: {sql_type}"
                )
            raise ValueError(f"Unsupported SQL type: {sql_type}")
                            
    def _is_safe_cast(self, old_type, new_type):
        old_type = type(old_type).__name__
        new_type = type(new_type).__name__
        return new_type in self.safe_casts.get(old_type, [])
        
    def _get_highest_type(self, types):
        return builtins.max(types, key=lambda t: self.DATA_TYPE_PRIORITY.get(t, 100))
        
    def _get_next_version(self, base_path, topic_name):
        logger.info(f"Computing next version for topic path: {base_path}/{topic_name}")
        full_path = f"{base_path}/{topic_name}"
        versions = [int(d.name[1:]) for d in self.platform_utils.fs_list(full_path, metadata=True) if d.name.startswith("v") and d.name[1:].isdigit()]
        next_version = builtins.max(versions) + 1
        return f"v{next_version}"
        
    def _update_schema_json(self, schema_changes_parsed, json_schema_base_path, topic_name, delta_table_path):
        json_schema_file_path = f"{json_schema_base_path}/{topic_name}"
        schema_changes_filtered = schema_changes_parsed.filter(F.col("topic") == topic_name)      
        try:
            rows = schema_changes_filtered.select("column_name", "column_data_type", "nullable_flag").collect()

            col_type_map = defaultdict(set)
            col_nullability = {}

            for row in rows:
                col = row["column_name"]
                dtype = row["column_data_type"].strip().lower().split()[0]
                nullable = row["nullable_flag"]

                col_type_map[col].add(dtype)
                col_nullability[col] = col_nullability.get(col, True) or nullable

            unified_schema = []
            for col, types in col_type_map.items():
                final_type = self._get_highest_type(types)
                unified_schema.append({
                    "column_name": col,
                    "data_type": final_type,
                    "is_nullable": col_nullability[col]
                })
            existing_df = self.spark.read.format("delta").load(delta_table_path)
            existing_schema = {f.name: f.dataType for f in existing_df.schema}
            new_schema_dict = {
                col["column_name"]: self._map_sql_type_to_spark(col["data_type"]) 
                for col in unified_schema
                }
            logger.debug(f"Existing schema fields: {existing_schema.keys()}")
            logger.debug(f"New schema fields: {new_schema_dict.keys()}")
            self.write_log_to_delta(
                component="_update_schema_json",
                message=f"Existing schema fields: {existing_schema.keys()}, ---New schema fields---: {new_schema_dict.keys()}",
                topic=topic_name
                )

            schema_changed = False
            for col_name, new_type in new_schema_dict.items():
                if col_name in existing_schema:
                     old_type = existing_schema[col_name]
                     if old_type != new_type:
                        if not self._is_safe_cast(old_type, new_type):
                            logger.error(f"Unsafe cast detected for column '{col_name}': {old_type} → {new_type}")
                            self.write_log_to_delta(
                                component="_update_schema_json",
                                message=f"Unsafe cast detected for column '{col_name}': {old_type} → {new_type}",
                                topic=topic_name
                                )
                            raise Exception(f"Unsafe cast: {col_name} from {old_type} to {new_type} in topic '{topic_name}'")
                        else:
                            schema_changed = True
                else:
                    schema_changed = True

            if schema_changed:
                updated_df = self.spark.createDataFrame(unified_schema)         
                next_version = self._get_next_version(json_schema_base_path, topic_name)
                version_path = f"{json_schema_base_path}/{topic_name}/{next_version}"
                updated_df.coalesce(1).write.mode("overwrite").json(version_path)

                latest_path = f"{json_schema_base_path}/{topic_name}/latest"
                updated_df.coalesce(1).write.mode("overwrite").json(latest_path)
                logger.info(f"Schema updated to {next_version} for topic '{topic_name}'.")
                self.write_log_to_delta(
                    component="_update_schema_json",
                    message=f"Updated schema to version {next_version} for topic {topic_name}",
                    topic=topic_name
                    )
            return existing_df, existing_schema, new_schema_dict
            
        except Exception as e:
            logger.error(f"Error updating schema for topic '{topic_name}': {e}")
            self.write_error_to_delta(
                component="_update_schema_json",
                log_type="error",
                message=f"Error updating schema for {topic_name}",
                topic=topic_name
                )
            return None, None, None
            
    def _delta_table_schema_update(self, topic, delta_table_path, existing_df, existing_schema, new_schema_dict):
        logger.info(f"Updating delta table schema for topic: {topic}")
        delta_table_path = f"{delta_table_path}/{topic}"
        for column_name, data_type in new_schema_dict.items():
            if column_name in existing_schema:
                current_type = existing_schema[column_name]
                if str(current_type) != str(data_type):
                    logger.info(f"Casting column '{column_name}' from {current_type} to {data_type}")
                    self.write_log_to_delta(
                        component="_delta_table_schema_update",
                        message=f"Casting column '{column_name}' from {current_type} to {data_type}",
                        topic=topic
                        )
                    temp_column = f"{column_name}_temp"
                    existing_df = existing_df.withColumn(temp_column, col(column_name).cast(data_type))
                    existing_df = existing_df.drop(column_name)
                    existing_df = existing_df.withColumnRenamed(temp_column, column_name)
            else:
                logger.info(f"Adding new column '{column_name}' as NULL with type {data_type}")
                self.write_log_to_delta(
                    component="_delta_table_schema_update",
                    message=f"Adding new column '{column_name}' as NULL with type {data_type}",
                    topic=topic
                    )
                existing_df = existing_df.withColumn(column_name, lit(None).cast(data_type))

        existing_df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").option("mergeSchema", "true").save(delta_table_path)
        self.write_log_to_delta(
            component="_delta_table_schema_update",
            message=f"Delta schema updated for topic {topic}",
            topic=topic
            )

    def _get_schema_from_json(self, json_schema_file_path):
        fields = []
        lines = self.spark.read.text(json_schema_file_path).rdd.map(lambda r: r[0])

        for line in lines.collect():
            if not line.strip():
                continue
            column = json.loads(line.strip())

            name = column["column_name"]
            typ = column["data_type"].lower()
            nullable_str = column.get("is_nullable", "YES")
            if nullable_str not in ("true","false"):
                nullable = nullable_str != "NO"
            else:
                nullable = bool(nullable_str)
            
            try:
                pyspark_type = self._map_sql_type_to_spark(typ)
            except ValueError as e:
                logger.warning(f"Unknown type '{typ}' for column '{name}', defaulting to StringType()")
                self.write_error_to_delta(
                    component="_get_schema_from_json",
                    log_type="warning",
                    stack_trace=traceback.format_exc(),
                    message=f"Unknown type '{typ}' for column '{name}', defaulting to StringType()",
                    error_msg=str(e)
                    )
                pyspark_type = StringType()

            fields.append(StructField(name, pyspark_type, nullable))

        return StructType(fields)
        
    def _cast_columns_to_schema(self, raw_df, schema):
        casted_columns = []

        for field in schema.fields:
            field_name = field.name
            field_type = field.dataType

            if field_name not in raw_df.columns:
                logger.warning(f"Field {field_name} not found in raw data.")
                continue

            col_ = col(field_name)

            try:
                if isinstance(field_type, DecimalType):
                    direct_cast = col_.cast(field_type)
                    fallback_string_cast = col_.cast("string").cast(field_type)
                    fallback_cast = self.decode_decimal_udf(col(field_name)).alias(field_name)

                    casted_col = (when(direct_cast.isNotNull(), direct_cast).when(fallback_cast.isNotNull(), fallback_cast).otherwise(fallback_string_cast))
                    zero_val = lit(0).cast(field_type)
                    casted_col = when(casted_col == zero_val, zero_val).otherwise(casted_col)

                elif isinstance(field_type, TimestampType):
                    direct_cast = col_.cast(TimestampType())
                    epoch_fallback = from_unixtime((col_.cast("double") / 1000)).cast(TimestampType())
                    casted_col = when(direct_cast.isNotNull(), direct_cast).otherwise(epoch_fallback)

                else:
                    casted_col = col_.cast(field_type)

                casted_columns.append(casted_col.alias(field_name))

            except Exception as e:
                logger.warning(f"Failed to cast {field_name} to {field_type}, defaulting to StringType. Error: {str(e)}")
                casted_columns.append(col_.cast(StringType()).alias(field_name))

        return raw_df.select(*casted_columns)

    def _get_string_schema_from_json(self, json_schema_file_path):
        fields = []
        lines = self.spark.read.text(json_schema_file_path).rdd.map(lambda r: r[0])
        for line in lines.collect():
            if not line.strip():
                continue
            column = json.loads(line.strip())
            name = column["column_name"]
            fields.append(StructField(name, StringType(), True))
        return StructType(fields)
    
    def _get_last_processed_timestamp(self, metadata_base_path, topic):
        metadata_path = f"{metadata_base_path}/metadata_table"

        file_list = self.platform_utils.fs_list(metadata_base_path, metadata=True)
        metadata_exists = any(file.path == metadata_path for file in file_list)

        if not metadata_exists:
            schema = StructType([
                StructField("TopicName", StringType(), False),
                StructField("last_processed_timestamp", TimestampType(), True)
            ])
            data = [("InitializationTopic", dt(1900, 1, 1))]
            metadata_df = self.spark.createDataFrame(data, schema)
            metadata_df.write.format("delta").mode("overwrite").save(metadata_path)
                                    
        result = self.spark.sql(f"""
                        SELECT last_processed_timestamp FROM delta.`{metadata_path}` WHERE TopicName = '{topic}'
                    """).collect()
        if len(result) == 0:
            last_processed_timestamp = "1900-01-01" 
        else:
            last_processed_timestamp = result[0][0]

        return metadata_path, last_processed_timestamp

    def _process_table(self, topic, raw_path, schema_file_path, metadata_base_path):
        try:
            metadata_path, last_processed_timestamp = self._get_last_processed_timestamp(metadata_base_path, topic)

            delta_history_df = self.spark.sql(f"""DESCRIBE HISTORY facts_raw_{topic}""")
            latest_commit_timestamp = delta_history_df.orderBy("timestamp", ascending=False).first()["timestamp"]
            logger.info(f"Latest commit timestamp (logical timestamp): {latest_commit_timestamp}")
            adjusted_start_timestamp = latest_commit_timestamp + pd.Timedelta(milliseconds=1)

            if pd.to_datetime(last_processed_timestamp) >= pd.to_datetime(latest_commit_timestamp):
                logger.info("No new data to process.")
                self.write_log_to_delta(
                component="_process_table",
                message=f"No new data for topic {topic} since last processed timestamp.",
                topic=topic)
                return None

            logger.info(f"Reading CDC data from: {raw_path} since {last_processed_timestamp}")
            self.write_log_to_delta(
                component="_process_table",
                message=f"Reading data from: {raw_path} since {last_processed_timestamp}",
                topic=topic
                )
            new_data_df = self.spark.read.format("delta") \
                .option("readChangeData", "true") \
                .option("startingTimestamp", last_processed_timestamp) \
                .load(raw_path)

            with self.metadata_lock:
                self.spark.sql(f"""
                    MERGE INTO delta.`{metadata_path}` AS target
                    USING (SELECT '{adjusted_start_timestamp}' AS last_processed_timestamp, '{topic}' AS TopicName) AS source
                    ON target.TopicName = source.TopicName
                    WHEN MATCHED THEN
                        UPDATE SET target.last_processed_timestamp = source.last_processed_timestamp
                    WHEN NOT MATCHED THEN
                        INSERT (TopicName, last_processed_timestamp) VALUES (source.TopicName, source.last_processed_timestamp)
                    """)

        except Exception as e:
            logger.error(f"Error reading parquet file {raw_path}: {e}")
            self.write_error_to_delta(
                component="_process_table",
                log_type="error",
                stack_trace=traceback.format_exc(),
                message=f"Error reading parquet file {raw_path}",
                topic=topic,
                error_msg=str(e)
                )
            return None

        try:
            after_schema = self._get_schema_from_json(schema_file_path)
            string_schema = self._get_string_schema_from_json(schema_file_path)
            df_parsed = new_data_df.withColumn("After_parsed", from_json("after_json", string_schema)).withColumn("Before_parsed", from_json("before_json", string_schema))
            df_with_after_fields = df_parsed.select("db", "op", "ts_us", "ts_ms", "ts_ns", *[F.col(f"After_parsed.{f.name}").alias(f.name) for f in string_schema.fields], *[F.col(f"Before_parsed.{f.name}").alias(f"before_{f.name}") for f in string_schema.fields])

        except Exception as e:
            logger.error(f"Error parsing JSON columns in {raw_path}: {e}")
            self.write_error_to_delta(
                component="_process_table",
                log_type="error",
                stack_trace=traceback.format_exc(),
                message=f"Error parsing JSON columns in {raw_path}",
                topic=topic,
                error_msg=str(e)
                )
            return None

        try:
            extended_schema = StructType(after_schema.fields + [
                StructField("db", StringType(), True),
                StructField("op", StringType(), True),
                StructField("ts_us", LongType(), True),
                StructField("ts_ms", LongType(), True),
                StructField("ts_ns", LongType(), True)
            ])
            df_exploded = self._cast_columns_to_schema(df_with_after_fields, extended_schema)
            
        except Exception as e:
            logger.error(f"Error selecting and exploding fields in {raw_path}: {e}")
            self.write_error_to_delta(
                component="_process_table",
                log_type="error",
                stack_trace=traceback.format_exc(),
                message=f"Error selecting and exploding fields in {raw_path}",
                topic=topic,
                error_msg=str(e)
                )
            return None

        return df_exploded
        
    def transformedLanded(self, topics, raw_base_path, transformed_base_path, json_schema_base_path, metadata_base_path, pk_metadata_path, max_workers):
        def _load_primary_key_metadata(json_path, spark):
            """
            Loads the JSON lines file into a dict
            """
            df = spark.read.json(json_path)
            pk_map = {row['table_name']: row['primary_keys'] for row in df.collect()}
            return pk_map
            
        def _drop_columns_with_prefix(df):
            columns_to_keep = [col for col in df.columns if not col.startswith('before_')]
            return df.select(columns_to_keep)
        
        def _drop_internal_cols_for_sink(df):
            """Drop metadata columns before writing to sink."""
            cols_to_drop = []
            if "op_type" in df.columns:
                cols_to_drop.append("op_type")
            if "op_type_upper" in df.columns:
                cols_to_drop.append("op_type_upper")
            if cols_to_drop:
                return df.drop(*cols_to_drop)
            return df
            
        def _df_not_empty(df):
            """Check quickly if a DataFrame has rows without full count()."""
            try:
                return not df.rdd.isEmpty()
            except Exception:
                return len(df.take(1)) > 0


        schema_changes_parsed, distinct_topics_df = self._fetch_schema_changes(metadata_base_path, raw_base_path)
        distinct_topics = [row['topic'] for row in distinct_topics_df.collect()]

        # Load PK metadata once into memory and broadcast
        pk_map = _load_primary_key_metadata(pk_metadata_path, self.spark)
        bc_pk_map = self.spark.sparkContext.broadcast(pk_map)
                    
        def _process_single_topic(topic):
            try:
                if topic in distinct_topics:
                    existing_df, existing_schema, new_schema_dict = self._update_schema_json(
                        schema_changes_parsed, json_schema_base_path, topic, f"{transformed_base_path}/{topic}"
                    )
                    if not all([existing_df, existing_schema, new_schema_dict]):
                        self.write_error_to_delta(
                            component="transformedLanded",
                            log_type="warning",
                            message=f"Skipping topic {topic} due to schema update error.",
                            topic=topic,
                        )
                        return None
                    else:
                        self._delta_table_schema_update(
                            topic, transformed_base_path, existing_df, existing_schema, new_schema_dict
                        )
                        processed_df = self._process_table(
                            topic,
                            raw_path=f"{raw_base_path}/{topic}",
                            schema_file_path=f"{json_schema_base_path}/{topic}/latest",
                            metadata_base_path=metadata_base_path,
                        )
                else:
                    processed_df = self._process_table(
                        topic,
                        raw_path=f"{raw_base_path}/{topic}",
                        schema_file_path=f"{json_schema_base_path}/{topic}/latest",
                        metadata_base_path=metadata_base_path,
                    )
                
                transformed_delta_location = f"{transformed_base_path}/{topic}"

                try:
                    pk_map_local = bc_pk_map.value
                    primary_key_cols = pk_map_local.get(topic, [])
                    if not primary_key_cols:
                        raise ValueError(f"No primary key columns defined for topic: {topic}")
                        
                    merge_condition = " AND ".join([f"target.`{col}` = source.`{col}`" for col in primary_key_cols])
                    delete_merge_condition = " AND ".join([f"target.`{col}` = source.`before_{col}`" for col in primary_key_cols])


                    # Split by op_type
                    df_new = processed_df.filter(col("op").isin("c", "r")).dropDuplicates(primary_key_cols).withColumn("_meta_rundate", current_timestamp())
                    df_update = processed_df.filter(col("op") == "u").dropDuplicates(primary_key_cols).withColumn("_meta_rundate", current_timestamp())
                    df_delete = processed_df.filter(col("op") == "d").dropDuplicates(primary_key_cols).withColumn("_meta_rundate", current_timestamp())
                    
                    # Append NEW
                    if _df_not_empty(df_new):
                        df_new = _drop_columns_with_prefix(df_new)
                        df_new = _drop_internal_cols_for_sink(df_new)
                        merge_condition = " AND ".join([f"target.`{col}` = source.`{col}`" for col in primary_key_cols])
                        
                        try:
                            delta_table = DeltaTable.forPath(self.spark, transformed_delta_location)
                        except Exception as e:                          
                            empty_df = self.spark.createDataFrame([], df_new.schema)
                            empty_df.write.format("delta").mode("overwrite").save(transformed_delta_location)
                            delta_table = DeltaTable.forPath(self.spark, transformed_delta_location)

                        delta_table.alias("target").merge(
                            df_new.alias("source"),
                            merge_condition
                        ).whenMatchedUpdateAll().whenNotMatchedInsertAll().execute()

                    # Updates
                    if _df_not_empty(df_update):
                        df_update = _drop_columns_with_prefix(df_update)
                        delta_table = DeltaTable.forPath(self.spark, transformed_delta_location)
                        delta_table.alias("target").merge(
                            _drop_internal_cols_for_sink(df_update).alias("source"),
                            merge_condition
                        ).whenMatchedUpdateAll().execute()
                        
                    # Deletes
                    if _df_not_empty(df_delete):
                        delta_table = DeltaTable.forPath(self.spark, transformed_delta_location)
                        delta_table.alias("target").merge(
                            _drop_internal_cols_for_sink(df_delete).alias("source"),
                            delete_merge_condition
                        ).whenMatchedDelete().execute()

                except Exception as e:
                    self.write_error_to_delta(
                        component="transformedLanded",
                        log_type="error",
                        stack_trace=traceback.format_exc(),
                        message=f"Primary Key not found for {topic}",
                        topic=topic,
                        error_msg=str(e)
                    )

                self.spark.sql(f"DROP TABLE IF EXISTS {topic}_transformed")
                self.spark.sql(f"CREATE TABLE bronze.{topic}_transformed USING DELTA LOCATION '{transformed_delta_location}'")
                return topic
                
            except Exception as e:
                self.write_error_to_delta(
                    component="transformedLanded",
                    log_type="error",
                    stack_trace=traceback.format_exc(),
                    message=f"Error processing topic {topic}",
                    topic=topic,
                    error_msg=str(e)
                )
                return None

        results = []
        with ThreadPoolExecutor(max_workers=max_workers) as executor:
            future_to_topic = {executor.submit(_process_single_topic, topic): topic for topic in topics}
            for future in as_completed(future_to_topic):
                topic = future_to_topic[future]
                try:
                    result = future.result()
                    if result:
                        logger.info(f"Completed processing for topic: {result}")
                        results.append(result)
                except Exception as exc:
                    logger.error(f"Topic {topic} generated an exception: {exc}")

        return results