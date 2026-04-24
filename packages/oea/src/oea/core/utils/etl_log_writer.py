import traceback
from datetime import datetime
from typing import Any, Dict, List

from pyspark.sql import Row
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    LongType,
    TimestampType,
)

# ─────────────────────────────────────────────────────────────
# ENTITY LOG SCHEMA
# ─────────────────────────────────────────────────────────────
ETL_ENTITY_LOG_SCHEMA = StructType([
    StructField("entityName", StringType(), True),
    StructField("dagType", StringType(), True),
    StructField("schemaFormat", StringType(), True),
    StructField("insertionType", StringType(), True),

    StructField("numInputRows", LongType(), True),
    StructField("numTargetRowsInserted", LongType(), True),
    StructField("numTargetRowsUpdated", LongType(), True),
    StructField("numRecordsDeleted", LongType(), True),
    StructField("numRecordsSkipped", LongType(), True),
    StructField("totalNumOutputRows", LongType(), True),

    StructField("pipelineExecutionId", StringType(), True),
    StructField("sparkSessionId", StringType(), True),
    StructField("stageName", StringType(), True),

    StructField("start_time", TimestampType(), True),
    StructField("end_time", TimestampType(), True),

    StructField("log_date", StringType(), True),
])

# ─────────────────────────────────────────────────────────────
# STAGE LOG SCHEMA (LEAN)
# ─────────────────────────────────────────────────────────────
ETL_STAGE_LOG_SCHEMA = StructType([
    StructField("pipelineExecutionId", StringType(), True),
    StructField("uniqueId", StringType(), True),

    StructField("stageName", StringType(), True),
    StructField("run_status", StringType(), True),
    StructField("stage_status", StringType(), True),
    StructField("etl_status", StringType(), True),

    StructField("sparkSessionId", StringType(), True),

    StructField("start_time", TimestampType(), True),
    StructField("end_time", TimestampType(), True),

    StructField("error_description", StringType(), True),

    StructField("log_date", StringType(), True),
])


# ─────────────────────────────────────────────────────────────
# ETL LOG WRITER
# ─────────────────────────────────────────────────────────────
class ETLLogWriter:
    """
    ✔ Single writer
    ✔ Separate Delta tables per log_type
    ✔ Thread-safe
    ✔ Non-blocking
    ✔ Matches existing etl-logs layout
    """

    def __init__(self, oea_engine: Any, logger: Any):
        self.oea_engine = oea_engine
        self.logger = logger
        self.spark = oea_engine.compute.spark
        self.platform_utils = oea_engine.platform_utils

    # ─────────────────────────────────────────────────────────
    # ENTITY LOGS
    # ─────────────────────────────────────────────────────────
    def flush_entity_logs_if_applicable(self, pipeline_execution_id: str,stage_name: str,) -> None:


        try:
            rows = self._build_entity_rows(stage_name=stage_name)
            if not rows:
                return

            df = self.spark.createDataFrame(
                self._normalize_entity_rows(rows, pipeline_execution_id, stage_name),
                schema=ETL_ENTITY_LOG_SCHEMA,
            )

            (
                df.write
                .format("delta")
                .mode("append")
                .partitionBy("stageName", "log_date")
                .save(self._resolve_log_path("entity"))
            )

        except Exception:
            self.platform_utils.log(
                "ENTITY LOGGING FAILED (non-blocking):\n"
                + traceback.format_exc(),
                level="WARN",
            )

    def _build_entity_rows(self,stage_name: str) -> List[Dict[str, Any]]:
        rows = []

        logs = self.logger.custom_logs
        if not logs:
            return rows

        metrics_by_path = self._index_write_metrics_by_path()

        for entry in logs.get("ETLDAGExecutor._execute_entity", []):
            inv = entry.get("invocationMetadata", {})
            res = entry.get("result", {})
            resolved = res.get("entity_resolved_params", {})

            entity_type = inv.get("kwargs", {}).get("entity_type")
            
            if stage_name=="bronze":  # BRONZE
                transfer = resolved.get("transfer_params", {})
                destination = transfer.get("destination")
                catalog = transfer.get("catalog", {})
                insertion_type = transfer.get("overwrite") and "overwrite" or "upsert"
            elif stage_name == "gold":               # GOLD
                destination = resolved.get("destination_url")
                catalog = resolved.get("catalog", {})
                insertion_type = resolved.get("write_type")
            else:
                continue


            if not destination:
                continue

            metrics = metrics_by_path.get(destination, {})

            rows.append({
                "entityName": inv.get("kwargs", {}).get("entity"),
                "dagType": entity_type,
                "schemaFormat": catalog.get("schema"),
                "insertionType": insertion_type,

                "numInputRows": metrics.get("numInputRows"),
                "numTargetRowsInserted": metrics.get("numTargetRowsInserted"),
                "numTargetRowsUpdated": metrics.get("numTargetRowsUpdated"),
                "numRecordsDeleted": metrics.get("numTargetRowsDeleted"),
                "numRecordsSkipped": None,
                "totalNumOutputRows": (
                    metrics.get("numOutputRows")
                    or metrics.get("numInputRows")
                ),

                "start_time": inv.get("startDateTime"),
                "end_time": inv.get("endDateTime"),
            })

        return rows


    def _index_write_metrics_by_path(self) -> Dict[str, Dict[str, Any]]:
        index: Dict[str, Dict[str, Any]] = {}

        for key in (
            "OEACoreEngine.overwrite",
            "OEACoreEngine.upsert",
            "OEACoreEngine.append",
            "OEACoreEngine.checkpointed_transfer",  # ✅ bronze support
        ):
            for entry in self.logger.custom_logs.get(key, []):
                result = entry.get("result", {})
                path = result.get("path")
                metrics = result.get("metrics", {})
                if path:
                    index[path] = metrics

        return index


    def _normalize_entity_rows(
        self,
        rows: List[Dict[str, Any]],
        pipeline_execution_id: str,
        stage_name: str,
    ) -> List[Row]:
        spark_session_id = self.spark.sparkContext.applicationId
        log_date = datetime.utcnow().strftime("%Y-%m-%d")

        return [
            Row(
                entityName=r["entityName"],
                dagType=r["dagType"],
                schemaFormat=r["schemaFormat"],
                insertionType=r["insertionType"],

                numInputRows=r["numInputRows"],
                numTargetRowsInserted=r["numTargetRowsInserted"],
                numTargetRowsUpdated=r["numTargetRowsUpdated"],
                numRecordsDeleted=r["numRecordsDeleted"],
                numRecordsSkipped=r["numRecordsSkipped"],
                totalNumOutputRows=r["totalNumOutputRows"],

                pipelineExecutionId=pipeline_execution_id,
                sparkSessionId=spark_session_id,
                stageName=stage_name,

                start_time=r["start_time"],
                end_time=r["end_time"],

                log_date=log_date,
            )
            for r in rows
        ]
        
    # ─────────────────────────────────────────────────────────
    # Silver ENTITY LOGS
    # ─────────────────────────────────────────────────────────

    def flush_silver_entity_logs(
        self,
        pipeline_execution_id: str,
    ) -> None:
        try:
            rows = []

            logs = self.logger.custom_logs
            if not logs:
                return

            spark_session_id = self.spark.sparkContext.applicationId
            log_date = datetime.utcnow().strftime("%Y-%m-%d")

            for key in ("OEACoreEngine.overwrite", "OEACoreEngine.append"):
                for entry in logs.get(key, []):
                    inv = entry.get("invocationMetadata", {})
                    result = entry.get("result", {})

                    path = result.get("path")
                    metrics = result.get("metrics", {})

                    if not path:
                        continue

                    entity_name = path.rstrip("/").split("/")[-1]

                    rows.append(Row(
                        entityName=entity_name,
                        dagType="silver",
                        schemaFormat="edfi",
                        insertionType=result.get("operation"),

                        numInputRows=metrics.get("numInputRows"),
                        numTargetRowsInserted=None,
                        numTargetRowsUpdated=None,
                        numRecordsDeleted=None,
                        numRecordsSkipped=None,
                        totalNumOutputRows=metrics.get("numInputRows"),

                        pipelineExecutionId=pipeline_execution_id,
                        sparkSessionId=spark_session_id,
                        stageName="silver",

                        start_time=inv.get("startDateTime"),
                        end_time=inv.get("endDateTime"),

                        log_date=log_date,
                    ))

            if not rows:
                return

            df = self.spark.createDataFrame(rows, schema=ETL_ENTITY_LOG_SCHEMA)

            (
                df.write
                .format("delta")
                .mode("append")
                .partitionBy("stageName", "log_date")
                .save(self._resolve_log_path("entity"))
            )

        except Exception:
            self.platform_utils.log(
                "SILVER ENTITY LOGGING FAILED (non-blocking):\n"
                + traceback.format_exc(),
                level="WARN",
            )

    # ─────────────────────────────────────────────────────────
    # STAGE LOGS
    # ─────────────────────────────────────────────────────────
    def write_stage_start(self, pipeline_execution_id: str, stage_name: str):
        self._write_stage_log(
            pipeline_execution_id,
            stage_name,
            run_status="STARTED",
            stage_status=None,
            etl_status=None,
            start_time=datetime.utcnow(),
            end_time=None,
            error_description=None,
        )

    def write_stage_end(
        self,
        pipeline_execution_id: str,
        stage_name: str,
        stage_status: str,
        error_description: str = None,
    ):
        self._write_stage_log(
            pipeline_execution_id,
            stage_name,
            run_status="COMPLETED",
            stage_status=stage_status,
            etl_status=None,
            start_time=None,
            end_time=datetime.utcnow(),
            error_description=error_description,
        )

    def _write_stage_log(
        self,
        pipeline_execution_id: str,
        stage_name: str,
        run_status: str,
        stage_status: str,
        etl_status: str,
        start_time,
        end_time,
        error_description,
    ):
        try:
            row = Row(
                pipelineExecutionId=pipeline_execution_id,
                uniqueId=f"{pipeline_execution_id}_{stage_name}",

                stageName=stage_name,
                run_status=run_status,
                stage_status=stage_status,
                etl_status=etl_status,

                sparkSessionId=self.spark.sparkContext.applicationId,

                start_time=start_time,
                end_time=end_time,
                error_description=error_description,

                log_date=datetime.utcnow().strftime("%Y-%m-%d"),
            )

            df = self.spark.createDataFrame([row], schema=ETL_STAGE_LOG_SCHEMA)

            (
                df.write
                .format("delta")
                .mode("append")
                .save(self._resolve_log_path("stage"))
            )

        except Exception:
            self.platform_utils.log(
                "STAGE LOGGING FAILED (non-blocking):\n"
                + traceback.format_exc(),
                level="WARN",
            )

    # ─────────────────────────────────────────────────────────
    # PATH RESOLUTION (MATCHES OLD STRUCTURE)
    # ─────────────────────────────────────────────────────────
    def _resolve_log_path(self, log_type: str) -> str:
        return self.oea_engine.to_url(
            path=f"etl-logs/log_type={log_type}",
            url_type="system",
            external=True,
            lakehouse=None,
        )
