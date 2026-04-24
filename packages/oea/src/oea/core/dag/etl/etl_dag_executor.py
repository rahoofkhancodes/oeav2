import copy
import json
import re
import threading
import traceback
import uuid
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone
from typing import Any, Dict, List, Literal, Optional, Tuple, Union, get_args

import networkx as nx
from pyspark.sql import functions as F

from oea.core.oea_core import OEACoreEngine, capture_log, logger

try:
    from delta.tables import DeltaTable
except Exception as error:
    logger.info(f"Library not available, skipping installation: {error}")

DAG_VALID_ENTITY_TYPE = Literal[
    "map",
    "model",
    "transform_sql",
    "ingest",
    "transfer",
    "hybrid",
    "transform_edfi_normalize",
]
DAG_VALID_SOURCE_STAGE = Literal["raw", "bronze", "silver"]
DAG_VALID_DESTINATION_STAGE = Literal["bronze", "silver", "gold"]
DAG_VALID_CONFLICT_RESOLUTION_MODES = Optional[Literal["warn", "fix", "WARN", "FIX"]]
OEA_VALID_RAW_PATH_LAYOUT = Literal["legacy", "2026.1.0"]


class ETLDAGExecutor:
    DEFAULT_WATERMARK_TYPE = "datetime"
    DEFAULT_WATERMARK_FORMAT = "yyyyMMddHHmmssSSS"
    DEFAULT_PATH_PARAM_TYPES = [
        "source_params",
        "destination_params",
        "checkpoint_params",
    ]

    def __init__(
        self,
        graph: nx.DiGraph,
        oea_engine: Any,
        logger: Any,
        max_workers: int,
        dag_type: str,
        standard: Optional[str] = None,
        schemas: Optional[Dict[str, Any]] = None,
        yaml_global: Optional[Dict[str, Any]] = None,
        yaml_dataflow_path_config: Optional[Dict[str, Any]] = None,
        resolved_references: Optional[Dict[str, Any]] = None,
        substitution_map: Optional[Dict[str, Any]] = None,
        nodes: Optional[List[str]] = None,
        skip_nodes: Optional[List[str]] = None,
        conflict_resolution_mode: DAG_VALID_CONFLICT_RESOLUTION_MODES = "warn",
        session_override_config: Optional[Dict[str, Any]] = None,
        allow_session_overrides: bool = False,
        plugin_init_context: Optional[
            Dict[str, Any]
        ] = None,  # TODO: 2026-02-04: Short-lived dirty stop-gap; planned for deprecation
        debug: bool = False,
    ):
        self.graph = graph
        if not nx.is_directed_acyclic_graph(graph):
            cycles = list(nx.simple_cycles(graph))
            raise nx.NetworkXUnfeasible(f"Graph contains cycles: {cycles}")
        self.oea_engine = oea_engine
        self.logger = logger
        self.max_workers = max_workers
        self.allow_session_overrides = allow_session_overrides
        self.session_override_config = (
            session_override_config or {} if allow_session_overrides else {}
        )
        self.plugin_init_context = plugin_init_context
        self.debug = debug
        self.dag_type = dag_type
        self.standard = standard
        self.schemas = schemas or {}
        self.yaml_global = yaml_global
        self.yaml_dataflow_path_config = yaml_dataflow_path_config
        self.resolved_references = resolved_references
        self.substitution_map = substitution_map
        self.nodes = set(nodes) if isinstance(nodes, list) else nodes
        self.skip_nodes = set(skip_nodes) if isinstance(skip_nodes, list) else set()
        self.conflict_resolution_mode = conflict_resolution_mode
        self.platform_name = self.oea_engine.configs.get("platform")
        self.catalog_type = self.oea_engine.configs.get("catalog", {}).get(
            "type", "spark"
        )
        self.session_metrics = {
            "numIncomingRecords": {},
            "oldWatermark": {},
            "newWatermark": {},
        }
        self.traceback_map = {}
        self.resolved_query_steps = {}
        self.resolved_definition_context = {}
        self.thread_local = threading.local()
        self.lock = threading.Lock()

    def _get_thread_local_oea_engine(self):
        configs = self.oea_engine.configs
        kernel = self.oea_engine.kernel
        if not hasattr(self.thread_local, "oea_engine"):
            self.thread_local.oea_engine = OEACoreEngine(configs=configs, kernel=kernel)
        return self.thread_local.oea_engine

    def _get_thread_local_edfi_normalization_engine(self):
        # TODO: 2026-02-04: Short-lived dirty stop-gap; planned for deprecation
        from oea.modules.edfi.edfi_normalizer import EdFiNormalizer

        if self.plugin_init_context:
            init_params = self.plugin_init_context.get("transform_edfi_normalize")
            if not isinstance(init_params, dict):
                raise ValueError(
                    "Pass a valid dictionary context for EdFi Normalization"
                )
        else:
            raise ValueError("Null context is not acceptable for EdFi Normalization")
        if not hasattr(self.thread_local, "edfi_normalizer"):
            self.thread_local.edfi_normalizer = EdFiNormalizer(**init_params)
        return self.thread_local.edfi_normalizer

    def _modify_plugin_init_context(
        self,
        plugin_type: DAG_VALID_ENTITY_TYPE,
        modified_init_params: Optional[Dict[Any, Any]],
    ):
        # TODO: 2026-02-04: Short-lived dirty stop-gap; planned for deprecation
        if plugin_type not in {"transform_edfi_normalize"}:
            raise NotImplementedError(
                f"Runtime context modification via _modify_plugin_init_context is not supported for the plugin {plugin_type}"
            )
        elif plugin_type == "transform_edfi_normalize":
            if self.plugin_init_context:
                init_params = self.plugin_init_context.get("transform_edfi_normalize")
                if not isinstance(init_params, dict):
                    raise ValueError(
                        "Pass a valid dictionary context for EdFi Normalization"
                    )
            else:
                raise ValueError(
                    "Null context is not acceptable for EdFi Normalization"
                )
            init_params = {**init_params, **modified_init_params}
            self.plugin_init_context["transform_edfi_normalize"] = init_params

    def _current_utc_datetime_str(self) -> str:
        dt = datetime.now(timezone.utc)
        return dt.strftime("%Y%m%d%H%M%S") + f"{dt.microsecond // 1000:03d}"

    def _populate_session_metrics(self, table, metric_name, metric_value):
        table_metrics = {metric_name: metric_value}
        self.session_metrics[metric_name][table] = metric_value
        return table_metrics

    def _reconstruct_edfi_structs(self, df, max_levels: int = 5):
        """
        Iteratively reconstruct nested structs from flattened dot columns.

        Parameters
        ----------
        df : Spark DataFrame
        max_levels : int
            Maximum expected depth of nesting.
            Example:
                a.b.c  -> depth = 3
        """

        for level in range(max_levels, 0, -1):
            groups = {}

            for col_name in df.columns:
                parts = col_name.split(".")

                if len(parts) == level:
                    parent = ".".join(parts[:-1])
                    field = parts[-1]

                    if parent:  # avoid empty parent
                        groups.setdefault(parent, []).append((col_name, field))

            # Build structs for this level
            for parent, cols in groups.items():
                df = df.withColumn(
                    parent,
                    F.struct(
                        *[F.col(f"`{full}`").alias(field) for full, field in cols]
                    ),
                ).drop(*[full for full, _ in cols])

        return df

    def _resolve_standard_schema(
        self, table: str, target_schema: Optional[Any], standard: Optional[str] = None
    ):
        standard = (standard or self.standard or "").strip().replace("ed-fi", "edfi")
        if standard.lower() in {
            "edfi",
            "edfi[core]",
            "edfi[recon-struct]",
            "edfi[recon-struct-nodesc]",
            "edfi[recon-struct-nodesc-nodot]",
        }:
            table = table.lower().split("_")[-1]
            table = table.lower().split(".")[-1]
            target_schema = target_schema or copy.deepcopy(self.schemas.get(table))
            if standard.lower() in {
                "edfi[recon-struct]",
                "edfi[recon-struct-nodesc]",
                "edfi[recon-struct-nodesc-nodot]",
            }:
                target_schema = self.oea_engine.compute.extract_primitive_schema(
                    target_schema
                )
        else:
            self.logger.info(
                f"[ALERT] Automated schema enforcement not possible for the standard: {standard}"
            )
            return None
        return target_schema

    def _enforce_schema(
        self,
        df,
        table,
        target_schema: Optional[Any] = None,
        apply_schema_to_nested_types: bool = False,
        standard: Optional[str] = None,
    ):
        force_json_serialize_fields = []
        standard = (standard or self.standard or "").strip().replace("ed-fi", "edfi")
        target_schema = self._resolve_standard_schema(
            table=table, target_schema=target_schema, standard=standard
        )

        if standard.lower() in {
            "edfi",
            "edfi[core]",
            "edfi[recon-struct]",
            "edfi[recon-struct-nodesc]",
            "edfi[recon-struct-nodesc-nodot]",
        }:
            df = self._reconstruct_edfi_structs(df=df)
            if standard.lower() in {
                "edfi[recon-struct]",
                "edfi[recon-struct-nodesc]",
                "edfi[recon-struct-nodesc-nodot]",
            }:
                self.logger.info(
                    f"[ALERT] Reconstructing reference columns for the {table}"
                )
                if standard.lower() == "edfi[recon-struct-nodesc]":
                    df = self.oea_engine.compute.select_except(
                        dataframe=df,
                        exclude_columns=[
                            column
                            for column in df.columns
                            if column.lower().endswith("descriptor")
                        ],
                    )
                elif standard.lower() == "edfi[recon-struct-nodesc-nodot]":
                    df = self.oea_engine.compute.select_except(
                        dataframe=df,
                        exclude_columns=[
                            column
                            for column in df.columns
                            if column.lower().endswith("descriptor") or "." in column
                        ],
                    )
                else:
                    pass

            elif (
                standard == "edfi[core]"
                and target_schema
                and "_ext" in target_schema.fields
            ):
                force_json_serialize_fields.append("_ext")
                self.logger.info("[ALERT] Schema updated: _ext is now StringType")
            elif target_schema is None:
                self.logger.info(
                    f"[ALERT]: Schema enforcement is not possible for {table} due to empty schema"
                )
                return df
            else:
                pass
            self.logger.info(f"[ALERT] Enforcing schema for the {table}")
            df = self.oea_engine.compute.enforce_schema(
                dataframe=df,
                schema=target_schema,
                apply_schema_to_nested_fields=apply_schema_to_nested_types,
                force_json_serialize_fields=force_json_serialize_fields,
                behavior="new",
            )
        else:
            self.logger.info(
                f"[ALERT] Automated schema enforcement not possible for the standard: {standard}"
            )
        return df

    def _get_resolved_sql_step(self, step_obj: Any, conflicted_sql_step_map: Any):
        # TODO: 2026-03-09: Make this safer for dict and non-dict handling
        sql_statement = step_obj.get("statement", "")
        for old_name, new_name in conflicted_sql_step_map.items():
            sql_statement = sql_statement.replace(old_name, new_name)
            step_obj = {**step_obj, "statement": sql_statement}
        return step_obj

    def _resolve_sql_step_conflicts(
        self, graph: Any, mode: DAG_VALID_CONFLICT_RESOLUTION_MODES = "warn"
    ):
        traversed_steps = {}
        conflicted_nodes = set()
        self.node_conflicts_map = {}
        updated_graph = copy.deepcopy(graph)
        if mode:
            mode = mode.lower()
        for node in graph.nodes:
            node_specification = graph.nodes[node]
            node_definition = node_specification.get("definition", {})
            sql_steps = node_definition.get("sql", {})
            temp_uuid = re.sub(r"[^A-Za-z0-9]", "", str(uuid.uuid4()))
            conflicted_sql_step_map = {}
            updated_sql_steps = {}
            for step_name, step_obj in sql_steps.items():
                if not isinstance(step_obj, dict):
                    self.logger.error(f'Incorrect sql step definition of the step {step_name} in the node {node}; downstream processes will fail')
                    continue
                if step_name not in traversed_steps:
                    traversed_steps[step_name] = node
                    # For unseen steps that must now refer to the new step names [for conflicts] to ensure correct lineage
                    updated_sql_steps[step_name] = self._get_resolved_sql_step(
                        step_obj=step_obj,
                        conflicted_sql_step_map=conflicted_sql_step_map,
                    )
                else:
                    # Add both the current and the previously seen node
                    prev_node = traversed_steps[step_name]
                    conflicted_nodes = conflicted_nodes.union({node, prev_node})
                    self.node_conflicts_map[step_name] = self.node_conflicts_map.get(
                        step_name, set()
                    ).union({node, prev_node})
                    new_step_name = f"{step_name}_{temp_uuid}"
                    conflicted_sql_step_map[step_name] = new_step_name
                    
                    updated_sql_steps[new_step_name] = self._get_resolved_sql_step(
                        step_obj=step_obj,
                        conflicted_sql_step_map=conflicted_sql_step_map,
                    )
                    if not mode or mode == "warn":
                        self.logger.info(
                            f"[WARNING][CONFLICT DETECTED]: Inactivating conflicted nodes: {node} and {prev_node}"
                        )
                    elif mode == "fix":
                        # TODO: Make it replacement safe: Current approach replaces the node from statement blindly
                        # NOTE: This assumes that the sql-steps are always sequential and never have dependency among each other
                        self.logger.info(
                            f"[WARNING][PREVIEW-FEATURE][CONFLICT DETECTED]: Renaming the conflicted step of the node {node}; Old Name: {step_name}, New Name: {new_step_name}"
                        )
            if mode == "fix":
                # Merge it into the updated graph node, replacing only 'sql'
                updated_graph.nodes[node]["definition"] = {
                    **graph.nodes[node].get("definition", {}),
                    "sql": updated_sql_steps,
                }
            else:
                self.skip_nodes = self.skip_nodes.union(conflicted_nodes)
        return updated_graph

    def execute(self, options: Optional[Dict[str, Any]] = None):
        dag = self.graph
        if self.dag_type not in {"transfer", "ingest", "transform_edfi_normalize"}:
            dag = self._resolve_sql_step_conflicts(
                graph=dag, mode=self.conflict_resolution_mode
            )
            self.final_graph = dag
        for level in nx.topological_generations(dag):
            with ThreadPoolExecutor(max_workers=self.max_workers) as executor:
                futures = {}
                if self.nodes and len(self.nodes) > 0:
                    for node in level:
                        if node in self.nodes:
                            if node not in self.skip_nodes:
                                future = executor.submit(
                                    self._execute_entity_with_logs,
                                    entity=node,
                                    entity_specification=dag.nodes[node],
                                    entity_type=self.dag_type,
                                    options=options,
                                )
                                futures[future] = node
                            else:
                                self.logger.info(f"Skipping node {node}")
                else:
                    for node in level:
                        if node not in self.skip_nodes:
                            future = executor.submit(
                                self._execute_entity_with_logs,
                                entity=node,
                                entity_specification=dag.nodes[node],
                                entity_type=self.dag_type,
                                options=options,
                            )
                            futures[future] = node
                        else:
                            self.logger.info(f"Skipping node {node}")

                for future in as_completed(futures):
                    if future is not None:
                        future.result()
        return {
            "session_metrics": self.session_metrics,
            "traceback_map": self.traceback_map,
            "resolved_query_steps": self.resolved_query_steps,
        }

    def execute_v2(self, options: Dict[str, Any] = None):
        dag = self.graph

        # Conflict resolution is only meaningful for non-transfer/ingest DAG types,
        # where SQL steps may have overlapping targets that need to be reconciled.
        if self.dag_type not in {"transfer", "ingest", "transform_edfi_normalize"}:
            dag = self._resolve_sql_step_conflicts(
                graph=dag,
                mode=self.conflict_resolution_mode,
            )
            self.final_graph = dag

        # in_degree tracks how many unfinished parent nodes each node still has.
        # A node becomes "ready" to execute only when its in_degree reaches 0.
        in_degree = {node: deg for node, deg in dag.in_degree()}

        # Seed the executor with all nodes that have no dependencies (roots of the DAG).
        ready = [node for node, deg in in_degree.items() if deg == 0]
        futures_map = {}  # Maps each Future -> node name so we can identify completions
        failed_nodes = set()  # Tracks nodes that errored, to block their descendants

        def _should_skip(node: str) -> bool:
            """Returns True if the node should not be executed."""
            if self.nodes and node not in self.nodes:
                return True
            return node in self.skip_nodes

        def _propagate_skipped(node: str):
            """
            When a node is skipped or failed, we still need to walk its descendants
            and decrement their in_degrees — otherwise those children will never
            reach in_degree == 0 and will be silently starved.
            """
            for child in dag.successors(node):
                in_degree[child] -= 1
                if in_degree[child] == 0:
                    # Propagate the skip/failure further down the lineage
                    self.logger.info(
                        f"Skipping node {child} (ancestor {node} was skipped/failed)"
                    )
                    _propagate_skipped(child)

        with ThreadPoolExecutor(max_workers=self.max_workers) as executor:
            # Submit all root nodes upfront.
            for node in ready:
                if _should_skip(node):
                    self.logger.info(f"Skipping node {node}")
                    # Still need to propagate so descendants aren't starved
                    _propagate_skipped(node)
                    continue
                future = executor.submit(
                    self._execute_entity_with_logs,
                    entity=node,
                    entity_specification=dag.nodes[node],
                    entity_type=self.dag_type,
                    options=options,
                )
                futures_map[future] = node

            # Process completions. We loop until no futures remain.
            # We avoid the "break after one" pattern — instead, we snapshot all
            # current futures and drain every completed one before re-snapshotting.
            # This ensures newly-ready children get submitted as fast as possible.
            while futures_map:
                # Snapshot the current set of futures; as_completed blocks until
                # at least one finishes, then yields each done future in order.
                for future in as_completed(list(futures_map)):
                    node = futures_map.pop(future)

                    try:
                        future.result()  # Re-raises any exception thrown inside the worker
                    except Exception as e:
                        self.logger.error(f"Node {node!r} failed: {e}")
                        failed_nodes.add(node)
                        # Don't submit descendants — propagate failure through their in_degrees
                        # so they aren't left dangling in the graph.
                        _propagate_skipped(node)
                        continue  # Move on to the next completed future

                    # Node succeeded — reduce in_degree for each direct child.
                    for child in dag.successors(node):
                        in_degree[child] -= 1

                        # Child is ready only when ALL of its parents have finished.
                        if in_degree[child] == 0:
                            if _should_skip(child):
                                self.logger.info(f"Skipping node {child}")
                                _propagate_skipped(child)
                                continue
                            future_child = executor.submit(
                                self._execute_entity_with_logs,
                                entity=child,
                                entity_specification=dag.nodes[child],
                                entity_type=self.dag_type,
                                options=options,
                            )
                            futures_map[future_child] = child
                # After draining this snapshot, re-enter the while-loop to pick up
                # any futures that were added while we were processing completions.

        return {
            "session_metrics": self.session_metrics,
            "traceback_map": self.traceback_map,
            "resolved_query_steps": self.resolved_query_steps,
            "failed_nodes": failed_nodes,  # Callers can inspect which nodes didn't complete
        }

    def _execute_entity_with_logs(
        self,
        entity: str,
        entity_specification: Dict[str, Any],
        entity_type: DAG_VALID_ENTITY_TYPE = "map",
        options: Optional[Dict[str, Any]] = None,
    ):
        try:
            self._execute_entity(
                entity=entity,
                entity_specification=entity_specification,
                entity_type=entity_type,
                options=options,
            )
        except Exception as error:
            trace = traceback.format_exc()
            self.traceback_map[entity] = {"error": str(error), "traceback": trace}
            self.logger.error(
                f"Completed node with error: {entity}; [NODE][ERROR][NODE={entity}]: {error}"
            )
        else:
            self._log(f"Completed node with success: {entity}")

    @capture_log
    def _execute_transfer_entity(self, entity: str, entity_resolved_params: Any):
        params = entity_resolved_params
        if params["enforce_schema"]:
            passed_schema_definition = params["func_args"]["schema"]
            self.logger.info(f"[ALERT] Attempting to enforce schema to {entity}")
            params["func_args"]["schema"] = (
                passed_schema_definition
                if passed_schema_definition is not None
                else self._resolve_standard_schema(
                    table=entity, target_schema=None, standard=self.standard
                )
            )
        self._execute_transfer_steps(
            entity_name=entity,
            transfer_params=params["func_args"],
            force_full_transfer=params["force_full_transfer"],
            checkpoint_url=params["checkpoint_url"],
            function_version=params["function_version"],
        )

    def _create_entity_view(self, view_config: str, query: str):
        lakehouse = view_config["lakehouse"]
        schema = view_config["schema"]
        view = view_config["view"]
        query = self._resolve_sql_references(query=query)
        query = self._resolve_python_references(
            text=query, params=self.substitution_map.get("sql_params")
        )
        oea_engine = self._get_thread_local_oea_engine()
        oea_engine.catalog.create_schema_if_not_exists(schema=schema)
        oea_engine.catalog.register_view(
            lakehouse=lakehouse, schema=schema, view=view, sql=query
        )

    @capture_log
    def _execute_model_entity(
        self,
        entity: str,
        sql_steps: Dict[str, Any],
        entity_type: DAG_VALID_ENTITY_TYPE,
        entity_resolved_params: Any,
        source_lakehouse_name: str,
        destination_lakehouse_name: str,
        options: Optional[Dict[str, Any]] = None,
    ):
        # TODO: 2025-11-06: Plan the deprecation of args: source_lakehouse_name, destination_lakehouse_name
        write_config = entity_resolved_params
        if entity_resolved_params["execution_type"] == "create_view":
            if len(sql_steps) > 1:
                raise RuntimeError(
                    "To create a view, only 1 sql step is allowed in the node"
                )
            for step_name, step_specification in sql_steps.items():
                return self._create_entity_view(
                    view_config=entity_resolved_params,
                    query=step_specification["statement"],
                )

        df, metadata = self._execute_sql_steps(
            entity=entity,
            source_lakehouse_name=source_lakehouse_name,
            destination_lakehouse_name=destination_lakehouse_name,
            sql_steps=sql_steps,
            options=options,
        )
        if df is not None:
            df = self._apply_post_transform_steps(
                entity=entity, df=df, config=write_config
            )
            self.oea_engine.compute.register_temporary_view(dataframe=df, view=entity)
        destination_url = write_config["destination_url"]
        if self.schemas:
            self.logger.info(f"[ALERT] Attempting to enforce schema to {entity}")
            df = self._enforce_schema(
                df=df, table=entity, apply_schema_to_nested_types=True
            )
        if write_config.get("write_data", True):
            self._write_data(
                df=df,
                destination_url=destination_url,
                config=write_config,
                node_type=entity_type,
            )
        self._apply_post_write_steps(entity=entity, config={"metadata": metadata})

    def _execute_edfi_normalize_entity(self, entity: str, entity_resolved_params: Any):
        self._modify_plugin_init_context(
            plugin_type="transform_edfi_normalize",
            modified_init_params={
                "source_lakehouse": entity_resolved_params["modified_init_params"][
                    "source_lakehouse"
                ],
                "destination_lakehouse": entity_resolved_params["modified_init_params"][
                    "destination_lakehouse"
                ],
                "partition_columns": entity_resolved_params["modified_init_params"][
                    "partition_columns"
                ],
            },
        )
        edfi_normalizer = self._get_thread_local_edfi_normalization_engine()
        edfi_normalizer.normalize(**entity_resolved_params["func_args"])

    @capture_log
    def _execute_entity(
        self,
        entity: str,
        entity_specification: Dict[str, Any],
        entity_type: DAG_VALID_ENTITY_TYPE = "map",
        options: Optional[Dict[str, Any]] = None,
    ):
        self._log(f"Starting node: {entity}")
        active = entity_specification.get("active", True)
        if not active:
            return f"Execution of entity {entity} skipped since it's inactive"
        entity_definition = entity_specification.get("definition", {})
        yaml_dataflow_path_params = entity_specification.get("dataflow_path_params", {})
        pipeline_name = (
            self.session_override_config.get("dataflow_path_config")
            or entity_definition.get("dataflow_path_config")
            or entity_definition.get("dataflow_path_config_name")
            or entity_definition.get("pipeline")
        )
        pipeline_name = self._get_resolved_reference_value(reference_name=pipeline_name)
        yaml_pipeline = self.yaml_dataflow_path_config.get(pipeline_name, {})
        source_lakehouse_name = yaml_pipeline.get("source", {}).get("lakehouse_name")
        destination_lakehouse_name = yaml_pipeline.get("destination", {}).get(
            "lakehouse_name"
        )
        if entity_type == "hybrid":
            self.logger.info(
                "Using hybrid DAG. Node type will be determined by an explicit node_type"
            )
            entity_type = entity_specification.get("node_type")
            if not (
                isinstance(entity_type, str)
                and entity_type.lower() in get_args(DAG_VALID_ENTITY_TYPE)
            ):
                raise ValueError(
                    "Pass non-null and valid node_type: Allowed values: map / model / transform_sql for transformations; transfer / ingest for raw to bronze; transform_edfi_normalize for normalization edfi API structs"
                )

        entity_resolved_params = self._resolve_entity_definition(
            entity_name=entity,
            entity_definition=entity_definition,
            entity_type=entity_type,
            yaml_dataflow_path_params=yaml_dataflow_path_params,
            options=options,
        )
        self.resolved_definition_context[entity] = entity_resolved_params
        if entity_type in {"map", "model", "transform_sql"}:
            self._execute_model_entity(
                entity=entity,
                sql_steps=entity_definition.get("sql", {}),
                entity_type=entity_type,
                entity_resolved_params=entity_resolved_params,
                source_lakehouse_name=source_lakehouse_name,
                destination_lakehouse_name=destination_lakehouse_name,
                options=options,
            )

        elif entity_type in {"transfer", "ingest"}:
            self._execute_transfer_entity(
                entity=entity, entity_resolved_params=entity_resolved_params
            )
        elif entity_type == "transform_edfi_normalize":
            self._execute_edfi_normalize_entity(
                entity=entity, entity_resolved_params=entity_resolved_params
            )
        return {
            "operation": "execute_entity",
            "metrics": {},
            "entity_resolved_params": entity_resolved_params,
        }

    def _apply_post_transform_steps(self, entity, df, config: Dict[str, Any]):
        cast_rules = config.get("cast_rules")
        if isinstance(cast_rules, list):
            for rule in cast_rules:
                if isinstance(rule, dict):
                    pattern = rule.get("pattern")
                    datatype = rule.get("datatype")
                    flags = rule.get("flags", 0)
                    ignore_tables = rule.get("ignore_tables", None)
                else:
                    pattern = datatype = flags = ignore_tables = None
                if (ignore_tables is None) or (entity not in ignore_tables):
                    df = self._cast_matching_columns(
                        df=df,
                        column_name_pattern=pattern,
                        target_datatype=datatype,
                        flags=flags,
                    )
        return df

    def _apply_post_write_steps(self, entity, config):
        metadata = config["metadata"]
        for step, detail in metadata["cache"].items():
            if (
                isinstance(detail, dict)
                and "dataframe" in detail
                and "invalidate_cache" in detail
            ):
                if detail["invalidate_cache"]:
                    self.logger.info(
                        f"Invalidating cache of entity: {entity} and step {step}"
                    )
                    detail["dataframe"].unpersist()

    def _execute_sql_step(
        self,
        entity,
        source_lakehouse_name: Optional[str],
        destination_lakehouse_name: Optional[str],
        step_name: str,
        step_specification: Any,
        options: Optional[Dict[str, Any]],
    ):
        # TODO: 2025-11-06: Plan the deprecation of args: source_lakehouse_name, destination_lakehouse_name
        metadata = {}
        query = step_specification.get("statement", "")
        query = self._resolve_sql_references(
            query=query,
            source_lakehouse_name=source_lakehouse_name,
            destination_lakehouse_name=destination_lakehouse_name,
        )
        self.resolved_query_steps[step_name] = query
        df = self.oea_engine.compute.sql(query)
        if "standard" in step_specification:
            df = self._enforce_schema(
                df=df,
                table=entity,
                target_schema=None,
                apply_schema_to_nested_types=True,
                standard=step_specification["standard"],
            )
        if step_specification.get("cacheable", False):
            df = self.oea_engine.compute.cache_dataframe(dataframe=df)
            invalidate_cache = options.get("invalidate_cache", False)
            metadata["cache"] = {"dataframe": df, "invalidate_cache": invalidate_cache}
        self.oea_engine.compute.register_temporary_view(dataframe=df, view=step_name)
        return df, metadata

    def _execute_sql_steps(
        self,
        entity: str,
        source_lakehouse_name: Optional[str],
        destination_lakehouse_name: Optional[str],
        sql_steps: Dict[str, Dict[str, Any]],
        options: Dict[str, Any],
    ):
        # TODO: 2025-11-06: Plan the deprecation of args: source_lakehouse_name, destination_lakehouse_name
        metadata = {"cache": {}}
        if self.debug:
            return None, None
        df = None
        for step_name, step_specification in sql_steps.items():
            df, step_metadata = self._execute_sql_step(
                entity=entity,
                source_lakehouse_name=source_lakehouse_name,
                destination_lakehouse_name=destination_lakehouse_name,
                step_name=step_name,
                step_specification=step_specification,
                options=options,
            )
            for key in step_metadata.keys():
                if isinstance(metadata.get(key), dict):
                    metadata[key][step_name] = step_metadata[key]
        return df, metadata

    @capture_log
    def _execute_transfer_steps(
        self,
        entity_name,
        transfer_params,
        force_full_transfer,
        checkpoint_url,
        function_version: str,
        options: Dict[str, Any] = {},
    ):
        # checkpoint_url =  self.oea_engine.to_url(path=checkpoint_url,
        #                                          workspace=None,
        #                                          lakehouse={'name':None},
        #                                          url_type='checkpoints',
        #                                          external=True)
        # self._log(checkpoint_url)
        archive_checkpoint_url = self._build_archive_url(url=checkpoint_url)
        if force_full_transfer:
            try:
                self.oea_engine.platform_utils.fs_copy(
                    source_path=self.oea_engine.to_url(
                        path=checkpoint_url,
                        workspace=None,
                        lakehouse={"name": None},
                        url_type="checkpoints",
                        external=True,
                    ),
                    destination_path=self.oea_engine.to_url(
                        path=archive_checkpoint_url,
                        workspace=None,
                        lakehouse={"name": None},
                        url_type="checkpoints",
                        external=True,
                    ),
                    recurse=True,
                )
                self.oea_engine.platform_utils.fs_rm(
                    path=self.oea_engine.to_url(
                        path=checkpoint_url,
                        workspace=None,
                        lakehouse={"name": None},
                        url_type="checkpoints",
                        external=True,
                    ),
                    recurse=True,
                )
            except Exception as error:
                self.logger.exception(error)
            else:
                self.logger.info(
                    f"Forcing Full Refresh for destination_table {entity_name} after deleting checkpoints"
                )
        self._invoke_oea_ingest(function_version, **transfer_params)

    def _get_nested_value(
        self, *sources: Dict[str, Any], key_path: str, default: Any = None
    ) -> Any:
        for source in sources:
            value = source
            for part in key_path.split("."):
                if not isinstance(value, dict):
                    break
                value = value.get(part)
            if value is not None:
                return value
        return default

    def _get_with_fallback(
        self,
        key: Any,
        main_dict: Dict[Any, Any],
        fallback_dict: Dict[Any, Any],
        default=None,
    ):
        return main_dict.get(key, fallback_dict.get(key, default))

    def _resolve_sql_references(
        self,
        query: str,
        source_lakehouse_name: Optional[str] = None,
        destination_lakehouse_name: Optional[str] = None,
    ):
        query = self._resolve_python_references(
            text=query, params=self.substitution_map.get("sql_params")
        )
        if source_lakehouse_name is not None:
            query = self._resolve_dollar_reference(
                sql=query,
                match_substring="source_lakehouse_name",
                replacement=source_lakehouse_name,
            )
        if destination_lakehouse_name is not None:
            query = self._resolve_dollar_reference(
                sql=query,
                match_substring="destination_lakehouse_name",
                replacement=destination_lakehouse_name,
            )
        for key, value in self.resolved_references.items():
            # Pattern should match $(...)
            dollar_reference = key[1:] if key.startswith("$") else key
            query = self._resolve_symbolic_reference(
                pattern=r"[$]\(([^)]+)\)",
                sql=query,
                match_substring=dollar_reference,
                replacement=str(value),
            )
        return query

    def _resolve_symbolic_reference(
        self, pattern, sql: str, match_substring: str, replacement: str
    ):
        def replacer(match: re.Match) -> str:
            var_name = match.group(1).strip()
            if var_name.lower() == match_substring.lower():
                return replacement
            else:
                return match.group(0)  # keep original @(...)

        return re.sub(pattern, replacer, sql)

    def _resolve_dollar_reference(
        self, sql: str, match_substring: str, replacement: str
    ) -> str:
        pattern = r"\$([a-zA-Z_]\w*)"
        return self._resolve_symbolic_reference(
            pattern=pattern,
            sql=sql,
            match_substring=match_substring,
            replacement=replacement,
        )

    def _resolve_watermark(self, dest, defaults):
        wm = dest.get("watermark") or {"column": None, "type": None, "format": None}
        return {
            "column": wm.get("column")
            or self._get_with_fallback("watermark.column", dest, defaults),
            "type": wm.get("type")
            or self._get_with_fallback(
                "watermark.type", dest, defaults, ETLDAGExecutor.DEFAULT_WATERMARK_TYPE
            ),
            "format": wm.get("format")
            or self._get_with_fallback(
                "watermark.format",
                dest,
                defaults,
                ETLDAGExecutor.DEFAULT_WATERMARK_FORMAT,
            ),
        }

    def _get_catalog_details(self, node, root_details, lowercase_name: bool = False):
        """
        Returns dict with the following keys:
            * workspace  (Not a primary catalog namespace - marked for review)
            * lakehouse
            * schema
            * table
            * view
        """
        node = node or {}
        table = node.get("catalog", {}).get("table")
        view = node.get("catalog", {}).get("view")
        if table and view:
            raise ValueError(
                "Table and View node cannot have non-null value at the same time"
            )
        resolved = {
            "workspace": root_details.get("workspace_name"),
            "lakehouse": node.get("catalog", {}).get("lakehouse")
            or root_details.get("lakehouse_name"),
            "schema": node.get("catalog", {}).get("schema"),
            "table": table,
            "view": view,
        }
        if lowercase_name:
            _temp_resolved = copy.deepcopy(resolved)
            for key, value in _temp_resolved.items():
                if isinstance(value, str):
                    resolved[key] = value.lower()
                else:
                    resolved[key] = value
        if (
            isinstance(self.platform_name, str)
            and self.platform_name.lower() == "synapse"
            and self.catalog_type.lower() == "spark"
        ):
            # FIXME: 2025-11-12: Create database if not exists (Relocate the snippet to a meaninful func)
            self.oea_engine.catalog.create_database(resolved["lakehouse"])
        return resolved

    def _build_archive_url(self, url: str):
        if "/_checkpoints/" in url:
            archive_url = url.replace("/_checkpoints/", "/_checkpoints/_archive/")
            archive_url = archive_url + f"/timestamp={self._current_utc_datetime_str()}"
        else:
            archive_url = (
                url + f"/_archive/timestamp={self._current_utc_datetime_str()}"
            )
        return archive_url

    def _get_fully_qualified_table_name(
        self, catalog: Dict[str, Any], is_three_part_namespace: bool
    ) -> str:

        if (
            isinstance(self.platform_name, str)
            and self.platform_name.lower() == "synapse"
            and is_three_part_namespace
        ):
            self.logger.info(
                "[ALERT] Synapse Implementation only accepts Two-Part Table Identifier in Lake Database but a Three-Part Identifier passed. Falling Back to Two-Part Naming Scheme"
            )
            is_three_part_namespace = False
        lakehouse = catalog["lakehouse"]
        schema = catalog["schema"]
        table = catalog["table"]
        if schema:
            fully_qualified_table_name = (
                f"{lakehouse}.{schema}.{table}"
                if is_three_part_namespace
                else f"{lakehouse}.{schema}_{table}"
            )
        else:
            fully_qualified_table_name = (
                f"{lakehouse}.dbo.{table}"
                if is_three_part_namespace
                else f"{lakehouse}.{table}"
            )
        return fully_qualified_table_name

    def _build_path(
        self,
        path_head: str,
        relative_path: Optional[str],
        path_type: Literal["source", "destination", "checkpoint", "checkpoints"],
        schema: str,
        table: str,
        table_external_flag: bool,
        schema_enabled: Optional[bool] = False,
    ):
        if (
            isinstance(self.platform_name, str)
            and self.platform_name == "synapse"
            and schema_enabled
        ):
            self.logger.info(
                "[ALERT] Synapse Implementation only accepts Two-Part Table Identifier in Lake Database, Disabling Schema Enablement"
            )
            schema_enabled = False
        if path_type == "source" and not table_external_flag:
            if self.dag_type in {"transfer", "ingest"}:
                raise Exception("Non-null source relative path is necessary for source")
            else:
                path = ""
        if table_external_flag:
            path = f"{path_head}/{relative_path}"
        else:
            if path_type == "checkpoint":
                path = f"{path_head}/{schema}/{table}"
            else:
                # NOTE: For Destination Managed Tables
                if schema:
                    table = (
                        f"{schema}/{table}"
                        if (schema_enabled is None or schema_enabled)
                        else f"{schema}_{table}"
                    )
                path = table
        return path

    def _build_url(
        self,
        path_head,
        path_type,
        relative_path,
        schema: str,
        table: Optional[str],
        schema_enabled: bool,
        lakehouse_name: str,
        workspace_name: Optional[str] = None,
    ):
        if not table and not relative_path:
            return ""
        external = bool("" if relative_path and relative_path == "" else relative_path)
        path = self._build_path(
            path_head=path_head,
            path_type=path_type,
            relative_path=relative_path,
            schema=schema,
            table=table,
            table_external_flag=external,
            schema_enabled=schema_enabled,
        )
        url = self.oea_engine.to_url(
            path=path,
            workspace=workspace_name,  # None will default to the workspace passed to oea_engine
            lakehouse={"name": lakehouse_name},
            url_type=path_type,
            external=external if path_type != "checkpoint" else True,
        )
        return url

    def _augment_raw_batch_paths_by_type(
        self,
        full_url: str,
        relative_path: str,
        path_layout: OEA_VALID_RAW_PATH_LAYOUT = "legacy",
        batch_types: Optional[List[str]] = None,
    ) -> Union[str, Dict[str, str]]:

        if batch_types is None:
            if path_layout == "legacy":
                batch_types = ["delta", "delete"]
            elif path_layout == "2026.1.0":
                return full_url
            else:
                raise ValueError(f"Unsupported path layout: {path_layout}")

        result: Dict[str, str] = {}

        if not relative_path:
            insert_point = len(full_url)
        else:
            insert_point = full_url.rfind(relative_path)
            if insert_point < 0:
                raise ValueError(
                    f"relative_path '{relative_path}' not found in full_url '{full_url}'"
                )

        for batch_type in batch_types:
            if path_layout == "legacy":
                if batch_type.lower() == "delta":
                    segment = "delta_batch_data"
                elif batch_type.lower() in {"delete", "deletes"}:
                    segment = "delete_batch_data"
                else:
                    raise ValueError(
                        f"Unsupported batch type: {batch_type} for {path_layout} layout"
                    )

            elif path_layout == "2026.1.0":
                batch_type = "Delta" if batch_type.lower() == "delta" else batch_type
                batch_type = (
                    "Delete"
                    if batch_type.lower() in {"delete", "deletes"}
                    else batch_type
                )
                segment = f"BatchType={batch_type}"

            else:
                raise ValueError(f"Unsupported path layout: {path_layout}")

            augmented_url = (
                full_url[:insert_point] + segment + "/" + full_url[insert_point:]
            )

            result[batch_type] = augmented_url

        return result

    def _validate_node_details(self, node_details, node_name, keys):
        absent_keys = []
        for key in keys:
            if key not in node_details:
                absent_keys.append(key)
        if len(absent_keys) > 0:
            raise Exception(
                f"Incomplete details in the {node_name}, absent keys: {absent_keys}"
            )

    def _resolve_entity_path_params(
        self, yaml_override_params: Dict[str, str], ignore_session_values: bool = False
    ):

        param_types = ETLDAGExecutor.DEFAULT_PATH_PARAM_TYPES
        resolved_path_params = {}
        for param_type in param_types:
            resolved_fallback_params = self.substitution_map.get(param_type)
            if ignore_session_values:
                resolved_path_params[param_type] = yaml_override_params
                self.logger.info(
                    f"[ALERT] Ignoring session-level substitution map for paths and considering YAML params; [PARAM_TYPE={param_type}]: {yaml_override_params}"
                )
            else:
                resolved_path_params[param_type] = resolved_fallback_params
        return resolved_path_params

    def _get_catalog_and_urls_context(
        self,
        source_node,
        dest_node,
        control_node,
        checkpoint_node,
        session_defaults,
        yaml_dataflow_path_params,
        source_root_details,
        dest_root_details,
        checkpoint_root_details,
        allow_yaml_path_params,
    ):
        """
        Returns dict with the following keys:
            * destination_url
            * source_url
            * checkpoint_url
            * destination_external
            * destination_schema_enabled
            * destination_catalog
            * source_catalog
            * checkpoint_catalog
        """
        if allow_yaml_path_params:
            ignore_session_values = yaml_dataflow_path_params.get(
                "ignore_session_values", False
            )
            yaml_override_params_raw = yaml_dataflow_path_params.get(
                "override_params", []
            )
            yaml_override_params = {
                p.get("name"): p.get("value")
                for p in yaml_override_params_raw
                if isinstance(p, dict) and "name" in p and "value" in p
            }
        else:
            ignore_session_values = False
            yaml_override_params = {}
        source_catalog = self._get_catalog_details(
            node=source_node,
            root_details=source_root_details,
            lowercase_name=session_defaults.get("lowercase_catalog", False),
        )
        checkpoint_catalog = self._get_catalog_details(
            node=checkpoint_node,
            root_details=checkpoint_root_details,
            lowercase_name=session_defaults.get("lowercase_catalog", False),
        )
        destination_catalog = self._get_catalog_details(
            node=dest_node,
            root_details=dest_root_details,
            lowercase_name=session_defaults.get("lowercase_catalog", False),
        )

        resolved_path_params = self._resolve_entity_path_params(
            yaml_override_params=yaml_override_params,
            ignore_session_values=ignore_session_values,
        )
        source_root = self._resolve_python_references(
            text=source_root_details["root"],
            params=resolved_path_params["source_params"],
        )
        destination_root = self._resolve_python_references(
            text=dest_root_details["root"],
            params=resolved_path_params["destination_params"],
        )

        # TODO: 2026-02-24: New is_table_managed under Review
        destination_relative_path = (
            None
            if dest_node.get("is_table_managed") == True
            else dest_node.get("relative_path")
        )
        source_relative_path = (
            None
            if source_node.get("is_table_managed") == True
            else source_node.get("relative_path")
        )
        checkpoint_relative_path = checkpoint_node.get("relative_path")

        # NOTE: 2026-02-27: Changed Behavior [no fallback to session_default; default = True]
        destination_schema_enabled = dest_root_details.get("lakehouse_options", {}).get(
            "schema_enabled", True
        )
        destination_external = bool(
            ""
            if destination_relative_path and destination_relative_path == ""
            else destination_relative_path
        )

        checkpoint_path_head = self._resolve_python_references(
            text=checkpoint_root_details["head"],
            params=resolved_path_params["checkpoint_params"],
        )
        checkpoint_path_tail = checkpoint_url_tail = self._resolve_python_references(
            text=checkpoint_root_details["tail"],
            params=resolved_path_params["checkpoint_params"],
        )
        source_url = self._build_url(
            path_head=source_root,
            schema=source_catalog["schema"],
            table=source_catalog["table"],
            path_type="source",
            schema_enabled=None,
            relative_path=source_relative_path,
            lakehouse_name=source_root_details["lakehouse_name"],
            workspace_name=source_root_details["workspace_name"],
        )
        destination_url = self._build_url(
            path_head=destination_root,
            schema=destination_catalog["schema"],
            table=destination_catalog["table"],
            path_type="destination",
            schema_enabled=destination_schema_enabled,
            relative_path=destination_relative_path,
            lakehouse_name=dest_root_details["lakehouse_name"],
            workspace_name=dest_root_details["workspace_name"],
        )
        checkpoint_url_head = self._build_url(
            path_head=checkpoint_path_head,
            schema=destination_catalog["schema"],  # Needed to consturct checkpoint_tail
            table=destination_catalog["table"],  # Needed to consturct checkpoint_tail
            path_type="checkpoint",
            schema_enabled=None,
            relative_path=checkpoint_relative_path,
            lakehouse_name=checkpoint_root_details["lakehouse_name"],
            workspace_name=checkpoint_root_details["workspace_name"],
        )
        return {
            "destination_url": destination_url,
            "source_url": source_url,
            "checkpoint_url": self._construct_checkpoint_url(
                checkpoint_url_head=checkpoint_url_head,
                checkpoint_url_tail=checkpoint_url_tail,
            ),
            "destination_external": destination_external,
            "destination_schema_enabled": destination_schema_enabled,
            "destination_catalog": destination_catalog,
            "source_catalog": source_catalog,
            "checkpoint_catalog": checkpoint_catalog,
        }

    def _resolve_overwrite_extra_args(
        self, overwrite_extra_args: Optional[Dict[str, Any]]
    ):
        if overwrite_extra_args is None:
            return {}
        prune_expr = overwrite_extra_args.get("prune_expr")
        prune_expr = self._get_resolved_reference_value(reference_name=prune_expr)
        prune_expr = self._resolve_python_references(
            text=str(prune_expr or ""),
            params=self.substitution_map.get("prune_params", {}),
        )
        prune_expr = prune_expr.replace("[", "(").replace("]", ")")
        overwrite_extra_args["prune_expr"] = prune_expr
        return overwrite_extra_args

    def _resolve_upsert_extra_args(self, upsert_extra_args: Optional[Dict[str, Any]]):
        if upsert_extra_args is None:
            return {}
        prune_expr = upsert_extra_args.get("prune_expr")
        prune_expr = self._get_resolved_reference_value(reference_name=prune_expr)
        prune_expr = self._resolve_python_references(
            text=str(prune_expr or ""),
            params=self.substitution_map.get("prune_params", {}),
        )
        prune_expr = prune_expr.replace("[", "(").replace("]", ")")

        surrogate_key = upsert_extra_args.get("surrogate_key")
        surrogate_key = (
            surrogate_key[0] if isinstance(surrogate_key, list) else surrogate_key
        )
        surrogate_key = (
            self._get_resolved_reference_value(reference_name=surrogate_key)
            if isinstance(surrogate_key, str) and surrogate_key.startswith("$")
            else surrogate_key
        )

        upsert_extra_args["prune_expr"] = prune_expr
        upsert_extra_args["surrogate_key"] = surrogate_key

        return upsert_extra_args

    def _resolve_location_root_details(
        self,
        node_type: str,
        pipeline_dict: Optional[Dict[str, Any]] = None,
        default_dict: Optional[Dict[str, Any]] = None,
    ) -> Dict[str, Any]:
        default_node_details = default_dict or {}
        pipeline_node_details = pipeline_dict or {}
        lakehouse_options = pipeline_node_details.get(
            "lakehouse_options"
        ) or default_node_details.get("lakehouse_options")
        lakehouse_name = pipeline_node_details.get(
            "lakehouse_name"
        ) or default_node_details.get("lakehouse_name")
        workspace_name = pipeline_node_details.get(
            "workspace_name"
        ) or default_node_details.get("workspace_name")
        if node_type != "checkpoint":
            root = pipeline_node_details.get("root") or default_node_details.get("root")
            stage = pipeline_node_details.get("stage") or default_node_details.get(
                "stage"
            )
            return {
                "root": root,
                "stage": stage,
                "lakehouse_name": lakehouse_name,
                "lakehouse_options": lakehouse_options,
                "workspace_name": workspace_name,
            }
        else:
            head = pipeline_node_details.get("head") or default_node_details.get("head")
            tail = pipeline_node_details.get("tail") or default_node_details.get("tail")
            return {
                "head": head,
                "tail": tail,
                "lakehouse_name": lakehouse_name,
                "lakehouse_options": lakehouse_options,
                "workspace_name": workspace_name,
            }

    def _add_default_transfer_metadata(
        self,
        metadata_map: Dict[str, Any],
        stage: str,
        destination_catalog: Dict[str, Any],
    ):
        if f"_META_{stage.upper()}_LAKEHOUSE_NAME" not in metadata_map:
            metadata_map[f"_META_{stage.upper()}_LAKEHOUSE_NAME"] = destination_catalog[
                "lakehouse"
            ]
        return metadata_map

    def _get_resolved_reference_value(self, reference_name: Any):
        if isinstance(reference_name, str) and reference_name.strip().startswith("$"):
            if reference_name not in self.resolved_references:
                raise ValueError(
                    f"Invalid reference passed, could not find the reference '{reference_name}' during resolution"
                )
            return self.resolved_references[reference_name]
        else:
            # Assume that the reference is already resolved raw value
            # No-op -  Keep the current non-reference value
            return reference_name

    def _resolve_top_level_section_references(self, section: Optional[Dict[str, Any]]):
        if section is None:
            return {}
        for key, value in section.items():
            section[key] = self._get_resolved_reference_value(reference_name=value)
        return section

    def _resolve_transfer_definition(
        self,
        version_number: Optional[str],
        source_node,
        dest_node,
        control_node,
        checkpoint_node,
        transformation_node,
        session_defaults,
        yaml_dataflow_path_params,
        source_root_details,
        dest_root_details,
        checkpoint_root_details,
        allow_yaml_path_params: bool = False,
    ):
        control_node = self._resolve_top_level_section_references(section=control_node)
        source_node = self._resolve_top_level_section_references(section=source_node)
        dest_node = self._resolve_top_level_section_references(section=dest_node)
        transformation_node = self._resolve_top_level_section_references(
            section=transformation_node
        )

        catalog_and_urls_dict = self._get_catalog_and_urls_context(
            source_node=source_node,
            dest_node=dest_node,
            checkpoint_node=checkpoint_node,
            control_node=control_node,
            session_defaults=session_defaults,
            yaml_dataflow_path_params=yaml_dataflow_path_params,
            source_root_details=source_root_details,
            dest_root_details=dest_root_details,
            checkpoint_root_details=checkpoint_root_details,
            allow_yaml_path_params=allow_yaml_path_params,
        )

        ### CONTROL NODE
        function_version = self._get_with_fallback(
            "function_version", control_node, {}, default="v2"
        )
        function_version = "v2" if not function_version else function_version
        session_partitions = self._get_with_fallback(
            "session_partitions", control_node, session_defaults, default=None
        )
        force_full_transfer = self._get_with_fallback(
            "force_full_transfer", control_node, session_defaults, default=False
        )
        force_overwrite = self._get_with_fallback(
            "force_overwrite", control_node, session_defaults, default=False
        )
        force_string_schema = self._get_with_fallback(
            "force_string_schema", control_node, session_defaults, default=False
        )
        overwrite_external_table = self._get_with_fallback(
            "overwrite_external_table", control_node, session_defaults, default=False
        )
        enforce_directory_watermark = self._get_with_fallback(
            "enforce_directory_watermark", control_node, session_defaults, default=True
        )

        enforce_schema = self._get_with_fallback(
            "enforce_schema", control_node, session_defaults, default=False
        )

        ### SOURCE NODE
        source_format = self._get_with_fallback(
            "format", source_node, session_defaults, default={}
        )
        read_options = self._get_with_fallback(
            "read_options", source_node, session_defaults, default={}
        )
        source_path_layout = self._get_with_fallback(
            "path_layout", source_node, {}, default="legacy"
        )
        source_batch_types = self._get_with_fallback(
            "batch_types", source_node, {}, default=["delta"]
        )
        delete_identifiers = self._get_with_fallback(
            "delete_identifiers", source_node, session_defaults, default=None
        )
        source_schema = self._get_with_fallback(
            "schema", source_node, session_defaults, default=None
        )
        data_column = self._get_with_fallback(
            "data_column", source_node, {}, default=None
        )

        ### DESTINATION NODE
        write_options = self._get_with_fallback(
            "write_options", dest_node, session_defaults, default={}
        )
        duplicates_ordering_column = self._get_with_fallback(
            "duplicates_ordering_column", dest_node, session_defaults, default="rundate"
        )
        scd_type = self._get_with_fallback(
            "scd_type", dest_node, session_defaults, default=1
        )
        delete_mode = self._get_with_fallback(
            "delete_mode", dest_node, session_defaults, default="soft"
        )
        synthetic_key_components = self._get_with_fallback(
            "synthetic_key_components", dest_node, session_defaults, default=None
        )

        partition_keys = self._get_with_fallback(
            "partition_keys", dest_node, session_defaults, default=[]
        )
        primary_key = self._get_with_fallback(
            "primary_key", dest_node, session_defaults, default=None
        )
        destination_format = self._get_with_fallback(
            "format", dest_node, session_defaults, default="delta"
        )

        select_columns = self._get_with_fallback(
            "select_columns", dest_node, session_defaults, default=["*"]
        )

        ### TRANSFORMATION NODE
        # TODO: 2026-02-19: Under Evaluation
        path_field_map = self._get_with_fallback(
            "path_field_map",
            transformation_node if version_number != "1.0" else source_node,
            {},
            default={
                "SchoolYear": "_META_SCHOOL_YEAR",
                "DistrictId": "_META_DISTRICT_ID",
            },
        )

        hash_fields = self._get_with_fallback(
            "hash_fields",
            transformation_node if version_number != "1.0" else dest_node,
            {},
            default=None,
        )

        transform_exprs = self._get_with_fallback(
            "exprs",
            transformation_node if version_number != "1.0" else {},
            {},
            default=None,
        )

        destination_url = catalog_and_urls_dict["destination_url"]
        source_url = catalog_and_urls_dict["source_url"]
        checkpoint_url = catalog_and_urls_dict["checkpoint_url"]
        destination_external = catalog_and_urls_dict["destination_external"]
        destination_schema_enabled = catalog_and_urls_dict["destination_schema_enabled"]
        source_catalog = catalog_and_urls_dict["source_catalog"]
        destination_catalog = catalog_and_urls_dict["destination_catalog"]
        checkpoint_catalog = catalog_and_urls_dict["checkpoint_catalog"]
        fully_qualified_table_name = self._get_fully_qualified_table_name(
            catalog=destination_catalog,
            is_three_part_namespace=destination_schema_enabled,
        )
        metadata_map = self._add_default_transfer_metadata(
            metadata_map={},  # metadata_map is marked for deprecation
            stage=dest_root_details["stage"],
            destination_catalog=destination_catalog,
        )
        source_options = {
            "external": True,
            "url_type": "source",
            "lakehouse": {"name": source_catalog["lakehouse"]},
        }
        destination_options = {
            "external": destination_external,
            "url_type": "destination",
            "lakehouse": {"name": destination_catalog["lakehouse"]},
        }
        checkpoint_location_options = {
            "external": True,
            "url_type": "checkpoints",
            "lakehouse": {"name": checkpoint_catalog["lakehouse"]},
        }
        cast_rules = self._get_with_fallback(
            "cast_rules", dest_node, session_defaults, default=None
        )
        overwrite_protection_rules = self._get_with_fallback(
            "overwrite_protection_rules", dest_node, session_defaults, default=None
        )

        dest_node["upsert_extra_args"] = (
            dest_node.get("upsert_extra_params")
            if "upsert_extra_args" not in dest_node
            else dest_node["upsert_extra_args"]
        )
        dest_node["overwrite_extra_args"] = (
            dest_node.get("overwrite_extra_params")
            if "overwrite_extra_args" not in dest_node
            else dest_node["overwrite_extra_args"]
        )

        upsert_extra_args = self._get_with_fallback(
            "upsert_extra_args", dest_node, session_defaults, default={}
        )
        upsert_extra_args = self._resolve_upsert_extra_args(
            upsert_extra_args=upsert_extra_args
        )

        overwrite_extra_args = self._get_with_fallback(
            "overwrite_extra_args", dest_node, session_defaults, default={}
        )
        overwrite_extra_args = self._resolve_overwrite_extra_args(
            overwrite_extra_args=overwrite_extra_args
        )

        # NOTE: 2025-11-12: Support for external and managed tables
        if (
            isinstance(self.platform_name, str)
            and self.platform_name.lower() == "fabric"
        ):
            destination = destination_url
            register_external_table = True if destination_external else False
            save_as_table = False

        else:
            save_as_table = True if not destination_external else False
            destination = (
                fully_qualified_table_name if save_as_table else destination_url
            )
            register_external_table = True if destination_external else False

        if function_version.lower() != "legacy":
            # NOTE: 2026-03-05: Source Modification By Batch Types
            source_batches = self._augment_raw_batch_paths_by_type(
                full_url=source_url,
                relative_path=source_node["relative_path"],
                path_layout=source_path_layout,
                batch_types=source_batch_types,
            )

        params = {
            "force_full_transfer": force_full_transfer,
            "function_version": function_version,
            "enforce_schema": enforce_schema,
            "checkpoint_url": checkpoint_url,
            "cast_rules": cast_rules,
            "overwrite_protection_rules": overwrite_protection_rules,
            "func_args": {
                "source": source_batches,
                "destination": destination,
                "checkpoint_location": checkpoint_url,
                "source_format": source_format,
                "destination_format": destination_format,
                "save_as_table": save_as_table,
                "register_external_table": register_external_table,
                "external_table_identifier": fully_qualified_table_name,
                "overwrite_external_table": overwrite_external_table,
                "schema": source_schema,
                "force_string_schema": force_string_schema,
                "source_options": source_options,
                "destination_options": destination_options,
                "checkpoint_location_options": checkpoint_location_options,
                "read_options": read_options,
                "write_options": write_options,
                "scd_type": scd_type,
                "delete_mode": delete_mode,
                "primary_key": primary_key,
                "partition_keys": partition_keys,
                "synthetic_key_components": synthetic_key_components,
                "data_column": data_column,
                "hash_fields": hash_fields,
                "metadata_map": metadata_map,
                "path_field_map": path_field_map,
                "transform_exprs": transform_exprs,
                "select_columns": select_columns,
                "overwrite": force_overwrite,
                "repartition": session_partitions,
                "ordering_column": duplicates_ordering_column,
                "enforce_directory_watermark": enforce_directory_watermark,
                "upsert_extra_args": upsert_extra_args,
                "overwrite_extra_args": overwrite_extra_args,
                "debug": False,
                "delete_identifiers": delete_identifiers,
            },
        }
        return params

    def _resolve_model_definition(
        self,
        source_node,
        dest_node,
        control_node,
        checkpoint_node,
        session_defaults,
        yaml_dataflow_path_params,
        source_root_details,
        dest_root_details,
        checkpoint_root_details,
        allow_yaml_path_params: bool = False,
    ):
        control_node = self._resolve_top_level_section_references(section=control_node)
        source_node = self._resolve_top_level_section_references(section=source_node)
        dest_node = self._resolve_top_level_section_references(section=dest_node)

        catalog_and_urls_dict = self._get_catalog_and_urls_context(
            source_node=source_node,
            dest_node=dest_node,
            checkpoint_node=checkpoint_node,
            control_node=control_node,
            session_defaults=session_defaults,
            yaml_dataflow_path_params=yaml_dataflow_path_params,
            source_root_details=source_root_details,
            dest_root_details=dest_root_details,
            checkpoint_root_details=checkpoint_root_details,
            allow_yaml_path_params=allow_yaml_path_params,
        )

        if catalog_and_urls_dict["destination_catalog"]["view"]:
            return {
                "lakehouse": catalog_and_urls_dict["destination_catalog"]["lakehouse"],
                "schema": catalog_and_urls_dict["destination_catalog"]["schema"],
                "view": catalog_and_urls_dict["destination_catalog"]["view"],
                "execution_type": "create_view",
            }
        force_full_transfer = self._get_with_fallback(
            "force_full_transfer", control_node, session_defaults, default=False
        )
        force_overwrite = self._get_with_fallback(
            "force_overwrite", control_node, session_defaults, default=False
        )
        buffer_period_days = self._get_with_fallback(
            "buffer_period_days", control_node, session_defaults
        )
        bypass_buffering = self._get_with_fallback(
            "bypass_buffering", control_node, session_defaults, default=False
        )
        write_data = self._get_with_fallback(
            "write_data", control_node, session_defaults, default=True
        )
        overwrite_external_table = self._get_with_fallback(
            "overwrite_external_table", control_node, session_defaults, default=False
        )

        watermark = self._resolve_watermark(dest_node, session_defaults)
        partition_keys = self._get_with_fallback(
            "partition_keys", dest_node, session_defaults
        )
        primary_key = self._get_with_fallback(
            "primary_key", dest_node, session_defaults
        )
        surrogate_key = self._get_with_fallback(
            "surrogate_key", dest_node, session_defaults, default="_META_SURROGATE_KEY"
        )
        create_surrogate_key = self._get_with_fallback(
            "create_surrogate_key", dest_node, session_defaults, default=False
        )

        dest_node["upsert_extra_args"] = (
            dest_node.get("upsert_extra_params")
            if "upsert_extra_args" not in dest_node
            else dest_node["upsert_extra_args"]
        )
        dest_node["overwrite_extra_args"] = (
            dest_node.get("overwrite_extra_params")
            if "overwrite_extra_args" not in dest_node
            else dest_node["overwrite_extra_args"]
        )

        upsert_extra_args = self._get_with_fallback(
            "upsert_extra_args", dest_node, session_defaults, default=None
        )
        upsert_extra_args = self._resolve_upsert_extra_args(
            upsert_extra_args=upsert_extra_args
        )

        overwrite_extra_args = self._get_with_fallback(
            "overwrite_extra_args", dest_node, session_defaults, default=None
        )
        overwrite_extra_args = self._resolve_overwrite_extra_args(
            overwrite_extra_args=overwrite_extra_args
        )
        write_type = self._get_with_fallback("write_type", dest_node, session_defaults)
        write_options = self._get_with_fallback(
            "write_options", dest_node, session_defaults
        )
        destination_format = self._get_with_fallback(
            "format", dest_node, session_defaults
        )
        cast_rules = self._get_with_fallback(
            "cast_rules", dest_node, session_defaults, default=None
        )

        overwrite_protection_rules = self._get_with_fallback(
            "overwrite_protection_rules", dest_node, session_defaults, default={}
        )

        return {
            "partition_keys": partition_keys,
            "primary_key": primary_key,
            "upsert_extra_args": upsert_extra_args,
            "overwrite_extra_args": overwrite_extra_args,
            "surrogate_key": surrogate_key,
            "create_surrogate_key": create_surrogate_key,
            "write_type": write_type,
            "write_options": write_options,
            "format": destination_format,
            "watermark.column": watermark["column"],
            "watermark.type": watermark["type"],
            "watermark.format": watermark["format"],
            "destination_url": catalog_and_urls_dict["destination_url"],
            "destination_schema_enabled": catalog_and_urls_dict[
                "destination_schema_enabled"
            ],
            "lakehouse": catalog_and_urls_dict["destination_catalog"]["lakehouse"],
            "schema": catalog_and_urls_dict["destination_catalog"]["schema"],
            "table": catalog_and_urls_dict["destination_catalog"]["table"],
            "schema_enabled": catalog_and_urls_dict["destination_schema_enabled"],
            "external": catalog_and_urls_dict["destination_external"],
            "checkpoint_url": catalog_and_urls_dict["checkpoint_url"],
            "destination_stage": dest_root_details["stage"],
            "force_full_transfer": force_full_transfer,
            "force_overwrite": force_overwrite,
            "buffer_period_days": buffer_period_days,
            "bypass_buffering": bypass_buffering,
            "write_data": write_data,
            "cast_rules": cast_rules,
            "overwrite_protection_rules": overwrite_protection_rules,
            "overwrite_external_table": overwrite_external_table,
            "execution_type": "write_data",
        }

    def _resolve_edfi_normalize_definition(
        self,
        source_node,
        dest_node,
        control_node,
        checkpoint_node,
        session_defaults,
        yaml_dataflow_path_params,
        source_root_details,
        dest_root_details,
        checkpoint_root_details,
        allow_yaml_path_params: bool = False,
    ):
        control_node = self._resolve_top_level_section_references(section=control_node)
        source_node = self._resolve_top_level_section_references(section=source_node)
        dest_node = self._resolve_top_level_section_references(section=dest_node)

        catalog_and_urls_dict = self._get_catalog_and_urls_context(
            source_node=source_node,
            dest_node={"catalog": {}},  # Stub
            checkpoint_node={"catalog": {}},  # Stub
            control_node={},  # Not in use
            session_defaults=session_defaults,
            yaml_dataflow_path_params=yaml_dataflow_path_params,
            source_root_details=source_root_details,
            dest_root_details=dest_root_details,
            checkpoint_root_details={
                "head": "",
                "tail": "",
                "lakehouse_name": "",
                "workspace_name": "",
            },  # Stub
            allow_yaml_path_params=allow_yaml_path_params,
        )
        source_lakehouse = catalog_and_urls_dict["source_catalog"]["lakehouse"]
        destination_lakehouse = catalog_and_urls_dict["destination_catalog"][
            "lakehouse"
        ]
        source_schema = catalog_and_urls_dict["source_catalog"]["schema"]
        source_table = catalog_and_urls_dict["source_catalog"]["table"]

        # TODO: 2026-02-24: Deprecate is_managed_table (currently included for backward compatibility)
        if "is_table_managed" in dest_node:
            is_destination_managed = self._get_with_fallback(
                "is_table_managed", dest_node, {}, default=True
            )
        else:
            is_destination_managed = self._get_with_fallback(
                "is_managed_table", dest_node, {}, default=True
            )

        write_mode = self._get_with_fallback("write_type", dest_node, session_defaults)
        write_options = self._get_with_fallback(
            "write_options", dest_node, session_defaults
        )
        create_empty_table = self._get_with_fallback(
            "create_empty_if_missing", dest_node, session_defaults, True
        )
        use_natural_keys_for_edfi_id = self._get_with_fallback(
            "use_natural_keys_for_edfi_id", dest_node, session_defaults, True
        )
        partition_keys = self._get_with_fallback(
            "partition_keys", dest_node, session_defaults, []
        )
        destination_filter = self._get_with_fallback(
            "filter", dest_node, {}, default=None
        )

        # TODO: 2026-02-24: Deprecate is_managed_table (currently included for backward compatibility)
        if "is_table_managed" in source_node:
            is_source_managed = self._get_with_fallback(
                "is_table_managed", source_node, {}, default=True
            )
        else:
            is_source_managed = self._get_with_fallback(
                "is_managed_table", source_node, {}, default=True
            )
        source_filter = self._get_with_fallback("filter", source_node, {}, default=None)

        edfi_extension = None  # NOTE: Not supported for declarative
        source_root = source_root_details["root"]
        destination_root = dest_root_details["root"]
        is_source_schema_enabled = source_root_details.get("lakehouse_options", {}).get(
            "schema_enabled", False
        )
        is_destination_schema_enabled = dest_root_details.get(
            "lakehouse_options", {}
        ).get("schema_enabled", False)
        if is_source_schema_enabled != is_destination_schema_enabled:
            raise ValueError(
                "EdFi normalization plugin needs both the source and destination to have schema enabled (or disabled) at the same"
            )
        is_schema_enabled = is_destination_schema_enabled

        force_full_transfer = self._get_with_fallback(
            "force_full_transfer", control_node, session_defaults, default=False
        )
        num_threads = 1  # NOTE: Not supported for declarative
        allow_partial_updates = False  # NOTE: Not supported for declarative
        apply_schema_to_nested_types = True  # NOTE: Not supported for declarative
        source_primary_key = "id"  # NOTE: Not supported for declarative

        return {
            "modified_init_params": {
                "source_lakehouse": source_lakehouse,
                "destination_lakehouse": destination_lakehouse,
                "partition_columns": partition_keys,
            },
            "func_args": {
                "source_schema": source_schema,
                "source_table": source_table,
                "source_primary_key": source_primary_key,
                "source_filter": source_filter,
                "destination_filter": destination_filter,
                "is_destination_managed": is_destination_managed,
                "write_mode": write_mode,
                "write_options": write_options,
                "create_empty_table": create_empty_table,
                "use_natural_keys_for_edfi_id": use_natural_keys_for_edfi_id,
                "is_source_managed": is_source_managed,
                "edfi_extension": edfi_extension,
                "source_root": source_root,
                "destination_root": destination_root,
                "is_schema_enabled": is_schema_enabled,
                "force_full_transfer": force_full_transfer,
                "num_threads": num_threads,
                "allow_partial_updates": allow_partial_updates,
                "apply_schema_to_nested_types": apply_schema_to_nested_types,
            },
        }

    def _resolve_entity_definition(
        self,
        entity_name: str,
        entity_definition: Dict[str, Any],
        entity_type: DAG_VALID_ENTITY_TYPE,
        yaml_dataflow_path_params: Optional[Dict[str, Any]] = None,
        options: Optional[Dict[str, Any]] = None,
    ) -> Tuple[str, Dict[str, Any]]:
        yaml_dataflow_path_params = yaml_dataflow_path_params or {}
        options = options or {}
        session_defaults = options

        source = entity_definition.get("source", {})
        dest = entity_definition.get("destination", {})
        control = entity_definition.get("control", {})
        checkpoint = entity_definition.get("checkpoint", {})
        version_number = entity_definition.get("version")
        version_number = (
            str(version_number) if version_number is not None else version_number
        )
        transformation_node = entity_definition.get("transformation", {})
        pipeline_name = (
            self.session_override_config.get("dataflow_path_config")
            or entity_definition.get("dataflow_path_config")
            or entity_definition.get("dataflow_path_config_name")
            or entity_definition.get("pipeline")
        )

        pipeline_name = self._get_resolved_reference_value(reference_name=pipeline_name)
        if pipeline_name is not None and pipeline_name != "":
            yaml_pipeline_source = self.yaml_dataflow_path_config.get(
                pipeline_name, {}
            ).get("source", {})
            yaml_pipeline_dest = self.yaml_dataflow_path_config.get(
                pipeline_name, {}
            ).get("destination", {})
            yaml_pipeline_cp = self.yaml_dataflow_path_config.get(
                pipeline_name, {}
            ).get("checkpoint", {})
            allow_yaml_path_params = self.yaml_dataflow_path_config.get(
                pipeline_name, {}
            ).get("allow_yaml_path_params", False)

            self._validate_node_details(
                node_details=yaml_pipeline_source,
                node_name=f"{pipeline_name}.source",
                keys=["root", "stage", "lakehouse_name", "lakehouse_options"],
            )
            self._validate_node_details(
                node_details=yaml_pipeline_dest,
                node_name=f"{pipeline_name}.destination",
                keys=["root", "stage", "lakehouse_name", "lakehouse_options"],
            )
            self._validate_node_details(
                node_details=yaml_pipeline_cp,
                node_name=f"{pipeline_name}.checkpoint",
                keys=["head", "tail", "lakehouse_name"],
            )
        else:
            raise ValueError(f"Invalid dataflow_path_config: {pipeline_name}")

        # TODO: 2026-02-18: Assess if the default_dict arg is needed in _resolve_location_root_details or not
        source_root_details = self._resolve_location_root_details(
            node_type="source",
            pipeline_dict=yaml_pipeline_source,
            default_dict={},
        )
        dest_root_details = self._resolve_location_root_details(
            node_type="destination",
            pipeline_dict=yaml_pipeline_dest,
            default_dict={},
        )
        checkpoint_root_details = self._resolve_location_root_details(
            node_type="checkpoint",
            pipeline_dict=yaml_pipeline_cp,
            default_dict={},
        )

        if dest_root_details["stage"] not in get_args(DAG_VALID_DESTINATION_STAGE):
            raise ValueError(
                f"Invalid node_type: {DAG_VALID_DESTINATION_STAGE!r}; received stage value: {dest_root_details['stage']}"
            )
        if entity_type in {"map", "model", "transform_sql"}:
            return self._resolve_model_definition(
                source_node=source,
                dest_node=dest,
                checkpoint_node=checkpoint,
                control_node=control,
                session_defaults=session_defaults,
                yaml_dataflow_path_params=yaml_dataflow_path_params,
                source_root_details=source_root_details,
                dest_root_details=dest_root_details,
                checkpoint_root_details=checkpoint_root_details,
                allow_yaml_path_params=allow_yaml_path_params,
            )
        elif entity_type in {"transfer", "ingest"}:
            version_number = "1.0" if version_number is None else version_number
            if version_number not in {"1.0", "2.0"}:
                raise ValueError(
                    f"Invalid version {version_number} passed in the YAML definition of {entity_name}"
                )
            return self._resolve_transfer_definition(
                version_number=version_number,
                source_node=source,
                dest_node=dest,
                checkpoint_node=checkpoint,
                control_node=control,
                transformation_node=transformation_node,
                session_defaults=session_defaults,
                yaml_dataflow_path_params=yaml_dataflow_path_params,
                source_root_details=source_root_details,
                dest_root_details=dest_root_details,
                checkpoint_root_details=checkpoint_root_details,
                allow_yaml_path_params=allow_yaml_path_params,
            )
        elif entity_type in {"transform_edfi_normalize"}:
            return self._resolve_edfi_normalize_definition(
                source_node=source,
                dest_node=dest,
                checkpoint_node=checkpoint,
                control_node=control,
                session_defaults=session_defaults,
                yaml_dataflow_path_params=yaml_dataflow_path_params,
                source_root_details=source_root_details,
                dest_root_details=dest_root_details,
                checkpoint_root_details=checkpoint_root_details,
                allow_yaml_path_params=allow_yaml_path_params,
            )

    def _construct_checkpoint_url(
        self, checkpoint_url_head: str, checkpoint_url_tail: str
    ) -> str:
        return f"{checkpoint_url_head}/{checkpoint_url_tail}"

    def _get_old_checkpoint(
        self, checkpoint_url: str, watermark_column: Optional[str] = None
    ):
        watermark = None
        days_since_no_watermark_change = 0
        if not watermark_column:
            return None, 0
        try:
            if not checkpoint_url.endswith(".json"):
                checkpoint_url = f"{checkpoint_url}/__checkpoint.json"
            checkpoint = self.oea_engine.platform_utils.fs_read(checkpoint_url)
            watermark = checkpoint["lastSuccessfulWatermark"]
            days_since_no_watermark_change = checkpoint.get(
                "daysSinceNoWatermarkChange", 0
            )
        except Exception:
            # self.logger.error(error)
            watermark = None
            days_since_no_watermark_change = 0
        return watermark, days_since_no_watermark_change

    def _get_new_checkpoint(self, df: Any, watermark_column: Optional[str] = None):
        if watermark_column is None:
            return None
        try:
            new_watermark = df.select(
                F.max(df[watermark_column]).alias("NewWatermark")
            ).first()["NewWatermark"]
            new_watermark = (
                new_watermark.strftime("%Y-%m-%d %H:%M:%S.%f")[:-3]
                if isinstance(new_watermark, datetime)
                else new_watermark
            )
            return new_watermark
        except Exception as error:
            self._log(error)
            return None

    _get_old_watermark = _get_old_checkpoint
    _get_new_watermark = _get_new_checkpoint

    def _set_checkpoint(
        self,
        checkpoint_url: str,
        checkpoint: str,
        prev_checkpoint: Optional[str] = None,
        days_since_no_watermark_change: Optional[int] = None,
    ):
        if prev_checkpoint and str(prev_checkpoint) == str(checkpoint):
            days_since_no_watermark_change = (days_since_no_watermark_change or 0) + 1
        else:
            days_since_no_watermark_change = 0
        checkpoint = json.dumps(
            {
                "lastSuccessfulWatermark": checkpoint,
                "daysSinceNoWatermarkChange": days_since_no_watermark_change,
            }
        )
        if not checkpoint_url.endswith(".json"):
            checkpoint_url = f"{checkpoint_url}/__checkpoint.json"
        self.oea_engine.platform_utils.fs_put(
            content=checkpoint, path=checkpoint_url, overwrite=True
        )

    def _filter_by_watermark(self, *args, **kwargs):
        return self.oea_engine.compute.filter_by_watermark(*args, **kwargs)

    def _invoke_oea_ingest(self, function_version: str, *args, **kwargs):
        try:
            if function_version.lower() == "legacy":
                return self.oea_engine.ingest_legacy(*args, **kwargs)
            return self.oea_engine.ingest_v2(*args, **kwargs)
        except Exception as error:
            self.logger.error(
                f"Ingestion error: {error}, args: {args}, kwargs: {kwargs}"
            )
            return 1  # Ensure a consistent return

    def _generate_surrogate_key(
        self,
        df,
        primary_key: Optional[Union[str, List[str]]] = None,
        surrogate_key: Union[List[str], str, Dict[str, Any]] = "_META_SURROGATE_KEY",
        create_surrogate_key: bool = False,
    ):
        if not create_surrogate_key:
            return df
        if (not primary_key) or (primary_key == [""]):
            self._log(
                f"[ALERT] No valid primary key ({primary_key}) found, skipping surrogate key generation"
            )
            return df
        if isinstance(surrogate_key, dict):
            return self.oea_engine.compute.generate_surrogate_key(
                dataframe=df,
                keys=primary_key,
                surrogate_key=surrogate_key["name"],
                integer_prefix=surrogate_key["integer_prefix"],
                target_num_digits=surrogate_key["target_num_digits"],
            )
        return self.oea_engine.compute.generate_surrogate_key(
            dataframe=df,
            keys=primary_key,
            surrogate_key=surrogate_key[0]
            if isinstance(surrogate_key, list)
            else surrogate_key,
        )

    def _is_full_regex_match(
        self, pattern: Optional[str], input_string: Optional[str], flags=0
    ) -> bool:
        return bool(re.fullmatch(pattern, input_string, flags=flags))

    def _cast_matching_columns(
        self,
        df: Any,
        column_name_pattern: Any,
        target_datatype: Optional[str],
        flags: Any,
    ):
        if column_name_pattern is None or target_datatype is None or flags is None:
            return df
        df_original = df
        try:
            matching_columns = []
            for col_name in df.columns:
                if self._is_full_regex_match(
                    pattern=column_name_pattern, input_string=col_name, flags=flags
                ):
                    matching_columns.append(col_name)

            metadata_map = {
                col: F.col(col).cast(dataType=target_datatype)
                for col in matching_columns
            }
            # self.logger.info(f'Casting following columns: {metadata_map}')
            df = self.oea_engine.compute.add_metadata(
                dataframe=df, metadata_map=metadata_map
            )
        except Exception:
            self.logger.error(f"Pattern based casting failure for {metadata_map}")
            return df_original
        return df

    def _write_data(
        self,
        df: Any,
        destination_url: str,
        config: Dict[str, Any],
        node_type: DAG_VALID_ENTITY_TYPE = "map",
    ) -> Optional[Dict[Any, Any]]:
        watermark_column = config["watermark.column"]
        watermark_type = config["watermark.type"]
        watermark_format = config["watermark.format"]
        force_full_transfer = config["force_full_transfer"]
        force_overwrite = config["force_overwrite"]
        write_type = config["write_type"]
        write_options = config["write_options"]
        primary_key = config["primary_key"]
        upsert_extra_args = config["upsert_extra_args"]
        overwrite_extra_args = config["overwrite_extra_args"]
        surrogate_key = config["surrogate_key"]
        create_surrogate_key = config["create_surrogate_key"]
        destination_schema_enabled = config["destination_schema_enabled"]
        buffer_period_days = config["buffer_period_days"]
        bypass_buffering = config["bypass_buffering"]
        checkpoint_url = config["checkpoint_url"]
        overwrite_protection_rules = config["overwrite_protection_rules"] or {}
        lakehouse = config["lakehouse"]
        schema = config["schema"]
        table = config["table"]
        external = config["external"]
        overwrite_external_table = config["overwrite_external_table"]
        save_as_table = True if not external else False
        fully_qualified_table_name = self._get_fully_qualified_table_name(
            catalog={"lakehouse": lakehouse, "schema": schema, "table": table},
            is_three_part_namespace=destination_schema_enabled,
        )
        if (
            isinstance(self.platform_name, str)
            and self.platform_name.lower() == "fabric"
        ):
            save_as_table = False  # NOTE: 2025-11-12: For cross-workspace reads and writes in Fabric
        # FIXME: 2025-07-31: Buggy
        # if isinstance(overwrite_protection_rules, dict) and not overwrite_protection_rules.get('pattern'):
        #     overwrite_protection = self._is_full_regex_match(pattern=overwrite_protection_rules.get('pattern'),
        #                                                      input_string=fully_qualified_table_name,
        #                                                      flags=overwrite_protection_rules.get('flags'))
        # else:
        #     overwrite_protection = False
        overwrite_protection = False
        if force_overwrite and not overwrite_protection:
            write_type = "overwrite"
        new_watermark = self._get_new_checkpoint(
            df=df, watermark_column=watermark_column
        )
        old_watermark, days_since_no_watermark_change = self._get_old_checkpoint(
            checkpoint_url, watermark_column
        )
        if force_full_transfer or watermark_column is None:
            if new_watermark:
                df = df.where(f" {watermark_column} <= '{new_watermark}'")
            else:
                pass
        elif watermark_column and old_watermark and new_watermark:
            df = self._filter_by_watermark(
                dataframe=df,
                watermark_column=watermark_column,
                watermark_type=watermark_type,
                watermark_format=watermark_format,
                old_watermark=old_watermark,
                new_watermark=new_watermark,
                buffer_period_days=buffer_period_days,
                bypass_buffering=bypass_buffering,
                days_since_no_watermark_change=days_since_no_watermark_change,
            )
        if self.debug:
            self._log(f"{{destination_url: '{destination_url}', config: {config}}}")
            return None
        if node_type:
            if write_type not in ["overwrite", "append", "upsert"]:
                raise Exception("Not Supported for mapping framework")
        try:
            df = self._generate_surrogate_key(
                df=df,
                primary_key=primary_key,
                surrogate_key=surrogate_key,
                create_surrogate_key=create_surrogate_key,
            )
            num_records = df.count()
            # STORING SESSION METRICS
            self._populate_session_metrics(
                table=fully_qualified_table_name,
                metric_name="numIncomingRecords",
                metric_value=num_records,
            )
            self._populate_session_metrics(
                table=fully_qualified_table_name,
                metric_name="oldWatermark",
                metric_value=old_watermark,
            )
            self._populate_session_metrics(
                table=fully_qualified_table_name,
                metric_name="newWatermark",
                metric_value=new_watermark,
            )

            # UPSERT / OVERWRITE / APPEND
            self.oea_engine.catalog.create_database(
                lakehouse
            )  # TODO: 2025-02-09: Assess if it's compatible with all the catalog implementations or not

            # TODO: Fabric: Need the support of cross-workspace writes / reads
            self._log(
                f"Destination: {destination_url}; Number of Incoming Records: {num_records}"
            )
            if num_records <= 0:
                self._log(
                    f"No new record found for destination: {config['lakehouse']}.{config['schema']}.{config['table']}"
                )
            if (
                write_options.get("overwriteSchema") not in ["true", True]
                and num_records <= 0
                and config["format"] == "delta"
                and DeltaTable.isDeltaTable(
                    self.oea_engine.compute.spark, destination_url
                )
            ):
                # TODO: 2025-07-28: Make it more general
                pass
            elif write_type == "upsert":
                if config["format"] != "delta":
                    raise ValueError("Upsert is only supported for delta format")
                self.oea_engine.upsert(
                    dataframe=df,
                    destination=fully_qualified_table_name
                    if save_as_table
                    else destination_url,
                    keys=config["primary_key"],
                    format=config["format"],
                    partitioned=True,
                    partition_keys=config["partition_keys"],
                    prune_expr=upsert_extra_args.get("prune_expr"),
                    enable_surrogate_key=upsert_extra_args.get(
                        "enable_surrogate_key", False
                    ),
                    surrogate_key=upsert_extra_args.get(
                        "surrogate_key", "_META_SURROGATE_KEY"
                    ),
                    compare_hash=upsert_extra_args.get("compare_hash", False),
                    drop_duplicates=True,
                    compare_fields=upsert_extra_args.get("compare_fields", None),
                    update_fields=upsert_extra_args.get("update_fields", "*"),
                    insert_fields=upsert_extra_args.get("insert_fields", "*"),
                    ignore_fields=None,
                    save_as_table=save_as_table,
                    obfuscation_flag=False,
                    obfuscation_fields_map=None,
                )
            elif write_type == "overwrite":
                self._log(
                    f"Destination: {destination_url}; Number of Incoming Records: {num_records}"
                )
                self.oea_engine.overwrite(
                    dataframe=df,
                    destination=fully_qualified_table_name
                    if save_as_table
                    else destination_url,
                    format=config["format"],
                    partitioned=True,
                    prune_expr=overwrite_extra_args.get("prune_expr"),
                    partition_keys=config["partition_keys"],
                    save_as_table=save_as_table,
                    options=write_options,
                    obfuscation_flag=False,
                    obfuscation_fields_map=None,
                )
            elif write_type == "append":
                self._log(
                    f"Destination: {destination_url}; Number of Incoming Records: {num_records}"
                )
                self.oea_engine.append(
                    dataframe=df,
                    destination=fully_qualified_table_name
                    if save_as_table
                    else destination_url,
                    format=config["format"],
                    partitioned=True,
                    partition_keys=config["partition_keys"],
                    save_as_table=save_as_table,
                    obfuscation_flag=False,
                    obfuscation_fields_map=None,
                )
            else:
                raise NotImplementedError(f"Write type '{write_type}' not implemented")
        except Exception as error:
            raise (error)
        if new_watermark:
            self._set_checkpoint(
                checkpoint_url=checkpoint_url,
                checkpoint=new_watermark,
                prev_checkpoint=old_watermark,
                days_since_no_watermark_change=days_since_no_watermark_change,
            )
        if table and external:
            self.oea_engine.register_external_table(
                identifier=fully_qualified_table_name,
                location=destination_url,
                overwrite=overwrite_external_table,
            )  # TODO: 2025-11-13: Under Review
        return None

    def _resolve_python_references(
        self, text: Optional[str], params: Optional[Dict[str, str]] = None
    ) -> str:
        text = text or ""
        text = re.sub(r"\{\{(.*?)\}\}", lambda m: m.group(1).strip(), text)
        if isinstance(params, dict):
            for key, value in params.items():
                text = text.replace(f"{{{key}}}", str(value))
        return text

    def _log(self, message: str):
        with self.lock:
            self.logger.info(message)
