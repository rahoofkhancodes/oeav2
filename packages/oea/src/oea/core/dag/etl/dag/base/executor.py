# base/executor.py

from typing import Any, Dict, Optional, List, Set
import threading
import networkx as nx

class BaseDAGExecutor:
    """
    Foundational DAG executor providing:
    - Graph validation
    - Execution filtering
    - Shared runtime state
    - Thread safety primitives
    - Metrics tracking

    Concrete executors should override execution methods.
    """

    DEFAULT_WATERMARK_TYPE = "datetime"
    DEFAULT_WATERMARK_FORMAT = "yyyyMMddHHmmssSSS"

    def __init__(
        self,
        graph: nx.DiGraph,
        engine: Any,
        logger: Any,
        max_workers: int = 1,
        nodes: Optional[List[str]] = None,
        skip_nodes: Optional[List[str]] = None,
        debug: bool = False,
    ):
        self.graph = graph
        self.engine = engine
        self.logger = logger
        self.max_workers = max_workers
        self.debug = debug

        self.nodes: Optional[Set[str]] = set(nodes) if nodes else None
        self.skip_nodes: Set[str] = set(skip_nodes) if skip_nodes else set()

        # Runtime state
        self.session_metrics: Dict[str, Dict[str, Any]] = {
            "numIncomingRecords": {},
            "oldWatermark": {},
            "newWatermark": {},
        }

        self.traceback_map: Dict[str, Any] = {}
        self.resolved_query_steps: Dict[str, Any] = {}
        self.resolved_definition_context: Dict[str, Any] = {}

        # Concurrency primitives
        self.thread_local = threading.local()
        self.lock = threading.Lock()

        self._validate_graph()

    # ------------------------------------------------------------------
    # Execution Entry Point
    # ------------------------------------------------------------------

    def execute(self) -> None:
        """
        Default DAG execution entry point.
        Concrete executors may override.
        """
        self.before_execution()

        for node_id in self._topological_order():
            if self._should_skip(node_id):
                continue
            self._execute_node_safe(node_id)

        self.after_execution()

    # ------------------------------------------------------------------
    # Overridable Hooks
    # ------------------------------------------------------------------

    def execute_node(self, node_id: str) -> None:
        """
        Override in concrete executor.
        """
        raise NotImplementedError(
            "Concrete executor must implement execute_node"
        )

    def before_execution(self) -> None:
        pass

    def after_execution(self) -> None:
        pass

    def on_node_failure(self, node_id: str, error: Exception) -> None:
        raise error

    # ------------------------------------------------------------------
    # Shared Utilities
    # ------------------------------------------------------------------

    def _validate_graph(self) -> None:
        if not nx.is_directed_acyclic_graph(self.graph):
            cycles = list(nx.simple_cycles(self.graph))
            raise nx.NetworkXUnfeasible(
                f"Graph contains cycles: {cycles}"
            )

    def _topological_order(self):
        return nx.topological_sort(self.graph)

    def _should_skip(self, node_id: str) -> bool:
        if self.nodes and node_id not in self.nodes:
            return True
        if node_id in self.skip_nodes:
            return True
        return False

    def _execute_node_safe(self, node_id: str) -> None:
        try:
            self.execute_node(node_id)
        except Exception as e:
            self.traceback_map[node_id] = e
            self.on_node_failure(node_id, e)