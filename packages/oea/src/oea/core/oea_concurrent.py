from abc import ABC, abstractmethod
from typing import Any, Dict, List, Optional, Tuple
from concurrent.futures import ThreadPoolExecutor
from oea.core.interfaces.oea_core import AbstractOEACoreEngine

class OEAConcurrentExecutor:
    """
    Executes a list of functions concurrently, either locally or via a delegated client.
    """

    def __init__(self, oea_core: AbstractOEACoreEngine, max_workers: int):
        self.oea_core = oea_core
        self.max_workers = min(max_workers, 100)

    def _run_threads(self, 
                     func_param_pairs: List[Tuple[Any, Dict[str, Any]]],
                     max_workers: Optional[int] = None) -> Optional[List[Any]]:
        """
        Executes a list of functions in parallel using threads.
        """
        max_workers = max_workers if max_workers else self.max_workers
        results = []
        with ThreadPoolExecutor(max_workers=max_workers) as executor:
            futures = [executor.submit(func, **params) for func, params in func_param_pairs]
            for future in futures:
                results.append(future.result())
        return results

    def run(self,
            func_param_pairs: List[Tuple[Any, Dict[str, Any]]],
            client: Optional[Any] = None,
            delegate_to_client: bool = False,
            max_workers: Optional[int] = 16) -> Optional[List[Any]]:
        """
        Runs functions concurrently either through a delegate client or locally.
        """
        if delegate_to_client:
            if not client:
                raise ValueError("Client delegation is enabled but no client was provided.")
            return client.run_concurrent(func_param_pairs, max_workers)
        else:
            return self._run_threads(func_param_pairs, max_workers)
