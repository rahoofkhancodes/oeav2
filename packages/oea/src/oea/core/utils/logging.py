import logging
from typing import Any, Optional, Dict, List, Union, Tuple
import threading

class OEALogger(logging.Logger):
    def __init__(self, name: str = 'OEA', level: int = logging.NOTSET):
        super().__init__(name, level)
        self.custom_logs = {}
        self.custom_metadata = {}
        self._lock = threading.Lock()

    def set_custom_attr(self, attr: str, value: Any):
        setattr(self, attr, value)

    def set_custom_metadata(self, metadata: Dict[str, Any]):
        self.custom_metadata = metadata

    def log_collect(self, func_name: str, data: Dict[str, Any]):
        with self._lock:
            if func_name not in self.custom_logs:
                self.custom_logs[func_name] = []
            self.custom_logs[func_name].append(data)
