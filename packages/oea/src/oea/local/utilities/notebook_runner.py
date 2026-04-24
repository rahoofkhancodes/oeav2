import os
import time
from typing import Any, Dict, Optional

import papermill as pm


class LocalNotebookRunner:
    """
    Local (Papermill-based) equivalent of SynapseNotebookRunner.
    Matches constructor, method signatures, and return contracts.
    """

    DEFAULT_TIMEOUT_SECONDS = 240

    def __init__(
        self,
        platform_utils: Any,
        logger,
        access_token: Optional[str] = None,
        tenant_id: Optional[str] = None,
        client_id: Optional[str] = None,
        client_secret: Optional[str] = None,
        refresh_interval_seconds: int = 900,
    ):
        # --- Keep all params for compatibility ---
        self.platform_utils = platform_utils
        self.refresh_interval_seconds = refresh_interval_seconds
        self.logger = logger
        self.start_time = time.time()

        # --- Unused locally but kept for parity ---
        self.tenant_id = tenant_id
        self.client_id = client_id
        self.client_secret = client_secret
        self.access_token = access_token

        # --- Local execution state ---
        self.workspace_items_map = {}

    # ------------------------------------------------------------------
    # EXACT SAME API AS SYNAPSE
    # ------------------------------------------------------------------
    def return_valid_datatype(self, datatype: str):
        datatype = datatype.lower()
        if datatype in ["bool", "boolean"]:
            datatype = "bool"
        elif datatype in ["int", "short", "long"]:
            datatype = "int"
        elif datatype in ["float", "decimal", "double"]:
            datatype = "float"
        elif datatype in ["str", "string"]:
            datatype = "string"
        elif datatype in ["object", "dict", "json", "list"]:
            datatype = "string"
        else:
            raise ValueError(f"Invalid data type: {datatype}")
        return datatype

    # ------------------------------------------------------------------
    # Notebook execution
    # ------------------------------------------------------------------
    def run_notebook(
        self,
        notebook_path: Optional[str],
        parameters: Optional[Dict[str, Any]] = None,
        timeout_seconds: int = 1800,
    ):
        response_details = {"status": None, "__fatal_error": None}

        if not notebook_path.endswith(".ipynb"):
            notebook_path = (
                f"/opt/oeav2/local/notebooks/{notebook_path}.ipynb"
            )
        if not os.path.exists(notebook_path):
            raise FileNotFoundError(f"Notebook not found: {notebook_path}")

        # --- Synapse-style parameter normalization ---
        parameters = {
            name: value["value"] if isinstance(value, dict) else value
            for name, value in (parameters or {}).items()
        }

        output_dir = ".papermill_outputs"
        os.makedirs(output_dir, exist_ok=True)

        output_path = os.path.join(
            output_dir,
            f"{os.path.splitext(os.path.basename(notebook_path))[0]}_out.ipynb",
        )

        self.logger.info(f"[LOCAL] Running notebook: {notebook_path}")
        self.logger.info(f"[LOCAL] Parameters: {parameters}")

        try:
            pm.execute_notebook(
                input_path=notebook_path,
                output_path=output_path,
                parameters=parameters,
                execution_timeout=timeout_seconds,
                kernel_name="python3",
            )
        except Exception as error:
            response_details = {"status": "failed", "__fatal_error": error}
        else:
            response_details = {"status": "succeeded", "__fatal_error": None}

        return response_details

    # ------------------------------------------------------------------
    # Job entry point (matches Synapse)
    # ------------------------------------------------------------------
    def run_job(
        self,
        item_id: Optional[str],
        item_name: Optional[str],
        item_type: str,
        workspace_id: str,
        parameters: Optional[Dict[str, Any]] = None,
        configs: Optional[Dict[str, Any]] = None,
        poll: bool = False,
        poll_interval_seconds: int = 5,
        max_num_polls: int = 1000,
        timeout_seconds: int = 1800,
    ):
        item_type = item_type.upper()

        if item_type == "NOTEBOOK":
            if item_id and item_name:
                raise ValueError(
                    "Args item_id and item_name cannot be non-null at the same time"
                )

            return self.run_notebook(
                notebook_path=item_id or item_name,
                parameters=parameters,
                timeout_seconds=timeout_seconds,
            )

        elif item_type == "PIPELINE":
            raise ValueError(f"Item Type {item_type} not supported locally")

        else:
            raise ValueError(f"Invalid Item Type Passed {item_type}")
