import functools
import importlib
import logging
import re
import threading
import traceback
from datetime import datetime, timezone
from typing import Any, Dict, List, Literal, Optional, Set, Tuple, Union

from oea.core.interfaces.catalog import AbstractDataCatalog
from oea.core.interfaces.compute import AbstractComputeEngine
from oea.core.interfaces.oea_core import AbstractOEACoreEngine
from oea.core.interfaces.secret import AbstractSecretsManager
from oea.core.interfaces.storage import AbstractCloudStorageIO
from oea.core.interfaces.utilities import AbstractPlatformUtils
from oea.core.utils.logging import OEALogger

logger = OEALogger(name="OEA", level=logging.DEBUG)
logger.addHandler(logging.StreamHandler())


def capture_log(func):
    @functools.wraps(func)
    def wrapper(*args, **kwargs):
        instance = args[0]
        # Capture class name if available
        cls_name = type(args[0]).__name__ if args else None
        # Capture object ID (memory address)
        obj_id = id(args[0]) if args else None

        start_time = datetime.now(timezone.utc)
        result = ""
        try:
            result = func(*args, **kwargs)
            status = "success"
        except Exception as e:
            trace = traceback.format_exc()
            result = {"error": str(e), "traceback": trace}
            status = "failure"
        end_time = datetime.now(timezone.utc)
        duration = end_time - start_time

        invocation_meta = {
            "threadId": threading.get_ident(),
            "objectId": obj_id,
            "className": cls_name,
            "funcName": func.__name__,
            "module": func.__module__,
            "args": args,
            "kwargs": kwargs,
            "startDateTime": start_time,
            "endDateTime": end_time,
            "duration": duration,
            "status": status,
        }
        log_dict = {
            "globalMetadata": logger.custom_metadata,
            "invocationMetadata": invocation_meta,
            "result": result,
        }

        if isinstance(result, dict) or status == "failure":
            logger.log_collect(f"{cls_name}.{func.__name__}", log_dict)

        # FIXME: 2025-11-12: Unstable (Commented Out)
        # instance.platform_utils.fs_put(
        #     instance.to_url(
        #         path=f'logs/etl_mapping_logs/rundate={str(datetime.now().date())}/{func.__name__}/{str(uuid.uuid1())}.json'
        #        ,url_type='system'),
        #        content =str(result) )

        if status == "failure":
            raise Exception(str(result))

        return result

    return wrapper


OEA_CORE_RAW_BATCH_TYPE = Literal["delta", "delete", "DELTA", "DELETE"]


class OEACoreEngine(AbstractOEACoreEngine):
    STORAGE_MAPPING = {
        ("azure", "fabric"): ("oea.azure.storage.onelake", "OneLakeStorageIO"),
        ("azure", "synapse"): ("oea.azure.storage.adls_gen2", "ADLSGen2StorageIO"),
        ("aws", None): ("oea.aws.storage.s3", "S3StorageIO"),
        ("local", "dev"): ("oea.local.storage.local_fs", "LocalFileSystemStorageIO"),
        ("local", "local"): ("oea.local.storage.local_fs", "LocalFileSystemStorageIO"),
    }

    STORAGE_MAPPING_V2 = {
        "onelake": ("oea.azure.storage.onelake", "OneLakeStorageIO"),
        "fabric": ("oea.azure.storage.onelake", "OneLakeStorageIO"),
        "adls": ("oea.azure.storage.adls_gen2", "ADLSGen2StorageIO"),
        "adls_gen2": ("oea.azure.storage.adls_gen2", "ADLSGen2StorageIO"),
        "s3": ("oea.aws.storage.s3", "S3StorageIO"),
        "local": ("oea.local.storage.local_fs", "LocalFileSystemStorageIO"),
    }

    COMPUTE_MAPPING = {
        "spark": ("oea.core.compute.spark", "SparkComputeEngine"),
        "dask": ("oea.core.compute.dask", "DaskComputeEngine"),
        "duckdb": ("oea.core.compute.duckdb", "DuckDbComputeEngine"),
        "delta_rs": ("oea.core.compute.delta_rs", "DeltaRsComputeEngine"),
    }

    CATALOG_MAPPING = {
        ("local", "dev", None): ("oea.local.catalog.local", "LocalCatalog"),
        ("local", "dev", "hive"): ("oea.local.catalog.local", "LocalCatalog"),
        ("local", "dev", "local"): ("oea.local.catalog.local", "LocalCatalog"),
        ("azure", "fabric", None): (
            "oea.azure.platform.fabric.catalog.onelake",
            "OneLakeCatalog",
        ),
        ("azure", "fabric", "onelake"): (
            "oea.azure.platform.fabric.catalog.onelake",
            "OneLakeCatalog",
        ),
        ("azure", "fabric", "spark"): (
            "oea.azure.platform.fabric.catalog.onelake",
            "OneLakeCatalog",
        ),
        ("azure", "synapse", None): (
            "oea.azure.platform.synapse.catalog.spark",
            "SynapseSparkCatalog",
        ),
        ("azure", "synapse", "spark"): (
            "oea.azure.platform.synapse.catalog.spark",
            "SynapseSparkCatalog",
        ),
        ("azure", "synapse", "serverless_sql"): (
            "oea.azure.platform.synapse.catalog.serverless_sql",
            "SynapseServerlessSQLCatalog",
        ),
        ("azure", "synapse", "serverless"): (
            "oea.azure.platform.synapse.catalog.serverless_sql",
            "SynapseServerlessSQLCatalog",
        ),
        ("aws", "glue", None): (
            "oea.aws.platform.glue.catalog.glue_data_catalog",
            "GlueDataCatalog",
        ),
    }

    KEY_VAULT_MAPPING = {
        "az_key_vault": ("oea.azure.secret.azure_key_vault", "AzureKeyVault"),
        "aws_secrets_manager": (
            "oea.aws.secret.aws_secrets_manager",
            "AWSSecretsManager",
        ),
    }

    PLATFORM_UTILS_MAPPING = {
        "fabric": (
            "oea.azure.platform.fabric.utilities.notebook_utils",
            "FabricPlatformUtils",
        ),
        "synapse": (
            "oea.azure.platform.synapse.utilities.notebook_utils",
            "SynapsePlatformUtils",
        ),
        "dev": ("oea.local.utilities.notebook_utils", "LocalUtils"),
        "local": ("oea.local.utilities.notebook_utils", "LocalUtils"),
    }
    VALID_URL_CONFIG = [
        "default",
        "checkpoint",
        "checkpoints",
        "system",
        "source",
        "destination",
    ]

    def __init__(self, configs, kernel):
        self.configs = configs
        self.kernel = kernel
        self.session_lakehouses_map = {}
        self._initialize_framework(self.configs.get("enabled_components"))

    def _dynamic_init(self, mapping, lookup_key, kwargs, attribute_name):
        """
        Generic helper:
          - mapping: dict mapping lookup_key → (module_path, class_name)
          - lookup_key: key used to select the right entry
          - config_kwargs: dict of constructor args (or None)
          - attribute_name: name of the attribute to set on self
        """
        module_path, class_name = mapping[lookup_key]
        module = importlib.import_module(module_path)
        cls = getattr(module, class_name)

        if kwargs:
            instance = cls(**kwargs)
        else:
            instance = cls()

        setattr(self, attribute_name, instance)

    def _initialize_framework(
        self, enabled_components: Optional[Union[List[str], Set[str]]] = None
    ):
        if not enabled_components:
            self.platform_utils: Optional[AbstractPlatformUtils] = (
                self._initialize_platform_utils()
            )  # Should be init before storage, catalog
            self.key_vault: Optional[AbstractSecretsManager] = (
                self._initialize_key_vault()
                if not self.configs["cloud_provider"] == "local"
                else None
            )  # should be init before storage, catalog
            self.storage: Optional[AbstractCloudStorageIO] = self._initialize_storage()
            self.compute: Optional[AbstractComputeEngine] = self._initialize_compute()
            self.catalog: Optional[AbstractDataCatalog] = self._initialize_catalog()
            self.catalog: Optional[AbstractDataCatalog] = self._initialize_catalog()
        else:
            self.platform_utils: Optional[AbstractPlatformUtils] = (
                self._initialize_platform_utils()
                if "platform_utils" in enabled_components
                else None
            )
            self.key_vault: Optional[AbstractSecretsManager] = (
                self._initialize_key_vault()
                if "key_vault" in enabled_components
                else None
            )
            self.storage: Optional[AbstractCloudStorageIO] = (
                self._initialize_storage() if "storage" in enabled_components else None
            )
            self.compute: Optional[AbstractComputeEngine] = (
                self._initialize_compute() if "compute" in enabled_components else None
            )
            self.catalog: Optional[AbstractDataCatalog] = (
                self._initialize_catalog() if "catalog" in enabled_components else None
            )
        self._initialize_logger(self.configs.get("logging_level", "INFO"))
        # self._patch_docstrings()

    def _initialize_storage(self):
        cloud_provider = self.configs["cloud_provider"]
        platform = (
            self.configs.get("platform")
            if cloud_provider in ("azure", "local")
            else None
        )
        lookup_key = (cloud_provider, platform)
        lookup_key_v2 = self.configs["storage"].get("type")
        storage_args = self.configs["storage"].get("init_config", {})

        platform_utils = storage_args.get("platform_utils")
        storage_args["platform_utils"] = (
            self._get_platform_utils(platform_utils=platform_utils)
            if isinstance(platform_utils, str)
            else platform_utils
        )
        if self.configs["cloud_provider"] == "local":
            storage_args = {
                "config": storage_args.get("config"),
                "protocol": storage_args.get("protocol"),
                "platform_utils": storage_args.get(
                    "platform_utils", getattr(self, "platform_utils", None)
                ),
            }
        else:
            storage_args = {
                "config": storage_args.get("config"),
                "protocol": storage_args.get("protocol"),
                "key_vault_manager": storage_args.get(
                    "key_vault_manager", getattr(self, "key_vault", None)
                ),
                "platform_utils": storage_args.get(
                    "platform_utils", getattr(self, "platform_utils", None)
                ),
                "prefer_platform_utils": storage_args.get(
                    "prefer_platform_utils", True
                ),
            }
        self._add_url_stubs_to_oea_config()
        if "type" not in self.configs["storage"]:
            self._dynamic_init(
                mapping=self.STORAGE_MAPPING,
                lookup_key=lookup_key,
                kwargs=storage_args,
                attribute_name="storage",
            )
        else:
            self._dynamic_init(
                mapping=self.STORAGE_MAPPING_V2,
                lookup_key=lookup_key_v2,
                kwargs=storage_args,
                attribute_name="storage",
            )
        return self.storage

    def _initialize_compute(self):
        if self.kernel is not None and self.kernel.strip().lower() == "python":
            if self.configs["compute"]["type"] not in [
                "dask",
                "duckdb",
                "delta_rs",
                "generic",
            ]:
                logger.info(
                    "Compute layer not available for Python Kernel. Please don't use Compute utilities"
                )
                self.compute = None
                return -1
        compute_type = self.configs["compute"]["type"]
        init_config = self.configs["compute"].get("init_config", {})
        init_config["config"]["enable_hive_support"] = (
            True
            if self.configs["cloud_provider"] == "local"
            else init_config["config"].get("enable_hive_support", False)
        )
        self._dynamic_init(
            mapping=self.COMPUTE_MAPPING,
            lookup_key=compute_type,
            kwargs=init_config,
            attribute_name="compute",
        )
        return self.compute

    def _initialize_key_vault(self):
        key_vault_type = self.configs["key_vault"]["type"]
        key_vault_args = self.configs["key_vault"].get("init_config", {})

        platform_utils = key_vault_args.get("platform_utils")
        key_vault_args["platform_utils"] = (
            self._get_platform_utils(platform_utils=platform_utils)
            if isinstance(platform_utils, str)
            else platform_utils
        )
        key_vault_args = {
            "config": key_vault_args.get("config"),
            "platform_utils": key_vault_args.get(
                "platform_utils", getattr(self, "platform_utils", None)
            ),
            "prefer_platform_utils": key_vault_args.get("prefer_platform_utils", True),
        }
        self._dynamic_init(
            mapping=self.KEY_VAULT_MAPPING,
            lookup_key=key_vault_type,
            kwargs=key_vault_args,
            attribute_name="key_vault",
        )
        return self.key_vault

    def _initialize_catalog(self):
        cloud_provider = self.configs["cloud_provider"]
        platform = (
            self.configs.get("platform")
            if cloud_provider in ("azure", "local")
            else None
        )
        catalog_type = (
            self.configs.get("catalog")["type"]
            if cloud_provider in ("azure", "local")
            else None
        )
        lookup_key = (cloud_provider, platform, catalog_type)
        catalog_args = self.configs["catalog"].get("init_config", {})
        catalog_args = {
            "config": catalog_args.get("config"),
            "key_vault_manager": catalog_args.get(
                "key_vault_manager", getattr(self, "key_vault", None)
            ),
        }
        self._dynamic_init(
            mapping=self.CATALOG_MAPPING,
            lookup_key=lookup_key,
            kwargs=catalog_args,
            attribute_name="catalog",
        )
        return self.catalog

    def _initialize_platform_utils(self):
        platform = self.configs.get("platform", "").lower()
        self._dynamic_init(
            mapping=self.PLATFORM_UTILS_MAPPING,
            lookup_key=platform,
            kwargs=None,
            attribute_name="platform_utils",
        )
        return self.platform_utils

    def _initialize_logger(self, logging_level):
        formatter = logging.Formatter(
            "%(asctime)s - %(name)s - %(levelname)s - %(message)s"
        )
        for handler in logging.getLogger().handlers:
            handler.setFormatter(formatter)
        # Customize log level for all loggers
        logging.getLogger().setLevel(logging_level)

    def _get_platform_utils(
        self, platform_utils: Optional[str]
    ) -> Optional[AbstractPlatformUtils]:
        if isinstance(platform_utils, str):
            if platform_utils.lower() in {"<fabricplatformutils>", "fabric"}:
                from oea.azure.platform.fabric.utilities.notebook_utils import (
                    FabricPlatformUtils,
                )

                return FabricPlatformUtils()
            elif platform_utils.lower() in {"<synapseplatformutils>", "synapse"}:
                from oea.azure.platform.synapse.utilities.notebook_utils import (
                    SynapsePlatformUtils,
                )

                return SynapsePlatformUtils()
            elif platform_utils.lower() in {"<localutils>", "dev", "local"}:
                from oea.local.utilities.notebook_utils import LocalUtils

                return LocalUtils()
            else:
                return None
        else:
            return None

    def _patch_docstrings(self) -> None:
        if self.compute:
            self.load.__func__.__doc__ = self.compute.load.__call__.__doc__
            self.unload.__func__.__doc__ = self.compute.unload.__call__.__doc__
            self.upsert.__func__.__doc__ = self.compute.upsert.__call__.__doc__
            self.overwrite.__func__.__doc__ = self.compute.overwrite.__call__.__doc__
            self.append.__func__.__doc__ = self.compute.append.__call__.__doc__
            self.delete.__func__.__doc__ = self.compute.delete.__call__.__doc__
            self.query.__func__.__doc__ = self.compute.query.__call__.__doc__
            self.display.__func__.__doc__ = self.compute.display.__call__.__doc__
            self.checkpointed_transfer.__func__.__doc__ = (
                self.compute.checkpointed_transfer.__call__.__doc__
            )
            self.generate_record_hash.__func__.__doc__ = (
                self.compute.generate_record_hash.__call__.__doc__
            )
            self.add_missing_columns.__func__.__doc__ = (
                self.compute.add_missing_columns.__call__.__doc__
            )
        self.drop_table.__func__.__doc__ = self.catalog.drop_table.__call__.__doc__
        self.drop_database.__func__.__doc__ = (
            self.catalog.drop_database.__call__.__doc__
        )
        self.register_external_table.__func__.__doc__ = (
            self.catalog.register_external_table.__call__.__doc__
        )

    def _add_url_stubs_to_oea_config(self):
        passed_url_types = self.configs["storage"]["url_config"]
        for url_type in self.VALID_URL_CONFIG:
            if url_type not in passed_url_types:
                if url_type == "default":
                    raise Exception(
                        "Invalid url_config passed: 'default' is a mandatory url_config for storage"
                    )
                self.configs["storage"]["url_config"][url_type] = {
                    "root_level": self.configs["storage"]["url_config"]["default"][
                        "root_level"
                    ],
                    "sub_level": self.configs["storage"]["url_config"]["default"][
                        "sub_level"
                    ],
                }

    # ──────────── Secret & Config Utilities ────────────
    def get_secret(self, secret: str, key_vault: Optional[str] = None) -> str:
        """Retrieve secret from key vault."""
        if key_vault is None:
            logger.debug("Using Default Key Vault Name From Configs")
            key_vault = self.configs["key_vault"]["init_config"]["config"]["key_vault"]
            if key_vault is None:
                raise Exception("Pass non-null Key Vault Name")
        return self.key_vault.get_secret(
            key_vault=key_vault, name=secret
        )  # return self.key_vault.get_secret(key_vault, secret)

    def set_salt(self, secret: str) -> None:
        if not self.salt:
            self.salt = self.get_secret(secret)

    def set_workspace(self, workspace: str) -> None:
        """Switch engine to a different workspace context."""
        raise NotImplementedError("Method not supported")

    # ──────────── Path & Metadata Utilities ────────────
    def _validate_path_options(self, path_options: Optional[Dict[str, Any]]):
        path_options = path_options or {
            "external": True,
            "url_type": "default",
            "workspace": None,
            "lakehouse": {"id": None, "tag": None, "name": None},
        }

        if "external" not in path_options:
            path_options["external"] = True
        if "workspace" not in path_options:
            path_options["workspace"] = None
        if "lakehouse" not in path_options:
            path_options["lakehouse"] = {"id": None, "tag": None, "name": None}
        if "url_type" not in path_options:
            path_options["url_type"] = "default"
        else:
            if path_options["url_type"] not in self.VALID_URL_CONFIG:
                raise ValueError("Invalid URL Type")
        for key in ["id", "tag", "name"]:
            if key not in path_options["lakehouse"]:
                path_options["lakehouse"][key] = None
        return path_options

    def _cache_and_get_lakehouse_id(
        self, lakehouse_name: Optional[str], workspace_id: Optional[str] = None
    ):
        if lakehouse_name is None:
            return None
        if (lakehouse_name, workspace_id) not in self.session_lakehouses_map:
            self.session_lakehouses_map[(lakehouse_name, workspace_id)] = (
                self.platform_utils.get_lakehouse_id(
                    lakehouse_name=lakehouse_name, workspace_id=workspace_id
                )
            )
        return self.session_lakehouses_map[(lakehouse_name, workspace_id)]

    def path_exists(self, path: str) -> bool:
        """Check if a path exists."""
        return self.storage.exists(path)

    def to_url(
        self,
        path: Union[str, List[str]],
        external: bool = True,
        url_type: Optional[
            Literal[
                "default",
                "checkpoint",
                "checkpoints",
                "system",
                "source",
                "destination",
            ]
        ] = "default",
        lakehouse: Optional[Dict[str, Any]] = None,
        workspace: Optional[str] = None,
    ) -> str:
        # NOTE: Root Level = Workspace (Fabric) = Container@Storage_Account (Synapse)
        #       Sub Level  = Lakehouse (Fabric) = Logical Lakehouse / Lake DB (Synapse)
        if path is None or (path and path.startswith(self.storage.protocol)):
            return path
        lakehouse = lakehouse or {
            "tag": None,
            "id": None,  # NOTE: Tag serves as generalized version of name
            "name": None,
        }
        for key in ["id", "tag", "name"]:
            if key not in lakehouse:
                lakehouse[key] = None
        if lakehouse["tag"] is not None and lakehouse["tag"].strip() == "":
            lakehouse["tag"] = None
        if lakehouse["id"] is not None and lakehouse["id"].strip() == "":
            lakehouse["id"] = None
        if lakehouse["name"] is not None and lakehouse["name"].strip() == "":
            lakehouse["name"] = None

        self.configs["storage"]["url_config"] = (
            self.configs["storage"]["url_config"]
            if "url_config" in self.configs["storage"]
            else {}
        )
        default_url_config = self.configs["storage"]["url_config"]["default"]

        root_level = (
            workspace
            or self.configs["storage"]["url_config"].get(url_type, default_url_config)[
                "root_level"
            ]
        )
        sub_level = (
            self._cache_and_get_lakehouse_id(lakehouse.get("name"), root_level)
            or self.configs.get("lakehouses", {}).get(lakehouse["name"])
            or self.configs.get("lakehouses", {}).get(lakehouse["tag"])
            or lakehouse["id"]
        )
        sub_level = (
            sub_level
            or self.configs["storage"]["url_config"].get(url_type, default_url_config)[
                "sub_level"
            ]
        )
        if root_level is None:
            raise Exception(
                "Default Storage configurations not passed during OEAEngine Init"
            )
        relative_path = path
        return self.storage.to_url(
            root_level=root_level,
            sub_level=sub_level,
            relative_path=relative_path,
            external=external,
        )

    def listdir(self, path: str) -> List[str]:
        """List contents of a path."""
        return self.storage.list(path, False)

    def remove(self, path: str, recursive: bool = True) -> None:
        """Remove a path, optionally recursively."""
        return self.storage.delete(path, recursive)

    def delete_workspace_data(self, path: str) -> None:
        """Delete data in non-production workspaces only."""
        raise NotImplementedError("Method not supported")

    def get_folders(
        self, path: str, path_options: Optional[Dict[str, Any]] = None
    ) -> List[str]:
        """Return list of subfolder names for a given path."""
        """ Return the list of folders found in the given path. """
        path_options = self._validate_path_options(path_options=path_options)
        dirs = []
        try:
            items = self.storage.list(
                self.to_url(path=path, **path_options), metadata=True
            )
            for item in items:
                if item.isDir:
                    dirs.append(item.name)
        except Exception as e:
            logger.warning(
                "[OEA] Could not get list of folders in specified path: "
                + path
                + f"\nThis may be because the path does not exist. Error: {e}"
            )
        return dirs

    def get_latest_folder(
        self, path: str, path_options: Optional[Dict[str, Any]] = None
    ) -> str:
        """Get the latest (sorted) folder name at a path."""
        path_options = self._validate_path_options(path_options=path_options)
        folders = self.get_folders(path)
        if len(folders) > 0:
            return folders[-1]
        else:
            return None

    def get_latest_runtime(
        self, pattern: str, path: str, path_options: Optional[Dict[str, Any]] = None
    ) -> Any:
        """Get datetime of latest runtime matching pattern."""
        path_options = self._validate_path_options(path_options=path_options)
        dirs = self.get_folders(path)
        if len(dirs) == 0:
            return None

        latest_runtime = datetime.strptime(dirs[0], pattern)
        for i in range(len(dirs) - 1):
            curr_runtime = datetime.strptime(dirs[i + 1], pattern)
            if curr_runtime > latest_runtime:
                latest_runtime = curr_runtime
        return latest_runtime

    def get_folder_size(self, path: str, path_options: Optional[Dict[str, Any]] = None):
        path_options = self._validate_path_options(path_options=path_options)
        url = self.to_url(path=path, **path_options)
        result = 0
        try:
            items = self.storage.list(url, True)
            for item in items:
                result += item.size
        except Exception as e:
            logger.warning(
                "[OEA] Could not get list of folders in specified path: "
                + path
                + f"\nThis may be because the path does not exist. Error: {e}"
            )
        return result

    def has_children(
        self, path: str, path_options: Optional[Dict[str, Any]] = None
    ) -> bool:
        """Return True if the folder contains children."""
        try:
            path_options = self._validate_path_options(path_options=path_options)
            items = self.storage.list(
                self.to_url(path=path, **path_options), metadata=False
            )
            if len(items) > 0:
                return True
        except Exception:
            # If an exception is thrown the parent folder doesn't exist
            # return False
            logger.warning(
                "[OEA] Could not get list of folders in specified path: "
                + path
                + "\nThis may be because the path does not exist."
            )
        return False

    def has_batch_folder(
        self, path: str, path_options: Optional[Dict[str, Any]] = None
    ) -> bool:
        """Detect presence of batch folder under a path."""
        path_options = self._validate_path_options(path_options=path_options)
        for name in self.get_folders(self.to_url(path=path, **path_options)):
            if (
                name == "additive_batch_data"
                or name == "snapshot_batch_data"
                or name == "delta_batch_data"
            ):
                return True
        return False

    def get_batch_info(self, path: str, path_options: Optional[Dict[str, Any]] = None):
        path_options = self._validate_path_options(path_options=path_options)
        url = self.to_url(path=path, **path_options)
        folders = self.get_folders(
            path=path, path_options=path_options
        )  # expects to find one of: additivie_batch_data, snapshot_batch_data, delta_batch_data, delete_batch_data
        batches = []
        for folder in folders:
            batch_type = folder.split("_")[0]
            if (
                batch_type == "additive"
                or batch_type == "snapshot"
                or batch_type == "delta"
                or batch_type == "delete"
            ):
                # TODO: 2025-06-30: Marked for potential deprecation
                # latest_rundate = self.get_latest_folder(f'{url}/{folder}')
                # data_files = [self.listdir(f'{url}/{folder}/{latest_rundate}')[1]]
                # file_extension = data_files[0].split('.')[1]
                batches.append((batch_type, None))

        # if delete is one of the batches, reorganize the folders so it is the last batch
        # This is done because on the initial load at least one batch has to be present before
        # Deletion will work properly
        if len(batches) > 1:
            delete_index = -1
            for i in range(len(batches)):
                if batches[i][0] == "delete":
                    delete_index = i
            if delete_index > -1:
                batches = [
                    *batches[0:delete_index],
                    *batches[delete_index + 1 : len(batches) + 1],
                    batches[delete_index],
                ]
        return batches

    def read_metadata(self, path: str) -> Dict[str, Any]:
        """Read metadata from storage or URL."""
        raise NotImplementedError("Method not supported")

    def parse_path(
        self, path: str, path_options: Optional[Dict[str, Any]] = None
    ) -> Dict[str, Any]:
        """Parses a path that looks like one of the following:
            ms_insights/v0.1
            ms_insights/v0.1/students

            stage1/Transactional/ms_insights/v0.1
            stage1/Transactional/ms_insights/v0.1/students
        (the path must either be the path to a specific entity, or the path to the parent folder containing entities)
        and returns a dictionary like one of the following:
            {'stage': 'stage1', 'stage_num': '1', 'category': 'Transactional', 'source_system': 'contoso_sis', 'entity': None, 'entity_list': ['studentattendance'], 'entity_path': None, 'entity_parent_path': 'stage1/Transactional/contoso_sis/v0.1'}
            {'stage': 'stage1', 'stage_num': '1', 'category': 'Transactional', 'source_system': 'contoso_sis', 'entity': 'studentattendance', 'entity_list': None, 'entity_path': 'stage1/Transactional/contoso_sis/v0.1/studentattendance', 'entity_parent_path': 'stage1/Transactional/contoso_sis/v0.1'}

        This method assumes the standard OEA data lake, in which paths have this structure: /////
        """
        raise NotImplementedError("Method not supported")

    def remove_partition_from_path(self, path: str, columns: List[str] = []):
        for column in columns:
            path = re.sub(rf"{column}=.*?/", "", path)
        return path

    def fix_column_name(self, name: str) -> str:
        """Sanitize a column name for Parquet compatibility."""
        return re.sub("[ ,;{}()\n\t=]+", "_", name)

    # ──────────── Data Operations ────────────
    def load(
        self,
        source: Union[str, List[str]],
        source_options: Optional[Dict[str, Any]] = None,
        *args,
        **kwargs,
    ) -> Any:
        """Load data from storage via compute engine."""
        source_options = self._validate_path_options(path_options=source_options)
        source = self.to_url(source, **source_options)
        return self.compute.load(source, *args, **kwargs)

    def unload(
        self,
        dataframe: Any,
        destination: Union[str, List[str]],
        destination_options: Optional[Dict[str, Any]] = None,
        *args,
        **kwargs,
    ) -> None:
        """Write data to storage via compute engine."""
        destination_options = self._validate_path_options(
            path_options=destination_options
        )
        destination = self.to_url(destination, **destination_options)
        return self.compute.unload(dataframe, destination, *args, **kwargs)

    read = load
    write = unload

    def display(self, path, path_options, *args, **kwargs) -> Any:
        """Display data for interactive sessions."""
        path_options = self._validate_path_options(path_options=path_options)
        path = self.to_url(path, **path_options)
        return self.compute.display(path, *args, **kwargs)

    def query(
        self, source, source_options: Optional[Dict[str, Any]] = None, *args, **kwargs
    ) -> Any:
        """Run a query against the compute engine."""
        source_options = self._validate_path_options(path_options=source_options)
        source = self.to_url(source, **source_options)
        return self.compute.query(source, *args, **kwargs)

    def get_incremental_changes(
        self,
        source: Union[str, List[str]],
        destination: str,
        source_options: Optional[Dict[str, Any]] = None,
        destination_options: Optional[Dict[str, Any]] = None,
        *args,
        **kwargs,
    ) -> Any:
        """Fetch incremental changes between source and destination."""
        source_options = self._validate_path_options(path_options=source_options)
        destination_options = self._validate_path_options(
            path_options=destination_options
        )
        source = self.to_url(source, **source_options)
        destination = self.to_url(destination, **destination_options)
        return self.compute.get_incremental_changes(
            source, destination, *args, **kwargs
        )

    # ──────────── Dataframe & Schema Utilities ────────────
    def to_dataframe_schema(self, schema_definition: Any) -> Any:
        """Convert OEA schema definition to Spark schema."""
        raise NotImplementedError("Method not supported")

    def pseudonymize(self, dataframe: Any, metadata: List[Any]) -> Tuple[Any, Any]:
        """Pseudonymize dataframe and produce lookup table."""
        raise NotImplementedError("Method not supported")

    def get_datetime(self, pattern: str) -> str:
        """Generate a datetime string for audit/logging."""
        raise NotImplementedError("Method not supported")

    # ──────────── Transformation Utilities ────────────
    def add_missing_columns(self, *args, **kwargs) -> Any:
        """Ensure all schema fields exist in dataframe, filling nulls for missing columns."""
        return self.compute.add_missing_columns(*args, **kwargs)

    def enrich_with_metadata(
        self, dataframe: Any, metadata: Dict[str, Any], overwrite: bool = False
    ) -> Any:
        """Add constant metadata columns to dataframe, optionally overwriting existing."""
        raise NotImplementedError("Method not supported")

    def generate_record_hash(self, *args, **kwargs) -> Any:
        """Generate an arbitrary hash column based on all but excluded fields."""
        return self.compute.generate_record_hash(*args, **kwargs)

    def generate_surrogate_key(
        self, *args, **kwargs
    ) -> Tuple[Any, Union[str, List[str], None]]:
        """Optionally generate surrogate key column(s) based on primary key(s)."""
        return self.compute.generate_surrogate_key(*args, **kwargs)

    def generate_composite_key(self, *args, **kwargs) -> Any:
        """Concatenate multiple columns into a single composite Key."""
        return self.compute.generate_composite_key(*args, **kwargs)

    def drop_duplicates(
        self,
        dataframe: Any,
        keys: Union[str, List[str]],
        drop_method: str,
        **params: Any,
    ) -> Any:
        """Drop duplicates by specified key(s), optionally within partitions."""
        return self.compute.drop_duplicates(
            dataframe=dataframe, keys=keys, drop_method=drop_method, **params
        )

    def rename_ingestion_metadata(
        self,
        dataframe: Any,
        destination_table: str,
        default_values: Dict[str, Any],
        partition_keys: List[str],
    ) -> Any:
        """Rename or inject ingestion metadata columns based on destination context."""
        raise NotImplementedError("Method not supported")

    # ──────────── Write Patterns: upsert, overwrite, append, delete ────────────
    @capture_log
    def upsert(
        self,
        dataframe: Any,
        destination: Union[str, List[str]],
        destination_options: Optional[Dict[str, Any]] = None,
        save_as_table: bool = False,
        *args,
        **kwargs,
    ) -> Optional[Dict[Any, Any]]:
        """Upsert DataFrame into destination."""
        destination_options = self._validate_path_options(
            path_options=destination_options
        )
        if not save_as_table:
            destination = self.to_url(destination, **destination_options)
        return self.compute.upsert(
            dataframe, destination, save_as_table, *args, **kwargs
        )

    @capture_log
    def delete_then_insert(
        self,
        dataframe: Any,
        keys: List[str],
        destination: Union[str, List[str]],
        destination_options: Optional[Dict[str, Any]] = None,
        partitioned: bool = True,
        partition_keys: List[str] = [],
        save_as_table: bool = False,
        *args,
        **kwargs,
    ) -> Optional[Dict[Any, Any]]:
        """Upsert DataFrame into destination."""
        dataframe_deletes = self.drop_duplicates(
            dataframe=dataframe, keys=keys, drop_method="default"
        )
        destination_options = self._validate_path_options(
            path_options=destination_options
        )
        if not save_as_table:
            destination = self.to_url(destination, **destination_options)
        # NOTE: Only merges deletes (no upsert)
        self.upsert(
            dataframe=dataframe_deletes,
            destination=destination,
            save_as_table=save_as_table,
            keys=keys,
            format="delta",
            partitioned=partitioned,
            partition_keys=partition_keys,
            prune_expr=None,
            enable_surrogate_key=False,
            compare_hash=False,
            drop_duplicates=False,
            compare_fields=None,
            update_fields="*",
            insert_fields="*",
            ignore_fields=None,
            merge_deletes=True,
            options={},
        )
        try:
            self.append(
                dataframe=dataframe,
                destination=destination,
                save_as_table=save_as_table,
                format="delta",
                partitioned=partitioned,
                partition_keys=partition_keys,
                options={"mergeSchema": "true"},
            )
        except Exception as error:
            raise (error)

    @capture_log
    def overwrite(
        self,
        dataframe: Any,
        destination: Union[str, List[str]],
        destination_options: Optional[Dict[str, Any]] = None,
        save_as_table: bool = False,
        *args,
        **kwargs,
    ) -> Optional[Dict[Any, Any]]:
        """Overwrite destination with DataFrame."""
        destination_options = self._validate_path_options(
            path_options=destination_options
        )
        if not save_as_table:
            destination = self.to_url(destination, **destination_options)
        return self.compute.overwrite(
            dataframe, destination, save_as_table, *args, **kwargs
        )

    @capture_log
    def append(
        self,
        dataframe: Any,
        destination: Union[str, List[str]],
        destination_options: Optional[Dict[str, Any]] = None,
        save_as_table: bool = False,
        *args,
        **kwargs,
    ) -> Optional[Dict[Any, Any]]:
        """Append DataFrame to destination."""
        destination_options = self._validate_path_options(
            path_options=destination_options
        )
        if not save_as_table:
            destination = self.to_url(destination, **destination_options)
        return self.compute.append(
            dataframe, destination, save_as_table, *args, **kwargs
        )

    @capture_log
    def delete(
        self,
        destination: Union[str, List[str]],
        destination_options: Optional[Dict[str, Any]] = None,
        *args,
        **kwargs,
    ) -> Optional[Dict[Any, Any]]:
        """Delete records matching expression from destination."""
        destination_options = self._validate_path_options(
            path_options=destination_options
        )
        destination = self.to_url(destination, **destination_options)
        return self.compute.delete(destination, *args, **kwargs)

    # ──────────── Streaming & Batch Transfer ────────────
    @capture_log
    def checkpointed_transfer(
        self,
        source: Union[str, List[str]],
        destination: Union[str, List[str]],
        checkpoint_location: str,
        source_options: Optional[Dict[str, Any]] = None,
        destination_options: Optional[Dict[str, Any]] = None,
        checkpoint_location_options: Optional[Dict[str, Any]] = None,
        *args,
        **kwargs,
    ) -> Dict[Any, Any]:
        """Run incremental streaming with checkpoint support."""
        source_options = self._validate_path_options(path_options=source_options)
        destination_options = self._validate_path_options(
            path_options=destination_options
        )
        checkpoint_location_options = self._validate_path_options(
            path_options=checkpoint_location_options
        )

        source = self.to_url(source, **source_options)
        destination = self.to_url(destination, **destination_options)
        checkpoint_location = self.to_url(
            checkpoint_location, **checkpoint_location_options
        )
        return self.compute.checkpointed_transfer(
            source, destination, checkpoint_location, *args, **kwargs
        )

    process = checkpointed_transfer

    # ──────────── Catalog Management ────────────
    def register_external_table(
        self,
        identifier: str,
        location: str,
        location_options: Optional[Dict[str, Any]] = None,
        *args,
        **kwargs,
    ) -> None:
        """Register a new table in the catalog."""
        location_options = self._validate_path_options(path_options=location_options)
        location = self.to_url(location, **location_options)
        return self.catalog.register_external_table(
            identifier, location, *args, **kwargs
        )

    def drop_table(self, *args, **kwargs) -> None:
        """Remove a table from the catalog."""
        return self.catalog.drop_table(*args, **kwargs)

    def drop_database(self, *args, **kwargs) -> None:
        """Remove a database from the catalog."""
        return self.catalog.drop_database(*args, **kwargs)

    # ──────────── Delegated Operations ────────────
    def land(self, client: Any, **params: Any) -> Any:
        raise NotImplementedError("Method not supported")

    @capture_log
    def ingest(
        self,
        source: Union[str, List[str]],
        destination: Union[str, List[str]],
        checkpoint_location: str,
        source_format: str,
        destination_format: str,
        register_external_table: bool,
        external_table_identifier: str,
        overwrite_external_table: bool = False,
        save_as_table: bool = False,
        schema: Optional[Any] = None,
        force_string_schema: bool = False,
        source_options: Optional[Dict[str, Any]] = None,
        destination_options: Optional[Dict[str, Any]] = None,
        checkpoint_location_options: Optional[Dict[str, Any]] = None,
        read_options: Optional[Dict[str, Any]] = None,
        write_options: Optional[Dict[str, Any]] = None,
        scd_type: int = 2,
        delete_mode: str = "hard",
        primary_key: Optional[List[str]] = None,
        partition_keys: Union[str, List[str]] = [],
        data_column: Optional[str] = None,
        hash_fields: Optional[Union[str, List[str], Dict[str, Any]]] = [],
        transform_exprs: Optional[List[Dict[str, str]]] = None,
        synthetic_key_components: Optional[Union[List[str], Dict[str, Any]]] = None,
        metadata_map: Dict[str, Any] = {},
        path_field_map: Union[Dict[str, str], List[Dict[str, str]]] = {},
        column_rename_map: Dict[str, Any] = {},
        delete_identifiers: Optional[Dict[str, Any]] = None,
        overwrite: bool = False,
        repartition: Optional[int] = None,
        parse_schema_dict: bool = False,
        select_columns: Optional[List[str]] = None,
        debug: bool = False,
        ordering_column: str = "rundate",
        enforce_directory_watermark: bool = True,
        upsert_extra_args: Optional[Dict[str, Any]] = None,
        overwrite_extra_args: Optional[Dict[str, Any]] = None,
        *args,
        **kwargs,
    ) -> Any:
        source_options = self._validate_path_options(source_options)
        batches = self.get_batch_info(source, source_options)
        synthetic_key_components = synthetic_key_components or []
        upsert_extra_args = upsert_extra_args or {}
        if isinstance(hash_fields, dict):
            hash_fields = list(hash_fields.keys())
        if isinstance(synthetic_key_components, dict):
            synthetic_key_components = list(synthetic_key_components.keys())
        for batch in batches:
            streaming_dataframe = None
            batch_type = batch[0]
            # source_format = batch[1] # TODO: TO ASSESS
            source_url = self.to_url(
                path=f"{source}/{batch_type}_batch_data", **source_options
            )
            batch_length = len(
                self.get_folders(path=source_url)
            )  # Previously used the logic of get_folder_size
            if batch_length > 0 or not enforce_directory_watermark:
                if enforce_directory_watermark:
                    if batch_type == "snapshot" or batch_type == "additive":
                        source_url = (
                            f"{source_url}/{self.get_latest_folder(source_url)}"
                        )

                if batch_type == "snapshot":

                    def batch_func(df, batch_id):
                        df = self.compute.add_metadata(
                            dataframe=df, metadata_map={"_META_RECORD_ACTIVE": True}
                        )
                        self.overwrite(
                            dataframe=df,
                            destination=destination,
                            destination_options=destination_options,
                            format=destination_format,
                            partitioned=True,
                            partition_keys=partition_keys,
                            save_as_table=save_as_table,
                            prune_expr=overwrite_extra_args.get("prune_expr"),
                            options=write_options,
                        )

                elif batch_type == "additive":

                    def batch_func(df, batch_id):
                        df = self.compute.add_metadata(
                            dataframe=df, metadata_map={"_META_RECORD_ACTIVE": True}
                        )
                        self.append(
                            dataframe=df,
                            destination=destination,
                            destination_options=destination_options,
                            format=destination_format,
                            partitioned=True,
                            partition_keys=partition_keys,
                            save_as_table=save_as_table,
                            options=write_options,
                        )

                elif batch_type == "delta" and scd_type == 1:

                    def batch_func(df, batch_id):
                        # FIXME: 2025-12-12: UnboundLocalError: cannot access local variable \\\'schema\\\' where it is not associated with a value\\n\\n\
                        # if schema:
                        #     if isinstance(schema, dict):
                        #         schema = self.compute.build_schema(schema_dict=schema)
                        #     df = self.compute._add_null_columns(dataframe=df,
                        #                                         schema=schema)
                        if (
                            isinstance(synthetic_key_components, list)
                            and len(synthetic_key_components) > 0
                        ):
                            df = self.compute.generate_record_hash(
                                dataframe=df,
                                algorithm="sha2",
                                target_field="_SYNTHETIC_UNIQUE_KEY",
                                fields=synthetic_key_components,
                            )

                        if self.compute.has_column(
                            dataframe=df, column=ordering_column
                        ):
                            df = self.drop_duplicates(
                                dataframe=df,
                                keys=primary_key,
                                drop_method="latest",
                                ordering_column=ordering_column,
                            )
                        else:
                            logger.info(
                                f"Watermark column {ordering_column} not found for {source}"
                            )
                        df = self.compute.add_metadata(
                            dataframe=df, metadata_map={"_META_RECORD_ACTIVE": True}
                        )
                        if overwrite:
                            self.overwrite(
                                dataframe=df,
                                destination=destination,
                                destination_options=destination_options,
                                format=destination_format,
                                partitioned=True,
                                partition_keys=partition_keys,
                                save_as_table=save_as_table,
                                options=write_options,
                            )
                        else:
                            self.upsert(
                                dataframe=df,
                                destination=destination,
                                destination_options=destination_options,
                                keys=primary_key,
                                format=destination_format,
                                partitioned=True,
                                partition_keys=partition_keys,
                                prune_expr=upsert_extra_args.get("prune_expr"),
                                enable_surrogate_key=upsert_extra_args.get(
                                    "enable_surrogate_key", False
                                ),
                                surrogate_key=upsert_extra_args.get(
                                    "surrogate_key", "_META_BRONZE_SURROGATE_KEY"
                                ),
                                compare_hash=upsert_extra_args.get(
                                    "compare_hash", False
                                ),
                                compare_fields=upsert_extra_args.get("compare_fields"),
                                update_fields=upsert_extra_args.get("update_fields"),
                                insert_fields=upsert_extra_args.get("insert_fields"),
                                drop_duplicates=False,
                                save_as_table=save_as_table,
                                options=write_options,
                            )
                elif batch_type == "delta" and scd_type == 2:

                    def batch_func(df, batch_id):
                        df = self.compute.add_metadata(
                            dataframe=df, metadata_map={"_META_RECORD_ACTIVE": True}
                        )
                        if overwrite:
                            self.overwrite(
                                dataframe=df,
                                destination=destination,
                                destination_options=destination_options,
                                format=destination_format,
                                partitioned=True,
                                partition_keys=partition_keys,
                                save_as_table=save_as_table,
                                options=write_options,
                            )
                        else:
                            self.append(
                                dataframe=df,
                                destination=destination,
                                destination_options=destination_options,
                                format=destination_format,
                                partitioned=True,
                                partition_keys=partition_keys,
                                save_as_table=save_as_table,
                                options=write_options,
                            )
                elif batch_type == "delete" and delete_mode == "soft":
                    # FIXME: 2025-07-02: Ed-Fi Specific Stop-Gap (Steps 1-5)
                    # STEP 1: Create Read Stream
                    streaming_dataframe = self.compute.read_stream(
                        source=source_url,
                        format=source_format,
                        schema=None,  # TODO: 2025-11-14: Under Review
                        force_string_schema=force_string_schema,
                        options=read_options,
                    )
                    ## STEP 2: Rename Columns
                    for original_column, renamed_column in column_rename_map.items():
                        streaming_dataframe = self.compute.rename_column(
                            dataframe=streaming_dataframe,
                            original_column=original_column,
                            renamed_column=renamed_column,
                        )
                    ## STEP 3: AUGMENT SCHEMA (with renamed columns)
                    if schema and delete_identifiers:
                        for column, dtype in delete_identifiers.items():
                            schema = self.compute.augment_schema(
                                schema=schema, column=column, dtype=dtype, nullable=True
                            )
                    ## STEP 4: APPLY AUGMENTED SCHEMA
                    if schema:
                        streaming_dataframe = self.compute._add_null_columns(
                            dataframe=streaming_dataframe, schema=schema
                        )

                    def batch_func(df, batch_id):
                        df = self.compute.add_metadata(
                            dataframe=df, metadata_map={"_META_RECORD_ACTIVE": False}
                        )

                        if delete_identifiers:
                            if isinstance(primary_key, str) or (
                                isinstance(primary_key, list) and len(primary_key) == 1
                            ):
                                pass
                            else:
                                raise NotImplementedError(
                                    "delete_identifiers Not Supported for List Primary Keys"
                                )
                            df = self.compute.coalesce_column(
                                dataframe=df,
                                target_column="_TEMP_OEA_DELETION_COLUMN",
                                source_columns=list(delete_identifiers.keys()),
                            )
                            for column in delete_identifiers.keys():
                                df = self.compute.drop_column(
                                    dataframe=df, column=column
                                )
                            ## STEP 5: COALESCED COLUMNS TO PK
                            df = self.compute.rename_column(
                                dataframe=df,
                                original_column="_TEMP_OEA_DELETION_COLUMN",
                                renamed_column=primary_key
                                if isinstance(primary_key, str)
                                else primary_key[0],
                            )
                            df = self.compute.drop_column(
                                dataframe=df, column="_TEMP_OEA_DELETION_COLUMN"
                            )
                        self.append(
                            dataframe=df,
                            destination=destination,
                            destination_options=destination_options,
                            format=destination_format,
                            partitioned=True,
                            partition_keys=partition_keys,
                            save_as_table=save_as_table,
                            options=write_options,
                        )
                elif batch_type == "delete" and delete_mode == "hard":
                    raise NotImplementedError(
                        "Hard Deletes Not Supported During Spark Structured Streaming"
                    )
                else:
                    raise ValueError(
                        "No valid batch folder was found at that path (expected to find a single folder with one of the following names: snapshot_batch_data, additive_batch_data, or delta_batch_data). Are you sure you have the right path?"
                    )

                transfer_results = self.checkpointed_transfer(
                    source=source_url,
                    destination=destination,
                    checkpoint_location=checkpoint_location,
                    source_options=source_options,
                    destination_options=destination_options,
                    checkpoint_location_options=checkpoint_location_options,
                    source_format=source_format,
                    destination_format=destination_format,
                    read_options=read_options,
                    write_options=write_options,
                    partition_keys=partition_keys,
                    synthetic_key_components=synthetic_key_components,
                    data_column=data_column,
                    hash_fields=hash_fields,
                    transform_exprs=transform_exprs,
                    metadata_map=metadata_map,
                    path_field_map=path_field_map,
                    schema=schema
                    if batch_type != "delete"
                    else None,  # TODO: 2025-11-14: Under Review
                    force_string_schema=force_string_schema
                    if batch_type != "delete"
                    else False,  # TODO: 2025-11-14: Under Review
                    streaming_dataframe=None
                    if batch_type != "delete"
                    else streaming_dataframe,  # TODO: 2025-11-14: Under Review,
                    repartition=repartition,
                    debug=debug,
                    foreach_batch_function=batch_func,
                    parse_schema_dict=parse_schema_dict,
                    select_columns=select_columns,
                )
            else:
                logger.info(f"No batches found for {source_url}")

        if register_external_table:
            if destination_format != "delta":
                raise NotImplementedError(
                    "Only Delta Format Supported For External Tables"
                )
            if self.compute.check_table_exists_at_path(
                path=destination, format=destination_format
            ):
                self.register_external_table(
                    identifier=external_table_identifier,
                    location=destination,
                    location_options=destination_options,
                    overwrite=overwrite_external_table,
                )
        return {}  # Stub

    def ingest_v1(self, *args, **kwargs):
        return self.ingest(*args, **kwargs)

    def ingest_legacy(self, *args, **kwargs):
        return self.ingest(*args, **kwargs)

    @capture_log
    def ingest_v2(
        self,
        source: Union[str, Dict[str, str]],
        destination: Union[str, List[str]],
        checkpoint_location: str,
        source_format: str,
        destination_format: str,
        register_external_table: bool,
        external_table_identifier: str,
        overwrite_external_table: bool = False,
        save_as_table: bool = False,
        schema: Optional[Any] = None,
        force_string_schema: bool = False,
        source_options: Optional[Dict[str, Any]] = None,
        destination_options: Optional[Dict[str, Any]] = None,
        checkpoint_location_options: Optional[Dict[str, Any]] = None,
        read_options: Optional[Dict[str, Any]] = None,
        write_options: Optional[Dict[str, Any]] = None,
        scd_type: int = 2,
        delete_mode: str = "hard",
        primary_key: Optional[List[str]] = None,
        partition_keys: Union[str, List[str]] = [],
        data_column: Optional[str] = None,
        hash_fields: Optional[Union[str, List[str], Dict[str, Any]]] = [],
        transform_exprs: Optional[List[Dict[str, str]]] = None,
        synthetic_key_components: Optional[Union[List[str], Dict[str, Any]]] = None,
        metadata_map: Dict[str, Any] = {},
        path_field_map: Union[Dict[str, str], List[Dict[str, str]]] = {},
        column_rename_map: Dict[str, Any] = {},
        delete_identifiers: Optional[Dict[str, Any]] = None,
        overwrite: bool = False,
        repartition: Optional[int] = None,
        parse_schema_dict: bool = False,
        select_columns: Optional[List[str]] = None,
        debug: bool = False,
        ordering_column: str = "rundate",
        enforce_directory_watermark: bool = True,
        upsert_extra_args: Optional[Dict[str, Any]] = None,
        overwrite_extra_args: Optional[Dict[str, Any]] = None,
        *args,
        **kwargs,
    ) -> Any:
        upsert_extra_args = upsert_extra_args or {}
        source_options = self._validate_path_options(source_options)
        source_dict = {}
        if not isinstance(source, dict):
            source_dict = {"delta": source}
        else:
            source_dict = source
            source_dict_keys = {k.lower() for k in source_dict.keys()}

            if not {"delta", "delete"}.intersection(source_dict_keys):
                raise ValueError(f"Invalid source passed: {source_dict}")
        for batch_type, source in source_dict.items():
            source = source[:-1] if source.endswith("/") else source
            source = self.to_url(source, **source_options)
            if "*" not in source and not self.storage.exists(source):
                logger.info(f"Path not found: {source}")
                continue
            if batch_type.lower() == "delta" and scd_type == 1:

                def batch_func(df, batch_id):
                    if (
                        isinstance(synthetic_key_components, list)
                        and len(synthetic_key_components) > 0
                    ):
                        df = self.compute.generate_record_hash(
                            dataframe=df,
                            algorithm="sha2",
                            target_field="_SYNTHETIC_UNIQUE_KEY",
                            fields=synthetic_key_components,
                        )
                    if self.compute.has_column(dataframe=df, column=ordering_column):
                        df = self.drop_duplicates(
                            dataframe=df,
                            keys=primary_key,
                            drop_method="latest",
                            ordering_column=ordering_column,
                        )
                    else:
                        logger.info(
                            f"Watermark column {ordering_column} not found for {source}"
                        )
                    df = self.compute.add_metadata(
                        dataframe=df, metadata_map={"_META_RECORD_ACTIVE": True}
                    )
                    if overwrite:
                        self.overwrite(
                            dataframe=df,
                            destination=destination,
                            destination_options=destination_options,
                            format=destination_format,
                            partitioned=True,
                            partition_keys=partition_keys,
                            save_as_table=save_as_table,
                            prune_expr=overwrite_extra_args.get("prune_expr"),
                            options=write_options,
                        )
                    self.upsert(
                        dataframe=df,
                        destination=destination,
                        destination_options=destination_options,
                        keys=primary_key,
                        format=destination_format,
                        partitioned=True,
                        partition_keys=partition_keys,
                        prune_expr=upsert_extra_args.get("prune_expr"),
                        enable_surrogate_key=upsert_extra_args.get(
                            "enable_surrogate_key", False
                        ),
                        surrogate_key=upsert_extra_args.get(
                            "surrogate_key", "_META_BRONZE_SURROGATE_KEY"
                        ),
                        compare_hash=upsert_extra_args.get("compare_hash", False),
                        compare_fields=upsert_extra_args.get("compare_fields"),
                        update_fields=upsert_extra_args.get("update_fields"),
                        insert_fields=upsert_extra_args.get("insert_fields"),
                        drop_duplicates=False,
                        save_as_table=save_as_table,
                        options=write_options,
                    )
            elif batch_type.lower() == "delta" and scd_type == 2:

                def batch_func(df, batch_id):
                    df = self.compute.add_metadata(
                        dataframe=df, metadata_map={"_META_RECORD_ACTIVE": True}
                    )
                    if overwrite:
                        self.overwrite(
                            dataframe=df,
                            destination=destination,
                            destination_options=destination_options,
                            format=destination_format,
                            partitioned=True,
                            partition_keys=partition_keys,
                            save_as_table=save_as_table,
                            options=write_options,
                        )
                    self.append(
                        dataframe=df,
                        destination=destination,
                        destination_options=destination_options,
                        format=destination_format,
                        partitioned=True,
                        partition_keys=partition_keys,
                        save_as_table=save_as_table,
                        options=write_options,
                    )
            elif batch_type.lower() == "delete" and delete_mode == "soft":
                # FIXME: 2026-03-06: Stop-Gap
                try:
                    self.load(source=source, format=source_format, options=read_options)
                except Exception as error:
                    logger.error(
                        f"Issue while reading a 'delete' batch at {source}: {error}"
                    )
                    continue
                # FIXME: 2025-07-02: Ed-Fi Specific Stop-Gap (Steps 1-5)
                # STEP 1: Create Read Stream
                streaming_dataframe = self.compute.read_stream(
                    source=source,
                    format=source_format,
                    schema=None,  # TODO: 2025-11-14: Under Review
                    force_string_schema=force_string_schema,
                    options=read_options,
                )
                ## STEP 2: Rename Columns
                for original_column, renamed_column in column_rename_map.items():
                    streaming_dataframe = self.compute.rename_column(
                        dataframe=streaming_dataframe,
                        original_column=original_column,
                        renamed_column=renamed_column,
                    )
                ## STEP 3: AUGMENT SCHEMA (with renamed columns)
                if schema and delete_identifiers:
                    for column, dtype in delete_identifiers.items():
                        schema = self.compute.augment_schema(
                            schema=schema, column=column, dtype=dtype, nullable=True
                        )
                ## STEP 4: APPLY AUGMENTED SCHEMA
                if schema:
                    streaming_dataframe = self.compute._add_null_columns(
                        dataframe=streaming_dataframe, schema=schema
                    )

                def batch_func(df, batch_id):
                    df = self.compute.add_metadata(
                        dataframe=df, metadata_map={"_META_RECORD_ACTIVE": False}
                    )

                    if delete_identifiers:
                        if isinstance(primary_key, str) or (
                            isinstance(primary_key, list) and len(primary_key) == 1
                        ):
                            pass
                        else:
                            raise NotImplementedError(
                                "delete_identifiers Not Supported for List Primary Keys"
                            )
                        df = self.compute.coalesce_column(
                            dataframe=df,
                            target_column="_TEMP_OEA_DELETION_COLUMN",
                            source_columns=list(delete_identifiers.keys()),
                        )
                        for column in delete_identifiers.keys():
                            df = self.compute.drop_column(dataframe=df, column=column)
                        ## STEP 5: COALESCED COLUMNS TO PK
                        df = self.compute.rename_column(
                            dataframe=df,
                            original_column="_TEMP_OEA_DELETION_COLUMN",
                            renamed_column=primary_key
                            if isinstance(primary_key, str)
                            else primary_key[0],
                        )
                        df = self.compute.drop_column(
                            dataframe=df, column="_TEMP_OEA_DELETION_COLUMN"
                        )
                    self.append(
                        dataframe=df,
                        destination=destination,
                        destination_options=destination_options,
                        format=destination_format,
                        partitioned=True,
                        partition_keys=partition_keys,
                        save_as_table=save_as_table,
                        options=write_options,
                    )
            elif batch_type.lower() == "delete" and delete_mode == "hard":
                raise NotImplementedError(
                    "Hard Deletes Not Supported During Spark Structured Streaming"
                )
            else:
                raise ValueError(
                    "No valid batch folder was found at that path (expected to find a single folder with one of the following names: snapshot_batch_data, additive_batch_data, or delta_batch_data). Are you sure you have the right path?"
                )
            try:
                self.checkpointed_transfer(
                    source=source,
                    destination=destination,
                    checkpoint_location=checkpoint_location,
                    source_options=source_options,
                    destination_options=destination_options,
                    checkpoint_location_options=checkpoint_location_options,
                    source_format=source_format,
                    destination_format=destination_format,
                    read_options=read_options,
                    write_options=write_options,
                    synthetic_key_components=synthetic_key_components,
                    partition_keys=partition_keys,
                    data_column=data_column,
                    hash_fields=hash_fields,
                    transform_exprs=transform_exprs,
                    metadata_map=metadata_map,
                    path_field_map=path_field_map,
                    schema=schema,
                    force_string_schema=force_string_schema,
                    foreach_batch_function=batch_func,
                    parse_schema_dict=parse_schema_dict,
                    select_columns=select_columns,
                    repartition=repartition,
                    debug=debug,
                )
            except Exception as error:
                logger.error(error)

        if register_external_table:
            if destination_format != "delta":
                raise NotImplementedError(
                    "Only Delta Format Supported For External Tables"
                )
            if self.compute.check_table_exists_at_path(
                path=destination, format=destination_format
            ):
                self.register_external_table(
                    identifier=external_table_identifier,
                    location=destination,
                    location_options=destination_options,
                    overwrite=overwrite_external_table,
                )
        return {}

    def refine(self, client: Any, **params: Any) -> Any:
        raise NotImplementedError("Method not supported")
