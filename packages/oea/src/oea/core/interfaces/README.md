# Core Interfaces & Abstract Contracts

This package defines the **core abstract interfaces** for the OEA framework.

## Purpose

The `interfaces` layer establishes the **formal contracts** that govern how
all major subsystems interact. These abstractions define *what* the system
does, not *how* it is implemented.

Concrete implementations (Azure, Fabric, Synapse, Spark, etc.) must conform
to these interfaces.

This layer is intentionally:
- Platform-agnostic
- Cloud-neutral
- Free of implementation details

---

## Design Principles

- **Abstractions over implementations**
- **Explicit dependency injection**
- **No platform-specific logic**
- **Stable contracts, evolving implementations**

All concrete modules must depend *inward* on this package.

---

## Module Overview

### `oea_core.py`
**Framework Composition Contract**

Defines the abstract base for the **OEA Core Engine**, which acts as the
composition root for the framework.

**Responsibilities:**
- Orchestrate initialization of all subsystems
- Enforce initialization order
- Own global configuration and workspace context

Implemented by:
- `OEACoreEngine`

---

### `compute.py`
**Compute Engine Contract**

Defines the abstract interface for execution engines responsible for
table-format I/O and compute operations.

**Responsibilities:**
- Unified read/write operations
- Table-format–agnostic mutations (append, overwrite, upsert, delete)
- Access to underlying execution session

Implemented by:
- Spark-based engines
- Future engines (DuckDB, Dask, etc.)

---

### `storage.py`
**Cloud Storage & Filesystem Contract**

Defines the abstract interface for cloud-agnostic storage and filesystem
operations.

**Responsibilities:**
- Secure storage access via injected secrets manager
- Protocol-based path handling
- Generic filesystem operations (`fs_*`)

Implemented by:
- ADLS Gen2
- OneLake
- Other cloud storage systems

---

### `catalog.py`
**Data Catalog Contract**

Defines the abstract interface for logical metadata and namespace management.

**Responsibilities:**
- Resolve fully qualified identifiers (`catalog.schema.table`)
- Abstract metadata providers (Glue, Unity, OneLake, Hive)
- Act as the logical bridge between storage and compute

Implemented by:
- Fabric catalogs
- Synapse catalogs
- Other metadata services

---

### `secret.py`
**Secrets Management Contract**

Defines the abstract interface for cloud-agnostic secrets management.

**Responsibilities:**
- Secure retrieval of secrets
- Isolation of credential handling
- Optional platform-native integration

Implemented by:
- Azure Key Vault
- Other cloud vaults

---

### `utilities.py`
**Platform Utilities Contract**

Defines optional platform-specific hooks and helpers.

**Responsibilities:**
- Client creation helpers
- Logging abstraction
- Notebook execution
- Filesystem helpers

Implemented by:
- Fabric utilities
- Synapse utilities
- Other platform adapters

---

### `client.py`
**External Client Contract**

Defines interfaces for external or service-level clients used by the framework
(e.g. REST clients, API adapters).

**Responsibilities:**
- Encapsulate external service interactions
- Provide consistent client behavior across platforms

---

## Dependency Rules

The following rules are strictly enforced:

- Concrete implementations **must depend on interfaces**
- Interfaces **must not depend on implementations**
- No platform logic is allowed in this package
- No secrets or credentials are resolved here

interfaces ←── implementations ←── orchestration

---

## Summary

The `interfaces` package is the **architectural backbone** of the OEA framework.
It provides stable, well-defined contracts that allow the system to scale across
clouds, engines, and platforms without introducing tight coupling.
