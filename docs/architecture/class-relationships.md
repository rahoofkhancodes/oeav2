# Class Relationships & Core Abstractions

## Purpose

This document describes the **high-level responsibilities, interaction patterns, and dependency relationships** between the core abstract classes in the OEA framework. These abstractions collectively define a **cloud-agnostic, pluggable data platform runtime** capable of supporting multiple execution engines, storage systems, catalogs, and platforms.

The intent is to:
- Enforce **clear separation of concerns**
- Enable **replaceable implementations** (Spark, DuckDB, Delta, Iceberg, S3, ADLS, OneLake, etc.)
- Support **progressive initialization** and partial component enablement

---

## Architectural Overview

At runtime, the framework is orchestrated by **`AbstractOEACoreEngine`**, which acts as the *composition root*. It wires together five major subsystems:

- Compute Engine
- Cloud Storage I/O
- Data Catalog
- Secrets / Key Vault
- Platform Utilities

Each subsystem is defined as an **abstract base class (ABC)** and implemented per cloud, engine, or platform.

```
OEACoreEngine
 ├── AbstractPlatformUtils
 ├── AbstractSecretsManager
 ├── AbstractCloudStorageIO
 ├── AbstractDataCatalog
 └── AbstractComputeEngine
```

---

## Core Abstractions

### 1. `AbstractOEACoreEngine`

**Role:** Framework Orchestrator / Composition Root

**Responsibilities:**
- Owns global configuration and workspace context
- Controls component initialization order
- Manages lifecycle of all major subsystems
- Supports *partial activation* via `enabled_components`

**Key Characteristics:**
- Abstract base defines required initialization hooks
- Concrete `OEACoreEngine` performs conditional wiring
- Ensures platform utilities and secrets are initialized *before* dependent components

**Initialization Order (Default):**
1. Platform Utilities
2. Secrets Manager
3. Cloud Storage
4. Data Catalog
5. Compute Engine

This order enforces secure, platform-aware bootstrapping.

---

### 2. `AbstractPlatformUtils`

**Role:** Platform Integration Layer

**Responsibilities:**
- Encapsulates platform-specific behavior
- Provides generic hooks for:
  - Client creation
  - Secrets access
  - Logging
  - Notebook execution
  - Filesystem helpers

**Design Intent:**
- Prevent platform-specific logic from leaking into core components
- Allow optional enrichment of other abstractions (storage, secrets)

**Dependency Direction:**
- Used by **Secrets Manager**
- Used by **Cloud Storage**
- Used indirectly by **Core Engine** for logging and execution

---

### 3. `AbstractSecretsManager`

**Role:** Cloud-Agnostic Secrets Interface

**Responsibilities:**
- Retrieve secrets from cloud or platform-native vaults
- Abstract away provider-specific APIs
- Serve as a shared secrets source for storage, catalog, and compute layers

**Key Design Choices:**
- Explicit first-class abstraction (not hidden behind platform utils)
- May still leverage `AbstractPlatformUtils` for client creation

**Dependency Direction:**
- Optionally depends on `AbstractPlatformUtils`
- Injected into Cloud Storage and Catalog

---

### 4. `AbstractCloudStorageIO`

**Role:** Unified Storage & Filesystem Abstraction

**Responsibilities:**
- Cloud-neutral I/O operations (upload, download, filesystem ops)
- Secure access to credentials via injected secrets manager
- URI generation via protocol abstraction (`s3://`, `abfss://`, `https://`)
- Optional platform-aware behavior through utilities

**Key Design Features:**
- Explicit dependency on `AbstractSecretsManager` for credential resolution
- Optional enrichment via `AbstractPlatformUtils` (auth helpers, mounts, presigned URLs)
- Explicit filesystem method prefix (`fs_*`) for clarity and override safety
- Protocol-driven path handling decoupled from client implementation

**Dependency Direction:**
- Depends on `AbstractSecretsManager` (explicit injection)
- Optionally depends on `AbstractPlatformUtils`
- Used by Compute Engine and Catalog implementations

---

### 5. `AbstractDataCatalog`

**Role:** Logical Metadata & Namespace Manager

**Responsibilities:**
- Manage logical identifiers in `catalog.schema.table` form
- Abstract catalog providers (Glue, Unity, OneLake, Hive, etc.)
- Centralize table discovery and metadata resolution

**Key Characteristics:**
- Explicit support for *multi-catalog namespaces*
- Designed to integrate with both storage and compute layers

**Dependency Direction:**
- Optionally depends on `AbstractSecretsManager`
- Consumed by Compute Engine for table resolution

---

### 6. `AbstractComputeEngine`

**Role:** Execution & Table Operation Engine

**Responsibilities:**
- Provide unified table-format operations:
  - load, unload, display
  - upsert, append, overwrite, delete
- Abstract execution engines (Spark, DuckDB, Dask, etc.)
- Execute against a provided or platform-derived session context

**Key Design Features:**
- **Session-centric design**: accepts an explicit `session` object that encapsulates
  execution context, including access to storage and catalog integrations
- **Sensible defaults**: if no explicit session is provided, the engine initializes
  a platform-specific default session (e.g., `SparkSession.builder.getOrCreate()`)
- Table-format agnostic via pluggable formats (Delta, Iceberg, Hudi)
- Explicit access to the underlying session (e.g., `SparkSession`, DuckDB connection)

**Session Resolution Model:**
- Preferred: caller supplies a fully configured session
- Fallback: engine creates a platform-native session with implicit access
  to storage and catalog services

**Dependency Direction:**
- Consumes Data Catalog via the session context for logical resolution
- Operates on data stored via Cloud Storage through session bindings
- Does not directly access secrets

---

## Dependency Principles

The architecture enforces the following constraints:

- **Secrets flow downward** via explicit injection (never pulled implicitly)
- **Platform logic isolated** in `AbstractPlatformUtils`
- **No circular dependencies** between abstractions
- **Core Engine owns composition and framework-level orchestration**, not domain-specific implementation behavior

This enables:
- Safe substitution of any component
- Deterministic initialization
- Clear security boundaries

---

## Extensibility Model

To add support for a new platform or engine:

1. Implement the relevant abstract class
2. Register it in the Core Engine factory logic
3. Inject required dependencies (secrets, platform utils)

No changes are required to existing components.

---

## Summary

The OEA framework uses **explicit dependency injection**, **strict abstraction boundaries**, and a **composition-root pattern** to deliver a flexible, cloud-agnostic data platform. The revised Cloud Storage abstraction elevates secrets handling to a first-class concern while preserving optional platform-specific enrichment.

