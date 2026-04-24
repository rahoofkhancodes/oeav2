# Directory Representation

> **Scope**: This document defines the directory layout used to organize YAML specifications within a centralized lakehouse configuration repository.
>
> The structure applies uniformly across DAG types and makes **lineage, intent, and execution context** explicit through filesystem organization.

---

## Overview

YAML specifications are organized under a centralized `config/` root. Within this root, DAGs are grouped by **DAG type**, and further structured to separate **orchestration (master YAMLs)** from **definition YAMLs**.

Two DAG types are currently supported:

- **Transformation DAGs** – model-type DAGs (batch Spark, SQL-based)
- **Ingestion DAGs** – transfer-type DAGs (raw → bronze, streaming-based)

---

## High-level Layout

```text
config/
└── dags/
    ├── transformation/
    └── ingestion/
```

---

## Master YAMLs

Each DAG type directory may contain **one or more master YAML files**.

```text
<dag_type>/
└── <master-yaml>.yaml
```

### Notes

- `<master-yaml>.yaml` is an example name only
- No naming convention is enforced for master YAMLs
- Multiple master YAMLs may coexist within the same directory
- The executing notebook or entrypoint determines which master YAML is loaded

---

## Definition Directory Structure

Definition YAMLs are stored under a `definitions/` directory and grouped by **logical source and destination modules**.

```text
definitions/
└── source=<SourceModule>/
    └── destination=<DestinationModule>/
```

This structure encodes lineage directly into the filesystem and allows multiple source–destination mappings to coexist cleanly.

---

## Module Naming Convention

Source and destination directory names must follow a consistent convention:

```text
<Stage>_<ModuleName>_<ModuleVersion>_<OptionalIdentifier>
```

### Rules

- PascalCase only
- No special characters
  - No underscores (`_`) in the component
  - No hyphens (`-`)
- Components are concatenated

### Examples

```text
Bronze_EdFi_V5p2p0
Gold_AnalyticsDW_V1p0
Semantic_AnalyticsDW_V1p0_SynapseLegacy
```


---

## Transformation DAGs (Model-type)

```text
config/
└── dags/
    └── transformation/
        ├── definitions/
        │   ├── source=Bronze_EdFi_V4p0p0/
        │   │   └── destination=Silver_EdFi_V5p2p0/
        │   ├── source=Silver_EdFi_V5p2p0/
        │   │   └── destination=Gold_AnalyticsDW_V1p0/
        │   ├── source=Gold_AnalyticsDW_V1p0/
        │   │   └── destination=Gold_AnalyticsDW_V1p0_SynapseViews/
        │   └── source=Gold_AnalyticsDW_V1p0_SynapseViews/
        │       └── destination=Semantic_AnalyticsDW_V1p0_SynapseLegacyViews/
        └── <master-yaml>.yaml
```

### Semantics

- Used for batch Spark execution
- Supports SQL-based transformations
- Typically moves data across silver, gold, and serving layers

---

## Ingestion DAGs (Transfer-type)

```text
config/
└── dags/
    └── ingestion/
        ├── definitions/
        │   ├── source=EdFiV400Raw/
        │   │   └── destination=EdFiV400Bronze/
        │   └── source=EdFiV520Raw/
        │       └── destination=EdFiV520Bronze/
        └── <master-yaml>.yaml
```

### Semantics

- Does not ingest data from external systems
- Transforms raw-layer files into bronze-layer Delta tables
- Assumes raw data follows a standard directory layout
- Executed using Spark Structured Streaming with available-now micro-batches

---

## Design Notes

- Filesystem layout conveys intent and lineage
- Master YAMLs provide orchestration only
- Definition YAMLs remain reusable and environment-agnostic

---

## See Also

- `master.md`
- `model.md`
- `transfer.md`
- `common-structure.md`

