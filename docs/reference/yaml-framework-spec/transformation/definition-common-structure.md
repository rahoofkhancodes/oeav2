# Common YAML Structure Reference

> **Applies to**: All transformation YAMLs (e.g. `model`, `transfer`, and future plugins)
>
> This document defines the **common structural contract** shared across YAML-based transformation definitions. Individual plugins MAY extend, restrict, or reinterpret these nodes, but SHOULD preserve naming, intent, and semantic consistency wherever possible.

---

## 1. Design Principles

All YAML specifications in this framework adhere to the following principles:

- **Declarative, not imperative** – YAML defines *what* should happen, not *how* it is executed
- **Plugin-agnostic core** – Common nodes represent logical intent, not execution mechanics
- **Composable & extensible** – Plugins may add or omit sections while preserving core semantics
- **Referenceable values** – Fields MAY reference centrally-defined values using `$<namespace>.values.<key>` or `$<namespace>.files.<key>` syntax
- **Deterministic execution** – Given the same inputs and state, execution SHOULD be reproducible

---

## 2. Top-Level Structure

At the highest level, a transformation YAML is composed of a set of **named sections**. Not all sections are required for all plugins.

```yaml
<root>:
  control:        # Execution cadence, priority, and runtime behavior
  source:         # Input definition (transfer only)
  sql:            # SQL-based transformations (model only)
  destination:    # Output definition and write semantics
  depends_on:     # Explicit upstream dependencies
  dataflow_path_config: <string>
```

### Section Presence Matrix

| Section                 | Model | Transfer | Notes |
|-------------------------|-------|----------|------|
| `control`               | ✓     | ✓        | Common semantics, plugin-specific fields |
| `source`                | ✗     | ✓        | Transfer-only |
| `sql`                   | ✓     | ✗        | Model-only |
| `destination`           | ✓     | ✓        | Common intent, different write engines |
| `depends_on`            | ✓     | ✓        | Explicit DAG control |
| `dataflow_path_config`  | ✓     | ✓        | Execution context binding |

**Note**
* `depends_on` within the model node definition represents legacy behavior and will be deprecated in the future releases.
* Full URLs to the data in object storage are determined by the configuration defined under `dataflow_path_config` in the master YAML file(s)

---

## 3. `control` Section

Defines **execution policy and orchestration hints**. Fields may vary slightly across plugins, but the section itself is universally recognized.

```yaml
control:
  refresh_frequency_hours: <number>
  refresh_frequency_days: <number>
  buffer_period_days: <number>
  priority: <integer>
  force_full_transfer: <boolean>
  force_overwrite: <boolean>
```

### Semantics

| Field | Description | Implementation Status |
|------|------------|------------------------|
| `refresh_frequency_hours` | Minimum execution interval in hours | Not Implemented |
| `refresh_frequency_days` | Minimum execution interval in days | Not Implemented |
| `buffer_period_days` | Lookback window for late-arriving data | Implemented |
| `priority` | Relative scheduling priority | Not Implemented |
| `force_full_transfer` | Forces full recomputation when supported | Implemented |
| `force_overwrite` | Forces overwrite in the destination with the incoming data | Implemented |

> ⚠️ Plugins MAY introduce additional fields (e.g. `session_partitions`, `enforce_directory_watermark`) but SHOULD NOT change the meaning of shared fields.

---

## 4. `destination` Section

Defines **where and how data is written**. This section expresses *intent* rather than storage-engine-specific mechanics.

```yaml
destination:
  primary_key: [<column>, ...]
  partition_keys: [<column>, ...]
  write_type: <overwrite|upsert|append>
  format: <delta|parquet|...>
  relative_path: <string>
  catalog:
    schema: <string>
    table: <string>
    view: <string> # Only for model-type DAGs
```

### Core Fields

| Field | Description |
|-----|------------|
| `primary_key` | Logical uniqueness constraint |
| `partition_keys` | Physical partitioning columns |
| `write_type` | Write semantics |
| `format` | Storage format |
| `relative_path` | Relative storage path |
| `catalog` | Logical table or view registration |

### Extended Fields

Additional fields MAY be supported depending on plugin and write type:

- `surrogate_key`
- `create_surrogate_key`
- `upsert_extra_args` / `upsert_extra_params`
- `overwrite_extra_args` / `overwrite_extra_params`
- `scd_type`
- `delete_mode`

These fields MUST be documented in plugin-specific reference pages.

---

## 5. `source` Section (Transfer Only)

Defines **ingestion sources** for streaming or batch transfer pipelines.

```yaml
source:
  directory_version: <string | reference>
  relative_path: <string>
  format: <string>
  read_options: <reference>
  path_field_map: <reference>
```

> This section is not applicable to `model` YAMLs.

---

## 6. `sql` Section (Model Only)

Defines **named SQL transformation steps**. Each key represents a logical view or stage.

```yaml
sql:
  <logical_name>:
    statement: |
      SELECT ...
    cacheable: <boolean>
```

### Semantics

- Execution order is determined by **reference dependency**, not declaration order
- SQL MAY reference runtime variables and scoped values
- Each node represents a **logical, reusable transformation step**
- Logical name also represents the name of the temporary session-scoped view storing the query result

---

## 7. `depends_on` Section

Explicitly declares **upstream dependencies** to aid DAG construction and execution ordering.

```yaml
depends_on:
  sources: [<name>, ...]
  transformed_tables: [<name>, ...]
```

---

## 8. `dataflow_path_config`

Binds the YAML to a **predefined execution context**, typically mapping environments, lakehouses, and runtime scopes.

```yaml
dataflow_path_config: <string>
```

---

## 9. Reference Resolution

Values prefixed with `$` are **indirect references** resolved at runtime:

```yaml
read_options: $read_options.values.edfi_json_read_options
```

Resolution behavior:

- References MUST exist in the referenced master configuration
- Resolution occurs before execution planning
- Missing references are treated as configuration errors

---

## 10. Forward Compatibility

When introducing new plugins:

- Reuse existing section names whenever semantics align
- Extend via **new optional fields**, not renamed ones
- Document deviations explicitly in plugin-specific reference pages

---

> This document is the **authoritative structural contract** for all YAML-based transformations in the framework.