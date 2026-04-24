# Model YAML Specification

> **Scope**: This document defines the structure, semantics, and behavior of **Model YAMLs**.
>
> Model YAMLs describe **batch-oriented, SQL-driven transformations** executed using Spark. They are used to materialize analytical or dimensional datasets from one or more upstream sources.
>
> This document only describes **model-specific constructs**. For fields shared across all YAML types, see:
>
> → [`common-structure.md`](../definition-common-structure.md)

---

## Overview

A **Model YAML** represents a declarative batch transformation composed of one or more SQL statements, optional staging layers, and a final materialization target.

Model YAMLs:
- Are **batch executed** (not streaming)
- Support **SQL-based transformations**
- Typically produce **curated or analytical tables**
- May depend on other models or raw/transformed datasets

The execution engine is responsible for resolving dependencies, ordering SQL execution, and applying write semantics defined in the YAML.

---

## Top-level Structure

```yaml
control: {}
destination: {}
sql: {}
depends_on: {}
dataflow_path_config: "..."
```

### Required Sections

| Section | Required | Description |
|------|----------|-------------|
| `control` | Yes | Execution control and scheduling hints |
| `destination` | Yes | Target table definition and write behavior |
| `sql` | Yes | One or more SQL transformation nodes |
| `depends_on` | Yes | Explicit dependency declarations |
| `dataflow_path_config` | Yes | Logical dataflow grouping identifier |

---

## `sql`

The `sql` section defines one or more **named SQL nodes**. Each node represents a logical transformation step and may reference other SQL nodes defined in the same file.

```yaml
sql:
  <sql_node_name>:
    statement: |-
      SELECT ...
    cacheable: false
```

### SQL Node Naming

- SQL node names must be **unique within the file**
- Naming typically reflects the logical layer (e.g. `etl_`, `staging_`, `dbo_`)
- SQL nodes may reference earlier nodes by name

*(Exact naming conventions are framework-defined and may evolve.)*

---

### `statement`

**Type:** `string`  
**Required:** Yes

The SQL statement to be executed for the node.

- Must be valid Spark SQL
- May reference other SQL nodes defined in the same YAML
- May contain framework-level templating expressions

> **Placeholder:** Document supported templating syntax and variable resolution rules.

---

### `cacheable`

**Type:** `boolean`  
**Required:** No  
**Default:** `false`

Indicates whether the result of this SQL node may be cached during execution.

- When `true`, the engine may persist the result to optimize downstream queries
- Cache lifecycle and storage behavior are engine-defined

> **To Do:** Clarify cache eviction and reuse semantics.

---

## SQL Execution Semantics

- SQL nodes are executed in an order determined by **dependency analysis**
- Dependencies may be inferred from table references or declared explicitly
- Cyclic dependencies are not allowed
- Only the list of values passed in the `transformed_tables` sub-node are used for dependency resolution


---

## `destination` (Model-specific behavior)

The `destination` section defines how the **final output of the model** is materialized.

While `destination` is a common section, Model YAMLs introduce the following behaviors:

- SQL result materialization
- Batch overwrite or upsert semantics
- Optional surrogate key handling

Refer to [`common-structure.md`](../definition-common-structure.md) for shared destination fields.

---

### Write Types

Model YAMLs typically support the following `write_type` values:

- `overwrite`
- `append`
- `upsert`
> **Note**: `upsert` type is only supported for delta tables as destination

---

### Surrogate Key Behavior

Model YAMLs may define surrogate key generation behavior via the `destination.surrogate_key` section.

> **Note:** Surrogate keys are generated only when `destination.create_surrogate_key` is set to **True** (default is False).

---

## `depends_on`

The `depends_on` section allows explicit declaration of upstream dependencies.

```yaml
depends_on:
  sources: []
  transformed_tables: []
```

### Supported Dependency Types

- `data_sources`: External or raw datasets
- `transformed_tables`: Other model outputs

Dependencies declared here are used for:
- Execution ordering
- Validation
- Impact analysis

> **Note:** These dependencies are used to build a Directed Acyclic Graph (DAG) where the nodes in the next topological level is executed only after the execution of upstream levels.
> **Future Enhancement**: Optimize execution of resolved nodes such that straggler nodes do not inhibit the topological level progress.

---

## Execution Guarantees

Model YAMLs provide the following guarantees:

- Batch-level atomicity (engine-dependent)
- Idempotency depending on `write_type`


---

## Extensibility

Model YAMLs are designed to be extensible.

Future enhancements may include:
- Additional SQL node attributes
- New write strategies
- Optimizer hints
- Declarative Validation constructs

Backwards compatibility rules are defined at the framework level.

---

## Example

See:
- `examples/model/` for complete, working examples

---

## See Also

- [`definition-common-structure.md`](../definition-common-structure.md)
- `transfer.md`
- Framework execution model documentation