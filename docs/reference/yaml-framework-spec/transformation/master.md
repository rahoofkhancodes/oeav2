# Master YAML Specification

> **Scope**: This document defines the structure, semantics, and responsibilities of **Master YAMLs**.
>
> Master YAMLs act as the **orchestration and configuration layer** of the framework. They declare global parameters, environment bindings, dataflow paths, reference values, and DAG definitions that bind individual model and transfer definitions into executable workflows.

---

## Overview

A **Master YAML** serves as the entry point for a deployment or execution context. It provides:

- Global and system-level parameters
- Dataflow path definitions
- Named reference values used by definition YAMLs
- One or more DAGs composed of model and transfer nodes

Master YAMLs do **not** define transformation logic directly. Instead, they coordinate and contextualize lower-level definition YAMLs.

---

## Top-level Structure

```yaml
parameters: {}
config: {}
references: []
dag: {}
```

### Required Sections

| Section | Required | Description |
|------|----------|-------------|
| `parameters` | Yes | Global and domain-specific parameters |
| `config` | Yes | Framework and environment configuration |
| `references` | Yes | Named value collections for resolution |
| `dag` | Yes | Workflow and node orchestration |

---

## `parameters`

The `parameters` section defines **named configuration values** that are used throughout the Master YAML and referenced by definition YAMLs. 

```yaml
parameters:
  global:
    <reference_name>: <value>
  <domain>:
    <version>:
      <reference_name>: <value>
```

### Characteristics

- Parameters may be **global**, **domain-scoped**, or **version-scoped**
- YAML anchors and aliases may be used for reuse

> **Note:** This section is optional and intended purely for convenience purposes to declare in-file YAML anchors for reproducibility.

---

## `config`

The `config` section defines **framework-level configuration** and execution metadata.

```yaml
config:
  dag_type: "..."
  global:
    definition:
      root: "..."
      lakehouse_name: "..."
```

### Common Config Fields

| Field | Description |
|------|-------------|
| `dag_type` | Execution strategy or DAG classification |
| `global.definition.root` | Base path for definition YAMLs |
| `global.definition.lakehouse_name` | Default system lakehouse |

> **Note:** Supported DAG types include `hybrid`, `model`, `transfer`.

---

## `dataflow_path_config`

The `dataflow_path_config` section defines **named dataflow paths** that describe how data moves between logical stages and lakehouses.

```yaml
dataflow_path_config:
  - name: <dataflow_name>
    source: {}
    destination: {}
    checkpoint: {}
```

### Dataflow Path Components

- `source`: Defines the origin location and context
- `destination`: Defines the target location and context
- `checkpoint`: Defines checkpoint storage for incremental execution

> **Note:**
* **source** and **destination** components include following sub-components: `root`, `stage`, `lakehouse_name`, `lakehouse_options`
* **checkpoints** components include following sub-components: `head`, `tail`, `lakehouse_name`, `lakehouse_options`
* `head` and `tail` represents the head directory and tail directory / file relative to `/{destination.catalog.schema}/{catalog.table}/` to construct the full URL

---

## `references`

The `references` section defines **named value collections** that can be resolved from definition YAMLs using a reference syntax.

```yaml
references:
  - name: <reference_group>
    values:
      <reference_name>: <value>
    file:
      relative_path: <string>
```

### Reference Usage

References are typically accessed using a dotted or scoped notation. There are two types of references.

> **Value:** These include references defined directly in the master YAML under values namespace. These are referenced in connected definition files via `$<reference_group>.values.<reference_name>`

> **File:** These include references defined in external file relative to the root **global.definition.root** where all definitions files are stored. These are referenced in connected definition files via `$<reference_group>.file.<reference_name>`, where `<reference_name>` is a key of a key-value pair defined the external file determined by the path at `references.file.relative_path` in the master file.

---

## `dag`

The `dag` section defines one or more **Directed Acyclic Graphs** that group and order execution of definition nodes.

```yaml
dag:
  <dag_name>:
    cloud: {}
    nodes: []
```

### DAG Properties

- Each DAG is uniquely named
- DAGs may target different platforms or environments
- DAG-level configuration applies to all nodes unless overridden

---

### `nodes`

Each DAG defines an ordered collection of nodes.

```yaml
nodes:
  - name: <node_name>
    active: true
    node_type: model | transfer
    definition_relative_path: "..."
```

> **Note:** node_type must be explicitly provided for config.dag_type is `hybrid`, otherwise the DAG processor will not be processed as expected.

#### Node Fields

| Field | Description |
|------|-------------|
| `name` | Logical node identifier |
| `active` | Enables or disables execution |
| `node_type` | Definition type (`model`, `transfer`, etc.) |
| `definition_relative_path` | Path to the definition YAML relative to the root **global.definition.root** |

---

## Extensibility

Master YAMLs are designed to evolve with the framework.

Future extensions may include:
- Additional node types
- Conditional execution
- Environment overlays

Backwards compatibility rules are defined at the framework level.

---

## Example

See:
- `examples/master/` for complete Master YAML examples

---

## See Also

- [definition-common-structure.md](./definition-common-structure.md)
- [model.md](./plugins/model.md)
- [transfer.md](./plugins/transfer.md)
