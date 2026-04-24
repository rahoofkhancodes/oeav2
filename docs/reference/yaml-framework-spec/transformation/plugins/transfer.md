# Transfer YAML Specification

> **Scope**: This document defines the structure, semantics, and behavior of **Transfer YAMLs**.
>
> Transfer YAMLs describe **data movement pipelines**, typically executed using **Spark Structured Streaming** or incremental batch-like transfers. They are used to move data from raw layers into bronze layers, typically hosted in the same object storage account.
>
> This document only covers **transfer-specific constructs**. For shared fields and concepts, see:
>
> → [`common-structure.md`](../definition-common-structure.md)

---

## Overview

A **Transfer YAML** represents a declarative data ingestion or replication job that reads from a source system and writes into a destination table using configurable write semantics.

Transfer YAMLs:
- Are typically **incremental** and support micro-batch based transfers (non-streaming)
- Do **not support SQL-based transformations**
- Focus on **schema preservation and data movement**
- Often act as the entry point into the data platform by providing a language to convert raw files into queryable table formats like delta table.

The execution engine is responsible for managing offsets, watermarks, and idempotent writes according to the configuration.

---

## Top-level Structure

```yaml
dataflow_path_config: "..."
control: {}
source: {}
destination: {}
```

### Required Sections

| Section | Required | Description |
|------|----------|-------------|
| `dataflow_path_config*` | Yes | Logical dataflow grouping identifier |
| `control` | Yes | Execution and scheduling controls |
| `source` | Yes | Source system definition |
| `destination` | Yes | Target table and write behavior |

---

## `source`

The `source` section defines **where and how data is read**.

```yaml
source:
  relative_path: "..."
  format: "..."
  read_options: ...
```

### Common Source Fields

| Field | Description |
|------|-------------|
| `relative_path` | Path relative to a configured base location |
| `format` | Source data format (e.g. `json`, `csv`, `parquet`) |
| `read_options` | Engine-specific read options |

---

### `directory_version`

**Type:** `string`  \
**Required:** No (defaults to 1)

Logical version identifier used to resolve **physical directory layouts** for raw-layer data.

- Typically references a value defined in a **Master YAML**
- Enables backward-compatible evolution of raw directory structures in OEA-v2
- Impacts how Spark Structured Streaming discovers and reads Delta data

#### Intent

`directory_version` captures **structural placement differences** of the `delta_batch_data` or `delete_batch_data` directory relative to the raw data hierarchy, which directly affects how efficiently Spark can initialize and manage streaming reads.

All directory paths shown below are **illustrative examples** only.

#### Conceptual Difference

The key distinction between directory versions is **where `delta_batch_data` or `delete_batch_data`is located** with respect to the raw data identifier (schema+table) in the directory structure:

This placement determines:

- Whether Spark must enumerate multiple root paths
- Whether streaming sources can be initialized once per entity
- How expensive stream initialization becomes as the number of domains or identifiers grows

#### Supported Directory Versions

##### `directory_version = 1`

```text
<raw_root>/<tenant_id>=*/<identifier>/delta_batch_data/<run_marker>=*
```

- `delta_batch_data` or `delete_batch_data` is nested **between identifier-specific directories and data files / partitions**
- Spark Structured Streaming must be initialized against **multiple logical roots**
- Often results in **one stream per identifier per tenant_id instance**
- Stream initialization cost grows with the number of tenants

##### `directory_version = 2`

```text
<raw_root>/delta_batch_data/<identifier>/<tenant_id>=*/<run_marker>=*
```

- `delta_batch_data` or `delete_batch_data` is located before **identifier-specific directories**
- Spark Structured Streaming can be initialized **once per entity for all tenants**
- Allows Spark to efficiently discover new data across identifiers
- Significantly reduces stream initialization overhead

---

### `path_field_map`

**Type:** `string | object`  
**Required:** No

Defines how metadata fields are derived from the source path.

- Often used to extract partition or context fields
- May reference predefined mappings

> **TO DO:** Document supported mapping syntax and examples.

---

### `delete_identifiers`

**Type:** `array<string>`  
**Required:** No

Specifies source fields that indicate delete operations.

- Used to infer soft or hard deletes
- Behavior depends on destination configuration

> **Placeholder:** Document delete propagation semantics.

---

## `destination` (Transfer-specific behavior)

The `destination` section defines how ingested data is written to managed storage.

While `destination` is a shared concept, Transfer YAMLs introduce the following behaviors:

- Streaming or incremental write semantics
- SCD handling
- Delete mode configuration

Refer to [`common-structure.md`](../definition-common-structure.md) for shared destination fields.

---

### Slowly Changing Dimensions (SCD)

Transfer YAMLs may define SCD behavior using `scd_type`.

**Supported values:**
- `1`: Appends data to the target table
- `2`: Upserts data into the target table

---

### `delete_mode`

**Type:** `string`  
**Required:** No

Defines how delete events are handled. Only `soft` delete type supported as of date, which sets boolean flag in the metadata column `_META_RECORD_ACTIVE`. Deletes must be present in the root `delete_batch_data` following the directory strutures determined by the parameter `source.directory_version`

Common values include:
- `soft`
- `hard`

> **Placeholder:** Clarify how delete mode interacts with SCD and write type.

---

## `control` (Transfer-specific fields)

In addition to common control fields, Transfer YAMLs may define:

- Session partitioning
- Directory watermark enforcement
- Overwrite enforcement flags

> **Placeholder:** Enumerate transfer-only control flags.

---

## Extensibility

Transfer YAMLs are designed to support multiple source systems and ingestion patterns.

Future enhancements may include:
- New source types
- Additional streaming controls
- Schema evolution strategies

---

## Example

See:
- `examples/transfer/` for complete, working examples

---

## See Also

- [`definition-common-structure.md`](../definition-common-structure.md)
- `model.md`
- Streaming execution model documentation