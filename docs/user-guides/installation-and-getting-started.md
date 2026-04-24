# Open Education Analytics (OEA-v2)

## Installation and Getting Started Guide

> **Purpose**  
This document provides a curated, end-to-end guide to installing OEA-v2 and running your first pipelines, from raw data ingestion to bronze and model layers. It also includes concrete YAML examples for master, transfer, and model DAGs.

> **Audience**  
Data engineers and platform engineers working with Microsoft Fabric Lakehouses who want to operationalize OEA-v2 pipelines.

---

## 1. Installing OEA-v2

### 1.1 Pre-requisites

Before installing OEA-v2, ensure the following:

- A **Microsoft Fabric workspace**
- A valid **Fabric F-SKU license** (required for Spark and Lakehouse workloads)
- Permissions to:
  - Create and run notebooks
  - Create Lakehouses
  - Read/write data in OneLake


---

### 1.2 Installation Steps

> **Note**: Detailed installation steps will evolve as OEA-v2 stabilizes. This section outlines the expected flow.

1. Navigate to the OEA-v2 GitHub repository.  
   > **Placeholder – GitHub URL**

2. Locate the installation notebook:
   - `setup_oea.ipynb`

3. Import the notebook into your Fabric workspace.

4. Review configuration parameters such as:
   - System lakehouse name
   - Environment identifiers (dev / test / prod)
   - version of the package to be installed

5. Execute the notebook to install OEA-v2 components.

> **Installation Artifacts**  
List created notebooks, configs, libraries, and folder structures.

---

## 2. Getting Started with OEA-v2

### 2.1 Pre-requisites

To begin building pipelines with OEA-v2, you must have:

- A Microsoft Fabric workspace with valid **F-SKU licensing**
- OEA-v2 components installed

> **Lakehouse Naming Convention (Schema Enabled)**

**System Lakehouse**
- **lakehouse_oea**
  - Contains DSLs and ETL logs stored as Delta tables

**Data Lake Lakehouses**
- **lakehouse_raw**
  - Raw data from the source
- **lakehouse_bronze**
  - Ingested data from the raw layer in Delta table format
- **lakehouse_silver**
  - Data in a more queryable format with minimal transformations
- **lakehouse_gold**
  - Tables explicitly designed for consumption

---

## 3. Ingesting Data into the Raw Lakehouse

### 3.1 Landing Incremental Data

Incremental data (inserts and updates) must be landed under `delta_batch_data`.

**Example relative path:**

```
data/modules/EdFi/Version=5.2.0/Id=Local/SchoolYear=2011/
  delta_batch_data/ed-fi/absenceEventCategoryDescriptors/
    DistrictId=GrandBendISD/
    rundate=20251218124055803/
```

### 3.2 Partitioning and Watermarking

- Optional `rundate` partition format: `yyyyMMddHHmmssSSS`
- Can be skipped if a reliable source watermark exists


---

### 3.3 Supported Directory Structure Variants

OEA-v2 supports two directory structure flavors for raw ingestion.

> **Placeholder – Directory Structure Diagrams**

---

### 3.4 Supported Formats

- JSON
- CSV
- Parquet
- Delta

Definitions must match the landed format.

---

### 3.5 Delete Handling

Optional deletes can be landed under `delete_batch_data` following the same structure.

> **Placeholder – Delete Semantics**

---

## 4. Writing Transfer DAG YAMLs (Raw → Bronze)

### 4.1 Transfer Definition Example

```yaml
dataflow_path_config: edfi_transfer_v5p2p0_raw_to_bronze
control:
  refresh_frequency_hours: 1
  refresh_frequency_days: 0.5
  buffer_period_days: 5
  priority: 1
  enforce_directory_watermark: false
  force_overwrite: false
source:
  directory_version: $oea_config.values.raw_directory_version
  relative_path: ed-fi/absenceEventCategoryDescriptors
  format: json
  read_options: $read_options.values.edfi_json_read_options
  path_field_map: $path_field_map.values.edfi_default_map
  delete_identifiers: [id, Id]
destination:
  primary_key: [_META_DISTRICT_ID, _META_SCHOOL_YEAR, id]
  partition_keys: [_META_DISTRICT_ID, _META_SCHOOL_YEAR]
  write_type: upsert
  format: delta
  scd_type: 1
  delete_mode: soft
  relative_path: edfi/absenceEventCategoryDescriptors
  catalog:
    schema: edfi
    table: absenceEventCategoryDescriptors
  write_options: $write_options.values.edfi_delta_write_options
```
[Detailed markdown for explanation of each parameter](../reference/yaml-framework-spec/transformation/plugins/transfer.md)


---

## 5. Writing the Master (Orchestrator) YAML

### 5.1 Master File Example (Hybrid DAG)

```yaml
parameters:
  global:
    schema_enabled: &global_schema_enabled_flag false
    raw_directory_version: &raw_directory_version 2
    system_lakehouse: &system_lakehouse "system_dev"
  edfi:
    raw_edfi_v5p2p0_lakehouse: &raw_edfi_v5p2p0_lakehouse "raw_edfi_v5p2p0_multitenant_dev"
    bronze_edfi_v5p2p0_lakehouse: &bronze_edfi_v5p2p0_lakehouse "bronze_edfi_v5p2p0_multitenant_dev"
    silver_edfi_v5p2p0_lakehouse: &silver_edfi_v5p2p0_lakehouse "silver_edfi_v5p2p0_multitenant_dev"
config:
  dag_type: hybrid
  global:
    definition:
      root: "configs/global/hybrid"
      lakehouse_name: *system_lakehouse
dag:
  edfi_transfer_v5p2p0_raw_to_bronze:
    nodes:
      - name: edfi_absenceEventCategoryDescriptors
        node_type: transfer
        definition_relative_path: Definitions/Ed-Fi/DataModels/5.2.0/edfi_absenceEventCategoryDescriptors.yaml
```
[Detailed markdown for explanation of each parameter](../reference/yaml-framework-spec/transformation/master.md)

---

## 6. Running the ETL DAG Processor

- Provide DAG identifier and master file
- Optionally limit execution to specific nodes

> **Placeholder – DAG Processor Parameters**

---

## 7. Model DAGs (Silver → Curated)

### 7.1 Model Definition Example

```yaml
control:
  force_full_transfer: true
destination:
  write_type: overwrite
  format: delta
  catalog:
    schema: dbo
    table: DimAbsenceEventCategory
  relative_path: dbo/DimAbsenceEventCategory
sql:
  etl_vw_dimabsenceeventcategory:
    statement: |-
      SELECT * FROM source_table
```
[Detailed markdown for explanation of each parameter](../reference/yaml-framework-spec/transformation/plugins/model.md)


---

## 8. Tips and Best Practices

- Use hybrid DAGs for mixed transfer + model pipelines
- Centralize shared configs via `references`
- Isolate logical domains into separate DAGs

---

## 9. Open Items

- [ ] Finalize directory structure documentation
- [ ] Publish YAML schemas
- [ ] Add runnable sample repo
- [ ] Observability and error handling

---

*End of document.*

