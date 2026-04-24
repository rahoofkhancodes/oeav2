# Open Education Analytics (OEA-v2) — Overview

## What is OEA-v2?

Open Education Analytics v2 (OEA-v2) is a **metadata-driven data engineering framework** designed to build scalable, maintainable, and incremental data pipelines on **Microsoft Fabric** and **Synapse Analytics**.
can be leveraged by any education agencies or EdTech vendors to fulfill their data analytics goals.
Support for other platforms will be rolled out eventually.

At its core, OEA-v2 separates **what** you want to process from **how** it is executed:

- *What*: Declarative YAML specifications that describe data movement and transformations
- *How*: A unified execution engine that runs on Fabric Spark and Lakehouses

This design enables teams to build complex data platforms with **less custom code**, **strong conventions**, and **repeatable patterns**.


---

## Transformation

OEA-v2 is designed around the following principles:

- **Metadata-first**: Pipelines are defined declaratively using YAML
- **Incremental by default**: Optimized for append, update, and delete workloads
- **Lakehouse-native**: Built for Fabric Lakehouses and OneLake
- **Composable DAGs**: Pipelines are broken into reusable, well-scoped nodes
- **Separation of concerns**: Ingestion, transformation, and orchestration are clearly isolated
- **Operationally safe**: Checkpointing, watermarking, and idempotent writes are first-class concepts

---

### High-Level Architecture

OEA-v2 consists of four major layers:

1. **Storage Layer**  
   Microsoft Fabric Lakehouses (Raw, Bronze, Silver, Curated)

2. **Metadata Layer**  
   YAML-based specifications describing dataflows, DAGs, and models

3. **Execution Layer**  
   A Spark-based DAG processor that interprets YAML definitions

4. **Orchestration Layer**  
   Master (orchestrator) YAMLs that bind definitions into runnable DAGs


---

### Lakehouse Layering Model

OEA-v2 follows a clear lakehouse layering strategy:

### Raw Layer

- Landing zone for source data
- Supports incremental data with inserts, updates, and optional deletes
- Enforces directory-based conventions for efficient Spark processing

Key concepts:
- `delta_batch_data` for incremental changes
- Optional `delete_batch_data` for explicit deletes
- Directory-based watermarking

### Bronze Layer

- System-of-record layer
- Data is standardized, deduplicated, and incrementally merged
- Typically uses **upsert** semantics into Delta tables

### Silver Layer

- Cleaned and conformed data
- Cross-entity relationships may be applied
- Often serves as the input for analytical models

### Curated Gold / Model Layer

- Business-facing dimensional or analytical models
- Usually materialized using overwrite or controlled upserts

---

### Metadata-Driven Pipelines

### YAML as the Control Plane

OEA-v2 pipelines are authored using YAML specifications instead of imperative code. These specifications define:

- Sources and destinations
- Read and write formats
- Keys, partitions, and merge behavior
- Dependencies between processing steps

This approach enables:

- Clear reviewability (YAMLs are easy to diff)
- Reusability of configurations
- Consistent behavior across teams and domains

---

### DAG Model

### Nodes

A **node** is the smallest unit of execution in OEA-v2. Each node represents a single logical operation, such as:

- Loading raw data into bronze
- Building a dimensional table

Node types:

- **Transfer nodes**: Move and merge data between lakehouse layers
- **Model nodes**: Transform data using SQL or Spark logic

### DAGs

Nodes are grouped into **Directed Acyclic Graphs (DAGs)**:

- Dependencies are explicitly declared
- Nodes run only when upstream dependencies are satisfied
- DAGs can be executed fully or partially

---

### DAG Types

OEA-v2 supports multiple DAG types:

### Transfer DAGs

- Focused on data movement (e.g., Raw → Bronze)
- Optimized for incremental processing
- Typically one node per source entity

### Model DAGs

- Focused on transformations and analytics
- Often SQL-driven
- Produce curated or dimensional outputs

### Hybrid DAGs

- Combine transfer and model nodes in a single DAG
- Useful for tightly coupled pipelines

---

### Master (Orchestrator) YAML

The **master YAML** acts as the orchestration layer:

- Declares one or more DAGs
- Defines global and domain-specific parameters
- Centralizes reusable references (read options, write options, mappings)
- Binds DAG nodes to their definition files

This enables:

- Consistent configuration across pipelines
- Environment portability (dev / test / prod)
- Reduced duplication

---

### Incremental Processing & Checkpointing

OEA-v2 is designed for incremental workloads:

- Directory-based watermarks track processed data
- Checkpoints are persisted in Lakehouses
- Idempotent writes prevent duplication
- Supports late-arriving data via buffer windows

Key features:

- Configurable refresh frequencies
- Buffer periods for backfill
- Optional enforcement of directory watermarks

---

### Schema and Format Flexibility

OEA-v2 supports multiple data formats:

- JSON
- CSV
- Parquet
- Delta

Schema handling:

- Optional schema enforcement
- Schema evolution supported for Delta targets
- Centralized schema controls via references

---

### Key Features at a Glance

- Declarative, YAML-driven pipelines
- Incremental-first processing model
- Strong lakehouse conventions
- Hybrid DAG support
- Centralized configuration and references
- Built-in checkpointing and watermarking
- Fabric-native Spark execution

---

## Open Areas and Roadmap

Planned future expansions - 
- Adding support for more cloud providers

Potential future areas:
- Adding support for a self hosted kubernetes cluster
- Formal YAML schema validation
- Richer observability and lineage
- Enhanced error handling and retries

---
