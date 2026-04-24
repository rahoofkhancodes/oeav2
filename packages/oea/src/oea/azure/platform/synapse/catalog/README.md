# Synapse Catalog Integrations

Concrete catalog implementations for **Azure Synapse Analytics**.

## Purpose

Provide Synapse-backed implementations of `AbstractDataCatalog` for both
serverless SQL and Spark-based metadata access.

## Contents

- `serverless_sql.py`  
  Catalog implementation using Synapse Serverless SQL metadata.

- `spark.py`  
  Spark-based catalog integration for Synapse workspaces.

## Architectural Role

- Implements: `AbstractDataCatalog`
- Initialized by: `OEACoreEngine`

## Notes

Each implementation targets a specific Synapse execution model and should not
assume interchangeability at runtime.
