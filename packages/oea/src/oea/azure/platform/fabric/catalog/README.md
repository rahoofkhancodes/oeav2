# Fabric Catalog Integrations

This module contains **Microsoft Fabric–specific catalog implementations** for the OEA framework.

## Purpose

Provide concrete implementations of the `AbstractDataCatalog` abstraction backed by
Fabric-native metadata services (e.g. OneLake).

## Contents

- `onelake.py`  
  Fabric OneLake–based catalog implementation supporting fully qualified identifiers
  `catalog.schema.table` (Lakehouse Schema Enabled) and `catalog.table` (Lakehouse Schema Disabled) and Fabric metadata resolution.

## Architectural Role

- Implements: `AbstractDataCatalog`
- Initialized by: `OEACoreEngine`

## Notes

This module is platform-specific and should not contain generic catalog logic.
All Fabric assumptions must remain isolated here.