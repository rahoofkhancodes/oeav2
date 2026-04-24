# Compute Engine Implementations

Concrete compute engine implementations for the OEA framework.

## Purpose

Provide execution engines that implement the unified `AbstractComputeEngine`
interface.

## Contents

- `spark.py`  
  Spark-based compute engine supporting table-format operations
  (Delta, Iceberg, Hudi).

## Architectural Role

- Implements: `AbstractComputeEngine`
- Initialized by: `OEACoreEngine`

## Notes

Compute engines must remain storage- and catalog-agnostic and rely only on
abstract interfaces.
