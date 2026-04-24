# Fabric Platform Utilities

Platform-specific utilities for **Microsoft Fabric environments**.

## Purpose

Encapsulate Fabric-only helpers that enrich core abstractions without leaking
platform logic into shared components.

## Contents

- `notebook_utils.py`  
  Utilities for interacting with Fabric notebooks (execution, parameters, metadata).

- `rest_client.py`  
  Lightweight REST client helpers for calling Fabric APIs.

## Architectural Role

- Implements: `AbstractPlatformUtils` (partial / helper implementations)
- Used by:
  - Secrets Manager
  - Cloud Storage
  - Core Engine (logging, execution hooks)

## Design Notes

These utilities are **optional enrichments**, not hard dependencies.
Core abstractions must function without them.
