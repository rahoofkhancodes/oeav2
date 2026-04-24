# Azure Storage Implementations

Concrete cloud storage implementations for Azure-backed storage systems.

## Purpose

Provide Azure-specific implementations of `AbstractCloudStorageIO`.

## Contents

- `adls_gen2.py`  
  Azure Data Lake Storage Gen2 implementation.

- `onelake.py`  
  Microsoft Fabric OneLake storage implementation.

## Architectural Role

- Implements: `AbstractCloudStorageIO`
- Depends on:
  - `AbstractSecretsManager`
  - Optional `AbstractPlatformUtils`
- Used by:
  - Compute Engine
  - Core Engine

## Design Notes

Credential resolution must occur exclusively via the injected secrets manager.
