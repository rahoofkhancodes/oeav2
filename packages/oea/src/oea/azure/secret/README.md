# Azure Secrets Management

Concrete secrets manager implementations for Azure.

## Purpose

Provide Azure-native implementations of `AbstractSecretsManager` with secure
integration into Key Vault.

## Contents

- `azure_key_vault.py`  
  Azure Key Vault–based secrets manager implementation.

## Architectural Role

- Implements: `AbstractSecretsManager`
- Injected into:
  - Cloud Storage
  - Data Catalog
  - Core Engine

## Security Notes

Secrets must never be accessed directly by compute or storage clients.
All access flows through this abstraction.
