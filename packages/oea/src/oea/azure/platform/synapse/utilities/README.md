# Synapse Platform Utilities

Azure Synapse–specific platform utilities.

## Purpose

Provide Synapse-native helpers for notebook execution and platform interaction.

## Contents

- `notebook_runner.py`  
  Programmatic execution of Synapse notebooks with parameters and timeout control.
  Note: Current implementation depends on mssparkutils, not Synapse REST API.

- `notebook_utils.py`  
  Helper utilities for notebook metadata and execution context.

## Architectural Role

- Implements: `AbstractPlatformUtils` (helpers)
- Used by:
  - Core Engine
  - Compute Engine orchestration
  - Workflow automation

## Design Notes

These utilities must remain isolated from generic compute and storage logic.
