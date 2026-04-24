
## OpenEducationAnalyticsV2 Framework - Current directory strucure

> **Note:** The directory structure may evolve as the framework expands.  
> This diagram will be updated accordingly to reflect any changes made to the Python package.

The directory structure as visible here aims for platform agnostic approach and extensivibility in mind.

Current implementation is only limited to Azure Fabric,Azure Synapse Analytics and local Environment for development.

```
├── oea
    ├── azure
        ├── platform
            ├── fabric
                ├── catalog
                ├── utilities
            ├── synapse
                ├── catalog
                ├── utilities
        ├── secret
        ├── storage
    ├── core
        ├── compute
        ├── dag
            ├── etl
                ├── engines
                ├── utilities
            ├── pipeline
        ├── interfaces
        ├── utils
    ├── local
        ├── catalog
        ├── storage
        ├── utilities
    ├── modules
        ├── edfi
    ├── tests

```

## Core/

- **core_scripts/**
  - Initialization of required modules
  - Parsing of DSLs into Python dictionaries
  - Transformation and ingestion logic
  - Enables modular design using initialized modules

- **dag/**
  - Parsing and execution logic for DAGs created using the DSL

- **compute/**
  - Defines compute engine operations
  - Uses file system operations for table handling
  - Currently supports Spark only

- **interfaces/**
  - Contains interfaces guiding implementation of other classes/modules

- **utils/**
  - Utility functions supporting core logic
  - DSL parsing helpers
  - Logging utilities

## Azure/

- **platform/**
  
  - **fabric/**
    
    - **catalog/**
      - OneLake catalog implementation for Lakehouses
      - (Catalog refers to metadata store)
    
    - **utilities/**
      - Fabric-specific notebook utilities
      - Uses `notebookutils` for file system operations and running notebooks

  - **synapse/**
    
    - **catalog/**
      - Serverless SQL Pool catalog implementation
      - Spark Lake Database catalog implementation
    
    - **utilities/**
      - Synapse-specific notebook utilities
      - Uses `mssparkutils` for file system operations and running notebooks

- **secret/**
  - Azure Key Vault implementation

- **storage/**
  - OneLake / ADLS Gen2 storage utilities

## local/
- **catalog/**
  - Hive Metastore implementation for local development
- **storage/**
  - Local filesystem usage (Windows)
  - Azurite implementation (ADLS Gen2 emulator)
    - Not currently active
## modules/
- **edfi/**
  - Ed-Fi Swagger parsing
  - ODS data landing
  - Bronze to Silver normalization using Swagger schemas
## test/

- Tests for the package before committing
- Not yet implemented


For Execution and relationships [Refer to this document for detailed explanation on OEAv2 Ingestion and Transformation Modules along with interfaces](../architecture/class-relationships.md)
