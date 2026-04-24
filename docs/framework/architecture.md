# Open Education Analytics

## Summary

Open Education Analytics (OEA) is a cloud agnostic data framework that can be leveraged by any education agencies or EdTech vendors to fulfill their data analytics goals.

This document will:

- describe a common data framework that can be implemented in Synapse and fabric
- provide a reference architecture for Microsoft Fabric

Each of the following workloads will be described in more details

- Orchestration
- Extraction
- Ingestion
- Transformation
- Semantic Models
- Dashboards
- AI
- Governance

## Workloads

### Orchestration

The ingestion workload can either leverage cloud specific features, open source platform or integrate with your existing platform.

| Feature | Microsoft Fabric | AWS | Google Cloud | Open Source |
| - | - | - | - | - |
| Workflow scheduling | Data Factory | Step Functions | Cloud Composer | Airflow, Dagster |
| Pipeline automation | Data Factory, Fabric Pipelines | MWAA | Cloud Composer | Airflow, Dagster |

### Extraction 

The orchestration engine can either leverage cloud specific features, open source platform or integrate with your existing platform.

| Feature | Microsoft Fabric | AWS | Google Cloud | Open Source |
| - | - | - | - | - |
| Batch data loading | Data Factory | Glue | Dataflow | Airbyte |
| Streaming ingestion | Event Streams | Kinesis | Pub/Sub | |
| CDC replication | Mirroring | DMS | Datastream | |
| API connectors | Data Factory | AppFlow | Cloud Data Fusion | |
| File upload | OneLake | S3 | Cloud Storage | |



### Ingestion & Transformation

[Refer to this document for detailed guide on OEAv2 Ingestion and Transformation Modules](../architecture/overview.md)


### Semantic Models

The semantic models workload can either leverage cloud specific features, open source platform or integrate with your existing platform.

| Feature | Microsoft Fabric | AWS | Google Cloud | Open Source |
| - | - | - | - | - |
| Business logic layer | Power BI | QuickSight | Looker | |
| Relationships/metrics | Power BI Datasets | QuickSight Datasets | Looker Models | |
| Row-level security | Power BI | QuickSight | Looker | |
| Cached aggregations | Power BI | QuickSight SPICE | BI Engine | |
| Version control | Git integration | Git integration | Git integration | |

### Dashboards

The dashboards workload can either leverage cloud specific features, open source platform or integrate with your existing platform.

| Feature | Microsoft Fabric | AWS | Google Cloud | Open Source |
| - | - | - | - | - |
| Interactive reports | Power BI | QuickSight | Looker Studio | |
| Mobile apps | Power BI Mobile | QuickSight Mobile | Looker Mobile | |
| Embedded analytics | Power BI Embedded | QuickSight Embedding | Looker Embedding | |
| Natural language query | Q&A | QuickSight | Looker AI | |
| Real-time streaming | Real-Time Analytics | Kinesis Analytics | Dataflow | |

### AI

The AI workload can either leverage cloud specific features, open source platform or integrate with your existing platform.

| Feature | Microsoft Fabric | AWS | Google Cloud | Open Source |
| - | - | - | - | - |
| AutoML | Azure AI | SageMaker Autopilot | Vertex AI AutoML | |
| Model training | Azure ML | SageMaker | Vertex AI | |
| Model deployment | Azure ML | SageMaker | Vertex AI | |
| Feature store | Azure ML | SageMaker Feature Store | Vertex AI Feature Store | |
| AI-powered insights | Copilot | Q | Duet AI | |

### Governance

The governance workload can either leverage cloud specific features, open source platform or integrate with your existing platform.

| Feature | Microsoft Fabric | AWS | Google Cloud | Open Source |
| - | - | - | - | - |
| Data catalog | Purview | Glue Catalog | Data Catalog | |
| Access control | Purview | Lake Formation | IAM/Policy Tags | |
| Data lineage | Purview | Glue | Data Lineage | |
| Compliance scanning | Purview | Macie | DLP | |
| Metadata management | Purview | Glue | Dataplex | |


