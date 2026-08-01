# GCP Healthcare Data Engineering Pipeline

An end-to-end healthcare data engineering pipeline built on Google Cloud using Cloud SQL, Cloud Composer, Dataproc, PySpark, Google Cloud Storage, BigQuery, and Cloud Build. The project integrates data from multiple hospital systems and processes it through Bronze, Silver, and Gold layers.

<img width="1535" height="1024" alt="Image" src="https://github.com/user-attachments/assets/9712bd15-0fa3-4c88-ad03-7f432524c73c" />

## Project Overview

Healthcare organizations often have data distributed across multiple hospital systems with different schemas and formats.

This project builds a centralized data pipeline that extracts, processes, cleans, and transforms healthcare data into trusted analytics-ready datasets.

The pipeline provides:

- Full and incremental data loading
- Data cleaning and standardization
- Analytics-ready datasets
- Workflow orchestration
- CI/CD deployment
- Audit logging
- Data quality validation
- IAM and security-aware design

## Technology Stack

| Technology | Purpose |
|---|---|
| Python & PySpark | Data extraction and processing |
| Cloud SQL / MySQL | Source healthcare databases |
| Dataproc | Distributed Spark processing |
| Google Cloud Storage | Data lake storage |
| BigQuery | Data warehouse and analytics |
| Cloud Composer | Workflow orchestration with Airflow |
| Cloud Build | CI/CD and automated deployment |
| IAM & Service Accounts | Access control and security |
| GitHub | Source control |

## Data Architecture

### Bronze Layer

Stores raw data extracted from the source systems while preserving the original information for traceability and reprocessing.

### Silver Layer

Cleans and standardizes the data through:

- Data type conversion
- Null handling
- Duplicate removal
- Date standardization
- Schema standardization
- Data quality validation

### Gold Layer

Contains business-ready datasets for analytics and reporting, such as:

- Provider performance
- Department statistics
- Patient activity
- Healthcare transaction analysis

## Loading Strategy

The pipeline supports two loading strategies.

### Full Load

Used for tables where the complete dataset needs to be extracted from the source system.

### Incremental Load

Used for tables where only new or recently modified records need to be processed.

This approach helps reduce unnecessary data movement and processing when working with larger datasets.

## Orchestration and CI/CD

### Cloud Composer

Cloud Composer runs Apache Airflow and orchestrates the data pipeline.

It manages:

- Pipeline scheduling
- Task dependencies
- Dataproc job execution
- BigQuery transformations
- Error handling

### Cloud Build

Cloud Build provides CI/CD automation.

When code changes are pushed to GitHub, Cloud Build can automatically deploy updated:

- Airflow DAGs
- PySpark jobs
- Python libraries
- Configuration files

## Data Quality and Audit Logging

The pipeline includes data quality and audit mechanisms to improve reliability.

### Data Quality

Validation can include:

- Null checks
- Duplicate detection
- Data type validation
- Invalid date detection
- Schema validation

### Audit Logging

Pipeline execution information can include:

- Execution ID
- Source system
- Hospital
- Table name
- Load type
- Records extracted
- Records loaded
- Execution duration
- Error messages

## Security

The project follows security best practices for sensitive healthcare data:

- IAM-based access control
- Least-privilege permissions
- Service accounts for workloads
- Encryption
- Controlled access to sensitive data
- Data masking or tokenization where required

> This project is designed for educational and portfolio purposes. Healthcare data should be synthetic or appropriately anonymized.

## Project Structure

```text
GCP-Healthcare-Data-Engineering-Pipeline/
|
├── README.md
├── cloudbuild.yaml
|
├── dags/
|   └── healthcare_pipeline_dag.py
|
├── jobs/
|   └── hospital_mysql_extraction.py
|
├── libs/
|   ├── archive.py
|   ├── audit.py
|   ├── config.py
|   ├── GCSCSVReader.py
|   ├── GCSJsonWriter.py
|   ├── GCSParquetWriter.py
|   ├── logger.py
|   └── mysql_reader.py
|
├── config/
|   └── environment.yaml
|
└── sql/
    ├── bronze/
    ├── silver/
    └── gold/
```

## Key Concepts Demonstrated
```text 
- End-to-end data engineering
- GCP data services
- ETL/ELT pipelines
- PySpark
- Full and incremental loading
- Data lake and data warehouse architecture
- Cloud Composer and Airflow
- CI/CD with Cloud Build
- IAM and service accounts
- Data quality
- Audit logging
- Healthcare data governance awareness
```

## Author

Elsayed Nabil

Data Engineering | Data Management | Google Cloud
