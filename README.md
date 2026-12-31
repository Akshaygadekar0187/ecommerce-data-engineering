# Ecommerce Data Engineering Platform

An end-to-end data engineering project demonstrating modern data engineering concepts, including API ingestion, data lake architecture, distributed processing, data warehousing, analytics engineering, workflow orchestration, and monitoring.

## Project Overview

This project implements an automated e-commerce data pipeline that extracts order data from an API, processes it through Bronze, Silver, and Gold layers, stores datasets in MinIO, and creates analytical models using dbt and DuckDB.

## Architecture

```text
E-commerce API
      |
      v
API Ingestion
      |
      v
Bronze Layer (Raw JSON)
      |
      v
Silver Layer (Cleaned Parquet)
      |
      v
Data Quality Validation
      |
      v
Gold Layer (Business Analytics)
      |
      +-----------> MinIO Object Storage
      |
      v
Apache Spark Processing
      |
      v
dbt + DuckDB Analytics
      |
      v
Business Reporting

Apache Airflow - Workflow Orchestration
Prometheus - Metrics Collection
Grafana - Monitoring and Dashboards
```

## Technology Stack

- Python
- Apache Airflow
- Apache Spark (PySpark)
- SQL
- MySQL
- MinIO
- Parquet
- dbt
- DuckDB
- Prometheus
- Grafana
- Linux (Ubuntu on WSL2)
- Git and GitHub

## Key Features

- Automated API data ingestion.
- Bronze, Silver, and Gold data lake architecture.
- Data cleaning and transformation.
- Data quality validation.
- Distributed data processing using PySpark.
- Parquet-based analytical datasets.
- Object storage using MinIO.
- Data warehouse and analytical models using dbt and DuckDB.
- Workflow scheduling and orchestration using Apache Airflow.
- Pipeline monitoring using Prometheus and Grafana.
- Data freshness monitoring and custom metrics.
- Logging and pipeline failure handling.

## Project Structure

```text
ecommerce-data-platform/
|
|-- ingestion/
|-- scripts/
|-- spark/
|-- monitoring/
|-- dags/
|-- dbt/
|-- storage/
|-- docs/
|-- requirements.txt
|-- .gitignore
|-- README.md
```

Note: The directory structure above is a high-level overview. Refer to the actual project directories for the complete implementation.

## Data Pipeline Layers

### Bronze
Stores raw API ingestion data in JSON format.

### Silver
Cleans, transforms, and validates the ingested datasets.

### Gold
Creates business-ready analytical datasets such as customer sales, product sales, and rankings.

## Monitoring

The project uses:

- Apache Airflow for DAG execution and pipeline status.
- Prometheus for metrics collection.
- Grafana for monitoring dashboards.
- Custom Python exporter for data freshness monitoring.

## Execution Environment

Developed and tested using Ubuntu on WSL2 with Windows 10.

## Project Goals

- Build practical end-to-end data engineering experience.
- Understand modern data lake and warehouse architectures.
- Implement automated ETL workflows.
- Develop data quality and monitoring capabilities.
- Demonstrate production-oriented engineering practices.

## Author

Akshay

