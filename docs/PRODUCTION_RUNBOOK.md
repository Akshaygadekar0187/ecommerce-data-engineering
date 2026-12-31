
# Ecommerce Data Engineering Platform
## Production Monitoring and Operations Runbook

## 1. Project Overview

This project implements an end-to-end Ecommerce Data Engineering Platform.

The platform integrates:
- Python ETL
- Apache Spark
- Apache Airflow
- dbt
- DuckDB
- MinIO Object Storage
- MySQL
- Prometheus
- Grafana

The objective is to ingest, process, transform, store and monitor ecommerce datasets.

## 2. Data Architecture

The platform follows a layered data architecture.

### Bronze Layer
Stores ingested source data.

### Silver Layer
Stores cleaned and validated datasets.

### Gold Layer
Stores business-ready analytical datasets.

Examples:
- Customer sales
- Product sales
- Order analytics
- Customer rankings

## 3. Data Processing

### Python ETL
Responsible for data ingestion, transformation and loading.

### Apache Spark
Processes larger datasets and generates analytical outputs.

### dbt
Manages SQL transformations and warehouse models.

### DuckDB
Provides analytical query execution and local warehouse storage.

## 4. Workflow Orchestration

Apache Airflow manages scheduled data workflows.

Responsibilities:
- DAG execution
- Task dependencies
- Retry handling
- Failure tracking
- Pipeline execution monitoring

## 5. Storage

MinIO provides S3-compatible object storage.

Bucket:
ecommerce-data

Storage layers:
- bronze/
- silver/
- gold/

## 6. Monitoring Architecture

Prometheus collects metrics from monitoring exporters.

Grafana visualizes operational metrics and alert states.

### Monitoring Components

| Component | Port |
|---|---:|
| Prometheus | 9090 |
| Node Exporter | 9100 |
| StatsD Exporter | 9102 |
| Freshness Exporter | 9200 |

### Freshness Exporter

Script:
monitoring/freshness_exporter.py

Systemd service:
ecommerce-freshness-exporter

Refresh interval:
60 seconds

Prometheus scrape interval:
30 seconds

Endpoints:
- /health
- /metrics

## 7. Dataset Freshness Monitoring

Seven datasets are monitored:

### Silver
- silver_orders
- silver_order_items

SLA: 1 hour

### Python Gold
- python_gold_customer_sales
- python_gold_product_sales

SLA: 2 hours

### Spark Gold
- spark_gold_customer_sales
- spark_gold_product_sales
- spark_gold_order_analytics

SLA: 2 hours

### Exported Metrics

- ecommerce_dataset_last_modified_timestamp
- ecommerce_dataset_freshness_seconds
- ecommerce_dataset_freshness_status
- ecommerce_dataset_file_count
- ecommerce_dataset_freshness_sla_seconds

Freshness status:
- 1 = Fresh
- 0 = Stale or missing

## 8. Prometheus Alert Rules

Configured alerts:

1. EcommerceDatasetStale
2. EcommerceDatasetMissing
3. EcommerceFreshnessExporterDown

Severity:
- Warning
- Critical

## 9. Grafana Dashboard

Dashboard:
Ecommerce Data Platform - Freshness Monitoring

Dashboard panels:
1. Dataset Freshness
2. Stale Dataset Count
3. Fresh Dataset Count
4. SLA Compliance
5. Dataset File Counts
6. Freshness vs SLA

## 10. Operational Commands

### Start Freshness Exporter

sudo systemctl start ecommerce-freshness-exporter

### Stop Freshness Exporter

sudo systemctl stop ecommerce-freshness-exporter

### Restart Freshness Exporter

sudo systemctl restart ecommerce-freshness-exporter

### View Exporter Logs

sudo journalctl -u ecommerce-freshness-exporter -n 50 --no-pager

### Check Prometheus Targets

curl -s http://localhost:9090/api/v1/targets

### Check Freshness Metrics

curl -s http://localhost:9200/metrics

### Check Exporter Health

curl http://localhost:9200/health

### Validate Prometheus Configuration

sudo promtool check config /etc/prometheus/prometheus.yml

## 11. Failure Handling and Recovery

### Exporter Failure
1. Check systemd service status.
2. Inspect exporter logs.
3. Restart the service if necessary.
4. Confirm Prometheus target recovery.

### Dataset Missing
1. Identify the affected dataset.
2. Check upstream ingestion.
3. Check ETL or Spark execution.
4. Restore the dataset through the appropriate pipeline.
5. Confirm freshness metrics recover.

### SLA Breach
1. Identify the stale dataset.
2. Inspect the latest file modification timestamp.
3. Review Airflow task execution.
4. Resolve the upstream processing issue.

## 12. Production Considerations

- Use environment variables for credentials.
- Avoid storing secrets in Git.
- Configure service restart policies.
- Monitor pipeline execution and data freshness.
- Maintain data quality checks.
- Configure alert notification channels.
- Maintain backups of important datasets and configurations.

## 13. Project Outcome

The platform demonstrates practical experience with:

- Data ingestion and ETL
- Distributed data processing
- Data warehouse modelling
- Workflow orchestration
- Object storage
- Monitoring and observability
- SLA-based alerting
- Linux service management
- Failure recovery
