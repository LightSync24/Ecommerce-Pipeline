# Real-Time E-Commerce Analytics Pipeline

A production-grade streaming data pipeline built with open-source tools.

## Architecture
## Stack
- **Apache Kafka** — event streaming (orders, clicks, returns)
- **Apache Airflow** — pipeline orchestration
- **DuckDB** — analytical warehouse
- **dbt** — data transformations (7 models)
- **Metabase** — BI dashboards
- **Docker Compose** — containerized infrastructure

## Setup

### Prerequisites
- Docker Desktop
- Python 3.9+

### Run the pipeline

```bash
# Start all services
docker-compose up -d

# Start event producer
python3 generator/producer.py

# Run ingestion
docker exec ecommerce-pipeline-airflow-1 \
  airflow tasks test ingest_kafka_to_duckdb ingest_orders 2024-01-01

# Run dbt transformations
cd dbt_project && dbt run
```

## Dashboard
Built in Metabase showing:
- Revenue by product category
- Return rates per category
- Daily revenue summary
- 700+ order records

## Key Metrics (sample data)
- Total Revenue: $280K+
- Highest return rate: Home (57%)
- Top category: Electronics ($156K)
