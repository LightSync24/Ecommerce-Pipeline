import json
import logging
from datetime import datetime, timedelta

import duckdb
from airflow import DAG
from airflow.operators.python import PythonOperator
from kafka import KafkaConsumer

KAFKA_BROKER   = "kafka:29092"
DUCKDB_PATH    = "/opt/airflow/data/warehouse.duckdb"
CONSUMER_GROUP = "airflow-ingest"
MAX_MESSAGES   = 200
POLL_TIMEOUT   = 5

log = logging.getLogger(__name__)

def get_db():
    con = duckdb.connect(DUCKDB_PATH)
    con.execute("CREATE SCHEMA IF NOT EXISTS raw")
    return con

def ensure_tables(con):
    con.execute("""
        CREATE TABLE IF NOT EXISTS raw.raw_orders (
            event_id     VARCHAR,
            event_ts     TIMESTAMP,
            customer_id  VARCHAR,
            product_id   VARCHAR,
            product_name VARCHAR,
            category     VARCHAR,
            quantity     INTEGER,
            unit_price   DOUBLE,
            amount       DOUBLE,
            status       VARCHAR,
            ingested_at  TIMESTAMP DEFAULT current_timestamp
        )
    """)
    con.execute("""
        CREATE TABLE IF NOT EXISTS raw.raw_clicks (
            event_id     VARCHAR,
            event_ts     TIMESTAMP,
            customer_id  VARCHAR,
            product_id   VARCHAR,
            product_name VARCHAR,
            category     VARCHAR,
            page         VARCHAR,
            session_id   VARCHAR,
            device       VARCHAR,
            ingested_at  TIMESTAMP DEFAULT current_timestamp
        )
    """)
    con.execute("""
        CREATE TABLE IF NOT EXISTS raw.raw_returns (
            event_id      VARCHAR,
            event_ts      TIMESTAMP,
            customer_id   VARCHAR,
            order_id      VARCHAR,
            product_id    VARCHAR,
            category      VARCHAR,
            refund_amount DOUBLE,
            reason        VARCHAR,
            ingested_at   TIMESTAMP DEFAULT current_timestamp
        )
    """)

def ingest_topic(topic: str):
    log.info(f"Ingesting topic: {topic}")
    consumer = KafkaConsumer(
        topic,
        bootstrap_servers=KAFKA_BROKER,
        group_id=CONSUMER_GROUP,
        auto_offset_reset="earliest",
        enable_auto_commit=True,
        value_deserializer=lambda v: json.loads(v.decode("utf-8")),
        consumer_timeout_ms=POLL_TIMEOUT * 1000,
        max_poll_records=MAX_MESSAGES,
    )
    rows  = []
    count = 0
    for message in consumer:
        event = message.value
        count += 1
        if topic == "orders":
            rows.append((
                event.get("event_id"), event.get("event_ts"),
                event.get("customer_id"), event.get("product_id"),
                event.get("product_name"), event.get("category"),
                event.get("quantity"), event.get("unit_price"),
                event.get("amount"), event.get("status"),
            ))
        elif topic == "clicks":
            rows.append((
                event.get("event_id"), event.get("event_ts"),
                event.get("customer_id"), event.get("product_id"),
                event.get("product_name"), event.get("category"),
                event.get("page"), event.get("session_id"),
                event.get("device"),
            ))
        elif topic == "returns":
            rows.append((
                event.get("event_id"), event.get("event_ts"),
                event.get("customer_id"), event.get("order_id"),
                event.get("product_id"), event.get("category"),
                event.get("refund_amount"), event.get("reason"),
            ))
        if count >= MAX_MESSAGES:
            break
    consumer.close()

    if not rows:
        log.info(f"No new messages in {topic} — skipping insert")
        return

    con = get_db()
    ensure_tables(con)
    if topic == "orders":
        con.executemany("""
            INSERT INTO raw.raw_orders
              (event_id,event_ts,customer_id,product_id,product_name,
               category,quantity,unit_price,amount,status)
            VALUES (?,?,?,?,?,?,?,?,?,?)
        """, rows)
    elif topic == "clicks":
        con.executemany("""
            INSERT INTO raw.raw_clicks
              (event_id,event_ts,customer_id,product_id,product_name,
               category,page,session_id,device)
            VALUES (?,?,?,?,?,?,?,?,?)
        """, rows)
    elif topic == "returns":
        con.executemany("""
            INSERT INTO raw.raw_returns
              (event_id,event_ts,customer_id,order_id,product_id,
               category,refund_amount,reason)
            VALUES (?,?,?,?,?,?,?,?)
        """, rows)
    con.close()
    log.info(f"Inserted {len(rows)} rows into raw.raw_{topic}")

def log_summary():
    con = get_db()
    ensure_tables(con)
    for t in ["raw_orders", "raw_clicks", "raw_returns"]:
        n = con.execute(f"SELECT COUNT(*) FROM raw.{t}").fetchone()[0]
        log.info(f"raw.{t}: {n:,} rows")
    con.close()

default_args = {
    "owner": "airflow",
    "retries": 0,
}

with DAG(
    dag_id="ingest_kafka_to_duckdb",
    description="Consume Kafka events and write to DuckDB",
    schedule_interval=timedelta(minutes=5),
    start_date=datetime(2024, 1, 1),
    catchup=False,
    default_args=default_args,
    tags=["ecommerce", "ingestion"],
) as dag:

    ingest_orders = PythonOperator(
        task_id="ingest_orders",
        python_callable=ingest_topic,
        op_kwargs={"topic": "orders"},
    )
    ingest_clicks = PythonOperator(
        task_id="ingest_clicks",
        python_callable=ingest_topic,
        op_kwargs={"topic": "clicks"},
    )
    ingest_returns = PythonOperator(
        task_id="ingest_returns",
        python_callable=ingest_topic,
        op_kwargs={"topic": "returns"},
    )
    summary = PythonOperator(
        task_id="log_summary",
        python_callable=log_summary,
    )

    ingest_orders >> ingest_clicks >> ingest_returns >> summary