from datetime import datetime, timedelta

from airflow import DAG
from airflow.providers.google.cloud.operators.bigquery import BigQueryInsertJobOperator
from google.cloud import storage

# ==============================================================================
# Configuration
# ==============================================================================

PROJECT_ID = "hospital-data-pipeline-502112"
LOCATION = "US"

BUCKET_NAME = "healthcare-bucket-22032"

BRONZE_SQL_FILE = "pq/bronze.sql"
SILVER_SQL_FILE = "pq/silver.sql"
GOLD_SQL_FILE = "pq/gold.sql"

# ==============================================================================
# Helper Function
# ==============================================================================

def read_sql_from_gcs(bucket_name, blob_name):
    client = storage.Client(project=PROJECT_ID)
    bucket = client.bucket(bucket_name)
    blob = bucket.blob(blob_name)
    return blob.download_as_text()


BRONZE_QUERY = read_sql_from_gcs(BUCKET_NAME, BRONZE_SQL_FILE)
SILVER_QUERY = read_sql_from_gcs(BUCKET_NAME, SILVER_SQL_FILE)
GOLD_QUERY = read_sql_from_gcs(BUCKET_NAME, GOLD_SQL_FILE)


# ==============================================================================
# Default Arguments
# ==============================================================================

default_args = {
    "owner": "Elsayed",
    "depends_on_past": False,
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}


# ==============================================================================
# DAG
# ==============================================================================

with DAG(
    dag_id="bronze_silver_gold_pipeline",
    description="Execute Bronze, Silver and gold BigQuery SQL scripts",
    start_date=datetime(2026, 1, 1),
    schedule="@daily",
    catchup=False,
    default_args=default_args,
    tags=["healthcare", "bigquery", "bronze", "silver","gold"],
) as dag:

    bronze_layer = BigQueryInsertJobOperator(
        task_id="bronze_layer",
        project_id=PROJECT_ID,
        location=LOCATION,
        configuration={
            "query": {
                "query": BRONZE_QUERY,
                "useLegacySql": False,
                "priority": "BATCH",
            }
        },
    )

    silver_layer = BigQueryInsertJobOperator(
        task_id="silver_layer",
        project_id=PROJECT_ID,
        location=LOCATION,
        configuration={
            "query": {
                "query": SILVER_QUERY,
                "useLegacySql": False,
                "priority": "BATCH",
            }
        },
    )


    gold_layer = BigQueryInsertJobOperator(
            task_id="silver_layer",
            project_id=PROJECT_ID,
            location=LOCATION,
            configuration={
                "query": {
                    "query": GOLD_QUERY,
                    "useLegacySql": False,
                    "priority": "BATCH",
                }
            },
        )

    bronze_layer >> silver_layer >> gold_layer