"""The DAG: tells Airflow WHAT to run and in WHAT ORDER. The real work lives in /scripts."""
"""
NairaWatch Pipeline DAG
Runs every day: extract -> transform -> validate -> load
"""
from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator

# --- DAG Settings ---
default_args = {
    "owner": "nairawatch",
    "depends_on_past": False,
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=1),
}

# Paths INSIDE the Docker container
# In your docker-compose.yml, you map ./scripts -> /opt/airflow/scripts
SCRIPTS_DIR = "/opt/airflow/script"

with DAG(
    dag_id="nairawatch_pipeline",
    default_args=default_args,
    description="Daily pipeline: Fetch USD/NGN, EUR/NGN, GBP/NGN -> Tansform -> Validate -> Load to Postgres",
    schedule_interval="@daily",  # Runs once a day, change to "@hourly" if you want hourly
    start_date=datetime(2026, 11, 30),
    catchup=False,  # Don't backfill old dates
    tags=["nairawatch", "fx", "etl"],
) as dag:

    # 1. EXTRACT - Pull from Alpha Vantage -> data/raw/*.json
    extract_task = BashOperator(
        task_id="extract",
        bash_command=f"python {SCRIPTS_DIR}/extract.py",
    )

    # 2. TRANSFORM - Clean raw JSON -> data/clean/*.parquet
    transform_task = BashOperator(
        task_id="transform",
        bash_command=f"python {SCRIPTS_DIR}/transform.py",
    )

    # 3. VALIDATE - Check clean data, fail if bad
    # If this fails, load will NOT run - that's the point
    validate_task = BashOperator(
        task_id="validate",
        bash_command=f"python {SCRIPTS_DIR}/validate.py",
    )

    # 4. LOAD - Parquet -> PostgreSQL (naira_rates table)
    load_task = BashOperator(
        task_id="load",
        bash_command=f"python {SCRIPTS_DIR}/load.py",
    )

    # --- Order ---
    extract_task >> transform_task >> validate_task >> load_task
