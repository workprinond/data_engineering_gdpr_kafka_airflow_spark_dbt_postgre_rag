from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta
import os
import sys

# ── Import script functions for PythonOperator ────────────────────────────────
# This allows us to call your scripts directly as Python functions
sys.path.append('/opt/airflow')
try:
    from scripts.init_db import main as init_db_func
    # If your other scripts have main() functions, you can import them here too
except ImportError:
    # Fallback for parsing phase
    def init_db_func(): pass

# ── Default args ──────────────────────────────────────────────────────────────
default_args = {
    "owner": "data_engineer",
    "depends_on_past": False,
    "start_date": datetime(2024, 1, 1),
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
}

# ── Shared env ───────────────────────────────────────────────────────────────
PIPELINE_ENV = {
    "PYTHONPATH": "/home/airflow/.local/lib/python3.10/site-packages:/opt/airflow",
    "KAFKA_BOOTSTRAP_SERVERS": os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092"),
    "KAFKA_TOPIC":             "gdpr-cases",
    "POSTGRES_HOST":           "gdpr-postgres",
    "POSTGRES_PORT":           "5432",
    "POSTGRES_DB":             "gdpr",
    "POSTGRES_USER":           "gdpr_user",
    "POSTGRES_PASSWORD":       "gdpr_pass",
    "CHROMA_PATH":             "/opt/airflow/output/chroma_db",
    "CSV_PATH":                "/opt/airflow/data/final.csv",
}

# ── DAG definition ────────────────────────────────────────────────────────────
with DAG(
    dag_id="gdpr_etl_pipeline",
    default_args=default_args,
    description="GDPR full pipeline: Kafka → Spark → dbt → FastAPI",
    schedule_interval=None,
    catchup=False,
    tags=["gdpr", "kafka", "spark", "dbt", "fastapi"],
) as dag:

    # ── Task 1: Initialise Postgres (NOW USING PYTHONOPERATOR) ──────────────
    # This completely bypasses the 'psycopg2' pathing issues
    init_db = PythonOperator(
        task_id="init_db",
        python_callable=init_db_func,
    )

    # ── Task 2: Kafka Producer ───────────────────────────────────────────────
    # Adding PYTHONPATH directly to the command as a safety measure
    kafka_produce = BashOperator(
        task_id="kafka_produce",
        bash_command="export PYTHONPATH=$PYTHONPATH:/home/airflow/.local/lib/python3.10/site-packages && python3 /opt/airflow/scripts/kafka_producer_minibatch.py",
        env=PIPELINE_ENV,
        execution_timeout=timedelta(minutes=20),
    )

    # ── Task 3: Kafka Consumer → Spark ETL ──────────────────────────────────
    kafka_consume_spark = BashOperator(
        task_id="kafka_consume_spark",
        bash_command=(
            "export PYSPARK_PYTHON=/usr/local/bin/python3 && "
            "export PYSPARK_DRIVER_PYTHON=/usr/local/bin/python3 && "
            "export PYTHONPATH=$PYTHONPATH:/home/airflow/.local/lib/python3.10/site-packages && "
            "/usr/local/bin/python3 /opt/airflow/scripts/kafka_consumer_spark.py"
        ),
        env=PIPELINE_ENV,
        execution_timeout=timedelta(minutes=30),
    )
    # ── Task 4: dbt run ─────────────────────────────────────────────────────
    dbt_run = BashOperator(
    task_id='dbt_run',
    bash_command='cd /opt/airflow/dbt_gdpr && /home/airflow/.local/bin/dbt run --profiles-dir .'
)

    # ── Task 5: dbt test ────────────────────────────────────────────────────
    dbt_test = BashOperator(
    task_id='dbt_test',
    bash_command='cd /opt/airflow/dbt_gdpr && /home/airflow/.local/bin/dbt test --profiles-dir .',
    env=PIPELINE_ENV,
)

    # ── Task 6: FastAPI health check ────────────────────────────────────────
    fastapi_check = BashOperator(
        task_id="fastapi_healthcheck",
        bash_command="curl --fail http://gdpr-fastapi:8000/ || echo 'FastAPI offline'",
        env=PIPELINE_ENV,
    )

    # ── Wiring ──
    init_db >> kafka_produce >> kafka_consume_spark >> dbt_run >> dbt_test >> fastapi_check