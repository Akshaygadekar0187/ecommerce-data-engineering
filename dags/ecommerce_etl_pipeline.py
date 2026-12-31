
import os
import shlex
import logging

from pathlib import Path
from datetime import datetime, timezone, timedelta

import pendulum

from airflow.sdk import DAG
from airflow.providers.standard.operators.bash import BashOperator


# --------------------------------------------------
# CONFIGURATION
# --------------------------------------------------

PROJECT_DIR = Path(
    os.environ.get(
        "ECOMMERCE_PROJECT_DIR",
        str(Path.home() / "data-engineering/ecommerce-data-platform")
    )
).expanduser().resolve()

PYTHON = os.environ.get(
    "ECOMMERCE_PYTHON",
    str(PROJECT_DIR / "venv/bin/python")
)

DBT = os.environ.get(
    "DBT_EXECUTABLE",
    str(Path.home() / ".local/bin/dbt")
)

DBT_DIR = Path(
    os.environ.get(
        "DBT_PROJECT_DIR",
        str(PROJECT_DIR / "ecommerce_dbt")
    )
).expanduser().resolve()

ALERT_LOG = Path.home() / "airflow" / "logs" / "ecommerce_alerts.log"
ALERT_LOG.parent.mkdir(parents=True, exist_ok=True)

PROJECT = shlex.quote(str(PROJECT_DIR))
PYTHON_CMD = shlex.quote(PYTHON)
DBT_CMD = shlex.quote(DBT)
DBT_PROJECT = shlex.quote(str(DBT_DIR))


# --------------------------------------------------
# LOGGING AND ALERT CALLBACKS
# --------------------------------------------------

logger = logging.getLogger(__name__)


def write_alert(message):
    timestamp = datetime.now(timezone.utc).isoformat()

    with ALERT_LOG.open("a", encoding="utf-8") as file:
        file.write(f"{timestamp} | {message}\n")


def task_retry_alert(context):
    ti = context.get("task_instance")
    exception = context.get("exception")

    message = (
        f"RETRY | DAG={ti.dag_id} | TASK={ti.task_id} "
        f"| TRY={ti.try_number} | ERROR={exception}"
    )

    write_alert(message)
    logger.warning(message)


def task_failure_alert(context):
    ti = context.get("task_instance")
    exception = context.get("exception")

    message = (
        f"FINAL FAILURE | DAG={ti.dag_id} | TASK={ti.task_id} "
        f"| RUN={ti.run_id} | ERROR={exception}"
    )

    write_alert(message)
    logger.error(message)


# --------------------------------------------------
# DEFAULT ARGUMENTS
# --------------------------------------------------

default_args = {
    "owner": "data-engineering",
    "retries": 2,
    "retry_delay": timedelta(minutes=2),
    "on_retry_callback": task_retry_alert,
    "on_failure_callback": task_failure_alert,
}


# --------------------------------------------------
# DAG DEFINITION
# --------------------------------------------------

with DAG(
    dag_id="ecommerce_etl_pipeline",
    description="Ecommerce ETL pipeline with data quality validation",
    default_args=default_args,
    start_date=pendulum.datetime(2026, 12, 22, tz="UTC"),
    schedule="0 2 * * *",
    catchup=False,
    max_active_runs=1,
    tags=["ecommerce", "etl", "minio", "data-quality"],
) as dag:

    ingestion = BashOperator(
        task_id="api_ingestion",
        bash_command=f"""
        set -euo pipefail
        cd {PROJECT}
        {PYTHON_CMD} ingestion/api_ingestion.py
        """,
        env={"PYTHONUNBUFFERED": "1"},
    )

    silver = BashOperator(
        task_id="silver_transformation",
        bash_command=f"""
        set -euo pipefail
        cd {PROJECT}
        {PYTHON_CMD} scripts/transform_to_parquet.py
        """,
        env={"PYTHONUNBUFFERED": "1"},
    )

    validate_silver = BashOperator(
        task_id="validate_silver",
        bash_command=f"""
        set -euo pipefail
        cd {PROJECT}
        {PYTHON_CMD} scripts/validate_silver.py
        """,
        env={"PYTHONUNBUFFERED": "1"},
    )

    gold = BashOperator(
        task_id="gold_transformation",
        bash_command=f"""
        set -euo pipefail
        cd {PROJECT}
        {PYTHON_CMD} scripts/create_gold.py
        """,
        env={"PYTHONUNBUFFERED": "1"},
    )

    minio_upload = BashOperator(
        task_id="minio_upload",
        bash_command=f"""
        set -euo pipefail
        cd {PROJECT}
        {PYTHON_CMD} scripts/upload_to_minio.py
        """,
        env={"PYTHONUNBUFFERED": "1"},
    )

    dbt_run = BashOperator(
        task_id="dbt_run",
        bash_command=f"""
        set -euo pipefail
        cd {DBT_PROJECT}
        {DBT_CMD} run --target dev
        """,
        env={"PYTHONUNBUFFERED": "1"},
    )

    dbt_test = BashOperator(
        task_id="dbt_test",
        bash_command=f"""
        set -euo pipefail
        cd {DBT_PROJECT}
        {DBT_CMD} test --target dev
        """,
        env={"PYTHONUNBUFFERED": "1"},
    )

    ingestion >> silver >> validate_silver >> gold >> minio_upload >> dbt_run >> dbt_test
