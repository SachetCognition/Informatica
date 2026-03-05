"""
Pseudossn workflow orchestration.

Replaces the Informatica workflow:
  load_pseudossn_from_sda -> load_pseudossn_tbl -> message

Can be run standalone or integrated with Apache Airflow.
"""

import logging
from typing import Optional

from pyspark.sql import SparkSession

from pyspark_migration.config.db_connections import (
    OracleConnection,
    get_primary_connection,
)
from pyspark_migration.config.settings import settings
from pyspark_migration.common.notification import notify_failure, notify_success
from pyspark_migration.jobs.pseudossn.load_pseudossn_from_sda import (
    load_pseudossn_from_sda,
)
from pyspark_migration.jobs.pseudossn.load_pseudossn_tbl import load_pseudossn_tbl
from pyspark_migration.jobs.pseudossn.pseudossn_message import (
    generate_pseudossn_message,
)

logger = logging.getLogger(__name__)


def run_pseudossn_workflow(
    spark: SparkSession,
    conn: Optional[OracleConnection] = None,
    file_path: Optional[str] = None,
) -> bool:
    """
    Execute the full Pseudossn workflow.

    Steps:
      1. load_pseudossn_from_sda  — parse flat file, load staging
      2. load_pseudossn_tbl        — upsert into production table
      3. generate_pseudossn_message — notifications and output files

    Returns
    -------
    bool
        ``True`` if all steps completed successfully.
    """
    conn = conn or get_primary_connection()
    import os
    file_path = file_path or os.path.join(
        settings.pseudossn_dir, "PSEUDOSSN_FILE.dat"
    )

    logger.info("=== Pseudossn Workflow START ===")

    # Step 1: Load from SDA
    logger.info("Step 1: Load Pseudossn from SDA")
    try:
        counts = load_pseudossn_from_sda(spark, conn, file_path)
    except Exception as exc:
        logger.exception("Load Pseudossn from SDA failed.")
        notify_failure("Pseudossn Workflow", f"SDA load failed: {exc}")
        return False

    # Step 2: Upsert into production
    logger.info("Step 2: Load Pseudossn TBL")
    try:
        upsert_count = load_pseudossn_tbl(spark, conn)
    except Exception as exc:
        logger.exception("Load Pseudossn TBL failed.")
        notify_failure("Pseudossn Workflow", f"TBL load failed: {exc}")
        return False

    # Step 3: Generate messages
    logger.info("Step 3: Generate Pseudossn Message")
    try:
        generate_pseudossn_message(spark, conn, counts)
    except Exception as exc:
        logger.exception("Pseudossn message generation failed.")
        notify_failure("Pseudossn Workflow", f"Message generation failed: {exc}")
        return False

    notify_success("Pseudossn Workflow")
    logger.info("=== Pseudossn Workflow END (success) ===")
    return True


# ---------------------------------------------------------------------------
# Airflow DAG definition (optional)
# ---------------------------------------------------------------------------

def _build_airflow_dag():
    try:
        from airflow import DAG
        from airflow.operators.python import PythonOperator
        from datetime import datetime, timedelta
    except ImportError:
        return None

    default_args = {
        "owner": "biis-etl",
        "depends_on_past": False,
        "email": settings.default_mail_recipients,
        "email_on_failure": True,
        "retries": 1,
        "retry_delay": timedelta(minutes=5),
    }

    dag = DAG(
        "pseudossn",
        default_args=default_args,
        description="Pseudossn: SDA load -> TBL upsert -> message",
        schedule_interval=None,
        start_date=datetime(2024, 1, 1),
        catchup=False,
        tags=["biis", "pseudossn"],
    )

    def _sda_load(**kwargs):
        from pyspark.sql import SparkSession
        spark = SparkSession.builder.appName("pseudossn_sda").getOrCreate()
        conn = get_primary_connection()
        counts = load_pseudossn_from_sda(spark, conn, settings.pseudossn_dir + "/PSEUDOSSN_FILE.dat")
        kwargs["ti"].xcom_push(key="counts", value=counts)

    def _tbl_load(**kwargs):
        from pyspark.sql import SparkSession
        spark = SparkSession.builder.appName("pseudossn_tbl").getOrCreate()
        conn = get_primary_connection()
        load_pseudossn_tbl(spark, conn)

    def _message(**kwargs):
        from pyspark.sql import SparkSession
        spark = SparkSession.builder.appName("pseudossn_msg").getOrCreate()
        conn = get_primary_connection()
        counts = kwargs["ti"].xcom_pull(task_ids="load_from_sda", key="counts")
        generate_pseudossn_message(spark, conn, counts or {})

    sda_task = PythonOperator(
        task_id="load_from_sda", python_callable=_sda_load, dag=dag,
    )
    tbl_task = PythonOperator(
        task_id="load_tbl", python_callable=_tbl_load, dag=dag,
    )
    msg_task = PythonOperator(
        task_id="message", python_callable=_message, dag=dag,
    )

    sda_task >> tbl_task >> msg_task  # type: ignore[operator]

    return dag


airflow_dag = _build_airflow_dag()
