"""
LES workflow orchestration.

Replaces the Informatica workflow:
  les_primary_load -> les_employee_detail -> nih_les_transfer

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
from pyspark_migration.jobs.les.les_primary_load import run_les_primary_load
from pyspark_migration.jobs.les.les_employee_detail import run_les_employee_detail
from pyspark_migration.jobs.distribution.nih_transfer import transfer_nih_les

logger = logging.getLogger(__name__)


def run_les_workflow(
    spark: SparkSession,
    conn: Optional[OracleConnection] = None,
    skip_transfer: bool = False,
) -> bool:
    """
    Execute the full LES workflow.

    Steps:
      1. les_primary_load     — parse VSAM, load primary data
      2. les_employee_detail   — split by record type (D/T/M)
      3. nih_les_transfer      — SFTP distribution

    Returns
    -------
    bool
        ``True`` if all steps completed successfully.
    """
    conn = conn or get_primary_connection()

    logger.info("=== LES Workflow START ===")

    # Step 1: Primary Load
    logger.info("Step 1: LES Primary Load")
    try:
        primary_counts = run_les_primary_load(spark, conn)
    except Exception as exc:
        logger.exception("LES Primary Load failed.")
        notify_failure("LES Workflow", f"Primary Load failed: {exc}")
        return False

    # Step 2: Employee Detail
    logger.info("Step 2: LES Employee Detail")
    try:
        detail_counts = run_les_employee_detail(spark, conn)
    except Exception as exc:
        logger.exception("LES Employee Detail failed.")
        notify_failure("LES Workflow", f"Employee Detail failed: {exc}")
        return False

    # Step 3: Transfer
    if not skip_transfer:
        logger.info("Step 3: NIH LES Transfer")
        try:
            transfer_nih_les("LES_OUTPUT.dat")
        except Exception as exc:
            logger.exception("NIH LES Transfer failed.")
            notify_failure("LES Workflow", f"Transfer failed: {exc}")
            return False

    notify_success("LES Workflow")
    logger.info("=== LES Workflow END (success) ===")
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
        "les",
        default_args=default_args,
        description="LES: primary load -> employee detail -> transfer",
        schedule_interval=None,
        start_date=datetime(2024, 1, 1),
        catchup=False,
        tags=["biis", "les"],
    )

    def _primary(**kwargs):
        from pyspark.sql import SparkSession
        spark = SparkSession.builder.appName("les_primary").getOrCreate()
        conn = get_primary_connection()
        run_les_primary_load(spark, conn)

    def _detail(**kwargs):
        from pyspark.sql import SparkSession
        spark = SparkSession.builder.appName("les_detail").getOrCreate()
        conn = get_primary_connection()
        run_les_employee_detail(spark, conn)

    primary_task = PythonOperator(
        task_id="les_primary_load", python_callable=_primary, dag=dag,
    )
    detail_task = PythonOperator(
        task_id="les_employee_detail", python_callable=_detail, dag=dag,
    )
    transfer_task = PythonOperator(
        task_id="nih_les_transfer",
        python_callable=lambda: transfer_nih_les("LES_OUTPUT.dat"),
        dag=dag,
    )

    primary_task >> detail_task >> transfer_task  # type: ignore[operator]

    return dag


airflow_dag = _build_airflow_dag()
