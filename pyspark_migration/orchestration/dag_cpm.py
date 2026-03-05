"""
CPM workflow orchestration.

Replaces the Informatica workflow:
  cpm_newpay -> [cpm_nih, cpm_oig, cpm_cdc in parallel] ->
  [nih_transfer, oig_transfer, cdc_transfer]

Can be run standalone or integrated with Apache Airflow.
"""

import logging
from concurrent.futures import ThreadPoolExecutor, as_completed
from typing import Optional

from pyspark.sql import SparkSession

from pyspark_migration.config.db_connections import (
    OracleConnection,
    get_primary_connection,
)
from pyspark_migration.config.settings import settings
from pyspark_migration.common.notification import notify_failure, notify_success
from pyspark_migration.jobs.cpm.cpm_newpay import run_cpm_newpay
from pyspark_migration.jobs.cpm.cpm_nih import run_cpm_nih
from pyspark_migration.jobs.cpm.cpm_oig import run_cpm_oig
from pyspark_migration.jobs.cpm.cpm_cdc import run_cpm_cdc
from pyspark_migration.jobs.distribution.nih_transfer import transfer_nih_cpm
from pyspark_migration.jobs.distribution.oig_transfer import transfer_oig
from pyspark_migration.jobs.distribution.cdc_transfer import transfer_cdc

logger = logging.getLogger(__name__)


def run_cpm_workflow(
    spark: SparkSession,
    conn: Optional[OracleConnection] = None,
    skip_transfer: bool = False,
) -> bool:
    """
    Execute the full CPM workflow.

    Steps:
      1. cpm_newpay       — parse VSAM files, load staging
      2. cpm_nih / cpm_oig / cpm_cdc  — agency-specific processing (parallel)
      3. transfers         — SFTP distribution (parallel)

    Returns
    -------
    bool
        ``True`` if all steps completed successfully.
    """
    conn = conn or get_primary_connection()

    logger.info("=== CPM Workflow START ===")

    # Step 1: NEWPAY
    logger.info("Step 1: CPM NEWPAY")
    try:
        newpay_counts = run_cpm_newpay(spark, conn)
    except Exception as exc:
        logger.exception("CPM NEWPAY failed.")
        notify_failure("CPM Workflow", f"NEWPAY step failed: {exc}")
        return False

    # Step 2: Agency processing (parallel)
    logger.info("Step 2: Agency-specific processing (parallel)")
    agency_results: dict[str, dict] = {}
    errors: list[str] = []

    with ThreadPoolExecutor(max_workers=3) as executor:
        futures = {
            executor.submit(run_cpm_nih, spark, conn): "NIH",
            executor.submit(run_cpm_oig, spark, conn): "OIG",
            executor.submit(run_cpm_cdc, spark, conn): "CDC",
        }
        for future in as_completed(futures):
            agency = futures[future]
            try:
                agency_results[agency] = future.result()
            except Exception as exc:
                logger.exception("CPM %s failed.", agency)
                errors.append(f"{agency}: {exc}")

    if errors:
        notify_failure("CPM Workflow", "Agency processing errors:\n" + "\n".join(errors))
        return False

    # Step 3: Transfers
    if not skip_transfer:
        logger.info("Step 3: File transfers")
        try:
            transfer_nih_cpm("NIH_PAYROLL_MASTER.dat")
            transfer_oig("SKPAYROLL_MASTER.dat")
            transfer_cdc("WS_PAY_OUT_REC.dat")
        except Exception as exc:
            logger.exception("Transfer step failed.")
            notify_failure("CPM Workflow", f"Transfer failed: {exc}")
            return False

    notify_success("CPM Workflow")
    logger.info("=== CPM Workflow END (success) ===")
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
        "cpm",
        default_args=default_args,
        description="CPM: NEWPAY -> agency processing -> distribution",
        schedule_interval=None,
        start_date=datetime(2024, 1, 1),
        catchup=False,
        tags=["biis", "cpm"],
    )

    def _newpay(**kwargs):
        from pyspark.sql import SparkSession
        spark = SparkSession.builder.appName("cpm_newpay").getOrCreate()
        conn = get_primary_connection()
        run_cpm_newpay(spark, conn)

    def _nih(**kwargs):
        from pyspark.sql import SparkSession
        spark = SparkSession.builder.appName("cpm_nih").getOrCreate()
        conn = get_primary_connection()
        run_cpm_nih(spark, conn)

    def _oig(**kwargs):
        from pyspark.sql import SparkSession
        spark = SparkSession.builder.appName("cpm_oig").getOrCreate()
        conn = get_primary_connection()
        run_cpm_oig(spark, conn)

    def _cdc(**kwargs):
        from pyspark.sql import SparkSession
        spark = SparkSession.builder.appName("cpm_cdc").getOrCreate()
        conn = get_primary_connection()
        run_cpm_cdc(spark, conn)

    newpay_task = PythonOperator(task_id="cpm_newpay", python_callable=_newpay, dag=dag)
    nih_task = PythonOperator(task_id="cpm_nih", python_callable=_nih, dag=dag)
    oig_task = PythonOperator(task_id="cpm_oig", python_callable=_oig, dag=dag)
    cdc_task = PythonOperator(task_id="cpm_cdc", python_callable=_cdc, dag=dag)

    nih_xfer = PythonOperator(
        task_id="nih_transfer",
        python_callable=lambda: transfer_nih_cpm("NIH_PAYROLL_MASTER.dat"),
        dag=dag,
    )
    oig_xfer = PythonOperator(
        task_id="oig_transfer",
        python_callable=lambda: transfer_oig("SKPAYROLL_MASTER.dat"),
        dag=dag,
    )
    cdc_xfer = PythonOperator(
        task_id="cdc_transfer",
        python_callable=lambda: transfer_cdc("WS_PAY_OUT_REC.dat"),
        dag=dag,
    )

    newpay_task >> [nih_task, oig_task, cdc_task]  # type: ignore[operator]
    nih_task >> nih_xfer  # type: ignore[operator]
    oig_task >> oig_xfer  # type: ignore[operator]
    cdc_task >> cdc_xfer  # type: ignore[operator]

    return dag


airflow_dag = _build_airflow_dag()
