"""
EHRP2BIIS workflow orchestration.

Replaces the Informatica workflow:
  preload -> action_stage_load -> ehrp2biis_update -> afterload

Can be run standalone or integrated with Apache Airflow.
"""

import logging
from typing import Optional

from pyspark.sql import SparkSession

from pyspark_migration.config.db_connections import (
    OracleConnection,
    get_primary_connection,
    get_secondary_connection,
)
from pyspark_migration.config.settings import settings
from pyspark_migration.common.notification import notify_failure, notify_success
from pyspark_migration.jobs.ehrp2biis.preload import run_preload
from pyspark_migration.jobs.ehrp2biis.action_stage_load import run_action_stage_load
from pyspark_migration.jobs.ehrp2biis.ehrp2biis_update import run_ehrp2biis_update
from pyspark_migration.jobs.ehrp2biis.afterload import run_afterload

logger = logging.getLogger(__name__)


def run_ehrp2biis_workflow(
    spark: SparkSession,
    conn: Optional[OracleConnection] = None,
) -> bool:
    """
    Execute the full EHRP2BIIS workflow.

    Steps:
      1. preload          — execute step01 SQL
      2. action_stage_load — execute action_stage_load SQL
      3. ehrp2biis_update  — PySpark ETL from PS_GVT_JOB
      4. afterload         — post-processing SQL

    Returns
    -------
    bool
        ``True`` if all steps completed successfully.
    """
    conn = conn or get_primary_connection()
    secondary_conn = get_secondary_connection()

    logger.info("=== EHRP2BIIS Workflow START ===")

    # Step 1: Preload
    logger.info("Step 1: Preload")
    if not run_preload():
        logger.error("Preload failed — aborting workflow.")
        notify_failure("EHRP2BIIS Workflow", "Preload step failed.")
        return False

    # Step 2: Action Stage Load
    logger.info("Step 2: Action Stage Load")
    if not run_action_stage_load():
        logger.error("Action Stage Load failed — aborting workflow.")
        notify_failure("EHRP2BIIS Workflow", "Action Stage Load step failed.")
        return False

    # Step 3: EHRP2BIIS Update (PySpark ETL)
    logger.info("Step 3: EHRP2BIIS Update")
    try:
        count = run_ehrp2biis_update(spark, conn)
        logger.info("EHRP2BIIS Update processed %d records", count)
    except Exception as exc:
        logger.exception("EHRP2BIIS Update failed.")
        notify_failure("EHRP2BIIS Workflow", f"Update step failed: {exc}")
        return False

    # Step 4: Afterload
    logger.info("Step 4: Afterload")
    if not run_afterload(conn):
        logger.error("Afterload failed.")
        notify_failure("EHRP2BIIS Workflow", "Afterload step failed.")
        return False

    notify_success("EHRP2BIIS Workflow")
    logger.info("=== EHRP2BIIS Workflow END (success) ===")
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
        "ehrp2biis",
        default_args=default_args,
        description="EHRP2BIIS ETL: preload -> stage -> update -> afterload",
        schedule_interval=None,
        start_date=datetime(2024, 1, 1),
        catchup=False,
        tags=["biis", "ehrp2biis"],
    )

    preload_task = PythonOperator(
        task_id="preload", python_callable=run_preload, dag=dag,
    )
    stage_task = PythonOperator(
        task_id="action_stage_load",
        python_callable=run_action_stage_load, dag=dag,
    )

    def _update(**kwargs):
        from pyspark.sql import SparkSession
        spark = SparkSession.builder.appName("ehrp2biis_update").getOrCreate()
        conn = get_primary_connection()
        run_ehrp2biis_update(spark, conn)

    update_task = PythonOperator(
        task_id="ehrp2biis_update", python_callable=_update, dag=dag,
    )

    def _afterload(**kwargs):
        conn = get_primary_connection()
        run_afterload(conn)

    afterload_task = PythonOperator(
        task_id="afterload", python_callable=_afterload, dag=dag,
    )

    preload_task >> stage_task >> update_task >> afterload_task  # type: ignore[operator]

    return dag


airflow_dag = _build_airflow_dag()
