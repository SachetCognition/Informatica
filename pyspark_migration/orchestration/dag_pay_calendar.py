"""
Pay Calendar workflow orchestration.

Replaces the Informatica workflow: set_pay_calendar -> verify_pay_calendar.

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
from pyspark_migration.jobs.pay_calendar.set_pay_calendar import set_pay_calendar
from pyspark_migration.jobs.pay_calendar.verify_pay_calendar import (
    verify_pay_calendar,
)

logger = logging.getLogger(__name__)


def run_pay_calendar_workflow(
    spark: SparkSession,
    conn: Optional[OracleConnection] = None,
    pp_num: Optional[int] = None,
    pp_end_year: Optional[int] = None,
) -> dict:
    """
    Execute the full pay calendar workflow.

    Steps:
      1. set_pay_calendar  — mark the current pay period
      2. verify_pay_calendar — verify exactly one is marked, send notification

    Parameters
    ----------
    spark : SparkSession
    conn : OracleConnection, optional
        Falls back to the primary connection.
    pp_num, pp_end_year : int, optional
        Explicit pay period.  If omitted, date-based matching is used.

    Returns
    -------
    dict
        The current pay-period row.
    """
    conn = conn or get_primary_connection()

    logger.info("=== Pay Calendar Workflow START ===")

    # Step 1
    logger.info("Step 1: Set Pay Calendar")
    set_pay_calendar(conn, pp_num=pp_num, pp_end_year=pp_end_year)

    # Step 2
    logger.info("Step 2: Verify Pay Calendar")
    result = verify_pay_calendar(conn, spark)

    logger.info("=== Pay Calendar Workflow END ===")
    return result


# ---------------------------------------------------------------------------
# Airflow DAG definition (optional — only used when Airflow is available)
# ---------------------------------------------------------------------------

def _build_airflow_dag():
    """Build an Airflow DAG for the pay calendar workflow."""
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
        "pay_calendar",
        default_args=default_args,
        description="Set and verify the current pay period",
        schedule_interval=None,  # Triggered manually or by upstream
        start_date=datetime(2024, 1, 1),
        catchup=False,
        tags=["biis", "pay_calendar"],
    )

    def _set_task(**kwargs):
        from pyspark.sql import SparkSession
        spark = SparkSession.builder.appName("pay_calendar_set").getOrCreate()
        conn = get_primary_connection()
        pp_num = kwargs.get("params", {}).get("pp_num")
        pp_end_year = kwargs.get("params", {}).get("pp_end_year")
        set_pay_calendar(conn, pp_num=pp_num, pp_end_year=pp_end_year)

    def _verify_task(**kwargs):
        from pyspark.sql import SparkSession
        spark = SparkSession.builder.appName("pay_calendar_verify").getOrCreate()
        conn = get_primary_connection()
        verify_pay_calendar(conn, spark)

    set_task = PythonOperator(
        task_id="set_pay_calendar",
        python_callable=_set_task,
        dag=dag,
    )

    verify_task = PythonOperator(
        task_id="verify_pay_calendar",
        python_callable=_verify_task,
        dag=dag,
    )

    set_task >> verify_task  # type: ignore[operator]

    return dag


airflow_dag = _build_airflow_dag()
