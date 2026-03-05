"""
Pay period configuration and lookup utilities.

Provides helpers to resolve the current pay period from the PAY_PERIOD
Oracle table based on either explicit parameters or the current date.
"""

from datetime import date, datetime
from typing import Optional

from pyspark.sql import SparkSession

from pyspark_migration.config.db_connections import OracleConnection


def get_current_pay_period(
    conn: OracleConnection,
    spark: SparkSession,
    pp_num: Optional[int] = None,
    pp_end_year: Optional[int] = None,
) -> dict:
    """
    Return a dict with the current pay period details.

    If *pp_num* and *pp_end_year* are supplied the lookup is direct;
    otherwise the row whose date range contains today is returned.

    Keys: PP_NUM, PP_END_YEAR, PP_START_DTE, PP_END_DTE, PAY_DTE,
          LV_NUM, LV_YEAR, CURR_PP_FLAG
    """
    if pp_num is not None and pp_end_year is not None:
        query = (
            f"SELECT * FROM HISTDBA.PAY_PERIOD "
            f"WHERE PP_NUM = {pp_num} AND PP_END_YEAR = {pp_end_year}"
        )
    else:
        today = date.today().strftime("%Y-%m-%d")
        query = (
            f"SELECT * FROM HISTDBA.PAY_PERIOD "
            f"WHERE PP_START_DTE <= TO_DATE('{today}', 'YYYY-MM-DD') "
            f"  AND PP_END_DTE  >= TO_DATE('{today}', 'YYYY-MM-DD')"
        )

    df = conn.read_query(spark, query)
    rows = df.collect()
    if not rows:
        raise ValueError("No matching pay period found.")

    row = rows[0]
    return row.asDict()


def format_pp_num(pp_num: int) -> str:
    """Return the pay period number zero-padded to 2 digits."""
    return str(pp_num).zfill(2)


def build_pay_period_message(
    pp_num: int,
    pp_end_year: int,
    pp_start_dte: datetime,
    pp_end_dte: datetime,
    environment: str = "Prod",
) -> tuple[str, str]:
    """
    Build the email subject and body for pay-calendar notifications.

    Returns (subject, message).
    """
    env_map = {"Dev": "Dev: ", "Test": "Test: ", "Prod": "Prod: "}
    env_label = env_map.get(environment, "")

    pp_str = format_pp_num(pp_num)
    subject = (
        f"{env_label}Pay Calendar Process Completed Successfully for: "
        f"{pp_end_year}-{pp_str}"
    )

    start_str = pp_start_dte.strftime("%m/%d/%Y") if pp_start_dte else "N/A"
    end_str = pp_end_dte.strftime("%m/%d/%Y") if pp_end_dte else "N/A"

    message = (
        f"Current Pay Period = {pp_str}\n"
        f"Begin Date         = {start_str}\n"
        f"End Date           = {end_str}"
    )
    return subject, message
