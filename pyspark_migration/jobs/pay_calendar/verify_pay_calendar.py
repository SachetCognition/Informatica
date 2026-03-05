"""
Verify Pay Calendar — replaces m_Pay_Calendar_Verify_Pay_Calendar.

Counts records where CURR_PP_FLAG='Y'.
  - If count != 1 → raise an exception (equivalent of Informatica ABORT).
  - If count == 1 → generate email message with current pay period info.
"""

import logging

from pyspark.sql import SparkSession

from pyspark_migration.config.db_connections import OracleConnection
from pyspark_migration.config.pay_period import build_pay_period_message
from pyspark_migration.config.settings import settings
from pyspark_migration.common.notification import send_email

logger = logging.getLogger(__name__)


class PayCalendarVerificationError(Exception):
    """Raised when exactly one current pay period is not found."""


def verify_pay_calendar(
    conn: OracleConnection,
    spark: SparkSession,
) -> dict:
    """
    Verify that exactly one pay period is marked current.

    Returns
    -------
    dict
        The current pay-period row as a dict.

    Raises
    ------
    PayCalendarVerificationError
        If the number of current pay periods is not exactly 1.
    """
    count_rows = conn.execute_sql(
        "SELECT COUNT(*) FROM HISTDBA.PAY_PERIOD WHERE CURR_PP_FLAG = 'Y'"
    )
    count = count_rows[0][0] if count_rows else 0

    if count != 1:
        msg = (
            f"Pay Calendar verification FAILED: expected exactly 1 current "
            f"pay period, found {count}."
        )
        logger.error(msg)
        raise PayCalendarVerificationError(msg)

    # Fetch the current pay period details
    df = conn.read_query(
        spark,
        "SELECT * FROM HISTDBA.PAY_PERIOD WHERE CURR_PP_FLAG = 'Y'",
    )
    row = df.collect()[0]
    pp = row.asDict()

    subject, message = build_pay_period_message(
        pp_num=pp["PP_NUM"],
        pp_end_year=pp["PP_END_YEAR"],
        pp_start_dte=pp.get("PP_START_DTE"),
        pp_end_dte=pp.get("PP_END_DTE"),
        environment=settings.environment,
    )

    send_email(subject, message)
    logger.info("Pay calendar verified: %s", subject)

    return pp
