"""
Set Pay Calendar — replaces m_Pay_Calendar_Set_Pay_Calendar.

Two modes:
  1. **Parameter mode**: Set CURR_PP_FLAG='Y' for a given PP_NUM / PP_END_YEAR.
  2. **Date mode**: Match current date against PP_START_DTE / PP_END_DTE range.

Algorithm:
  - First set ALL records to CURR_PP_FLAG='N'.
  - Then set the matching record to CURR_PP_FLAG='Y'.
"""

import logging
from datetime import date
from typing import Optional

from pyspark_migration.config.db_connections import OracleConnection

logger = logging.getLogger(__name__)


def set_pay_calendar(
    conn: OracleConnection,
    pp_num: Optional[int] = None,
    pp_end_year: Optional[int] = None,
) -> None:
    """
    Mark one pay-period row as current in the PAY_PERIOD table.

    Parameters
    ----------
    conn : OracleConnection
        Database connection with write privileges.
    pp_num : int, optional
        Pay period number.  If omitted, date-based matching is used.
    pp_end_year : int, optional
        Pay period end year.  Required when *pp_num* is supplied.
    """
    # Step 1: Reset all rows
    logger.info("Resetting all PAY_PERIOD rows to CURR_PP_FLAG='N'")
    conn.execute_sql("UPDATE HISTDBA.PAY_PERIOD SET CURR_PP_FLAG = 'N'")

    # Step 2: Set the matching row
    if pp_num is not None and pp_end_year is not None:
        logger.info(
            "Setting CURR_PP_FLAG='Y' for PP_NUM=%d, PP_END_YEAR=%d",
            pp_num, pp_end_year,
        )
        conn.execute_sql(
            "UPDATE HISTDBA.PAY_PERIOD "
            "SET CURR_PP_FLAG = 'Y' "
            "WHERE PP_NUM = :pp_num AND PP_END_YEAR = :pp_end_year",
            {"pp_num": pp_num, "pp_end_year": pp_end_year},
        )
    else:
        today = date.today().strftime("%Y-%m-%d")
        logger.info(
            "Setting CURR_PP_FLAG='Y' for pay period containing %s", today
        )
        conn.execute_sql(
            "UPDATE HISTDBA.PAY_PERIOD "
            "SET CURR_PP_FLAG = 'Y' "
            "WHERE PP_START_DTE <= TO_DATE(:today, 'YYYY-MM-DD') "
            "  AND PP_END_DTE  >= TO_DATE(:today, 'YYYY-MM-DD')",
            {"today": today},
        )

    logger.info("Pay calendar updated successfully.")
