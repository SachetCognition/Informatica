"""
Error logging to ERROR_TBL (Oracle).

Replaces Informatica error-routing transformations and the shell script
pattern::

    ERR_FLAG=`grep -i "ERROR" $logfile`

Writes error records to the ERROR_TBL table with columns:
    PROCESS_NAME, ERROR_MESSAGE, SOURCE_KEY, ERROR_DATE,
    PP_END_YEAR, PP_NUM, CYCLE_ID, ERROR_CODE
"""

import logging
from datetime import datetime
from typing import Optional

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    IntegerType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from pyspark_migration.config.db_connections import OracleConnection

logger = logging.getLogger(__name__)

# Schema for the ERROR_TBL Oracle table
ERROR_TBL_SCHEMA = StructType([
    StructField("PROCESS_NAME", StringType(), True),
    StructField("ERROR_MESSAGE", StringType(), True),
    StructField("SOURCE_KEY", StringType(), True),
    StructField("ERROR_DATE", TimestampType(), True),
    StructField("PP_END_YEAR", IntegerType(), True),
    StructField("PP_NUM", IntegerType(), True),
    StructField("CYCLE_ID", StringType(), True),
    StructField("ERROR_CODE", StringType(), True),
])


def log_error(
    spark: SparkSession,
    conn: OracleConnection,
    process_name: str,
    error_message: str,
    source_key: Optional[str] = None,
    pp_end_year: Optional[int] = None,
    pp_num: Optional[int] = None,
    cycle_id: Optional[str] = None,
    error_code: Optional[str] = None,
) -> None:
    """Write a single error record to ERROR_TBL."""
    row = [(
        process_name,
        error_message,
        source_key,
        datetime.now(),
        pp_end_year,
        pp_num,
        cycle_id,
        error_code,
    )]
    df = spark.createDataFrame(row, schema=ERROR_TBL_SCHEMA)
    conn.write_table(df, "HISTDBA.ERROR_TBL", mode="append")
    logger.error(
        "ETL Error [%s]: %s (key=%s)", process_name, error_message, source_key
    )


def log_error_dataframe(
    conn: OracleConnection,
    error_df: DataFrame,
    process_name: str,
    pp_end_year: Optional[int] = None,
    pp_num: Optional[int] = None,
    cycle_id: Optional[str] = None,
) -> None:
    """
    Write a DataFrame of error records to ERROR_TBL.

    The input *error_df* must contain at least ``ERROR_MESSAGE`` and
    ``SOURCE_KEY`` columns.  This function adds the remaining columns.
    """
    enriched = (
        error_df
        .withColumn("PROCESS_NAME", F.lit(process_name))
        .withColumn("ERROR_DATE", F.current_timestamp())
        .withColumn("PP_END_YEAR", F.lit(pp_end_year).cast(IntegerType()))
        .withColumn("PP_NUM", F.lit(pp_num).cast(IntegerType()))
        .withColumn("CYCLE_ID", F.lit(cycle_id))
    )

    # Ensure ERROR_CODE exists (default to None if not present)
    if "ERROR_CODE" not in enriched.columns:
        enriched = enriched.withColumn("ERROR_CODE", F.lit(None).cast(StringType()))

    # Select only ERROR_TBL columns in the correct order
    final = enriched.select(
        "PROCESS_NAME",
        "ERROR_MESSAGE",
        "SOURCE_KEY",
        "ERROR_DATE",
        "PP_END_YEAR",
        "PP_NUM",
        "CYCLE_ID",
        "ERROR_CODE",
    )

    conn.write_table(final, "HISTDBA.ERROR_TBL", mode="append")
    count = final.count()
    logger.error("Wrote %d error records to ERROR_TBL for %s", count, process_name)


def check_log_for_errors(log_path: str) -> bool:
    """
    Replicate the shell script ``grep -i "ERROR" $logfile`` check.

    Returns ``True`` if errors are found.
    """
    try:
        with open(log_path, "r", encoding="utf-8") as fh:
            for line in fh:
                if "ERROR" in line.upper():
                    return True
    except FileNotFoundError:
        logger.warning("Log file not found: %s", log_path)
    return False
