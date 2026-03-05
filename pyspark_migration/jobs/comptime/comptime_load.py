"""
COMPTIME Load — replaces wf_COMPTIME_Load Informatica workflow.

Processes compensatory time data and loads into the COMPTIME table.
"""

import logging
from typing import Optional

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import IntegerType

from pyspark_migration.config.db_connections import OracleConnection

logger = logging.getLogger(__name__)


def _read_comptime_source(
    spark: SparkSession,
    conn: OracleConnection,
) -> DataFrame:
    """Read compensatory time data from the leave staging tables."""
    return conn.read_query(
        spark,
        "SELECT * FROM HISTDBA.LES_PRIMARY_DATA_TBL "
        "WHERE LOAD_DATE = (SELECT MAX(LOAD_DATE) FROM HISTDBA.LES_PRIMARY_DATA_TBL) "
        "AND COMP_TIME_BAL IS NOT NULL",
    )


def _transform_comptime(df: DataFrame) -> DataFrame:
    """Apply COMPTIME-specific transformations."""
    return df.select(
        "PSEUDO_SSN",
        "EMPLOYEE_NAME",
        "COMP_TIME_BAL",
        F.col("PAY_PERIOD_NUM").alias("PP_NUM"),
        F.col("PAY_PERIOD_YEAR").alias("PP_END_YEAR"),
        "LOAD_DATE",
    )


def run_comptime_load(
    spark: SparkSession,
    conn: OracleConnection,
) -> dict:
    """
    Execute the COMPTIME load pipeline.

    Returns record counts.
    """
    logger.info("Starting COMPTIME Load")

    # Read source data
    source_df = _read_comptime_source(spark, conn)
    source_count = source_df.count()
    logger.info("COMPTIME source records: %d", source_count)

    if source_count == 0:
        logger.info("No COMPTIME records to process.")
        return {"comptime_records": 0}

    # Transform
    comptime_df = _transform_comptime(source_df)

    # Write to COMPTIME table
    conn.write_table(comptime_df, "HISTDBA.COMPTIME_TBL", mode="append")

    logger.info("COMPTIME Load completed: %d records", source_count)
    return {"comptime_records": source_count}
