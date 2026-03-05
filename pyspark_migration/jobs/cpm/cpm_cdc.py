"""
CPM CDC — replaces m_CPM_CDC Informatica mapping.

Agency-specific processing for CDC:
  1. Read from CPM staging tables
  2. Filter for CDC agency codes
  3. Write to CPM_CDC_TBL
  4. Generate WS_PAY_OUT_REC flat file for distribution
"""

import logging
import os

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from pyspark_migration.config.db_connections import OracleConnection
from pyspark_migration.config.settings import settings

logger = logging.getLogger(__name__)

# CDC agency codes
CDC_AGENCY_CODES = ["HE75", "HE76"]


def _filter_cdc_records(df: DataFrame) -> DataFrame:
    """Filter staging records to CDC agency codes."""
    return df.filter(F.col("AGENCY_CODE").isin(CDC_AGENCY_CODES))


def run_cpm_cdc(
    spark: SparkSession,
    conn: OracleConnection,
) -> dict:
    """
    Execute the CPM CDC pipeline.

    Returns record counts.
    """
    logger.info("Starting CPM CDC processing")

    # Read from staging
    staging_df = conn.read_query(
        spark,
        "SELECT * FROM HISTDBA.CPM_YTD_DETAIL_STG_TBL "
        "WHERE LOAD_DATE = (SELECT MAX(LOAD_DATE) FROM HISTDBA.CPM_YTD_DETAIL_STG_TBL)",
    )

    # Filter to CDC
    cdc_df = _filter_cdc_records(staging_df)
    cdc_count = cdc_df.count()
    logger.info("CDC records: %d", cdc_count)

    if cdc_count == 0:
        logger.info("No CDC records to process.")
        return {"cdc_records": 0}

    # Write to CPM_CDC_TBL
    cdc_output = cdc_df.select(
        "PSEUDO_SSN", "EMPLOYEE_NAME", "AGENCY_CODE", "PAY_PLAN",
        "GRADE", "STEP", "PP_NUM", "PP_END_YEAR", "LOAD_DATE",
    )
    conn.write_table(cdc_output, "HISTDBA.CPM_CDC_TBL", mode="append")

    # Generate WS_PAY_OUT_REC flat file for distribution
    output_path = os.path.join(
        settings.cpm_out_dir, "WS_PAY_OUT_REC.dat"
    )
    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    cdc_df.select(
        "PSEUDO_SSN", "EMPLOYEE_NAME", "PAY_PLAN", "GRADE", "STEP",
        "AGENCY_CODE", "DUTY_STATION", "OCCUPATION_CODE",
        "PP_NUM", "PP_END_YEAR",
    ).coalesce(1).write.mode("overwrite").option(
        "delimiter", "|"
    ).option("header", "false").csv(output_path + "_tmp")

    logger.info("CPM CDC completed: %d records", cdc_count)
    return {"cdc_records": cdc_count}
