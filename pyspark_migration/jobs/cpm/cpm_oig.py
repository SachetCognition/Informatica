"""
CPM OIG — replaces m_CPM_OIG Informatica mapping.

Agency-specific processing for OIG (Office of Inspector General):
  1. Read from CPM staging tables
  2. Filter for OIG agency codes
  3. Write to CPM_OIG_TBL
  4. Generate SKPAYROLL_MASTER flat file for distribution
"""

import logging
import os

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from pyspark_migration.config.db_connections import OracleConnection
from pyspark_migration.config.settings import settings

logger = logging.getLogger(__name__)

# OIG agency codes
OIG_AGENCY_CODES = ["HE90"]


def _filter_oig_records(df: DataFrame) -> DataFrame:
    """Filter staging records to OIG agency codes."""
    return df.filter(F.col("AGENCY_CODE").isin(OIG_AGENCY_CODES))


def run_cpm_oig(
    spark: SparkSession,
    conn: OracleConnection,
) -> dict:
    """
    Execute the CPM OIG pipeline.

    Returns record counts.
    """
    logger.info("Starting CPM OIG processing")

    # Read from staging
    staging_df = conn.read_query(
        spark,
        "SELECT * FROM HISTDBA.CPM_YTD_DETAIL_STG_TBL "
        "WHERE LOAD_DATE = (SELECT MAX(LOAD_DATE) FROM HISTDBA.CPM_YTD_DETAIL_STG_TBL)",
    )

    # Filter to OIG
    oig_df = _filter_oig_records(staging_df)
    oig_count = oig_df.count()
    logger.info("OIG records: %d", oig_count)

    if oig_count == 0:
        logger.info("No OIG records to process.")
        return {"oig_records": 0}

    # Write to CPM_OIG_TBL
    oig_output = oig_df.select(
        "PSEUDO_SSN", "EMPLOYEE_NAME", "AGENCY_CODE", "PAY_PLAN",
        "GRADE", "STEP", "PP_NUM", "PP_END_YEAR", "LOAD_DATE",
    )
    conn.write_table(oig_output, "HISTDBA.CPM_OIG_TBL", mode="append")

    # Generate flat file for distribution
    output_path = os.path.join(
        settings.cpm_out_dir, "SKPAYROLL_MASTER.dat"
    )
    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    oig_df.select(
        "PSEUDO_SSN", "EMPLOYEE_NAME", "PAY_PLAN", "GRADE", "STEP",
        "AGENCY_CODE", "DUTY_STATION", "OCCUPATION_CODE", "PAY_BASIS",
        "WORK_SCHEDULE", "PP_NUM", "PP_END_YEAR",
    ).coalesce(1).write.mode("overwrite").option(
        "delimiter", "|"
    ).option("header", "false").csv(output_path + "_tmp")

    logger.info("CPM OIG completed: %d records", oig_count)
    return {"oig_records": oig_count}
