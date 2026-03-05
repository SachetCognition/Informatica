"""
FDA Leave Load — replaces FDA_Leave Informatica mappings.

Processes FDA-specific leave data from the DFAS MER file and loads
into the FDA leave tables in the BIIS data warehouse.
"""

import logging
import os
from typing import Optional

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import IntegerType

from pyspark_migration.config.db_connections import OracleConnection
from pyspark_migration.config.settings import settings

logger = logging.getLogger(__name__)

# FDA agency codes
FDA_AGENCY_CODES = ["HE50", "HE51"]


def _read_fda_leave_data(
    spark: SparkSession,
    conn: OracleConnection,
) -> DataFrame:
    """Read FDA leave data from the LES staging tables."""
    return conn.read_query(
        spark,
        "SELECT * FROM HISTDBA.LES_PRIMARY_DATA_TBL "
        "WHERE LOAD_DATE = (SELECT MAX(LOAD_DATE) FROM HISTDBA.LES_PRIMARY_DATA_TBL)",
    )


def _filter_fda_records(df: DataFrame) -> DataFrame:
    """Filter to FDA agency codes only."""
    return df.filter(F.col("AGENCY_CODE").isin(FDA_AGENCY_CODES))


def run_fda_leave_load(
    spark: SparkSession,
    conn: OracleConnection,
) -> dict:
    """
    Execute the FDA Leave load pipeline.

    Returns record counts.
    """
    logger.info("Starting FDA Leave Load")

    # Read from staging
    staging_df = _read_fda_leave_data(spark, conn)

    # Filter to FDA
    fda_df = _filter_fda_records(staging_df)
    fda_count = fda_df.count()
    logger.info("FDA leave records: %d", fda_count)

    if fda_count == 0:
        logger.info("No FDA leave records to process.")
        return {"fda_leave_records": 0}

    # Write to FDA leave table
    conn.write_table(fda_df, "HISTDBA.FDA_LEAVE_TBL", mode="append")

    # Generate flat file for distribution
    output_path = os.path.join(settings.cpm_out_dir, "FDA_LEAVE.dat")
    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    fda_df.select(
        "PSEUDO_SSN", "EMPLOYEE_NAME", "AGENCY_CODE",
        "PAY_PERIOD_NUM", "PAY_PERIOD_YEAR",
    ).coalesce(1).write.mode("overwrite").option(
        "delimiter", "|"
    ).option("header", "false").csv(output_path + "_tmp")

    logger.info("FDA Leave Load completed: %d records", fda_count)
    return {"fda_leave_records": fda_count}
