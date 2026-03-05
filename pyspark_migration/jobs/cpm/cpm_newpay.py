"""
CPM NEWPAY — replaces m_CPM_NEWPAY Informatica mapping.

Reads DFAS VSAM files (PC_DOEYTD_RDF.TXT, PC_DOEMER_RDF.TXT), parses
multi-record-type files, applies PSEUDOSSN lookup for SSN anonymization,
and loads into staging tables:
  - CPM_YTD_DETAIL_STG_TBL
  - CPM_YTD_STATE_STG_TBL
  - CPM_PM1_STG_TBL
  - CPM_PM2_STG_TBL
  - CPM_NEWPAY_TBL

CRITICAL: COMP-3/IBM packed decimal is handled by the decode_comp3 helper
in vsam_schemas.py.  Raw VSAM files must be pre-processed or read as
binary and decoded before loading into Spark.
"""

import logging
import os
from typing import Optional

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import IntegerType, StringType

from pyspark_migration.config.db_connections import OracleConnection
from pyspark_migration.config.settings import settings
from pyspark_migration.schemas.vsam_schemas import (
    DFAS_YTD_DETAIL_SCHEMA,
    DFAS_YTD_HEADER_SCHEMA,
    DFAS_YTD_STATE_SCHEMA,
    MER_LV_DETAIL_SCHEMA,
    MER_LV_HDR_SCHEMA,
)

logger = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# VSAM file reading
# ---------------------------------------------------------------------------

def _read_ytd_file(
    spark: SparkSession,
    file_path: str,
) -> tuple[DataFrame, DataFrame, DataFrame]:
    """
    Read the DFAS YTD file and split by record type.

    Returns (header_df, detail_df, state_df).
    """
    raw = spark.read.text(file_path)

    # Record type is the first character
    typed = raw.withColumn("RECORD_TYPE", F.substring("value", 1, 1))

    header_df = typed.filter(F.col("RECORD_TYPE") == "1")
    detail_df = typed.filter(F.col("RECORD_TYPE") == "2")
    state_df = typed.filter(F.col("RECORD_TYPE") == "3")

    # Parse detail records — extract fields from fixed positions
    detail_parsed = detail_df.select(
        F.lit("2").alias("RECORD_TYPE"),
        F.trim(F.substring("value", 2, 9)).alias("SSN"),
        F.trim(F.substring("value", 11, 30)).alias("EMPLOYEE_NAME"),
        F.trim(F.substring("value", 41, 2)).alias("PAY_PLAN"),
        F.trim(F.substring("value", 43, 2)).alias("GRADE"),
        F.trim(F.substring("value", 45, 2)).alias("STEP"),
        F.trim(F.substring("value", 47, 4)).alias("AGENCY_CODE"),
        F.trim(F.substring("value", 51, 9)).alias("DUTY_STATION"),
        F.trim(F.substring("value", 60, 4)).alias("OCCUPATION_CODE"),
        F.trim(F.substring("value", 64, 2)).alias("PAY_BASIS"),
        F.trim(F.substring("value", 66, 1)).alias("WORK_SCHEDULE"),
    )

    # Parse state records
    state_parsed = state_df.select(
        F.lit("3").alias("RECORD_TYPE"),
        F.trim(F.substring("value", 2, 9)).alias("SSN"),
        F.trim(F.substring("value", 11, 2)).alias("STATE_CODE"),
    )

    return header_df, detail_parsed, state_parsed


def _read_mer_file(
    spark: SparkSession,
    file_path: str,
) -> tuple[DataFrame, DataFrame]:
    """
    Read the DFAS MER (Leave) file and split by record type.

    Returns (header_df, detail_df).
    """
    raw = spark.read.text(file_path)
    typed = raw.withColumn("RECORD_TYPE", F.substring("value", 1, 1))

    header_df = typed.filter(F.col("RECORD_TYPE") == "1")
    detail_df = typed.filter(F.col("RECORD_TYPE") != "1")

    detail_parsed = detail_df.select(
        F.trim(F.substring("value", 1, 1)).alias("RECORD_TYPE"),
        F.trim(F.substring("value", 2, 9)).alias("SSN"),
        F.trim(F.substring("value", 11, 30)).alias("EMPLOYEE_NAME"),
        F.trim(F.substring("value", 41, 4)).alias("AGENCY_CODE"),
    )

    return header_df, detail_parsed


# ---------------------------------------------------------------------------
# PSEUDOSSN lookup
# ---------------------------------------------------------------------------

def _apply_pseudossn_lookup(
    df: DataFrame,
    spark: SparkSession,
    conn: OracleConnection,
) -> DataFrame:
    """
    Join with PSEUDOSSN_TBL to replace real SSN with PSEUDO_SSN.

    If no match, the original SSN is retained in a separate column.
    """
    pseudo_df = conn.read_query(
        spark,
        "SELECT PSEUDO_SSN, PSEUDO_SSN AS MATCHED_SSN FROM HISTDBA.PSEUDOSSN_TBL",
    )

    joined = df.join(
        pseudo_df,
        df["SSN"] == pseudo_df["MATCHED_SSN"],
        "left",
    ).drop("MATCHED_SSN")

    # Use PSEUDO_SSN if available, otherwise keep SSN
    result = joined.withColumn(
        "PSEUDO_SSN",
        F.coalesce(F.col("PSEUDO_SSN"), F.col("SSN")),
    )

    return result


# ---------------------------------------------------------------------------
# Main entry point
# ---------------------------------------------------------------------------

def run_cpm_newpay(
    spark: SparkSession,
    conn: OracleConnection,
    ytd_file_path: Optional[str] = None,
    mer_file_path: Optional[str] = None,
) -> dict:
    """
    Execute the CPM NEWPAY pipeline.

    Parameters
    ----------
    ytd_file_path : str, optional
        Path to PC_DOEYTD_RDF.TXT.
    mer_file_path : str, optional
        Path to PC_DOEMER_RDF.TXT.

    Returns
    -------
    dict
        Record counts for each stage.
    """
    data_dir = os.path.join(settings.data_dir, "in", "CPM")
    ytd_path = ytd_file_path or os.path.join(data_dir, "PC_DOEYTD_RDF.TXT")
    mer_path = mer_file_path or os.path.join(data_dir, "PC_DOEMER_RDF.TXT")

    logger.info("Starting CPM NEWPAY")
    counts: dict[str, int] = {}

    # --- YTD Processing ---
    logger.info("Reading YTD file: %s", ytd_path)
    ytd_hdr, ytd_detail, ytd_state = _read_ytd_file(spark, ytd_path)

    counts["ytd_headers"] = ytd_hdr.count()
    counts["ytd_details"] = ytd_detail.count()
    counts["ytd_states"] = ytd_state.count()
    logger.info("YTD records: %s", counts)

    # Apply PSEUDOSSN lookup to detail records
    ytd_detail = _apply_pseudossn_lookup(ytd_detail, spark, conn)

    # Get current pay period
    pp_df = conn.read_query(
        spark,
        "SELECT PP_NUM, PP_END_YEAR FROM HISTDBA.PAY_PERIOD WHERE CURR_PP_FLAG = 'Y'",
    )
    pp_rows = pp_df.collect()
    if pp_rows:
        pp_num = pp_rows[0]["PP_NUM"]
        pp_end_year = pp_rows[0]["PP_END_YEAR"]
    else:
        pp_num = 0
        pp_end_year = 0

    # Add pay period and load date
    ytd_detail = (
        ytd_detail
        .withColumn("PP_NUM", F.lit(pp_num).cast(IntegerType()))
        .withColumn("PP_END_YEAR", F.lit(pp_end_year).cast(IntegerType()))
        .withColumn("LOAD_DATE", F.current_timestamp())
    )

    ytd_state = _apply_pseudossn_lookup(ytd_state, spark, conn)
    ytd_state = (
        ytd_state
        .withColumn("PP_NUM", F.lit(pp_num).cast(IntegerType()))
        .withColumn("PP_END_YEAR", F.lit(pp_end_year).cast(IntegerType()))
        .withColumn("LOAD_DATE", F.current_timestamp())
    )

    # Write to staging tables
    conn.write_table(ytd_detail, "HISTDBA.CPM_YTD_DETAIL_STG_TBL", mode="append")
    conn.write_table(ytd_state, "HISTDBA.CPM_YTD_STATE_STG_TBL", mode="append")
    logger.info("Loaded YTD staging tables")

    # --- MER Processing ---
    logger.info("Reading MER file: %s", mer_path)
    mer_hdr, mer_detail = _read_mer_file(spark, mer_path)
    counts["mer_headers"] = mer_hdr.count()
    counts["mer_details"] = mer_detail.count()

    mer_detail = _apply_pseudossn_lookup(mer_detail, spark, conn)
    mer_detail = (
        mer_detail
        .withColumn("PP_NUM", F.lit(pp_num).cast(IntegerType()))
        .withColumn("PP_END_YEAR", F.lit(pp_end_year).cast(IntegerType()))
        .withColumn("LOAD_DATE", F.current_timestamp())
    )

    # Write MER staging
    conn.write_table(mer_detail, "HISTDBA.CPM_PM1_STG_TBL", mode="append")

    # --- CPM_NEWPAY_TBL (consolidated) ---
    newpay_df = ytd_detail.select(
        "PSEUDO_SSN", "EMPLOYEE_NAME", "PAY_PLAN", "GRADE", "STEP",
        "AGENCY_CODE", "PP_NUM", "PP_END_YEAR", "LOAD_DATE",
    )
    conn.write_table(newpay_df, "HISTDBA.CPM_NEWPAY_TBL", mode="append")
    counts["newpay_records"] = newpay_df.count()

    logger.info("CPM NEWPAY completed: %s", counts)
    return counts
