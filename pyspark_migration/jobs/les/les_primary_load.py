"""
LES Primary Load — replaces LES primary data loading Informatica mapping.

Pipeline:
  1. Read DFAS VSAM leave files
  2. Parse multi-record-type files
  3. Apply PSEUDOSSN lookup
  4. Load LES_PRIMARY_DATA_TBL, LES_HEADER_TBL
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


def _read_les_file(
    spark: SparkSession,
    file_path: str,
) -> tuple[DataFrame, DataFrame]:
    """
    Read LES VSAM file and split into header and detail records.

    Returns (header_df, detail_df).
    """
    raw = spark.read.text(file_path)
    typed = raw.withColumn("RECORD_TYPE", F.substring("value", 1, 1))

    header_df = typed.filter(F.col("RECORD_TYPE") == "1").select(
        F.trim(F.substring("value", 2, 4)).alias("AGENCY_CODE"),
        F.trim(F.substring("value", 6, 8)).alias("CYCLE_DATE"),
        F.trim(F.substring("value", 14, 8)).alias("RECORD_COUNT"),
    )

    detail_df = typed.filter(F.col("RECORD_TYPE") != "1").select(
        F.trim(F.substring("value", 1, 1)).alias("RECORD_TYPE"),
        F.trim(F.substring("value", 2, 9)).alias("SSN"),
        F.trim(F.substring("value", 11, 30)).alias("EMPLOYEE_NAME"),
        F.trim(F.substring("value", 41, 4)).alias("AGENCY_CODE"),
    )

    return header_df, detail_df


def _apply_pseudossn_lookup(
    df: DataFrame,
    spark: SparkSession,
    conn: OracleConnection,
) -> DataFrame:
    """Join with PSEUDOSSN_TBL to anonymize SSNs."""
    pseudo_df = conn.read_query(
        spark,
        "SELECT PSEUDO_SSN, PSEUDO_SSN AS MATCHED_SSN FROM HISTDBA.PSEUDOSSN_TBL",
    )
    joined = df.join(
        pseudo_df,
        df["SSN"] == pseudo_df["MATCHED_SSN"],
        "left",
    ).drop("MATCHED_SSN")

    return joined.withColumn(
        "PSEUDO_SSN",
        F.coalesce(F.col("PSEUDO_SSN"), F.col("SSN")),
    )


def run_les_primary_load(
    spark: SparkSession,
    conn: OracleConnection,
    file_path: Optional[str] = None,
) -> dict:
    """
    Execute the LES primary data load pipeline.

    Returns record counts.
    """
    data_dir = os.path.join(settings.data_dir, "in", "LES")
    les_path = file_path or os.path.join(data_dir, "PC_DOEMER_LES.TXT")

    logger.info("Starting LES Primary Load from %s", les_path)

    # Read and parse
    header_df, detail_df = _read_les_file(spark, les_path)
    header_count = header_df.count()
    detail_count = detail_df.count()
    logger.info("LES records: headers=%d, details=%d", header_count, detail_count)

    # Apply PSEUDOSSN lookup
    detail_df = _apply_pseudossn_lookup(detail_df, spark, conn)

    # Get current pay period
    pp_df = conn.read_query(
        spark,
        "SELECT PP_NUM, PP_END_YEAR FROM HISTDBA.PAY_PERIOD WHERE CURR_PP_FLAG = 'Y'",
    )
    pp_rows = pp_df.collect()
    pp_num = pp_rows[0]["PP_NUM"] if pp_rows else 0
    pp_end_year = pp_rows[0]["PP_END_YEAR"] if pp_rows else 0

    # Enrich with pay period and load date
    detail_df = (
        detail_df
        .withColumn("PAY_PERIOD_NUM", F.lit(pp_num).cast(IntegerType()))
        .withColumn("PAY_PERIOD_YEAR", F.lit(pp_end_year).cast(IntegerType()))
        .withColumn("LOAD_DATE", F.current_timestamp())
    )

    # Write to LES_PRIMARY_DATA_TBL
    primary_output = detail_df.select(
        "PSEUDO_SSN", "EMPLOYEE_NAME", "AGENCY_CODE",
        "PAY_PERIOD_NUM", "PAY_PERIOD_YEAR", "LOAD_DATE",
    )
    conn.write_table(primary_output, "HISTDBA.LES_PRIMARY_DATA_TBL", mode="append")

    # Write header to LES_HEADER_TBL
    header_output = header_df.withColumn(
        "PAY_PERIOD_NUM", F.lit(pp_num).cast(IntegerType())
    ).withColumn(
        "PAY_PERIOD_YEAR", F.lit(pp_end_year).cast(IntegerType())
    ).withColumn("LOAD_DATE", F.current_timestamp())
    conn.write_table(header_output, "HISTDBA.LES_HEADER_TBL", mode="append")

    logger.info("LES Primary Load completed: %d records", detail_count)
    return {"headers": header_count, "details": detail_count}
