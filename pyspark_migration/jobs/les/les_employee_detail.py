"""
LES Employee Detail — replaces LES_EMPLOYEE_DETAIL Informatica mapping.

Processes LES employee detail records into record-type-specific tables:
  - LES_EMP_DETAIL_RECTYPE_D_TBL  (Deduction records)
  - LES_EMP_DETAIL_RECTYPE_T_TBL  (Tax records)
  - LES_EMP_DETAIL_RECTYPE_M_TBL  (Miscellaneous records)
"""

import logging

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import IntegerType

from pyspark_migration.config.db_connections import OracleConnection

logger = logging.getLogger(__name__)


def _read_les_detail(
    spark: SparkSession,
    conn: OracleConnection,
) -> DataFrame:
    """Read the latest LES employee detail records from the staging table."""
    return conn.read_query(
        spark,
        "SELECT * FROM HISTDBA.LES_EMP_DETAIL_TBL "
        "WHERE LOAD_DATE = (SELECT MAX(LOAD_DATE) FROM HISTDBA.LES_EMP_DETAIL_TBL)",
    )


def _route_by_record_type(
    df: DataFrame,
) -> tuple[DataFrame, DataFrame, DataFrame]:
    """
    Split records by RECORD_TYPE into D, T, M groups.

    Returns (deduction_df, tax_df, misc_df).
    """
    deduction_df = df.filter(F.col("RECORD_TYPE") == "D")
    tax_df = df.filter(F.col("RECORD_TYPE") == "T")
    misc_df = df.filter(F.col("RECORD_TYPE") == "M")
    return deduction_df, tax_df, misc_df


def run_les_employee_detail(
    spark: SparkSession,
    conn: OracleConnection,
) -> dict:
    """
    Execute the LES Employee Detail pipeline.

    Returns record counts by type.
    """
    logger.info("Starting LES Employee Detail processing")

    # Read detail records
    detail_df = _read_les_detail(spark, conn)
    total = detail_df.count()
    logger.info("Read %d LES detail records", total)

    if total == 0:
        logger.info("No LES detail records to process.")
        return {"deduction": 0, "tax": 0, "misc": 0}

    # Route by record type
    deduction_df, tax_df, misc_df = _route_by_record_type(detail_df)

    d_count = deduction_df.count()
    t_count = tax_df.count()
    m_count = misc_df.count()

    logger.info(
        "Record types: D=%d, T=%d, M=%d", d_count, t_count, m_count
    )

    # Write to type-specific tables
    if d_count > 0:
        conn.write_table(
            deduction_df,
            "HISTDBA.LES_EMP_DETAIL_RECTYPE_D_TBL",
            mode="append",
        )

    if t_count > 0:
        conn.write_table(
            tax_df,
            "HISTDBA.LES_EMP_DETAIL_RECTYPE_T_TBL",
            mode="append",
        )

    if m_count > 0:
        conn.write_table(
            misc_df,
            "HISTDBA.LES_EMP_DETAIL_RECTYPE_M_TBL",
            mode="append",
        )

    logger.info("LES Employee Detail completed")
    return {"deduction": d_count, "tax": t_count, "misc": m_count}
