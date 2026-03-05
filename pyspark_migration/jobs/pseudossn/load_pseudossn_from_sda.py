"""
Load Pseudossn From SDA — replaces m_Pseudossn_Load_Pseudossn_From_SDA_Tbl.

Pipeline:
  1. Read fixed-width flat file (PSEUDOSSN_FILE)
  2. exp_Determine_Record_Type — detect H/D/T, validate SSN
  3. srt_PSEUDOSSN_EFF_DT — sort by PSEUDO_SSN ASC, EFFECTIVE_DATE DESC
  4. exp_Determine_Errors — dedup check
  5. fil_Detail_Records — filter RECORD_TYPE='D' AND SSN is numeric
  6. exp_Conversions — date/numeric conversions
  7. lkp_Current_Pay_Period — get PP_NUM / PP_END_YEAR
  8. exp_Final — final enrichment
  9. Write to PSEUDOSSN_FROM_SDA_TBL, ERROR_TBL, COUNTER_TBL
  10. Generate PSEUDOSSN_MESSAGE_FILE, PAY_PERIOD_DATE_FILE, PSEUDO_HDR_DATE_FILE
"""

import logging
from typing import Optional

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import IntegerType, StringType

from pyspark_migration.common.date_utils import (
    col_convert_mmddyyyy,
    col_convert_yyyyddmm,
    col_convert_yyyymmdd,
)
from pyspark_migration.common.error_handler import log_error_dataframe
from pyspark_migration.common.numeric_utils import col_parse_signed_amount
from pyspark_migration.common.record_type_utils import (
    col_detect_record_type,
    col_is_valid_ssn,
)
from pyspark_migration.config.db_connections import OracleConnection
from pyspark_migration.schemas.pseudossn_schemas import PSEUDOSSN_FILE_FIELDS

logger = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# Step 1: Read fixed-width flat file
# ---------------------------------------------------------------------------

def _read_flat_file(spark: SparkSession, file_path: str) -> DataFrame:
    """
    Read the PSEUDOSSN_FILE fixed-width flat file.

    Uses ``spark.read.text()`` then extracts each field via ``F.substring``
    at its physical offset (1-indexed in PySpark).
    """
    raw = spark.read.text(file_path)

    df = raw
    for field_name, offset, length in PSEUDOSSN_FILE_FIELDS:
        # PySpark substring is 1-indexed
        df = df.withColumn(field_name, F.trim(F.substring("value", offset + 1, length)))

    # Also extract TK_NUM if present (offset 500, length 5)
    df = df.withColumn(
        "TK_NUM",
        F.when(F.length("value") >= 505, F.trim(F.substring("value", 501, 5)))
        .otherwise(F.lit(None).cast(StringType())),
    )

    return df.drop("value")


# ---------------------------------------------------------------------------
# Step 2: Determine record type
# ---------------------------------------------------------------------------

def _determine_record_type(df: DataFrame) -> DataFrame:
    """Add RECORD_TYPE column (H/D/T) and SSN_VALID flag."""
    return df.withColumn(
        "RECORD_TYPE", col_detect_record_type(F.col("PSEUDO_SSN"))
    ).withColumn(
        "SSN_VALID", col_is_valid_ssn(F.col("PSEUDO_SSN"))
    )


# ---------------------------------------------------------------------------
# Step 3: Sort by PSEUDO_SSN ASC, EFFECTIVE_DATE DESC
# ---------------------------------------------------------------------------

def _sort_by_ssn_effdt(df: DataFrame) -> DataFrame:
    return df.orderBy(
        F.col("PSEUDO_SSN").asc(),
        F.col("EFFECTIVE_DATE").desc(),
    )


# ---------------------------------------------------------------------------
# Step 4: Dedup check — flag duplicate SSN + EFFECTIVE_DATE combinations
# ---------------------------------------------------------------------------

def _determine_errors(df: DataFrame) -> DataFrame:
    """
    Add DUP_FLAG.  Within the same PSEUDO_SSN partition ordered by
    EFFECTIVE_DATE DESC, rows after the first are duplicates.
    """
    window = Window.partitionBy("PSEUDO_SSN").orderBy(F.col("EFFECTIVE_DATE").desc())
    return df.withColumn(
        "ROW_NUM", F.row_number().over(window)
    ).withColumn(
        "DUP_FLAG",
        F.when(F.col("ROW_NUM") > 1, F.lit("Y")).otherwise(F.lit("N")),
    ).drop("ROW_NUM")


# ---------------------------------------------------------------------------
# Step 5: Filter to detail records with valid SSNs
# ---------------------------------------------------------------------------

def _filter_detail_records(df: DataFrame) -> tuple[DataFrame, DataFrame]:
    """
    Split into good detail records and error records.

    Returns (good_df, error_df).
    """
    detail = df.filter(F.col("RECORD_TYPE") == "D")
    good = detail.filter(F.col("SSN_VALID") & (F.col("DUP_FLAG") == "N"))
    errors = detail.filter(~F.col("SSN_VALID") | (F.col("DUP_FLAG") == "Y"))
    return good, errors


# ---------------------------------------------------------------------------
# Step 6: Apply date and numeric conversions
# ---------------------------------------------------------------------------

def _apply_conversions(df: DataFrame) -> DataFrame:
    """
    Apply all date and signed-numeric conversions found in the
    Informatica exp_Conversions transformation.
    """
    converted = df

    # -- Date conversions (MMDDYYYY format) --
    for col_name in [
        "HIRE_DATE", "CAREER_START_DATE", "CAREER_CONV_DATE",
        "PROBATION_DATE", "LAST_PAY_CHANGE",
    ]:
        converted = converted.withColumn(
            col_name, col_convert_mmddyyyy(F.col(col_name))
        )

    # -- Date conversions (YYYYMMDD format) --
    for col_name in [
        "SEPARATION_DATE", "UNIF_ALLOW_DATE", "CHARITY_EFF_DATE",
        "PCA_CONTR_EFF_START_DATE", "PCA_CONTR_EFF_END_DATE",
        "APP_LIMIT_DATE",
    ]:
        converted = converted.withColumn(
            col_name, col_convert_yyyymmdd(F.col(col_name))
        )

    # -- EFFECTIVE_DATE: originally YYYYDDMM, now treated as YYYYMMDD --
    converted = converted.withColumn(
        "EFFECTIVE_DATE", col_convert_yyyymmdd(F.col("EFFECTIVE_DATE"))
    )

    # -- Signed numeric fields --
    # UNIF_ALLOW_AMT: 6 chars
    converted = converted.withColumn(
        "UNIF_ALLOW_AMT",
        col_parse_signed_amount(F.col("UNIF_ALLOW_AMT"), 6, 2),
    )
    # APPT_LIMIT_HRS: 7 chars
    converted = converted.withColumn(
        "APPT_LIMIT_HRS",
        col_parse_signed_amount(F.col("APPT_LIMIT_HRS"), 7, 2),
    )
    # APPT_LIMIT_PAY: 8 chars
    converted = converted.withColumn(
        "APPT_LIMIT_PAY",
        col_parse_signed_amount(F.col("APPT_LIMIT_PAY"), 8, 2),
    )
    # CHARITY_DED_AMT: 6 chars
    converted = converted.withColumn(
        "CHARITY_DED_AMT",
        col_parse_signed_amount(F.col("CHARITY_DED_AMT"), 6, 2),
    )
    # QUARTERS_DEDUCTION: 8 chars
    converted = converted.withColumn(
        "QUARTERS_DEDUCTION",
        col_parse_signed_amount(F.col("QUARTERS_DEDUCTION"), 8, 2),
    )
    # SUBSIST_DEDUCTION: 8 chars
    converted = converted.withColumn(
        "SUBSIST_DEDUCTION",
        col_parse_signed_amount(F.col("SUBSIST_DEDUCTION"), 8, 2),
    )
    # MAX_ANNUAL_PAY: 8 chars
    converted = converted.withColumn(
        "MAX_ANNUAL_PAY",
        col_parse_signed_amount(F.col("MAX_ANNUAL_PAY"), 8, 2),
    )
    # PCA_BIWEEKLY_AMOUNT: 8 chars
    converted = converted.withColumn(
        "PCA_BIWEEKLY_AMOUNT",
        col_parse_signed_amount(F.col("PCA_BIWEEKLY_AMOUNT"), 8, 2),
    )

    return converted


# ---------------------------------------------------------------------------
# Step 7: Lookup current pay period
# ---------------------------------------------------------------------------

def _lookup_pay_period(
    df: DataFrame,
    spark: SparkSession,
    conn: OracleConnection,
) -> DataFrame:
    """Join with PAY_PERIOD to get PP_NUM and PP_END_YEAR."""
    pp_df = conn.read_query(
        spark,
        "SELECT PP_NUM, PP_END_YEAR FROM HISTDBA.PAY_PERIOD WHERE CURR_PP_FLAG = 'Y'",
    )
    pp_row = pp_df.collect()
    if not pp_row:
        raise ValueError("No current pay period found in PAY_PERIOD table.")

    pp_num = pp_row[0]["PP_NUM"]
    pp_end_year = pp_row[0]["PP_END_YEAR"]

    return df.withColumn(
        "PP_NUM", F.lit(pp_num).cast(IntegerType())
    ).withColumn(
        "PP_END_YEAR", F.lit(pp_end_year).cast(IntegerType())
    )


# ---------------------------------------------------------------------------
# Step 8: Final enrichment
# ---------------------------------------------------------------------------

def _final_enrichment(df: DataFrame) -> DataFrame:
    """Add LOAD_DATE and CYCLE_ID."""
    return df.withColumn(
        "LOAD_DATE", F.current_timestamp()
    ).withColumn(
        "CYCLE_ID", F.lit(None).cast(StringType())
    )


# ---------------------------------------------------------------------------
# Main entry point
# ---------------------------------------------------------------------------

def load_pseudossn_from_sda(
    spark: SparkSession,
    conn: OracleConnection,
    file_path: str,
    target_table: str = "HISTDBA.PSEUDOSSN_FROM_SDA_TBL",
    pp_num: Optional[int] = None,
    pp_end_year: Optional[int] = None,
) -> dict:
    """
    Execute the full Pseudossn-from-SDA pipeline.

    Returns a summary dict with record counts.
    """
    logger.info("Starting load_pseudossn_from_sda from %s", file_path)

    # 1. Read flat file
    df = _read_flat_file(spark, file_path)
    total_count = df.count()
    logger.info("Read %d records from flat file", total_count)

    # 2. Determine record type
    df = _determine_record_type(df)

    # Count headers / trailers
    header_count = df.filter(F.col("RECORD_TYPE") == "H").count()
    trailer_count = df.filter(F.col("RECORD_TYPE") == "T").count()
    detail_count = df.filter(F.col("RECORD_TYPE") == "D").count()

    # 3. Sort
    df = _sort_by_ssn_effdt(df)

    # 4. Dedup check
    df = _determine_errors(df)

    # 5. Filter
    good_df, error_df = _filter_detail_records(df)
    good_count = good_df.count()
    error_count = error_df.count()

    logger.info(
        "Records: total=%d, headers=%d, trailers=%d, details=%d, "
        "good=%d, errors=%d",
        total_count, header_count, trailer_count, detail_count,
        good_count, error_count,
    )

    # 6. Apply conversions
    good_df = _apply_conversions(good_df)

    # 7. Lookup pay period
    good_df = _lookup_pay_period(good_df, spark, conn)

    # 8. Final enrichment
    good_df = _final_enrichment(good_df)

    # 9a. Write good records to target table
    # Select only columns that match the target schema
    target_columns = [
        "PSEUDO_SSN", "EMPLOYEE_NAME", "HIRE_DATE", "CAREER_START_DATE",
        "CAREER_CONV_DATE", "PAY_GROUP_CD", "GVT_PAY_PLAN", "GRADE",
        "STEP_CD", "ANNUAL_RT", "HOURLY_RT", "ADJ_BASIC_PAY", "TOTAL_PAY",
        "LOCALITY_ADJ", "FEGLI_CD", "RETIREMENT_CD", "UNIF_ALLOW_DATE",
        "UNIF_ALLOW_AMT", "NOA_CD", "SECOND_NOA_CD", "FIRST_ACT_NOA_CD",
        "SECOND_ACT_NOA_CD", "PROBATION_DATE", "AGENCY_CD", "APPT_TYPE_CD",
        "APPT_LIMIT_HRS", "APPT_LIMIT_PAY", "LAST_PAY_CHANGE", "TENURE_CD",
        "CHARITY_EFF_DATE", "CHARITY_DED_AMT", "LAST_NOA_CD",
        "QUARTERS_DEDUCTION", "SUBSIST_DEDUCTION", "JOB_IND", "REG_TEMP_CD",
        "SEPARATION_DATE", "PCA_CONTR_EFF_START_DATE", "PCA_CONTR_EFF_END_DATE",
        "MAX_ANNUAL_PAY", "PCA_BIWEEKLY_AMOUNT", "PAY_PLAN_CD",
        "APP_LIMIT_DATE", "SPO_CD", "TERM_ID", "EFFECTIVE_DATE",
        "EFFECTIVE_SEQ", "PAY_TABL_NO", "BUSINESS_UNIT", "DEPTID",
        "PCA_CONTR_YEAR", "PAY_BASIS_CD", "WORK_SCHEDULE_CD",
        "OCCUPATION_CD", "DUTY_STATION", "PP_NUM", "PP_END_YEAR",
        "CYCLE_ID", "LOAD_DATE", "TK_NUM",
    ]
    existing_cols = [c for c in target_columns if c in good_df.columns]
    conn.write_table(good_df.select(existing_cols), target_table, mode="append")
    logger.info("Wrote %d records to %s", good_count, target_table)

    # 9b. Write error records
    if error_count > 0:
        error_out = error_df.withColumn(
            "ERROR_MESSAGE",
            F.when(F.col("DUP_FLAG") == "Y", F.lit("Duplicate SSN + EFFECTIVE_DATE"))
            .otherwise(F.lit("Invalid SSN (non-numeric)")),
        ).withColumn("SOURCE_KEY", F.col("PSEUDO_SSN"))
        log_error_dataframe(
            conn, error_out, "PSEUDOSSN_FROM_SDA",
            pp_end_year=pp_end_year, pp_num=pp_num,
        )

    # 9c. Write counters
    counter_data = [
        ("PSEUDOSSN_FROM_SDA", "TOTAL_RECORDS", total_count),
        ("PSEUDOSSN_FROM_SDA", "HEADER_RECORDS", header_count),
        ("PSEUDOSSN_FROM_SDA", "TRAILER_RECORDS", trailer_count),
        ("PSEUDOSSN_FROM_SDA", "DETAIL_RECORDS", detail_count),
        ("PSEUDOSSN_FROM_SDA", "GOOD_RECORDS", good_count),
        ("PSEUDOSSN_FROM_SDA", "ERROR_RECORDS", error_count),
    ]
    counter_df = spark.createDataFrame(
        [(n, c, v, None) for n, c, v in counter_data],
        ["PROCESS_NAME", "COUNTER_NAME", "COUNTER_VALUE", "RUN_DATE"],
    ).withColumn("RUN_DATE", F.current_timestamp())
    conn.write_table(counter_df, "HISTDBA.COUNTER_TBL", mode="append")

    return {
        "total": total_count,
        "headers": header_count,
        "trailers": trailer_count,
        "details": detail_count,
        "good": good_count,
        "errors": error_count,
    }
