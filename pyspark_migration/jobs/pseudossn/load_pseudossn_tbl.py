"""
Load Pseudossn TBL — replaces m_Pseudossn_Load_Pseudossn_Tbl.

Reads from PSEUDOSSN_FROM_SDA_TBL (staging) and inserts / updates
the production PSEUDOSSN_TBL in the data warehouse.

Uses an upsert strategy:
  - Existing PSEUDO_SSN rows are updated.
  - New PSEUDO_SSN rows are inserted.
"""

import logging

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from pyspark_migration.config.db_connections import OracleConnection

logger = logging.getLogger(__name__)


def load_pseudossn_tbl(
    spark: SparkSession,
    conn: OracleConnection,
    source_table: str = "HISTDBA.PSEUDOSSN_FROM_SDA_TBL",
    target_table: str = "HISTDBA.PSEUDOSSN_TBL",
) -> int:
    """
    Upsert PSEUDOSSN_FROM_SDA_TBL into PSEUDOSSN_TBL.

    Strategy:
      1. Read staging table (latest load only).
      2. Write to a temp table in Oracle.
      3. Execute a MERGE statement.

    Returns the number of rows processed.
    """
    logger.info("Loading %s -> %s", source_table, target_table)

    # Read staging records (latest load)
    staging_df = conn.read_query(
        spark,
        f"SELECT * FROM {source_table} WHERE LOAD_DATE = "
        f"(SELECT MAX(LOAD_DATE) FROM {source_table})",
    )
    row_count = staging_df.count()
    logger.info("Found %d staging records to upsert", row_count)

    if row_count == 0:
        logger.warning("No staging records found — skipping upsert.")
        return 0

    # Write staging data to a temporary table for the MERGE
    temp_table = "HISTDBA.PSEUDOSSN_STG_TEMP"
    conn.write_table(staging_df, temp_table, mode="overwrite")

    # Execute MERGE
    merge_columns = [
        "EMPLOYEE_NAME", "HIRE_DATE", "CAREER_START_DATE", "CAREER_CONV_DATE",
        "PAY_GROUP_CD", "GVT_PAY_PLAN", "GRADE", "STEP_CD",
        "ANNUAL_RT", "HOURLY_RT", "ADJ_BASIC_PAY", "TOTAL_PAY",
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

    update_set = ", ".join(f"t.{c} = s.{c}" for c in merge_columns)
    all_columns = ["PSEUDO_SSN"] + merge_columns
    insert_cols = ", ".join(all_columns)
    insert_vals = ", ".join(f"s.{c}" for c in all_columns)

    merge_sql = f"""
    MERGE INTO {target_table} t
    USING {temp_table} s
    ON (t.PSEUDO_SSN = s.PSEUDO_SSN)
    WHEN MATCHED THEN
        UPDATE SET {update_set}
    WHEN NOT MATCHED THEN
        INSERT ({insert_cols})
        VALUES ({insert_vals})
    """

    conn.execute_sql(merge_sql)
    logger.info("MERGE completed: %d rows processed into %s", row_count, target_table)

    return row_count
