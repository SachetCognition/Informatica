"""
PySpark StructType schemas for the Pseudossn subsystem.

Derived from the Informatica Pseudossn XML source definitions:

  * PSEUDOSSN_FILE         -- flat file, 67 fields, ~500 bytes fixed-width
  * PSEUDOSSN_FILE_TK_NUM  -- same layout + TK_NUM at offset 500
  * PSEUDOSSN_TBL          -- Oracle target table (63 fields)
  * PAY_PERIOD              -- Oracle lookup table (10 fields)
"""

from pyspark.sql.types import (
    DateType,
    DecimalType,
    IntegerType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)


# ---------------------------------------------------------------------------
# Flat file field definitions with (name, offset, length) triples
# Used for parsing fixed-width records via spark.read.text() + substring
# ---------------------------------------------------------------------------

PSEUDOSSN_FILE_FIELDS: list[tuple[str, int, int]] = [
    # (field_name, physical_offset (0-based), length)
    ("PSEUDO_SSN", 0, 9),
    ("EMPLOYEE_NAME", 9, 30),
    ("HIRE_DATE", 39, 8),
    ("CAREER_START_DATE", 47, 8),
    ("CAREER_CONV_DATE", 55, 8),
    ("PAY_GROUP_CD", 63, 3),
    ("GVT_PAY_PLAN", 66, 2),
    ("GRADE", 68, 2),
    ("STEP_CD", 70, 2),
    ("ANNUAL_RT", 72, 8),
    ("HOURLY_RT", 80, 7),
    ("ADJ_BASIC_PAY", 87, 8),
    ("TOTAL_PAY", 95, 8),
    ("LOCALITY_ADJ", 103, 8),
    ("FEGLI_CD", 111, 2),
    ("RETIREMENT_CD", 113, 1),
    ("UNIF_ALLOW_DATE", 114, 8),
    ("UNIF_ALLOW_AMT", 122, 6),
    ("NOA_CD", 128, 4),
    ("SECOND_NOA_CD", 132, 4),
    ("FIRST_ACT_NOA_CD", 136, 4),
    ("SECOND_ACT_NOA_CD", 140, 4),
    ("PROBATION_DATE", 144, 8),
    ("AGENCY_CD", 152, 4),
    ("APPT_TYPE_CD", 156, 2),
    ("APPT_LIMIT_HRS", 158, 7),
    ("APPT_LIMIT_PAY", 165, 8),
    ("LAST_PAY_CHANGE", 173, 8),
    ("TENURE_CD", 181, 1),
    ("CHARITY_EFF_DATE", 182, 8),
    ("CHARITY_DED_AMT", 190, 6),
    ("LAST_NOA_CD", 196, 4),
    ("QUARTERS_DEDUCTION", 200, 8),
    ("SUBSIST_DEDUCTION", 208, 8),
    ("JOB_IND", 216, 1),
    ("REG_TEMP_CD", 217, 1),
    ("FILLER_2", 218, 1),
    ("SEPARATION_DATE", 219, 8),
    ("FILLER_3", 227, 1),
    ("PCA_CONTR_EFF_START_DATE", 228, 8),
    ("PCA_CONTR_EFF_END_DATE", 236, 8),
    ("MAX_ANNUAL_PAY", 244, 8),
    ("PCA_BIWEEKLY_AMOUNT", 252, 8),
    ("FILLER_4", 260, 33),
    ("PAY_PLAN_CD", 293, 2),
    ("APP_LIMIT_DATE", 295, 8),
    ("SPO_CD", 303, 4),
    ("TERM_ID", 307, 2),
    ("EFFECTIVE_DATE", 309, 8),
    ("EFFECTIVE_SEQ", 317, 3),
    ("FILLER_5", 320, 9),
    ("PAY_TABL_NO", 329, 4),
    ("BUSINESS_UNIT", 333, 5),
    ("DEPTID", 338, 10),
    ("PCA_CONTR_YEAR", 348, 2),
    ("FILLER_6", 350, 150),
    ("PAY_BASIS_CD", 152, 2),       # overlapping mapping for output
    ("WORK_SCHEDULE_CD", 154, 1),
    ("OCCUPATION_CD", 155, 4),
    ("DUTY_STATION", 159, 9),
]

# TK_NUM extension (offset 500, length 5)
PSEUDOSSN_FILE_TK_NUM_FIELD = ("TK_NUM", 500, 5)


# ---------------------------------------------------------------------------
# PSEUDOSSN_FILE -- PySpark schema for the parsed flat file
# (all fields as StringType initially; transformations apply type casts)
# ---------------------------------------------------------------------------

PSEUDOSSN_FILE_SCHEMA = StructType([
    StructField("PSEUDO_SSN", StringType(), True),
    StructField("EMPLOYEE_NAME", StringType(), True),
    StructField("HIRE_DATE", StringType(), True),
    StructField("CAREER_START_DATE", StringType(), True),
    StructField("CAREER_CONV_DATE", StringType(), True),
    StructField("PAY_GROUP_CD", StringType(), True),
    StructField("GVT_PAY_PLAN", StringType(), True),
    StructField("GRADE", StringType(), True),
    StructField("STEP_CD", StringType(), True),
    StructField("ANNUAL_RT", StringType(), True),
    StructField("HOURLY_RT", StringType(), True),
    StructField("ADJ_BASIC_PAY", StringType(), True),
    StructField("TOTAL_PAY", StringType(), True),
    StructField("LOCALITY_ADJ", StringType(), True),
    StructField("FEGLI_CD", StringType(), True),
    StructField("RETIREMENT_CD", StringType(), True),
    StructField("UNIF_ALLOW_DATE", StringType(), True),
    StructField("UNIF_ALLOW_AMT", StringType(), True),
    StructField("NOA_CD", StringType(), True),
    StructField("SECOND_NOA_CD", StringType(), True),
    StructField("FIRST_ACT_NOA_CD", StringType(), True),
    StructField("SECOND_ACT_NOA_CD", StringType(), True),
    StructField("PROBATION_DATE", StringType(), True),
    StructField("AGENCY_CD", StringType(), True),
    StructField("APPT_TYPE_CD", StringType(), True),
    StructField("APPT_LIMIT_HRS", StringType(), True),
    StructField("APPT_LIMIT_PAY", StringType(), True),
    StructField("LAST_PAY_CHANGE", StringType(), True),
    StructField("TENURE_CD", StringType(), True),
    StructField("CHARITY_EFF_DATE", StringType(), True),
    StructField("CHARITY_DED_AMT", StringType(), True),
    StructField("LAST_NOA_CD", StringType(), True),
    StructField("QUARTERS_DEDUCTION", StringType(), True),
    StructField("SUBSIST_DEDUCTION", StringType(), True),
    StructField("JOB_IND", StringType(), True),
    StructField("REG_TEMP_CD", StringType(), True),
    StructField("SEPARATION_DATE", StringType(), True),
    StructField("PCA_CONTR_EFF_START_DATE", StringType(), True),
    StructField("PCA_CONTR_EFF_END_DATE", StringType(), True),
    StructField("MAX_ANNUAL_PAY", StringType(), True),
    StructField("PCA_BIWEEKLY_AMOUNT", StringType(), True),
    StructField("PAY_PLAN_CD", StringType(), True),
    StructField("APP_LIMIT_DATE", StringType(), True),
    StructField("SPO_CD", StringType(), True),
    StructField("TERM_ID", StringType(), True),
    StructField("EFFECTIVE_DATE", StringType(), True),
    StructField("EFFECTIVE_SEQ", StringType(), True),
    StructField("PAY_TABL_NO", StringType(), True),
    StructField("BUSINESS_UNIT", StringType(), True),
    StructField("DEPTID", StringType(), True),
    StructField("PCA_CONTR_YEAR", StringType(), True),
    StructField("PAY_BASIS_CD", StringType(), True),
    StructField("WORK_SCHEDULE_CD", StringType(), True),
    StructField("OCCUPATION_CD", StringType(), True),
    StructField("DUTY_STATION", StringType(), True),
])


# ---------------------------------------------------------------------------
# PSEUDOSSN_TBL -- Oracle target table
# ---------------------------------------------------------------------------

PSEUDOSSN_TBL_SCHEMA = StructType([
    StructField("PSEUDO_SSN", StringType(), False),
    StructField("EMPLOYEE_NAME", StringType(), True),
    StructField("HIRE_DATE", DateType(), True),
    StructField("CAREER_START_DATE", DateType(), True),
    StructField("CAREER_CONV_DATE", DateType(), True),
    StructField("PAY_GROUP_CD", StringType(), True),
    StructField("GVT_PAY_PLAN", StringType(), True),
    StructField("GRADE", StringType(), True),
    StructField("STEP_CD", StringType(), True),
    StructField("ANNUAL_RT", DecimalType(12, 2), True),
    StructField("HOURLY_RT", DecimalType(10, 4), True),
    StructField("ADJ_BASIC_PAY", DecimalType(12, 2), True),
    StructField("TOTAL_PAY", DecimalType(12, 2), True),
    StructField("LOCALITY_ADJ", DecimalType(12, 2), True),
    StructField("FEGLI_CD", StringType(), True),
    StructField("RETIREMENT_CD", StringType(), True),
    StructField("UNIF_ALLOW_DATE", DateType(), True),
    StructField("UNIF_ALLOW_AMT", DecimalType(10, 2), True),
    StructField("NOA_CD", StringType(), True),
    StructField("SECOND_NOA_CD", StringType(), True),
    StructField("FIRST_ACT_NOA_CD", StringType(), True),
    StructField("SECOND_ACT_NOA_CD", StringType(), True),
    StructField("PROBATION_DATE", DateType(), True),
    StructField("AGENCY_CD", StringType(), True),
    StructField("APPT_TYPE_CD", StringType(), True),
    StructField("APPT_LIMIT_HRS", DecimalType(10, 2), True),
    StructField("APPT_LIMIT_PAY", DecimalType(10, 2), True),
    StructField("LAST_PAY_CHANGE", DateType(), True),
    StructField("TENURE_CD", StringType(), True),
    StructField("CHARITY_EFF_DATE", DateType(), True),
    StructField("CHARITY_DED_AMT", DecimalType(10, 2), True),
    StructField("LAST_NOA_CD", StringType(), True),
    StructField("QUARTERS_DEDUCTION", DecimalType(10, 2), True),
    StructField("SUBSIST_DEDUCTION", DecimalType(10, 2), True),
    StructField("JOB_IND", StringType(), True),
    StructField("REG_TEMP_CD", StringType(), True),
    StructField("SEPARATION_DATE", DateType(), True),
    StructField("PCA_CONTR_EFF_START_DATE", DateType(), True),
    StructField("PCA_CONTR_EFF_END_DATE", DateType(), True),
    StructField("MAX_ANNUAL_PAY", DecimalType(10, 2), True),
    StructField("PCA_BIWEEKLY_AMOUNT", DecimalType(10, 2), True),
    StructField("PAY_PLAN_CD", StringType(), True),
    StructField("APP_LIMIT_DATE", DateType(), True),
    StructField("SPO_CD", StringType(), True),
    StructField("TERM_ID", StringType(), True),
    StructField("EFFECTIVE_DATE", DateType(), True),
    StructField("EFFECTIVE_SEQ", StringType(), True),
    StructField("PAY_TABL_NO", StringType(), True),
    StructField("BUSINESS_UNIT", StringType(), True),
    StructField("DEPTID", StringType(), True),
    StructField("PCA_CONTR_YEAR", StringType(), True),
    StructField("PAY_BASIS_CD", StringType(), True),
    StructField("WORK_SCHEDULE_CD", StringType(), True),
    StructField("OCCUPATION_CD", StringType(), True),
    StructField("DUTY_STATION", StringType(), True),
    StructField("PP_NUM", IntegerType(), True),
    StructField("PP_END_YEAR", IntegerType(), True),
    StructField("CYCLE_ID", StringType(), True),
    StructField("LOAD_DATE", TimestampType(), True),
    StructField("RECORD_TYPE", StringType(), True),
    StructField("TK_NUM", StringType(), True),
    StructField("ERROR_FLAG", StringType(), True),
    StructField("DUP_FLAG", StringType(), True),
])


# ---------------------------------------------------------------------------
# PAY_PERIOD -- Oracle lookup / reference table
# ---------------------------------------------------------------------------

PAY_PERIOD_SCHEMA = StructType([
    StructField("PP_NUM", IntegerType(), False),
    StructField("PP_END_YEAR", IntegerType(), False),
    StructField("PP_START_DTE", DateType(), True),
    StructField("PP_END_DTE", DateType(), True),
    StructField("LV_NUM", IntegerType(), True),
    StructField("LV_YEAR", IntegerType(), True),
    StructField("PAY_DTE", DateType(), True),
    StructField("CURR_PP_FLAG", StringType(), True),
    StructField("HOLIDAY_1", DateType(), True),
    StructField("HOLIDAY_2", DateType(), True),
])
