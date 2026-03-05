"""
PySpark StructType schemas for Oracle source and target tables.

Covers the primary BIIS data warehouse tables referenced by the
EHRP2BIIS, CPM, LES, and other ETL pipelines.
"""

from pyspark.sql.types import (
    DateType,
    DecimalType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)


# ---------------------------------------------------------------------------
# EHRP2BIIS tables
# ---------------------------------------------------------------------------

EHRP_RECS_TRACKING_TBL_SCHEMA = StructType([
    StructField("BIIS_EVENT_ID", LongType(), True),
    StructField("EMPLID", StringType(), True),
    StructField("EMPL_RCD", IntegerType(), True),
    StructField("EFFDT", DateType(), True),
    StructField("EFFSEQ", IntegerType(), True),
    StructField("GVT_WIP_STATUS", StringType(), True),
    StructField("CHANGED_WIP_STATUS", StringType(), True),
    StructField("BIIS_WIP_STATUS_CHANGED_DT", DateType(), True),
    StructField("LOAD_DATE", DateType(), True),
    StructField("DEPTID", StringType(), True),
])

NWK_ACTION_PRIMARY_TBL_SCHEMA = StructType([
    StructField("EVENT_ID", LongType(), True),
    StructField("EMPLID", StringType(), True),
    StructField("EMPL_RCD", IntegerType(), True),
    StructField("EFFDT", DateType(), True),
    StructField("EFFSEQ", IntegerType(), True),
    StructField("ACTION", StringType(), True),
    StructField("ACTION_REASON", StringType(), True),
    StructField("DEPTID", StringType(), True),
    StructField("JOBCODE", StringType(), True),
    StructField("POSITION_NBR", StringType(), True),
    StructField("GVT_NOA_CODE", StringType(), True),
    StructField("GVT_PAY_PLAN", StringType(), True),
    StructField("GRADE", StringType(), True),
    StructField("STEP", StringType(), True),
    StructField("COMPRATE", DecimalType(18, 6), True),
    StructField("GVT_WIP_STATUS", StringType(), True),
    StructField("LOAD_DATE", DateType(), True),
])

NWK_ACTION_SECONDARY_TBL_SCHEMA = StructType([
    StructField("EVENT_ID", LongType(), True),
    StructField("EMPLID", StringType(), True),
    StructField("EMPL_RCD", IntegerType(), True),
    StructField("EFFDT", DateType(), True),
    StructField("EFFSEQ", IntegerType(), True),
    StructField("RETND1_STEP_CD", StringType(), True),
    StructField("RETND2_STEP_CD", StringType(), True),
    StructField("GVT_CURR_ANN_SLRY", DecimalType(18, 6), True),
    StructField("GVT_COMPRATE", DecimalType(18, 6), True),
    StructField("GVT_LOCALITY_ADJ", DecimalType(18, 6), True),
    StructField("LOAD_DATE", DateType(), True),
])

PROCESS_TABLE_SCHEMA = StructType([
    StructField("P_STARTDT", DateType(), True),
])

SEQUENCE_NUM_TBL_SCHEMA = StructType([
    StructField("TABLE_NAME", StringType(), True),
    StructField("SEQUENCE_NUM", LongType(), True),
])


# ---------------------------------------------------------------------------
# CPM staging / target tables
# ---------------------------------------------------------------------------

CPM_YTD_DETAIL_STG_TBL_SCHEMA = StructType([
    StructField("SSN", StringType(), True),
    StructField("PSEUDO_SSN", StringType(), True),
    StructField("EMPLOYEE_NAME", StringType(), True),
    StructField("PAY_PLAN", StringType(), True),
    StructField("GRADE", StringType(), True),
    StructField("STEP", StringType(), True),
    StructField("AGENCY_CODE", StringType(), True),
    StructField("DUTY_STATION", StringType(), True),
    StructField("OCCUPATION_CODE", StringType(), True),
    StructField("PAY_BASIS", StringType(), True),
    StructField("WORK_SCHEDULE", StringType(), True),
    StructField("ANNUAL_SALARY", DecimalType(12, 2), True),
    StructField("HOURLY_RATE", DecimalType(10, 4), True),
    StructField("BASIC_PAY", DecimalType(12, 2), True),
    StructField("ADJUSTED_BASIC_PAY", DecimalType(12, 2), True),
    StructField("LOCALITY_PAY", DecimalType(12, 2), True),
    StructField("TOTAL_PAY", DecimalType(12, 2), True),
    StructField("YTD_GROSS", DecimalType(12, 2), True),
    StructField("NET_PAY", DecimalType(12, 2), True),
    StructField("PP_NUM", IntegerType(), True),
    StructField("PP_END_YEAR", IntegerType(), True),
    StructField("LOAD_DATE", TimestampType(), True),
])

CPM_YTD_STATE_STG_TBL_SCHEMA = StructType([
    StructField("SSN", StringType(), True),
    StructField("PSEUDO_SSN", StringType(), True),
    StructField("STATE_CODE", StringType(), True),
    StructField("STATE_TAX_GROSS", DecimalType(12, 2), True),
    StructField("STATE_TAX_WITHHELD", DecimalType(12, 2), True),
    StructField("PP_NUM", IntegerType(), True),
    StructField("PP_END_YEAR", IntegerType(), True),
    StructField("LOAD_DATE", TimestampType(), True),
])

CPM_NEWPAY_TBL_SCHEMA = StructType([
    StructField("PSEUDO_SSN", StringType(), True),
    StructField("EMPLOYEE_NAME", StringType(), True),
    StructField("PAY_PLAN", StringType(), True),
    StructField("GRADE", StringType(), True),
    StructField("STEP", StringType(), True),
    StructField("AGENCY_CODE", StringType(), True),
    StructField("ANNUAL_SALARY", DecimalType(12, 2), True),
    StructField("NET_PAY", DecimalType(12, 2), True),
    StructField("PP_NUM", IntegerType(), True),
    StructField("PP_END_YEAR", IntegerType(), True),
    StructField("LOAD_DATE", TimestampType(), True),
])


# ---------------------------------------------------------------------------
# Agency-specific CPM tables
# ---------------------------------------------------------------------------

CPM_NIH_TBL_SCHEMA = StructType([
    StructField("PSEUDO_SSN", StringType(), True),
    StructField("EMPLOYEE_NAME", StringType(), True),
    StructField("AGENCY_CODE", StringType(), True),
    StructField("PAY_PLAN", StringType(), True),
    StructField("GRADE", StringType(), True),
    StructField("STEP", StringType(), True),
    StructField("ANNUAL_SALARY", DecimalType(12, 2), True),
    StructField("NET_PAY", DecimalType(12, 2), True),
    StructField("PP_NUM", IntegerType(), True),
    StructField("PP_END_YEAR", IntegerType(), True),
    StructField("LOAD_DATE", TimestampType(), True),
])

CPM_OIG_TBL_SCHEMA = CPM_NIH_TBL_SCHEMA  # Same structure

CPM_CDC_TBL_SCHEMA = CPM_NIH_TBL_SCHEMA  # Same structure


# ---------------------------------------------------------------------------
# LES tables
# ---------------------------------------------------------------------------

LES_PRIMARY_DATA_TBL_SCHEMA = StructType([
    StructField("PSEUDO_SSN", StringType(), True),
    StructField("EMPLOYEE_NAME", StringType(), True),
    StructField("AGENCY_CODE", StringType(), True),
    StructField("PAY_PERIOD_NUM", IntegerType(), True),
    StructField("PAY_PERIOD_YEAR", IntegerType(), True),
    StructField("ANNUAL_LEAVE_BAL", DecimalType(10, 2), True),
    StructField("SICK_LEAVE_BAL", DecimalType(10, 2), True),
    StructField("COMP_TIME_BAL", DecimalType(10, 2), True),
    StructField("NET_PAY", DecimalType(12, 2), True),
    StructField("LOAD_DATE", TimestampType(), True),
])

LES_EMP_DETAIL_TBL_SCHEMA = StructType([
    StructField("PSEUDO_SSN", StringType(), True),
    StructField("RECORD_TYPE", StringType(), True),
    StructField("DETAIL_CODE", StringType(), True),
    StructField("DETAIL_DESCRIPTION", StringType(), True),
    StructField("CURRENT_AMOUNT", DecimalType(12, 2), True),
    StructField("YTD_AMOUNT", DecimalType(12, 2), True),
    StructField("PAY_PERIOD_NUM", IntegerType(), True),
    StructField("PAY_PERIOD_YEAR", IntegerType(), True),
    StructField("LOAD_DATE", TimestampType(), True),
])

LES_HEADER_TBL_SCHEMA = StructType([
    StructField("AGENCY_CODE", StringType(), True),
    StructField("CYCLE_DATE", StringType(), True),
    StructField("RECORD_COUNT", IntegerType(), True),
    StructField("PAY_PERIOD_NUM", IntegerType(), True),
    StructField("PAY_PERIOD_YEAR", IntegerType(), True),
    StructField("LOAD_DATE", TimestampType(), True),
])


# ---------------------------------------------------------------------------
# Error / counter tables
# ---------------------------------------------------------------------------

ERROR_TBL_SCHEMA = StructType([
    StructField("PROCESS_NAME", StringType(), True),
    StructField("ERROR_MESSAGE", StringType(), True),
    StructField("SOURCE_KEY", StringType(), True),
    StructField("ERROR_DATE", TimestampType(), True),
    StructField("PP_END_YEAR", IntegerType(), True),
    StructField("PP_NUM", IntegerType(), True),
    StructField("CYCLE_ID", StringType(), True),
    StructField("ERROR_CODE", StringType(), True),
])

COUNTER_TBL_SCHEMA = StructType([
    StructField("PROCESS_NAME", StringType(), True),
    StructField("COUNTER_NAME", StringType(), True),
    StructField("COUNTER_VALUE", IntegerType(), True),
    StructField("RUN_DATE", TimestampType(), True),
])
