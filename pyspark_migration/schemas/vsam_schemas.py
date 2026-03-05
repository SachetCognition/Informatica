"""
PySpark StructType schemas for DFAS VSAM files.

Covers:
  * PC_DOEYTD_RDF.TXT  -- YTD (Year-To-Date) payroll file
    - DFAS_YTD_HEADER  (record type '1')
    - DFAS_YTD_DETAIL  (record type '2')
    - DFAS_YTD_STATE   (record type '3')

  * PC_DOEMER_RDF.TXT  -- MER (Master Employee Record / Leave) file
    - MER_LV_HDR_RECORD
    - MER_LV_DETAIL_RECORD

Note on COMP-3 / packed decimal:
    PySpark cannot natively read IBM COMP-3 packed decimal.  A pre-processing
    step (see ``decode_comp3`` helper below) should be applied to the raw
    bytes before loading into Spark.
"""

import struct
from typing import Optional

from pyspark.sql.types import (
    DecimalType,
    IntegerType,
    StringType,
    StructField,
    StructType,
)

# ---------------------------------------------------------------------------
# COMP-3 (packed decimal) decoder
# ---------------------------------------------------------------------------

def decode_comp3(raw_bytes: bytes) -> Optional[str]:
    """
    Decode IBM COMP-3 packed decimal bytes into a numeric string.

    Each byte contains two BCD digits except the last nibble which holds
    the sign (``0xC`` = positive, ``0xD`` = negative, ``0xF`` = unsigned).

    Returns a string like ``"12345"`` or ``"-12345"``, or ``None`` on error.
    """
    if not raw_bytes:
        return None

    digits: list[str] = []
    for i, byte_val in enumerate(raw_bytes):
        if isinstance(byte_val, int):
            b = byte_val
        else:
            b = struct.unpack("B", byte_val)[0]

        high = (b >> 4) & 0x0F
        low = b & 0x0F

        if i < len(raw_bytes) - 1:
            digits.append(str(high))
            digits.append(str(low))
        else:
            # Last byte: high nibble is a digit, low nibble is the sign
            digits.append(str(high))
            if low == 0x0D:
                return "-" + "".join(digits)

    return "".join(digits)


# ---------------------------------------------------------------------------
# YTD Header (record type '1')
# ---------------------------------------------------------------------------
DFAS_YTD_HEADER_SCHEMA = StructType([
    StructField("RECORD_TYPE", StringType(), False),      # '1'
    StructField("AGENCY_CODE", StringType(), True),
    StructField("CYCLE_DATE", StringType(), True),
    StructField("FILE_TYPE", StringType(), True),
    StructField("RECORD_COUNT", IntegerType(), True),
    StructField("FILLER", StringType(), True),
])

# ---------------------------------------------------------------------------
# YTD Detail (record type '2')
# ---------------------------------------------------------------------------
DFAS_YTD_DETAIL_SCHEMA = StructType([
    StructField("RECORD_TYPE", StringType(), False),      # '2'
    StructField("SSN", StringType(), True),
    StructField("EMPLOYEE_NAME", StringType(), True),
    StructField("PAY_PLAN", StringType(), True),
    StructField("GRADE", StringType(), True),
    StructField("STEP", StringType(), True),
    StructField("AGENCY_CODE", StringType(), True),
    StructField("DUTY_STATION", StringType(), True),
    StructField("OCCUPATION_CODE", StringType(), True),
    StructField("PAY_BASIS", StringType(), True),
    StructField("WORK_SCHEDULE", StringType(), True),
    StructField("FLSA_CATEGORY", StringType(), True),
    StructField("BARGAINING_UNIT", StringType(), True),
    StructField("ANNUAL_SALARY", DecimalType(12, 2), True),
    StructField("HOURLY_RATE", DecimalType(10, 4), True),
    StructField("BASIC_PAY", DecimalType(12, 2), True),
    StructField("ADJUSTED_BASIC_PAY", DecimalType(12, 2), True),
    StructField("LOCALITY_PAY", DecimalType(12, 2), True),
    StructField("TOTAL_PAY", DecimalType(12, 2), True),
    StructField("FEGLI_CODE", StringType(), True),
    StructField("RETIREMENT_CODE", StringType(), True),
    StructField("YTD_GROSS", DecimalType(12, 2), True),
    StructField("YTD_FEDERAL_TAX", DecimalType(12, 2), True),
    StructField("YTD_FICA_OASDI", DecimalType(12, 2), True),
    StructField("YTD_FICA_HI", DecimalType(12, 2), True),
    StructField("YTD_STATE_TAX", DecimalType(12, 2), True),
    StructField("YTD_LOCAL_TAX", DecimalType(12, 2), True),
    StructField("YTD_RETIREMENT", DecimalType(12, 2), True),
    StructField("YTD_FEGLI", DecimalType(12, 2), True),
    StructField("YTD_FEHB", DecimalType(12, 2), True),
    StructField("YTD_TSP", DecimalType(12, 2), True),
    StructField("NET_PAY", DecimalType(12, 2), True),
    StructField("PAY_PERIOD_NUM", IntegerType(), True),
    StructField("PAY_PERIOD_YEAR", IntegerType(), True),
    StructField("FILLER", StringType(), True),
])

# ---------------------------------------------------------------------------
# YTD State Tax Detail (record type '3')
# ---------------------------------------------------------------------------
DFAS_YTD_STATE_SCHEMA = StructType([
    StructField("RECORD_TYPE", StringType(), False),      # '3'
    StructField("SSN", StringType(), True),
    StructField("STATE_CODE", StringType(), True),
    StructField("STATE_TAX_GROSS", DecimalType(12, 2), True),
    StructField("STATE_TAX_WITHHELD", DecimalType(12, 2), True),
    StructField("LOCAL_TAX_WITHHELD", DecimalType(12, 2), True),
    StructField("PAY_PERIOD_NUM", IntegerType(), True),
    StructField("PAY_PERIOD_YEAR", IntegerType(), True),
    StructField("FILLER", StringType(), True),
])


# ---------------------------------------------------------------------------
# MER Leave Header Record
# ---------------------------------------------------------------------------
MER_LV_HDR_SCHEMA = StructType([
    StructField("RECORD_TYPE", StringType(), False),
    StructField("AGENCY_CODE", StringType(), True),
    StructField("CYCLE_DATE", StringType(), True),
    StructField("FILE_TYPE", StringType(), True),
    StructField("RECORD_COUNT", IntegerType(), True),
    StructField("FILLER", StringType(), True),
])

# ---------------------------------------------------------------------------
# MER Leave Detail Record
# ---------------------------------------------------------------------------
MER_LV_DETAIL_SCHEMA = StructType([
    StructField("RECORD_TYPE", StringType(), False),
    StructField("SSN", StringType(), True),
    StructField("EMPLOYEE_NAME", StringType(), True),
    StructField("AGENCY_CODE", StringType(), True),
    StructField("ANNUAL_LEAVE_BAL", DecimalType(10, 2), True),
    StructField("SICK_LEAVE_BAL", DecimalType(10, 2), True),
    StructField("ANNUAL_LEAVE_EARNED", DecimalType(10, 2), True),
    StructField("SICK_LEAVE_EARNED", DecimalType(10, 2), True),
    StructField("ANNUAL_LEAVE_USED", DecimalType(10, 2), True),
    StructField("SICK_LEAVE_USED", DecimalType(10, 2), True),
    StructField("COMP_TIME_EARNED", DecimalType(10, 2), True),
    StructField("COMP_TIME_USED", DecimalType(10, 2), True),
    StructField("COMP_TIME_BAL", DecimalType(10, 2), True),
    StructField("CREDIT_HOURS_EARNED", DecimalType(10, 2), True),
    StructField("CREDIT_HOURS_USED", DecimalType(10, 2), True),
    StructField("CREDIT_HOURS_BAL", DecimalType(10, 2), True),
    StructField("TIME_OFF_AWARD", DecimalType(10, 2), True),
    StructField("RESTORED_LEAVE", DecimalType(10, 2), True),
    StructField("PAY_PERIOD_NUM", IntegerType(), True),
    StructField("PAY_PERIOD_YEAR", IntegerType(), True),
    StructField("FILLER", StringType(), True),
])
