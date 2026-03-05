"""
Date conversion functions for the PySpark migration.

Implements all date conversion patterns found in the Informatica Pseudossn
mapping XML, handling the three source formats:

  * MMDDYYYY  -- HIRE_DATE, CAREER_START_DATE, CAREER_CONV_DATE,
                  PROBATION_DATE, LAST_PAY_CHANGE
  * YYYYMMDD  -- SEPARATION_DATE, UNIF_ALLOW_DATE, CHARITY_EFF_DATE,
                  PCA dates
  * YYYYDDMM  -- EFFECTIVE_DATE (legacy format, now treated as YYYYMMDD)

All functions include IS_DATE-style validation and return ``None`` instead
of raising errors on invalid input.
"""

from datetime import date, datetime
from typing import Optional

from pyspark.sql import Column
from pyspark.sql import functions as F
from pyspark.sql.types import DateType


# ---------------------------------------------------------------------------
# Pure-Python scalar helpers (used in UDFs and tests)
# ---------------------------------------------------------------------------

def convert_mmddyyyy(val: Optional[str]) -> Optional[date]:
    """
    Convert an ``MMDDYYYY`` string to a :class:`datetime.date`.

    Returns ``None`` for invalid or empty input.
    """
    if not val or len(val) != 8:
        return None
    try:
        return datetime.strptime(val, "%m%d%Y").date()
    except (ValueError, TypeError):
        return None


def convert_yyyymmdd(val: Optional[str]) -> Optional[date]:
    """
    Convert a ``YYYYMMDD`` string to a :class:`datetime.date`.

    The Informatica mapping builds ``MM/DD/YYYY`` via SUBSTR then parses
    with ``TO_DATE(..., 'MM/DD/YYYY')``.  We replicate that logic here.

    Returns ``None`` for invalid or empty input.
    """
    if not val or len(val) != 8:
        return None
    try:
        return datetime.strptime(val, "%Y%m%d").date()
    except (ValueError, TypeError):
        return None


def convert_yyyyddmm(val: Optional[str]) -> Optional[date]:
    """
    Convert a ``YYYYDDMM`` string to a :class:`datetime.date`.

    Note: The Informatica XML comments indicate the EFFECTIVE_DATE format
    changed from YYYYDDMM to YYYYMMDD.  This function handles the
    original YYYYDDMM layout (year, day-of-month, month).

    Returns ``None`` for invalid or empty input.
    """
    if not val or len(val) != 8:
        return None
    try:
        year = int(val[0:4])
        day = int(val[4:6])
        month = int(val[6:8])
        return date(year, month, day)
    except (ValueError, TypeError):
        return None


def is_valid_date_mmddyyyy(val: Optional[str]) -> bool:
    """Return ``True`` if *val* can be parsed as MMDDYYYY."""
    return convert_mmddyyyy(val) is not None


def is_valid_date_yyyymmdd(val: Optional[str]) -> bool:
    """Return ``True`` if *val* can be parsed as YYYYMMDD."""
    return convert_yyyymmdd(val) is not None


def is_valid_date_yyyyddmm(val: Optional[str]) -> bool:
    """Return ``True`` if *val* can be parsed as YYYYDDMM."""
    return convert_yyyyddmm(val) is not None


# ---------------------------------------------------------------------------
# PySpark Column-level helpers (no UDFs, pure built-in functions)
# ---------------------------------------------------------------------------

def col_convert_mmddyyyy(col: Column) -> Column:
    """
    PySpark column expression: MMDDYYYY string -> date.

    Builds ``MM/DD/YYYY`` via substring then applies ``to_date``.
    Returns ``null`` on parse failure.
    """
    reformatted = F.concat(
        F.substring(col, 1, 2),
        F.lit("/"),
        F.substring(col, 3, 2),
        F.lit("/"),
        F.substring(col, 5, 4),
    )
    return F.to_date(reformatted, "MM/dd/yyyy")


def col_convert_yyyymmdd(col: Column) -> Column:
    """
    PySpark column expression: YYYYMMDD string -> date.

    Mirrors the Informatica SUBSTR pattern that builds ``MM/DD/YYYY``.
    """
    reformatted = F.concat(
        F.substring(col, 5, 2),
        F.lit("/"),
        F.substring(col, 7, 2),
        F.lit("/"),
        F.substring(col, 1, 4),
    )
    return F.to_date(reformatted, "MM/dd/yyyy")


def col_convert_yyyyddmm(col: Column) -> Column:
    """
    PySpark column expression: YYYYDDMM string -> date.

    Year at pos 1-4, day at 5-6, month at 7-8.
    """
    reformatted = F.concat(
        F.substring(col, 7, 2),  # month
        F.lit("/"),
        F.substring(col, 5, 2),  # day
        F.lit("/"),
        F.substring(col, 1, 4),  # year
    )
    return F.to_date(reformatted, "MM/dd/yyyy")
