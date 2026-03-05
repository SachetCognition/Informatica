"""
Header / Detail / Trailer record-type detection and SSN validation.

Replaces the ``exp_Determine_Record_Type`` expression from the Informatica
Pseudossn mapping XML (line 790)::

    IIF(SUBSTR(SSN, 1, 6) = 'HEADER', 'H',
        IIF(SUBSTR(SSN, 1, 7) = 'TRAILER', 'T', 'D'))

Also provides SSN validation (``IS_NUMBER`` check) from line 803.
"""

from typing import Optional

from pyspark.sql import Column
from pyspark.sql import functions as F


# ---------------------------------------------------------------------------
# Pure-Python scalar helpers
# ---------------------------------------------------------------------------

def detect_record_type(ssn_field: Optional[str]) -> str:
    """
    Return ``'H'`` (header), ``'T'`` (trailer), or ``'D'`` (detail)
    based on the leading characters of the SSN / first field.
    """
    if not ssn_field:
        return "D"
    if ssn_field[:6] == "HEADER":
        return "H"
    if ssn_field[:7] == "TRAILER":
        return "T"
    return "D"


def is_valid_ssn(ssn_field: Optional[str]) -> bool:
    """
    Return ``True`` if *ssn_field* is a non-empty numeric string.

    This mirrors the Informatica ``IS_NUMBER(PSEUDO_SSN)`` check.
    """
    if not ssn_field:
        return False
    return ssn_field.strip().isdigit()


# ---------------------------------------------------------------------------
# PySpark Column-level helpers
# ---------------------------------------------------------------------------

def col_detect_record_type(col: Column) -> Column:
    """
    PySpark column expression that returns ``H``, ``T``, or ``D``.
    """
    return (
        F.when(F.substring(col, 1, 6) == "HEADER", F.lit("H"))
        .when(F.substring(col, 1, 7) == "TRAILER", F.lit("T"))
        .otherwise(F.lit("D"))
    )


def col_is_valid_ssn(col: Column) -> Column:
    """
    PySpark column expression returning ``True`` if the column value is
    a non-null, purely numeric string.
    """
    return (
        col.isNotNull()
        & (F.trim(col) != "")
        & F.trim(col).cast("double").isNotNull()
        & ~F.trim(col).contains(".")
    )
