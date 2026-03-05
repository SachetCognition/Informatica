"""
Signed numeric field parsing for the PySpark migration.

Implements the Informatica pattern for extracting signed decimal amounts
from fixed-width character fields where the **last character** encodes the
sign (``+`` or ``-``), and the preceding characters represent the integer
and decimal portions.

Informatica XML pattern (example for a 6-char field with 2 decimal places)::

    v_SIGN      = SUBSTR(field, 6, 1)          -- last char is sign
    v_AMOUNT    = SUBSTR(field, 1, 3) || '.' || SUBSTR(field, 4, 2)
    o_AMOUNT    = DECODE(TRUE,
                    IS_NUMBER(v_AMOUNT) AND v_SIGN = '+',  TO_DECIMAL(v_AMOUNT, 2),
                    IS_NUMBER(v_AMOUNT) AND v_SIGN = '-',  TO_DECIMAL(v_AMOUNT, 2) * -1,
                    IS_NUMBER(v_AMOUNT),                    TO_DECIMAL(v_AMOUNT, 2),
                    0)

Field sizes observed in source XML:
    UNIF_ALLOW_AMT       : 6 chars  (3 int + 2 dec + 1 sign)
    APPT_LIMIT_HRS       : 7 chars  (4 int + 2 dec + 1 sign)
    APPT_LIMIT_PAY       : 8 chars  (5 int + 2 dec + 1 sign)
    CHARITY_DED_AMT      : 6 chars  (3 int + 2 dec + 1 sign)
    QUARTERS_DEDUCTION   : 8 chars  (5 int + 2 dec + 1 sign)
    SUBSIST_DEDUCTION    : 8 chars  (5 int + 2 dec + 1 sign)
    MAX_ANNUAL_PAY       : 8 chars  (5 int + 2 dec + 1 sign)
    PCA_BIWEEKLY_AMOUNT  : 8 chars  (5 int + 2 dec + 1 sign)
"""

from decimal import Decimal, InvalidOperation
from typing import Optional

from pyspark.sql import Column
from pyspark.sql import functions as F
from pyspark.sql.types import DecimalType


# ---------------------------------------------------------------------------
# Pure-Python scalar helper (for UDFs and unit tests)
# ---------------------------------------------------------------------------

def parse_signed_amount(
    val: Optional[str],
    total_length: int,
    decimal_digits: int = 2,
) -> Optional[Decimal]:
    """
    Parse a fixed-width signed numeric field.

    Parameters
    ----------
    val : str or None
        The raw string value from the flat file.
    total_length : int
        Expected total length of the field (including the sign character).
    decimal_digits : int
        Number of decimal digits (default 2).

    Returns
    -------
    Decimal or None
        The parsed value with correct sign, or ``None`` if *val* is
        empty / not numeric.
    """
    if not val or len(val) != total_length:
        return None

    sign_char = val[-1]
    body = val[:-1]  # everything except the sign

    integer_digits = len(body) - decimal_digits
    if integer_digits < 0:
        return None

    int_part = body[:integer_digits]
    dec_part = body[integer_digits:]
    formatted = f"{int_part}.{dec_part}"

    try:
        amount = Decimal(formatted)
    except (InvalidOperation, ValueError):
        return Decimal(0)

    if sign_char == "-":
        amount = amount * -1
    # '+' or any other character → positive (matches Informatica fallback)

    return amount


# ---------------------------------------------------------------------------
# PySpark Column-level helper
# ---------------------------------------------------------------------------

def col_parse_signed_amount(
    col: Column,
    total_length: int,
    decimal_digits: int = 2,
    precision: int = 10,
    scale: int = 2,
) -> Column:
    """
    PySpark column expression that replicates the Informatica signed-numeric
    parsing using only built-in functions (no UDF).

    Parameters
    ----------
    col : Column
        The source column containing the raw fixed-width string.
    total_length : int
        Expected total length of the field.
    decimal_digits : int
        Number of decimal digits.
    precision, scale : int
        Target ``DecimalType`` precision and scale.

    Returns
    -------
    Column
        A ``DecimalType(precision, scale)`` column.
    """
    integer_digits = total_length - 1 - decimal_digits

    sign_char = F.substring(col, total_length, 1)
    int_part = F.substring(col, 1, integer_digits)
    dec_part = F.substring(col, integer_digits + 1, decimal_digits)
    formatted = F.concat(int_part, F.lit("."), dec_part)

    amount = formatted.cast(DecimalType(precision, scale))

    return (
        F.when(amount.isNull(), F.lit(0).cast(DecimalType(precision, scale)))
        .when(sign_char == "-", amount * -1)
        .otherwise(amount)
    )
