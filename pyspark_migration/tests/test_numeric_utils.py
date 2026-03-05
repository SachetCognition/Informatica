"""Tests for common.numeric_utils — signed numeric field parsing."""

from decimal import Decimal

import pytest

from pyspark_migration.common.numeric_utils import parse_signed_amount


class TestParseSignedAmount:
    """Test the pure-Python scalar helper."""

    # --- UNIF_ALLOW_AMT: 6 chars (3 int + 2 dec + 1 sign) ---

    def test_6char_positive(self):
        # "12345+" → 123.45
        result = parse_signed_amount("12345+", total_length=6, decimal_digits=2)
        assert result == Decimal("123.45")

    def test_6char_negative(self):
        # "12345-" → -123.45
        result = parse_signed_amount("12345-", total_length=6, decimal_digits=2)
        assert result == Decimal("-123.45")

    def test_6char_zero(self):
        result = parse_signed_amount("00000+", total_length=6, decimal_digits=2)
        assert result == Decimal("0.00")

    # --- APPT_LIMIT_HRS: 7 chars (4 int + 2 dec + 1 sign) ---

    def test_7char_positive(self):
        result = parse_signed_amount("123456+", total_length=7, decimal_digits=2)
        assert result == Decimal("1234.56")

    def test_7char_negative(self):
        result = parse_signed_amount("123456-", total_length=7, decimal_digits=2)
        assert result == Decimal("-1234.56")

    # --- APPT_LIMIT_PAY: 8 chars (5 int + 2 dec + 1 sign) ---

    def test_8char_positive(self):
        result = parse_signed_amount("1234567+", total_length=8, decimal_digits=2)
        assert result == Decimal("12345.67")

    def test_8char_negative(self):
        result = parse_signed_amount("1234567-", total_length=8, decimal_digits=2)
        assert result == Decimal("-12345.67")

    def test_8char_large(self):
        result = parse_signed_amount("9999999+", total_length=8, decimal_digits=2)
        assert result == Decimal("99999.99")

    # --- Edge cases ---

    def test_none_input(self):
        assert parse_signed_amount(None, total_length=6, decimal_digits=2) is None

    def test_empty_string(self):
        assert parse_signed_amount("", total_length=6, decimal_digits=2) is None

    def test_wrong_length(self):
        assert parse_signed_amount("123+", total_length=6, decimal_digits=2) is None

    def test_non_numeric_body(self):
        # Non-numeric body → Decimal(0) (matches Informatica fallback)
        result = parse_signed_amount("ABCDE+", total_length=6, decimal_digits=2)
        assert result == Decimal(0)

    def test_no_sign_char(self):
        # Unrecognized sign char (e.g., space) → positive
        result = parse_signed_amount("12345 ", total_length=6, decimal_digits=2)
        assert result == Decimal("123.45")

    # --- All field sizes from the spec ---

    def test_charity_ded_amt_6(self):
        result = parse_signed_amount("05000+", total_length=6, decimal_digits=2)
        assert result == Decimal("50.00")

    def test_quarters_deduction_8(self):
        result = parse_signed_amount("0010000-", total_length=8, decimal_digits=2)
        assert result == Decimal("-100.00")

    def test_subsist_deduction_8(self):
        result = parse_signed_amount("0020050+", total_length=8, decimal_digits=2)
        assert result == Decimal("200.50")

    def test_max_annual_pay_8(self):
        result = parse_signed_amount("1860000+", total_length=8, decimal_digits=2)
        assert result == Decimal("18600.00")

    def test_pca_biweekly_amount_8(self):
        result = parse_signed_amount("0076923+", total_length=8, decimal_digits=2)
        assert result == Decimal("769.23")
