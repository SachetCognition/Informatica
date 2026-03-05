"""Tests for common.date_utils — date conversion functions."""

from datetime import date

import pytest

from pyspark_migration.common.date_utils import (
    convert_mmddyyyy,
    convert_yyyyddmm,
    convert_yyyymmdd,
    is_valid_date_mmddyyyy,
    is_valid_date_yyyyddmm,
    is_valid_date_yyyymmdd,
)


# ---------------------------------------------------------------------------
# convert_mmddyyyy
# ---------------------------------------------------------------------------

class TestConvertMMDDYYYY:
    def test_valid(self):
        assert convert_mmddyyyy("01152023") == date(2023, 1, 15)

    def test_leap_year(self):
        assert convert_mmddyyyy("02292024") == date(2024, 2, 29)

    def test_end_of_year(self):
        assert convert_mmddyyyy("12312025") == date(2025, 12, 31)

    def test_none_input(self):
        assert convert_mmddyyyy(None) is None

    def test_empty_string(self):
        assert convert_mmddyyyy("") is None

    def test_wrong_length(self):
        assert convert_mmddyyyy("0115202") is None
        assert convert_mmddyyyy("011520233") is None

    def test_invalid_date(self):
        assert convert_mmddyyyy("13012023") is None  # month 13
        assert convert_mmddyyyy("02302023") is None  # Feb 30

    def test_non_numeric(self):
        assert convert_mmddyyyy("ABCDEFGH") is None

    def test_all_zeros(self):
        assert convert_mmddyyyy("00000000") is None


# ---------------------------------------------------------------------------
# convert_yyyymmdd
# ---------------------------------------------------------------------------

class TestConvertYYYYMMDD:
    def test_valid(self):
        assert convert_yyyymmdd("20230115") == date(2023, 1, 15)

    def test_leap_year(self):
        assert convert_yyyymmdd("20240229") == date(2024, 2, 29)

    def test_none_input(self):
        assert convert_yyyymmdd(None) is None

    def test_empty_string(self):
        assert convert_yyyymmdd("") is None

    def test_wrong_length(self):
        assert convert_yyyymmdd("2023011") is None

    def test_invalid_date(self):
        assert convert_yyyymmdd("20231301") is None  # month 13
        assert convert_yyyymmdd("20230230") is None  # Feb 30

    def test_non_numeric(self):
        assert convert_yyyymmdd("ABCDEFGH") is None


# ---------------------------------------------------------------------------
# convert_yyyyddmm
# ---------------------------------------------------------------------------

class TestConvertYYYYDDMM:
    def test_valid(self):
        # YYYYDDMM: year=2023, day=15, month=01
        assert convert_yyyyddmm("20231501") == date(2023, 1, 15)

    def test_another_valid(self):
        # year=2024, day=29, month=02
        assert convert_yyyyddmm("20242902") == date(2024, 2, 29)

    def test_none_input(self):
        assert convert_yyyyddmm(None) is None

    def test_empty_string(self):
        assert convert_yyyyddmm("") is None

    def test_invalid(self):
        # day=32, month=01
        assert convert_yyyyddmm("20233201") is None

    def test_non_numeric(self):
        assert convert_yyyyddmm("ABCDEFGH") is None


# ---------------------------------------------------------------------------
# is_valid_date_* validators
# ---------------------------------------------------------------------------

class TestValidators:
    def test_valid_mmddyyyy(self):
        assert is_valid_date_mmddyyyy("01152023") is True

    def test_invalid_mmddyyyy(self):
        assert is_valid_date_mmddyyyy("99992023") is False

    def test_valid_yyyymmdd(self):
        assert is_valid_date_yyyymmdd("20230115") is True

    def test_invalid_yyyymmdd(self):
        assert is_valid_date_yyyymmdd(None) is False

    def test_valid_yyyyddmm(self):
        assert is_valid_date_yyyyddmm("20231501") is True

    def test_invalid_yyyyddmm(self):
        assert is_valid_date_yyyyddmm("") is False
