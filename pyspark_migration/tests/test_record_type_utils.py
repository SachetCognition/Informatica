"""Tests for common.record_type_utils — H/D/T detection and SSN validation."""

import pytest

from pyspark_migration.common.record_type_utils import (
    detect_record_type,
    is_valid_ssn,
)


class TestDetectRecordType:
    def test_header(self):
        assert detect_record_type("HEADER some data") == "H"

    def test_header_exact(self):
        assert detect_record_type("HEADER") == "H"

    def test_trailer(self):
        assert detect_record_type("TRAILER some data") == "T"

    def test_trailer_exact(self):
        assert detect_record_type("TRAILER") == "T"

    def test_detail_numeric_ssn(self):
        assert detect_record_type("123456789") == "D"

    def test_detail_non_numeric(self):
        assert detect_record_type("ABCDE1234") == "D"

    def test_none_input(self):
        assert detect_record_type(None) == "D"

    def test_empty_string(self):
        assert detect_record_type("") == "D"

    def test_partial_header(self):
        # "HEAD" is not "HEADER" — should be 'D'
        assert detect_record_type("HEAD12345") == "D"

    def test_partial_trailer(self):
        # "TRAIL" is not "TRAILER" — should be 'D'
        assert detect_record_type("TRAIL1234") == "D"

    def test_lowercase_header(self):
        # Case-sensitive: lowercase should be 'D'
        assert detect_record_type("header data") == "D"


class TestIsValidSSN:
    def test_valid_9_digit(self):
        assert is_valid_ssn("123456789") is True

    def test_valid_with_leading_zeros(self):
        assert is_valid_ssn("001234567") is True

    def test_none_input(self):
        assert is_valid_ssn(None) is False

    def test_empty_string(self):
        assert is_valid_ssn("") is False

    def test_contains_letters(self):
        assert is_valid_ssn("12345ABCD") is False

    def test_contains_spaces(self):
        # "123 456" stripped → "123 456" contains space → not all digits
        assert is_valid_ssn("123 456") is False

    def test_header_value(self):
        assert is_valid_ssn("HEADER") is False

    def test_trailer_value(self):
        assert is_valid_ssn("TRAILER") is False

    def test_decimal_value(self):
        assert is_valid_ssn("123.456") is False

    def test_negative_value(self):
        assert is_valid_ssn("-12345678") is False

    def test_whitespace_only(self):
        assert is_valid_ssn("   ") is False

    def test_padded_valid(self):
        assert is_valid_ssn("  123456789  ") is True
