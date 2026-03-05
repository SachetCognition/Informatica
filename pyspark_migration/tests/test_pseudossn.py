"""Tests for the Pseudossn pipeline — end-to-end with sample data."""

import os
import tempfile
from unittest.mock import MagicMock, patch

import pytest

from pyspark_migration.common.date_utils import convert_mmddyyyy, convert_yyyymmdd
from pyspark_migration.common.numeric_utils import parse_signed_amount
from pyspark_migration.common.record_type_utils import detect_record_type, is_valid_ssn


class TestPseudossnRecordTypePipeline:
    """Test the record-type detection portion of the Pseudossn pipeline."""

    def test_header_detection(self):
        """HEADER record in SSN field → type 'H'."""
        line = "HEADER   " + " " * 491  # 500-byte record
        ssn = line[:9].strip()
        assert detect_record_type(ssn) == "H"

    def test_trailer_detection(self):
        """TRAILER record in SSN field → type 'T'."""
        line = "TRAILER  " + " " * 491
        ssn = line[:9].strip()
        assert detect_record_type(ssn) == "T"

    def test_detail_detection(self):
        """Numeric SSN → type 'D' with valid SSN."""
        ssn = "123456789"
        assert detect_record_type(ssn) == "D"
        assert is_valid_ssn(ssn) is True


class TestPseudossnConversions:
    """Test the date and numeric conversions applied in exp_Conversions."""

    def test_hire_date_mmddyyyy(self):
        assert convert_mmddyyyy("03152020") is not None

    def test_separation_date_yyyymmdd(self):
        assert convert_yyyymmdd("20201231") is not None

    def test_unif_allow_amt_signed(self):
        result = parse_signed_amount("05000+", total_length=6, decimal_digits=2)
        assert result is not None
        assert float(result) == 50.0

    def test_appt_limit_hrs_signed(self):
        result = parse_signed_amount("200000+", total_length=7, decimal_digits=2)
        assert result is not None
        assert float(result) == 2000.0

    def test_max_annual_pay_signed(self):
        result = parse_signed_amount("1860000+", total_length=8, decimal_digits=2)
        assert result is not None
        assert float(result) == 18600.0


class TestPseudossnFlatFileParsing:
    """Test flat file construction and field extraction logic."""

    def _build_sample_record(self, ssn: str = "123456789") -> str:
        """Build a 500-byte sample Pseudossn record."""
        record = ssn.ljust(9)                    # PSEUDO_SSN (0-8)
        record += "JOHN DOE".ljust(30)           # EMPLOYEE_NAME (9-38)
        record += "03152020"                      # HIRE_DATE (39-46) MMDDYYYY
        record += "01012019"                      # CAREER_START_DATE (47-54)
        record += "01012018"                      # CAREER_CONV_DATE (55-62)
        record += "BIW"                           # PAY_GROUP_CD (63-65)
        record += "GS"                            # GVT_PAY_PLAN (66-67)
        record += "13"                            # GRADE (68-69)
        record += "05"                            # STEP_CD (70-71)
        # Pad to 500 bytes
        record += " " * (500 - len(record))
        return record[:500]

    def test_record_length(self):
        record = self._build_sample_record()
        assert len(record) == 500

    def test_ssn_extraction(self):
        record = self._build_sample_record("987654321")
        ssn = record[0:9].strip()
        assert ssn == "987654321"

    def test_name_extraction(self):
        record = self._build_sample_record()
        name = record[9:39].strip()
        assert name == "JOHN DOE"

    def test_hire_date_extraction(self):
        record = self._build_sample_record()
        hire_date_str = record[39:47]
        assert hire_date_str == "03152020"
        assert convert_mmddyyyy(hire_date_str) is not None

    def test_header_record(self):
        record = "HEADER   " + " " * 491
        record = record[:500]
        ssn = record[0:9].strip()
        assert detect_record_type(ssn) == "H"
        assert is_valid_ssn(ssn) is False

    def test_trailer_record(self):
        record = "TRAILER  " + " " * 491
        record = record[:500]
        ssn = record[0:9].strip()
        assert detect_record_type(ssn) == "T"
        assert is_valid_ssn(ssn) is False

    def test_detail_record(self):
        record = self._build_sample_record("123456789")
        ssn = record[0:9].strip()
        assert detect_record_type(ssn) == "D"
        assert is_valid_ssn(ssn) is True

    def test_sample_file_creation(self):
        """Create a sample file with H/D/T records and verify counts."""
        header = "HEADER   " + " " * 491
        detail1 = self._build_sample_record("111111111")
        detail2 = self._build_sample_record("222222222")
        trailer = "TRAILER  " + " " * 491

        records = [header[:500], detail1, detail2, trailer[:500]]

        types = [detect_record_type(r[:9].strip()) for r in records]
        assert types.count("H") == 1
        assert types.count("D") == 2
        assert types.count("T") == 1
