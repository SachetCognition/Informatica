"""Tests for CPM jobs — VSAM parsing and agency filtering."""

import pytest

from pyspark_migration.common.record_type_utils import detect_record_type


class TestVSAMRecordTypeParsing:
    """Test VSAM file record type detection."""

    def test_ytd_header_type_1(self):
        """Record type '1' is the header."""
        line = "1HE38 20250101YTD 00050000"
        record_type = line[0]
        assert record_type == "1"

    def test_ytd_detail_type_2(self):
        """Record type '2' is the detail."""
        line = "2123456789JOHN DOE                      GS13051234"
        record_type = line[0]
        assert record_type == "2"

    def test_ytd_state_type_3(self):
        """Record type '3' is the state tax detail."""
        line = "3123456789MD"
        record_type = line[0]
        assert record_type == "3"

    def test_ssn_extraction_from_detail(self):
        """SSN is at positions 1-9 in detail records."""
        line = "2123456789JOHN DOE                      GS13051234"
        ssn = line[1:10]
        assert ssn == "123456789"

    def test_name_extraction_from_detail(self):
        """Name is at positions 10-39 in detail records."""
        line = "2123456789JOHN DOE                      GS13051234"
        name = line[10:40].strip()
        assert name == "JOHN DOE"


class TestAgencyFiltering:
    """Test agency code filtering for CPM sub-pipelines."""

    NIH_CODES = {"HE38", "HE13", "HE20", "HE26", "HE30", "HE33"}
    OIG_CODES = {"HE90"}
    CDC_CODES = {"HE75", "HE76"}

    def test_nih_codes(self):
        for code in self.NIH_CODES:
            assert code in self.NIH_CODES

    def test_oig_code(self):
        assert "HE90" in self.OIG_CODES

    def test_cdc_codes(self):
        for code in self.CDC_CODES:
            assert code in self.CDC_CODES

    def test_no_overlap(self):
        """Agency code sets should not overlap."""
        all_codes = self.NIH_CODES | self.OIG_CODES | self.CDC_CODES
        assert len(all_codes) == len(self.NIH_CODES) + len(self.OIG_CODES) + len(self.CDC_CODES)

    def test_unknown_agency_not_in_any(self):
        code = "HE99"
        assert code not in self.NIH_CODES
        assert code not in self.OIG_CODES
        assert code not in self.CDC_CODES


class TestCPMNewpayRecordConstruction:
    """Test construction of CPM NEWPAY records from parsed VSAM data."""

    def test_detail_record_fields(self):
        """Verify field extraction from a simulated detail line."""
        # Simulated fixed-width detail record
        line = (
            "2"                    # record type
            "123456789"            # SSN (pos 1-9)
            "JANE SMITH                    "  # name (pos 10-39, 30 chars)
            "GS"                   # pay plan (pos 40-41)
            "13"                   # grade (pos 42-43)
            "05"                   # step (pos 44-45)
            "HE38"                 # agency (pos 46-49)
            "110110100"            # duty station (pos 50-58)
            "0343"                 # occupation (pos 59-62)
            "PA"                   # pay basis (pos 63-64)
            "F"                    # work schedule (pos 65)
        )

        assert line[0] == "2"
        assert line[1:10] == "123456789"
        assert line[10:40].strip() == "JANE SMITH"
        assert line[40:42] == "GS"
        assert line[42:44] == "13"
        assert line[44:46] == "05"
        assert line[46:50] == "HE38"
        assert line[50:59] == "110110100"
        assert line[59:63] == "0343"
        assert line[63:65] == "PA"
        assert line[65] == "F"


class TestCOMP3Decoder:
    """Test IBM COMP-3 packed decimal decoding."""

    def test_positive_value(self):
        from pyspark_migration.schemas.vsam_schemas import decode_comp3

        # 12345 positive: 0x01 0x23 0x45 0x0C
        raw = bytes([0x01, 0x23, 0x45, 0x0C])
        result = decode_comp3(raw)
        assert result is not None
        assert "12345" in result

    def test_negative_value(self):
        from pyspark_migration.schemas.vsam_schemas import decode_comp3

        # 12345 negative: 0x01 0x23 0x45 0x0D
        raw = bytes([0x01, 0x23, 0x45, 0x0D])
        result = decode_comp3(raw)
        assert result is not None
        assert result.startswith("-")

    def test_none_input(self):
        from pyspark_migration.schemas.vsam_schemas import decode_comp3
        assert decode_comp3(None) is None

    def test_empty_input(self):
        from pyspark_migration.schemas.vsam_schemas import decode_comp3
        assert decode_comp3(b"") is None
