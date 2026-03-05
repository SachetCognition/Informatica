"""Tests for pay_calendar jobs — set and verify logic."""

from unittest.mock import MagicMock, patch, call

import pytest

from pyspark_migration.jobs.pay_calendar.set_pay_calendar import set_pay_calendar
from pyspark_migration.jobs.pay_calendar.verify_pay_calendar import (
    PayCalendarVerificationError,
    verify_pay_calendar,
)


class TestSetPayCalendar:
    """Test set_pay_calendar in parameter mode and date mode."""

    def test_parameter_mode(self):
        """When pp_num and pp_end_year are given, use direct UPDATE."""
        mock_conn = MagicMock()

        set_pay_calendar(mock_conn, pp_num=5, pp_end_year=2025)

        # Should call execute_sql twice: reset all, then set one
        assert mock_conn.execute_sql.call_count == 2

        # First call: reset
        first_sql = mock_conn.execute_sql.call_args_list[0][0][0]
        assert "CURR_PP_FLAG = 'N'" in first_sql

        # Second call: set specific
        second_sql = mock_conn.execute_sql.call_args_list[1][0][0]
        assert "CURR_PP_FLAG = 'Y'" in second_sql
        assert "PP_NUM" in second_sql

    def test_date_mode(self):
        """When no pp_num/pp_end_year, use date-based matching."""
        mock_conn = MagicMock()

        set_pay_calendar(mock_conn)

        assert mock_conn.execute_sql.call_count == 2

        second_sql = mock_conn.execute_sql.call_args_list[1][0][0]
        assert "PP_START_DTE" in second_sql
        assert "PP_END_DTE" in second_sql


class TestVerifyPayCalendar:
    """Test verify_pay_calendar including ABORT scenario."""

    @patch("pyspark_migration.jobs.pay_calendar.verify_pay_calendar.send_email")
    def test_exactly_one_current(self, mock_email):
        """When count == 1, should return the pay period dict."""
        mock_conn = MagicMock()
        mock_spark = MagicMock()

        # Mock execute_sql to return count = 1
        mock_conn.execute_sql.return_value = [(1,)]

        # Mock read_query to return a DataFrame with one row
        mock_row = MagicMock()
        mock_row.asDict.return_value = {
            "PP_NUM": 5,
            "PP_END_YEAR": 2025,
            "PP_START_DTE": None,
            "PP_END_DTE": None,
            "CURR_PP_FLAG": "Y",
        }
        mock_df = MagicMock()
        mock_df.collect.return_value = [mock_row]
        mock_conn.read_query.return_value = mock_df

        result = verify_pay_calendar(mock_conn, mock_spark)

        assert result["PP_NUM"] == 5
        assert result["PP_END_YEAR"] == 2025
        mock_email.assert_called_once()

    def test_zero_current_raises(self):
        """When count == 0, should raise PayCalendarVerificationError."""
        mock_conn = MagicMock()
        mock_spark = MagicMock()
        mock_conn.execute_sql.return_value = [(0,)]

        with pytest.raises(PayCalendarVerificationError, match="found 0"):
            verify_pay_calendar(mock_conn, mock_spark)

    def test_multiple_current_raises(self):
        """When count > 1, should raise PayCalendarVerificationError."""
        mock_conn = MagicMock()
        mock_spark = MagicMock()
        mock_conn.execute_sql.return_value = [(3,)]

        with pytest.raises(PayCalendarVerificationError, match="found 3"):
            verify_pay_calendar(mock_conn, mock_spark)

    def test_empty_result_raises(self):
        """When execute_sql returns empty, should raise."""
        mock_conn = MagicMock()
        mock_spark = MagicMock()
        mock_conn.execute_sql.return_value = []

        with pytest.raises(PayCalendarVerificationError, match="found 0"):
            verify_pay_calendar(mock_conn, mock_spark)
