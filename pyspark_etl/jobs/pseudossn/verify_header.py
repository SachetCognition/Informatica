"""
Verify Header Job - Verifies PseudoSSN file header date.

Equivalent to Informatica mapping: m_Pseudossn_Verify_Header_Date_Current_Pay_Period
"""

from typing import Optional
from datetime import date
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from pyspark_etl.config.settings import Settings
from pyspark_etl.jobs.base_job import BaseETLJob


class VerifyHeaderJob(BaseETLJob):
    """
    Verify Header Job.
    
    This job verifies that the header date in the PseudoSSN file
    matches the end date for the current pay period.
    """
    
    def __init__(
        self,
        settings: Optional[Settings] = None,
        pp_num: Optional[int] = None,
        pp_year: Optional[int] = None,
        cycle_id: Optional[int] = None,
        input_file_path: Optional[str] = None
    ):
        """
        Initialize the Verify Header Job.
        
        Args:
            settings: Optional Settings object
            pp_num: Optional pay period number
            pp_year: Optional pay period year
            cycle_id: Optional cycle ID
            input_file_path: Path to the input file
        """
        super().__init__(
            job_name="m_Pseudossn_Verify_Header_Date",
            settings=settings,
            pp_num=pp_num,
            pp_year=pp_year,
            cycle_id=cycle_id
        )
        self.input_file_path = input_file_path
        self.header_date: Optional[date] = None
        self.expected_date: Optional[date] = None
    
    def execute(self) -> bool:
        """
        Execute the header verification job.
        
        This job:
        1. Reads the header record from the input file
        2. Extracts the date from the header
        3. Compares with the current pay period end date
        4. Fails if dates don't match
        
        Returns:
            True if header date matches, False otherwise
        """
        self.error_handler.log_info("Verifying PseudoSSN file header date")
        
        # Step 1: Get expected pay period end date
        if not self._get_expected_date():
            return False
        
        # Step 2: Read header record
        header_df = self._read_header_record()
        if header_df is None:
            return False
        
        # Step 3: Extract header date
        if not self._extract_header_date(header_df):
            return False
        
        # Step 4: Compare dates
        if not self._compare_dates():
            return False
        
        self.counter_tracker.set_counter("HEADER_VERIFIED", 1)
        self.error_handler.log_info(
            f"Header date verified: {self.header_date} matches expected {self.expected_date}"
        )
        return True
    
    def _get_expected_date(self) -> bool:
        """Get the expected pay period end date."""
        try:
            _, _, pp_end_date = self.pay_period_utils.get_pay_period_by_num(
                self.pp_num, self.pp_year
            )
            self.expected_date = pp_end_date
            return True
            
        except Exception as e:
            self.error_handler.log_error(
                f"Failed to get pay period end date: {str(e)}",
                error_code="PP_LOOKUP_FAILED"
            )
            return False
    
    def _read_header_record(self) -> Optional[DataFrame]:
        """Read the header record from the input file."""
        try:
            if self.input_file_path is None:
                filename = f"PSEUDOSSN_SDA_{self.pp_year}_{self.pp_num:02d}.dat"
                self.input_file_path = self.settings.files.get_input_path(filename)
            
            # Read first line (header)
            df = self.spark.read.text(self.input_file_path).limit(1)
            
            if df.count() == 0:
                self.error_handler.log_error(
                    "Input file is empty",
                    error_code="EMPTY_FILE"
                )
                return None
            
            return df
            
        except Exception as e:
            self.error_handler.log_error(
                f"Failed to read header: {str(e)}",
                error_code="READ_ERROR"
            )
            return None
    
    def _extract_header_date(self, df: DataFrame) -> bool:
        """Extract the date from the header record."""
        try:
            # Header format: First character is 'H' or '0', followed by date
            # Date is typically in positions 2-9 (YYYYMMDD) or 2-7 (MMDDYY)
            header_row = df.first()
            header_value = header_row["value"]
            
            # Try different date formats
            # Format 1: YYYYMMDD starting at position 2
            date_str = header_value[1:9]
            try:
                self.header_date = date(
                    int(date_str[0:4]),
                    int(date_str[4:6]),
                    int(date_str[6:8])
                )
                return True
            except (ValueError, IndexError):
                pass
            
            # Format 2: MMDDYYYY starting at position 2
            try:
                self.header_date = date(
                    int(date_str[4:8]),
                    int(date_str[0:2]),
                    int(date_str[2:4])
                )
                return True
            except (ValueError, IndexError):
                pass
            
            # Format 3: Date in columns 2-3 (MM) and 4-5 (DD) with year elsewhere
            try:
                mm = int(header_value[1:3])
                dd = int(header_value[3:5])
                # Try to find year in header
                for i in range(5, len(header_value) - 3):
                    try:
                        yyyy = int(header_value[i:i+4])
                        if 2000 <= yyyy <= 2100:
                            self.header_date = date(yyyy, mm, dd)
                            return True
                    except (ValueError, IndexError):
                        continue
            except (ValueError, IndexError):
                pass
            
            self.error_handler.log_error(
                f"Could not parse header date from: {header_value[:20]}",
                error_code="INVALID_HEADER_DATE"
            )
            return False
            
        except Exception as e:
            self.error_handler.log_error(
                f"Failed to extract header date: {str(e)}",
                error_code="HEADER_PARSE_ERROR"
            )
            return False
    
    def _compare_dates(self) -> bool:
        """Compare header date with expected pay period end date."""
        if self.header_date != self.expected_date:
            self.error_handler.log_error(
                f"Header date {self.header_date} does not match "
                f"expected pay period end date {self.expected_date}",
                error_code="DATE_MISMATCH"
            )
            return False
        
        return True
