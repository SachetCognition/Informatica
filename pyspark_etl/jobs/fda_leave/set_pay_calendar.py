"""
FDA Set Pay Calendar Job - Sets pay period parameters.

Equivalent to Informatica mappings:
- m_0020_PM_FDA_Set_CPM_Calendar
- m_0025_PM_FDA_Set_Pay_Calendar
"""

from typing import Optional, Tuple
from datetime import date
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from pyspark_etl.config.settings import Settings
from pyspark_etl.jobs.base_job import BaseETLJob
from pyspark_etl.utils.spark_utils import read_jdbc, write_jdbc


class FDASetPayCalendarJob(BaseETLJob):
    """
    FDA Set Pay Calendar Job.
    
    This job validates and sets the pay period parameters for the FDA Leave
    workflow. It reads from the PAY_PERIOD table and validates that the
    specified pay period exists.
    """
    
    CPM_CYCLE_TABLE = "CPM_CYCLE_TBL"
    
    def __init__(
        self,
        settings: Optional[Settings] = None,
        pp_num: Optional[int] = None,
        pp_year: Optional[int] = None,
        cycle_id: Optional[int] = None
    ):
        """
        Initialize the FDA Set Pay Calendar Job.
        
        Args:
            settings: Optional Settings object
            pp_num: Optional pay period number
            pp_year: Optional pay period year
            cycle_id: Optional cycle ID
        """
        super().__init__(
            job_name="m_0025_PM_FDA_Set_Pay_Calendar",
            settings=settings,
            pp_num=pp_num,
            pp_year=pp_year,
            cycle_id=cycle_id
        )
        self.pp_end_date: Optional[date] = None
    
    def execute(self) -> bool:
        """
        Execute the pay calendar setup job.
        
        This job:
        1. Validates pay period parameters
        2. Looks up pay period in PAY_PERIOD table
        3. Updates CPM_CYCLE_TBL with current processing info
        
        Returns:
            True if successful, False otherwise
        """
        self.error_handler.log_info("Setting pay calendar parameters")
        
        # Step 1: Validate and get pay period info
        if not self._validate_pay_period():
            return False
        
        # Step 2: Get current pay period if using defaults
        if self.pp_num is None or self.pp_year is None:
            if not self._get_current_pay_period():
                return False
        
        # Step 3: Lookup pay period details
        if not self._lookup_pay_period():
            return False
        
        # Step 4: Update CPM_CYCLE_TBL
        if not self._update_cycle_table():
            return False
        
        # Set counters
        self.counter_tracker.set_counter("PP_NUM", self.pp_num)
        self.counter_tracker.set_counter("PP_YEAR", self.pp_year)
        
        self.error_handler.log_info(
            f"Pay calendar set: {self.pp_year}-{self.pp_num:02d}, "
            f"End Date: {self.pp_end_date}"
        )
        return True
    
    def _validate_pay_period(self) -> bool:
        """Validate pay period parameters if provided."""
        if self.pp_num is not None:
            if not (1 <= self.pp_num <= 27):
                self.error_handler.log_error(
                    f"Invalid pay period number: {self.pp_num}",
                    error_code="INVALID_PP_NUM"
                )
                return False
        
        if self.pp_year is not None:
            if not (2000 <= self.pp_year <= 2100):
                self.error_handler.log_error(
                    f"Invalid pay period year: {self.pp_year}",
                    error_code="INVALID_PP_YEAR"
                )
                return False
        
        return True
    
    def _get_current_pay_period(self) -> bool:
        """Get the current pay period from PAY_PERIOD table."""
        try:
            pp_num, pp_year, pp_end_date = self.pay_period_utils.get_current_pay_period()
            self.pp_num = pp_num
            self.pp_year = pp_year
            self.pp_end_date = pp_end_date
            
            self.error_handler.log_info(
                f"Using current pay period: {pp_year}-{pp_num:02d}"
            )
            return True
            
        except Exception as e:
            self.error_handler.log_error(
                f"Failed to get current pay period: {str(e)}",
                error_code="PP_LOOKUP_FAILED"
            )
            return False
    
    def _lookup_pay_period(self) -> bool:
        """Look up pay period details from PAY_PERIOD table."""
        try:
            result = self.pay_period_utils.get_pay_period_by_num(
                self.pp_num, self.pp_year
            )
            
            if result is None:
                self.error_handler.log_error(
                    f"Pay period not found: {self.pp_year}-{self.pp_num:02d}",
                    error_code="PP_NOT_FOUND"
                )
                return False
            
            _, _, self.pp_end_date = result
            return True
            
        except Exception as e:
            self.error_handler.log_error(
                f"Failed to lookup pay period: {str(e)}",
                error_code="PP_LOOKUP_FAILED"
            )
            return False
    
    def _update_cycle_table(self) -> bool:
        """Update the CPM_CYCLE_TBL with current processing info."""
        try:
            # Create update record
            cycle_data = [(
                "FDA_LEAVE",
                self.pp_year,
                self.pp_num,
                self.pp_end_date,
                self.cycle_id or 1
            )]
            
            cycle_df = self.spark.createDataFrame(
                cycle_data,
                ["PROCESS_NAME", "PP_END_YEAR", "PP_NUM", "PP_END_DTE", "CYCLE_ID"]
            )
            
            # Write to cycle table (upsert logic)
            write_jdbc(
                cycle_df,
                self.CPM_CYCLE_TABLE,
                self.settings,
                mode="append"
            )
            
            self.error_handler.log_info("CPM_CYCLE_TBL updated")
            return True
            
        except Exception as e:
            self.error_handler.log_error(
                f"Failed to update cycle table: {str(e)}",
                error_code="CYCLE_UPDATE_FAILED"
            )
            return False
    
    def get_pay_period_info(self) -> Tuple[int, int, date]:
        """
        Get the validated pay period information.
        
        Returns:
            Tuple of (pp_num, pp_year, pp_end_date)
        """
        return (self.pp_num, self.pp_year, self.pp_end_date)
