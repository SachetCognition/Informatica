"""
Base ETL job class providing common functionality for all ETL jobs.

This module provides the base class that all ETL jobs should inherit from,
including common setup, teardown, error handling, and counter tracking.
"""

from abc import ABC, abstractmethod
from datetime import datetime
from typing import Optional, Dict, Any, List
from pyspark.sql import SparkSession, DataFrame

from pyspark_etl.config.settings import Settings, get_settings
from pyspark_etl.utils.spark_utils import get_spark_session
from pyspark_etl.utils.error_handling import ErrorHandler
from pyspark_etl.utils.counters import CounterTracker
from pyspark_etl.utils.pay_period import PayPeriodUtils
from pyspark_etl.utils.email_utils import EmailNotifier


class BaseETLJob(ABC):
    """Base class for all ETL jobs."""
    
    def __init__(
        self,
        job_name: str,
        settings: Optional[Settings] = None,
        pp_num: Optional[int] = None,
        pp_year: Optional[int] = None,
        cycle_id: Optional[int] = None
    ):
        """
        Initialize the ETL job.
        
        Args:
            job_name: Name of the ETL job
            settings: Optional Settings object
            pp_num: Optional pay period number
            pp_year: Optional pay period year
            cycle_id: Optional cycle ID
        """
        self.job_name = job_name
        self.settings = settings or get_settings()
        self.pp_num = pp_num
        self.pp_year = pp_year
        self.cycle_id = cycle_id
        
        self.spark: Optional[SparkSession] = None
        self.error_handler: Optional[ErrorHandler] = None
        self.counter_tracker: Optional[CounterTracker] = None
        self.pay_period_utils: Optional[PayPeriodUtils] = None
        self.email_notifier: Optional[EmailNotifier] = None
        
        self.start_time: Optional[datetime] = None
        self.end_time: Optional[datetime] = None
        self.status: str = "NOT_STARTED"
    
    def setup(self) -> None:
        """Set up the job environment."""
        self.start_time = datetime.now()
        self.status = "RUNNING"
        
        # Initialize Spark session
        self.spark = get_spark_session(self.settings)
        
        # Initialize utilities
        self.pay_period_utils = PayPeriodUtils(self.spark, self.settings)
        
        # Validate and set pay period if not provided
        if self.pp_num is None or self.pp_year is None:
            pp_num, pp_year, _ = self.pay_period_utils.get_current_pay_period()
            self.pp_num = pp_num
            self.pp_year = pp_year
        
        # Initialize error handler and counter tracker
        self.error_handler = ErrorHandler(
            self.spark,
            self.job_name,
            self.settings,
            self.pp_num,
            self.pp_year,
            self.cycle_id
        )
        
        self.counter_tracker = CounterTracker(
            self.spark,
            self.job_name,
            self.settings,
            self.pp_num,
            self.pp_year,
            self.cycle_id
        )
        
        self.email_notifier = EmailNotifier(
            self.job_name,
            self.settings,
            self.pp_num,
            self.pp_year
        )
        
        self.error_handler.log_info(f"Starting job: {self.job_name}")
        self.error_handler.log_info(f"Pay Period: {self.pp_year}-{self.pp_num:02d}")
    
    def teardown(self) -> None:
        """Clean up after job execution."""
        self.end_time = datetime.now()
        
        # Write errors and counters to database
        error_count = self.error_handler.write_errors_to_table()
        self.counter_tracker.write_counters_to_table()
        
        # Log summary
        self.error_handler.log_info(f"Job completed with status: {self.status}")
        self.error_handler.log_info(f"Errors written: {error_count}")
        self.error_handler.log_info(self.counter_tracker.get_summary())
    
    @abstractmethod
    def execute(self) -> bool:
        """
        Execute the main job logic.
        
        Returns:
            True if job completed successfully, False otherwise
        """
        pass
    
    def run(self) -> bool:
        """
        Run the complete job workflow.
        
        Returns:
            True if job completed successfully, False otherwise
        """
        try:
            self.setup()
            success = self.execute()
            
            if success:
                self.status = "SUCCESS"
                self.send_success_notification()
            else:
                self.status = "FAILED"
                self.send_failure_notification()
            
            return success
            
        except Exception as e:
            self.status = "FAILED"
            self.error_handler.log_error(
                str(e),
                error_code="UNHANDLED_EXCEPTION"
            )
            self.send_failure_notification()
            raise
            
        finally:
            self.teardown()
    
    def send_success_notification(self) -> None:
        """Send success email notification."""
        if self.email_notifier:
            self.email_notifier.send_success(
                self.counter_tracker.get_all_counters()
            )
    
    def send_failure_notification(self) -> None:
        """Send failure email notification."""
        if self.email_notifier and self.error_handler:
            errors = [e.error_message for e in self.error_handler.errors]
            self.email_notifier.send_failure(
                self.counter_tracker.get_all_counters(),
                errors
            )
    
    def validate_parameters(self) -> bool:
        """
        Validate job parameters.
        
        Returns:
            True if parameters are valid, False otherwise
        """
        if self.pp_num is None or self.pp_year is None:
            self.error_handler.log_error(
                "Pay period parameters are required",
                error_code="INVALID_PARAMETERS"
            )
            return False
        
        # Validate pay period exists
        result = self.pay_period_utils.get_pay_period_by_num(
            self.pp_num, self.pp_year
        )
        if result is None:
            self.error_handler.log_error(
                f"Invalid pay period: {self.pp_year}-{self.pp_num:02d}",
                error_code="INVALID_PAY_PERIOD"
            )
            return False
        
        return True
    
    def get_job_metadata(self) -> Dict[str, Any]:
        """
        Get job metadata for logging/tracking.
        
        Returns:
            Dictionary of job metadata
        """
        return {
            "job_name": self.job_name,
            "pp_num": self.pp_num,
            "pp_year": self.pp_year,
            "cycle_id": self.cycle_id,
            "start_time": self.start_time,
            "end_time": self.end_time,
            "status": self.status,
            "environment": self.settings.environment
        }
