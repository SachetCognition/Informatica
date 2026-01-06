"""
FDA Verify File Job - Validates input file existence and format.

Equivalent to Informatica mapping: m_0010_PM_FDA_Verify_File
"""

import os
from typing import Optional
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from pyspark_etl.config.settings import Settings
from pyspark_etl.jobs.base_job import BaseETLJob


class FDAVerifyFileJob(BaseETLJob):
    """
    FDA Verify File Job.
    
    This job verifies that the input file exists and has the expected format
    before processing begins.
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
        Initialize the FDA Verify File Job.
        
        Args:
            settings: Optional Settings object
            pp_num: Optional pay period number
            pp_year: Optional pay period year
            cycle_id: Optional cycle ID
            input_file_path: Path to the input file
        """
        super().__init__(
            job_name="m_0010_PM_FDA_Verify_File",
            settings=settings,
            pp_num=pp_num,
            pp_year=pp_year,
            cycle_id=cycle_id
        )
        self.input_file_path = input_file_path
    
    def execute(self) -> bool:
        """
        Execute the file verification job.
        
        Returns:
            True if file is valid, False otherwise
        """
        self.error_handler.log_info("Verifying FDA input file")
        
        # Determine input file path
        if self.input_file_path is None:
            self.input_file_path = self._get_default_input_path()
        
        # Check if file exists
        if not self._verify_file_exists():
            return False
        
        # Verify file format
        if not self._verify_file_format():
            return False
        
        # Count records
        record_count = self._count_records()
        self.counter_tracker.set_counter("INPUT_RECORDS", record_count)
        
        if record_count == 0:
            self.error_handler.log_error(
                "Input file is empty",
                error_code="EMPTY_FILE"
            )
            return False
        
        self.error_handler.log_info(f"File verified: {record_count} records found")
        return True
    
    def _get_default_input_path(self) -> str:
        """Get the default input file path based on pay period."""
        filename = f"FDA_TATRAN_{self.pp_year}_{self.pp_num:02d}.dat"
        return self.settings.files.get_input_path(filename)
    
    def _verify_file_exists(self) -> bool:
        """Verify that the input file exists."""
        # For local files
        if os.path.exists(self.input_file_path):
            self.error_handler.log_info(f"Input file found: {self.input_file_path}")
            return True
        
        # For HDFS/S3 paths, try to read
        try:
            df = self.spark.read.text(self.input_file_path).limit(1)
            df.count()
            self.error_handler.log_info(f"Input file found: {self.input_file_path}")
            return True
        except Exception as e:
            self.error_handler.log_error(
                f"Input file not found: {self.input_file_path}",
                error_code="FILE_NOT_FOUND"
            )
            return False
    
    def _verify_file_format(self) -> bool:
        """Verify the input file format."""
        try:
            # Read first few lines to verify format
            df = self.spark.read.text(self.input_file_path).limit(10)
            
            # Check record length (FDA TATRAN records should be fixed width)
            df_with_length = df.withColumn("record_length", F.length(F.col("value")))
            
            # Get distinct lengths
            lengths = df_with_length.select("record_length").distinct().collect()
            
            if len(lengths) > 2:  # Allow for header/trailer with different length
                self.error_handler.log_warning(
                    f"Multiple record lengths found: {[r['record_length'] for r in lengths]}"
                )
            
            self.error_handler.log_info("File format verified")
            return True
            
        except Exception as e:
            self.error_handler.log_error(
                f"Failed to verify file format: {str(e)}",
                error_code="FORMAT_ERROR"
            )
            return False
    
    def _count_records(self) -> int:
        """Count records in the input file."""
        try:
            df = self.spark.read.text(self.input_file_path)
            return df.count()
        except Exception as e:
            self.error_handler.log_error(
                f"Failed to count records: {str(e)}",
                error_code="COUNT_ERROR"
            )
            return 0
