"""
FDA Counters Job - Generates I/O counters and statistics.

Equivalent to Informatica mappings:
- m_0150_PM_FDA_Error_Counter
- m_0500_PM_FDA_IO_Counter
"""

from typing import Optional, Dict
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from pyspark_etl.config.settings import Settings
from pyspark_etl.jobs.base_job import BaseETLJob
from pyspark_etl.utils.spark_utils import read_jdbc, write_jdbc, write_csv


class FDACountersJob(BaseETLJob):
    """
    FDA Counters Job.
    
    This job generates various counters and statistics for the FDA Leave
    workflow, including record counts, error counts, and leave record counts.
    """
    
    TATRAN_TABLE = "HI_PM_FDA_TATRAN_TBL"
    ERROR_TABLE = "ERROR_TBL"
    COUNTER_TABLE = "COUNTER_TBL"
    
    def __init__(
        self,
        settings: Optional[Settings] = None,
        pp_num: Optional[int] = None,
        pp_year: Optional[int] = None,
        cycle_id: Optional[int] = None
    ):
        """
        Initialize the FDA Counters Job.
        
        Args:
            settings: Optional Settings object
            pp_num: Optional pay period number
            pp_year: Optional pay period year
            cycle_id: Optional cycle ID
        """
        super().__init__(
            job_name="m_0500_PM_FDA_IO_Counter",
            settings=settings,
            pp_num=pp_num,
            pp_year=pp_year,
            cycle_id=cycle_id
        )
    
    def execute(self) -> bool:
        """
        Execute the counters job.
        
        This job:
        1. Counts total TATRAN records
        2. Counts records by type
        3. Counts leave records
        4. Counts errors
        5. Writes counters to database and file
        
        Returns:
            True if successful, False otherwise
        """
        self.error_handler.log_info("Generating FDA Leave counters")
        
        # Step 1: Count TATRAN records
        tatran_counts = self._count_tatran_records()
        
        # Step 2: Count leave records
        leave_counts = self._count_leave_records()
        
        # Step 3: Count errors
        error_counts = self._count_errors()
        
        # Step 4: Aggregate all counters
        all_counters = {**tatran_counts, **leave_counts, **error_counts}
        
        for name, value in all_counters.items():
            self.counter_tracker.set_counter(name, value)
        
        # Step 5: Write counters to database
        self.counter_tracker.write_counters_to_table()
        
        # Step 6: Write counters to message file
        self._write_message_file(all_counters)
        
        self.error_handler.log_info(f"Counters generated: {len(all_counters)} metrics")
        return True
    
    def _count_tatran_records(self) -> Dict[str, int]:
        """Count TATRAN records by type."""
        counters = {}
        
        try:
            query = f"""
                (SELECT FDA_REC_TYPE, COUNT(*) as CNT
                 FROM {self.TATRAN_TABLE}
                 WHERE FDA_PP_YEAR = '{self.pp_year}'
                   AND FDA_PP_NUM = '{self.pp_num:02d}'
                 GROUP BY FDA_REC_TYPE) t
            """
            df = read_jdbc(query, self.settings, use_source_db=False)
            
            # Get total count
            total_query = f"""
                (SELECT COUNT(*) as TOTAL
                 FROM {self.TATRAN_TABLE}
                 WHERE FDA_PP_YEAR = '{self.pp_year}'
                   AND FDA_PP_NUM = '{self.pp_num:02d}') t
            """
            total_df = read_jdbc(total_query, self.settings, use_source_db=False)
            total_row = total_df.first()
            counters["TATRAN_TOTAL_RECORDS"] = total_row["TOTAL"] if total_row else 0
            
            # Get counts by record type
            for row in df.collect():
                rec_type = row["FDA_REC_TYPE"]
                count = row["CNT"]
                counters[f"TATRAN_REC_TYPE_{rec_type}"] = count
            
        except Exception as e:
            self.error_handler.log_warning(f"Failed to count TATRAN records: {str(e)}")
            counters["TATRAN_TOTAL_RECORDS"] = 0
        
        return counters
    
    def _count_leave_records(self) -> Dict[str, int]:
        """Count leave-specific records."""
        counters = {}
        
        try:
            # Leave record types: 10, 11, 12, 20
            leave_types = ["10", "11", "12", "20"]
            
            query = f"""
                (SELECT COUNT(*) as LEAVE_COUNT
                 FROM {self.TATRAN_TABLE}
                 WHERE FDA_PP_YEAR = '{self.pp_year}'
                   AND FDA_PP_NUM = '{self.pp_num:02d}'
                   AND FDA_REC_TYPE IN ('10', '11', '12', '20')) t
            """
            df = read_jdbc(query, self.settings, use_source_db=False)
            row = df.first()
            counters["LEAVE_RECORDS"] = row["LEAVE_COUNT"] if row else 0
            
            # Count unique employees with leave records
            emp_query = f"""
                (SELECT COUNT(DISTINCT FDA_EMP_ID) as EMP_COUNT
                 FROM {self.TATRAN_TABLE}
                 WHERE FDA_PP_YEAR = '{self.pp_year}'
                   AND FDA_PP_NUM = '{self.pp_num:02d}'
                   AND FDA_REC_TYPE IN ('10', '11', '12', '20')) t
            """
            emp_df = read_jdbc(emp_query, self.settings, use_source_db=False)
            emp_row = emp_df.first()
            counters["EMPLOYEES_WITH_LEAVE"] = emp_row["EMP_COUNT"] if emp_row else 0
            
        except Exception as e:
            self.error_handler.log_warning(f"Failed to count leave records: {str(e)}")
            counters["LEAVE_RECORDS"] = 0
            counters["EMPLOYEES_WITH_LEAVE"] = 0
        
        return counters
    
    def _count_errors(self) -> Dict[str, int]:
        """Count error records."""
        counters = {}
        
        try:
            query = f"""
                (SELECT ERROR_CODE, COUNT(*) as CNT
                 FROM {self.ERROR_TABLE}
                 WHERE PP_END_YEAR = {self.pp_year}
                   AND PP_NUM = {self.pp_num}
                   AND PROCESS_NAME LIKE 'FDA%'
                 GROUP BY ERROR_CODE) t
            """
            df = read_jdbc(query, self.settings, use_source_db=False)
            
            total_errors = 0
            for row in df.collect():
                error_code = row["ERROR_CODE"] or "UNKNOWN"
                count = row["CNT"]
                counters[f"ERROR_{error_code}"] = count
                total_errors += count
            
            counters["TOTAL_ERRORS"] = total_errors
            
        except Exception as e:
            self.error_handler.log_warning(f"Failed to count errors: {str(e)}")
            counters["TOTAL_ERRORS"] = 0
        
        return counters
    
    def _write_message_file(self, counters: Dict[str, int]) -> None:
        """Write counters to a message file for email."""
        try:
            filename = f"FDA_EXTRACT_MESSAGE_{self.pp_year}_{self.pp_num:02d}.txt"
            file_path = self.settings.files.get_output_path(filename)
            
            # Create DataFrame from counters
            counter_data = [(name, value) for name, value in sorted(counters.items())]
            counter_df = self.spark.createDataFrame(
                counter_data,
                ["COUNT_DESC", "COUNT_VALUE"]
            )
            
            write_csv(
                counter_df,
                file_path,
                header=False,
                delimiter="|",
                single_file=True
            )
            
            self.error_handler.log_info(f"Message file written: {file_path}")
            
        except Exception as e:
            self.error_handler.log_warning(f"Failed to write message file: {str(e)}")
    
    def get_counter_summary(self) -> str:
        """Get a formatted summary of all counters."""
        return self.counter_tracker.get_summary()
