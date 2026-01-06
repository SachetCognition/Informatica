"""
Update Timekeeper Job - Updates timekeeper numbers in PseudoSSN table.

Equivalent to Informatica mapping: m_Pseudossn_Update_Timekeeper_Number
"""

from typing import Optional
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from pyspark_etl.config.settings import Settings
from pyspark_etl.jobs.base_job import BaseETLJob
from pyspark_etl.utils.spark_utils import read_jdbc, write_jdbc


class UpdateTimekeeperJob(BaseETLJob):
    """
    Update Timekeeper Job.
    
    This job updates the timekeeper numbers in the PSEUDOSSN_TBL
    by looking up values from the timekeeper file.
    """
    
    PSEUDOSSN_TABLE = "PSEUDOSSN_TBL"
    PSEUDOSSN_FILE_TK_TABLE = "PSEUDOSSN_FILE_TK_NUM"
    
    def __init__(
        self,
        settings: Optional[Settings] = None,
        pp_num: Optional[int] = None,
        pp_year: Optional[int] = None,
        cycle_id: Optional[int] = None
    ):
        """
        Initialize the Update Timekeeper Job.
        
        Args:
            settings: Optional Settings object
            pp_num: Optional pay period number
            pp_year: Optional pay period year
            cycle_id: Optional cycle ID
        """
        super().__init__(
            job_name="m_Pseudossn_Update_Timekeeper_Number",
            settings=settings,
            pp_num=pp_num,
            pp_year=pp_year,
            cycle_id=cycle_id
        )
    
    def execute(self) -> bool:
        """
        Execute the timekeeper update job.
        
        This job:
        1. Reads current PSEUDOSSN_TBL data
        2. Looks up timekeeper numbers from source
        3. Updates records with new timekeeper numbers
        
        Returns:
            True if successful, False otherwise
        """
        self.error_handler.log_info("Updating timekeeper numbers")
        
        # Step 1: Read current PseudoSSN data
        pseudossn_df = self._read_pseudossn_data()
        if pseudossn_df is None:
            return False
        
        input_count = pseudossn_df.count()
        self.counter_tracker.set_counter("INPUT_RECORDS", input_count)
        
        # Step 2: Read timekeeper lookup data
        tk_df = self._read_timekeeper_data()
        
        # Step 3: Update timekeeper numbers
        if tk_df is not None and tk_df.count() > 0:
            updated_df = self._update_timekeeper_numbers(pseudossn_df, tk_df)
            update_count = updated_df.filter(
                F.col("TIMEKEEPER_NUMBER").isNotNull()
            ).count()
            self.counter_tracker.set_counter("UPDATED_RECORDS", update_count)
        else:
            updated_df = pseudossn_df
            self.counter_tracker.set_counter("UPDATED_RECORDS", 0)
            self.error_handler.log_warning("No timekeeper data available for update")
        
        # Step 4: Write updated data
        if not self._write_updated_data(updated_df):
            return False
        
        self.error_handler.log_info(
            f"Timekeeper update complete: {input_count} records processed"
        )
        return True
    
    def _read_pseudossn_data(self) -> Optional[DataFrame]:
        """Read current PseudoSSN data."""
        try:
            df = read_jdbc(
                self.PSEUDOSSN_TABLE,
                self.settings,
                use_source_db=False
            )
            return df
            
        except Exception as e:
            self.error_handler.log_error(
                f"Failed to read PseudoSSN data: {str(e)}",
                error_code="READ_ERROR"
            )
            return None
    
    def _read_timekeeper_data(self) -> Optional[DataFrame]:
        """Read timekeeper lookup data."""
        try:
            # Try to read from timekeeper table
            df = read_jdbc(
                self.PSEUDOSSN_FILE_TK_TABLE,
                self.settings,
                use_source_db=True
            )
            return df
            
        except Exception as e:
            self.error_handler.log_warning(
                f"Could not read timekeeper data: {str(e)}"
            )
            return None
    
    def _update_timekeeper_numbers(
        self,
        pseudossn_df: DataFrame,
        tk_df: DataFrame
    ) -> DataFrame:
        """Update timekeeper numbers using lookup."""
        # Prepare lookup data
        tk_lookup = tk_df.select(
            F.col("PSEUDOSSN").alias("TK_PSEUDOSSN"),
            F.col("TIMEKEEPER_NUMBER").alias("NEW_TK_NUM")
        )
        
        # Join and update
        result_df = pseudossn_df.join(
            F.broadcast(tk_lookup),
            pseudossn_df["PSEUDOSSN"] == tk_lookup["TK_PSEUDOSSN"],
            "left"
        )
        
        # Use new timekeeper number if available
        result_df = result_df.withColumn(
            "TIMEKEEPER_NUMBER",
            F.coalesce(F.col("NEW_TK_NUM"), F.col("TIMEKEEPER_NUMBER"))
        ).drop("TK_PSEUDOSSN", "NEW_TK_NUM")
        
        return result_df
    
    def _write_updated_data(self, df: DataFrame) -> bool:
        """Write updated data back to table."""
        try:
            write_jdbc(
                df,
                self.PSEUDOSSN_TABLE,
                self.settings,
                mode="overwrite",
                truncate=True
            )
            
            self.error_handler.log_info(f"Updated data written to {self.PSEUDOSSN_TABLE}")
            return True
            
        except Exception as e:
            self.error_handler.log_error(
                f"Failed to write updated data: {str(e)}",
                error_code="WRITE_ERROR"
            )
            return False
