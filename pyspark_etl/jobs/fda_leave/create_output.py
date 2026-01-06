"""
FDA Create Output Job - Creates the FDA Leave output file.

Equivalent to Informatica mappings:
- m_0200_PM_FDA_Create_Insert_200_Rows
- m_0300_PM_FDA_Create_Output_File
"""

from typing import Optional, List
from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.window import Window
from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType,
    DecimalType, DateType
)

from pyspark_etl.config.settings import Settings
from pyspark_etl.jobs.base_job import BaseETLJob
from pyspark_etl.utils.spark_utils import read_jdbc, write_csv, write_fixed_width
from pyspark_etl.utils.transformations import apply_lookup, apply_filter, apply_expression
from pyspark_etl.utils.pseudossn import PseudoSSNUtils


class FDACreateOutputJob(BaseETLJob):
    """
    FDA Create Output Job.
    
    This job creates the FDA Leave output file by:
    1. Reading TATRAN data from database
    2. Looking up CPM data (YTD, PAD, MER, NEWPAY)
    3. Converting pseudo SSNs to real SSNs
    4. Formatting output records
    5. Writing to flat file
    """
    
    TATRAN_TABLE = "HI_PM_FDA_TATRAN_TBL"
    CPM_YTD_TABLE = "CPM_YTD_DETAIL_STG_TBL"
    CPM_PAD_TABLE = "CPM_PAD_DETAIL_STG_TBL"
    CPM_MER_TABLE = "CPM_MER_DETAIL_STG_TBL"
    CPM_NEWPAY_TABLE = "CPM_NEWPAY_TBL"
    
    def __init__(
        self,
        settings: Optional[Settings] = None,
        pp_num: Optional[int] = None,
        pp_year: Optional[int] = None,
        cycle_id: Optional[int] = None,
        output_file_path: Optional[str] = None
    ):
        """
        Initialize the FDA Create Output Job.
        
        Args:
            settings: Optional Settings object
            pp_num: Optional pay period number
            pp_year: Optional pay period year
            cycle_id: Optional cycle ID
            output_file_path: Optional path for output file
        """
        super().__init__(
            job_name="m_0300_PM_FDA_Create_Output_File",
            settings=settings,
            pp_num=pp_num,
            pp_year=pp_year,
            cycle_id=cycle_id
        )
        self.output_file_path = output_file_path
        self.pseudossn_utils: Optional[PseudoSSNUtils] = None
    
    def execute(self) -> bool:
        """
        Execute the output file creation job.
        
        Returns:
            True if successful, False otherwise
        """
        self.error_handler.log_info("Creating FDA Leave output file")
        
        # Initialize PseudoSSN utilities
        self.pseudossn_utils = PseudoSSNUtils(self.spark, self.settings)
        
        # Step 1: Read TATRAN data
        tatran_df = self._read_tatran_data()
        if tatran_df is None:
            return False
        
        input_count = tatran_df.count()
        self.counter_tracker.set_counter("TATRAN_RECORDS", input_count)
        
        # Step 2: Lookup CPM data
        enriched_df = self._lookup_cpm_data(tatran_df)
        
        # Step 3: Convert pseudo SSNs to real SSNs
        with_real_ssn_df = self._convert_pseudossn(enriched_df)
        
        # Step 4: Format output records
        formatted_df = self._format_output(with_real_ssn_df)
        
        # Step 5: Filter errors
        good_df, error_df = self._filter_errors(formatted_df)
        
        error_count = error_df.count()
        self.counter_tracker.set_counter("ERROR_RECORDS", error_count)
        
        # Step 6: Write output file
        if not self._write_output_file(good_df):
            return False
        
        output_count = good_df.count()
        self.counter_tracker.set_counter("OUTPUT_RECORDS", output_count)
        
        # Step 7: Write errors to error table
        if error_count > 0:
            self._write_errors(error_df)
        
        self.error_handler.log_info(
            f"Output file created: {output_count} records, {error_count} errors"
        )
        return True
    
    def _read_tatran_data(self) -> Optional[DataFrame]:
        """Read TATRAN data from database."""
        try:
            query = f"""
                (SELECT * FROM {self.TATRAN_TABLE}
                 WHERE FDA_PP_YEAR = '{self.pp_year}'
                   AND FDA_PP_NUM = '{self.pp_num:02d}') t
            """
            df = read_jdbc(query, self.settings, use_source_db=False)
            return df
            
        except Exception as e:
            self.error_handler.log_error(
                f"Failed to read TATRAN data: {str(e)}",
                error_code="READ_ERROR"
            )
            return None
    
    def _lookup_cpm_data(self, df: DataFrame) -> DataFrame:
        """Look up CPM data (YTD, PAD, MER, NEWPAY)."""
        result_df = df
        
        # Lookup YTD data
        try:
            ytd_df = read_jdbc(
                f"(SELECT * FROM {self.CPM_YTD_TABLE} WHERE PP_END_YEAR = {self.pp_year} AND PP_NUM = {self.pp_num}) t",
                self.settings,
                use_source_db=False
            )
            
            if ytd_df.count() > 0:
                result_df = apply_lookup(
                    result_df,
                    ytd_df,
                    {"FDA_EMP_ID": "DFAS_PSEUDO_SSN"},
                    ["YTD_GROSS_PAY", "YTD_NET_PAY", "YTD_TOTAL_DEDUCTIONS"],
                    lookup_prefix="YTD_",
                    broadcast_lookup=True
                )
        except Exception as e:
            self.error_handler.log_warning(f"YTD lookup failed: {str(e)}")
        
        # Lookup PAD data
        try:
            pad_df = read_jdbc(
                f"(SELECT * FROM {self.CPM_PAD_TABLE} WHERE PP_END_YEAR = {self.pp_year} AND PP_NUM = {self.pp_num}) t",
                self.settings,
                use_source_db=False
            )
            
            if pad_df.count() > 0:
                result_df = apply_lookup(
                    result_df,
                    pad_df,
                    {"FDA_EMP_ID": "PAD_DFAS_PSEUDO_SSN"},
                    ["PAD_REGULAR_EARNINGS", "PAD_OVERTIME_EARNINGS", 
                     "PAD_ANNUAL_LVE_ENDING_BALANCE", "PAD_SICK_LVE_ENDING_BALANCE"],
                    lookup_prefix="PAD_",
                    broadcast_lookup=True
                )
        except Exception as e:
            self.error_handler.log_warning(f"PAD lookup failed: {str(e)}")
        
        # Lookup MER data
        try:
            mer_df = read_jdbc(
                f"(SELECT * FROM {self.CPM_MER_TABLE} WHERE PP_END_YEAR = {self.pp_year} AND PP_NUM = {self.pp_num}) t",
                self.settings,
                use_source_db=False
            )
            
            if mer_df.count() > 0:
                result_df = apply_lookup(
                    result_df,
                    mer_df,
                    {"FDA_EMP_ID": "MER_SSN"},
                    ["MER_EMP_ACTVTY", "MER_ORG", "MER_EMPTYPCD"],
                    lookup_prefix="MER_",
                    broadcast_lookup=True
                )
        except Exception as e:
            self.error_handler.log_warning(f"MER lookup failed: {str(e)}")
        
        # Lookup NEWPAY data
        try:
            newpay_df = read_jdbc(
                f"(SELECT * FROM {self.CPM_NEWPAY_TABLE} WHERE PP_END_YEAR = {self.pp_year} AND PP_NUM = {self.pp_num}) t",
                self.settings,
                use_source_db=False
            )
            
            if newpay_df.count() > 0:
                result_df = apply_lookup(
                    result_df,
                    newpay_df,
                    {"FDA_EMP_ID": "DFAS_PSEUDO_SSN"},
                    ["EMPLOYEE_NAME", "PAY_PLAN", "GRADE", "STEP"],
                    lookup_prefix="CPM_",
                    broadcast_lookup=True
                )
        except Exception as e:
            self.error_handler.log_warning(f"NEWPAY lookup failed: {str(e)}")
        
        return result_df
    
    def _convert_pseudossn(self, df: DataFrame) -> DataFrame:
        """Convert pseudo SSNs to real SSNs."""
        return self.pseudossn_utils.add_real_ssn_column(
            df,
            "FDA_EMP_ID",
            "REAL_SSN"
        )
    
    def _format_output(self, df: DataFrame) -> DataFrame:
        """Format output records for the flat file."""
        # Build output record based on record type
        result_df = df.withColumn(
            "OUTPUT_LINE",
            F.concat(
                F.lpad(F.coalesce(F.col("FDA_TK_NO"), F.lit("")), 5, " "),
                F.lpad(F.coalesce(F.col("REAL_SSN"), F.col("FDA_EMP_ID")), 9, " "),
                F.lpad(F.coalesce(F.col("FDA_PP_YEAR"), F.lit("")), 4, " "),
                F.lpad(F.coalesce(F.col("FDA_PP_NUM"), F.lit("")), 2, "0"),
                F.lpad(F.coalesce(F.col("FDA_REC_TYPE"), F.lit("")), 2, " "),
                F.rpad(F.coalesce(F.col("FDA_DATA"), F.lit("")), 114, " ")
            )
        )
        
        # Add error flag for missing real SSN
        result_df = result_df.withColumn(
            "ERROR_FLAG",
            F.when(
                F.col("REAL_SSN").isNull() & F.col("FDA_EMP_ID").isNotNull(),
                F.lit(True)
            ).otherwise(F.lit(False))
        ).withColumn(
            "ERROR_MESSAGE",
            F.when(
                F.col("ERROR_FLAG"),
                F.concat(F.lit("MISSING_REAL_SSN: "), F.col("FDA_EMP_ID"))
            ).otherwise(F.lit(None))
        )
        
        return result_df
    
    def _filter_errors(self, df: DataFrame) -> tuple:
        """Split DataFrame into good and error records."""
        good_df = df.filter(~F.col("ERROR_FLAG"))
        error_df = df.filter(F.col("ERROR_FLAG"))
        return good_df, error_df
    
    def _write_output_file(self, df: DataFrame) -> bool:
        """Write the output file."""
        try:
            if self.output_file_path is None:
                filename = f"FDA_LEAVE_OUTPUT_{self.pp_year}_{self.pp_num:02d}.dat"
                self.output_file_path = self.settings.files.get_output_path(filename)
            
            # Select only the output line and write as text
            output_df = df.select("OUTPUT_LINE").coalesce(1)
            output_df.write.mode("overwrite").text(self.output_file_path)
            
            self.error_handler.log_info(f"Output file written: {self.output_file_path}")
            return True
            
        except Exception as e:
            self.error_handler.log_error(
                f"Failed to write output file: {str(e)}",
                error_code="WRITE_ERROR"
            )
            return False
    
    def _write_errors(self, df: DataFrame) -> None:
        """Write error records to error table."""
        from pyspark_etl.utils.spark_utils import write_jdbc
        
        error_df = df.select(
            F.lit(self.job_name).alias("PROCESS_NAME"),
            F.col("ERROR_MESSAGE"),
            F.col("FDA_EMP_ID").alias("SOURCE_KEY"),
            F.current_timestamp().alias("ERROR_DATE"),
            F.lit(self.pp_year).alias("PP_END_YEAR"),
            F.lit(self.pp_num).alias("PP_NUM"),
            F.lit(self.cycle_id).alias("CYCLE_ID"),
            F.lit("MISSING_REAL_SSN").alias("ERROR_CODE")
        )
        
        try:
            write_jdbc(
                error_df,
                "ERROR_TBL",
                self.settings,
                mode="append"
            )
        except Exception as e:
            self.error_handler.log_warning(f"Failed to write errors: {str(e)}")
