"""
Load MER Job - Loads Master Employee Record data from VSAM file.

Equivalent to Informatica mappings for MER_FILE processing in CPM workflows.
"""

from typing import Optional
from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField, StringType, DecimalType, IntegerType, DateType
)

from pyspark_etl.config.settings import Settings
from pyspark_etl.jobs.base_job import BaseETLJob
from pyspark_etl.utils.spark_utils import read_jdbc, write_jdbc, write_delta
from pyspark_etl.utils.transformations import apply_filter


class LoadMERJob(BaseETLJob):
    """
    Load MER Job.
    
    This job loads Master Employee Record data from the DFAS VSAM file
    and stages it for consolidation. The MER file contains employee
    demographic and position information.
    """
    
    MER_STG_TABLE = "CPM_MER_DETAIL_STG_TBL"
    
    # Field positions for MER fixed-width file
    MER_FIELD_POSITIONS = [
        ("MER_REC_TYPE", 1, 2),
        ("MER_SSN", 3, 9),
        ("MER_EMP_NAME", 12, 30),
        ("MER_BIRTH_DATE", 42, 8),
        ("MER_SEX", 50, 1),
        ("MER_RACE_ETHNIC", 51, 2),
        ("MER_EDUCATION", 53, 2),
        ("MER_VET_PREF", 55, 2),
        ("MER_HANDICAP", 57, 2),
        ("MER_TENURE", 59, 1),
        ("MER_SCD_LEAVE", 60, 8),
        ("MER_SCD_RETIRE", 68, 8),
        ("MER_SCD_RIF", 76, 8),
        ("MER_APPT_TYPE", 84, 2),
        ("MER_WORK_SCHED", 86, 1),
        ("MER_PART_TIME_HRS", 87, 4),
        ("MER_PAY_PLAN", 91, 2),
        ("MER_GRADE", 93, 2),
        ("MER_STEP", 95, 2),
        ("MER_PAY_BASIS", 97, 1),
        ("MER_BASIC_PAY", 98, 9),
        ("MER_LOCALITY_PAY", 107, 9),
        ("MER_TOTAL_PAY", 116, 9),
        ("MER_AGENCY_CODE", 125, 4),
        ("MER_SUB_AGENCY", 129, 4),
        ("MER_ORG_CODE", 133, 8),
        ("MER_DUTY_STATION", 141, 9),
        ("MER_OCC_SERIES", 150, 4),
        ("MER_POSITION_TITLE", 154, 30),
        ("MER_SUPV_STATUS", 184, 1),
        ("MER_BARGAIN_UNIT", 185, 4),
        ("MER_FLSA_CAT", 189, 1),
        ("MER_EMP_ACTVTY", 190, 3),
        ("MER_EMPTYPCD", 193, 2),
        ("MER_PP_END_DATE", 195, 8)
    ]
    
    def __init__(
        self,
        settings: Optional[Settings] = None,
        pp_num: Optional[int] = None,
        pp_year: Optional[int] = None,
        cycle_id: Optional[int] = None,
        input_file_path: Optional[str] = None
    ):
        """
        Initialize the Load MER Job.
        
        Args:
            settings: Optional Settings object
            pp_num: Optional pay period number
            pp_year: Optional pay period year
            cycle_id: Optional cycle ID
            input_file_path: Path to the MER file
        """
        super().__init__(
            job_name="m_CPM_Load_MER",
            settings=settings,
            pp_num=pp_num,
            pp_year=pp_year,
            cycle_id=cycle_id
        )
        self.input_file_path = input_file_path
    
    def execute(self) -> bool:
        """
        Execute the MER load job.
        
        This job:
        1. Reads the MER VSAM file
        2. Parses fixed-width records
        3. Applies data type conversions
        4. Validates records
        5. Loads to staging table
        
        Returns:
            True if successful, False otherwise
        """
        self.error_handler.log_info("Loading MER data")
        
        # Step 1: Read input file
        raw_df = self._read_input_file()
        if raw_df is None:
            return False
        
        input_count = raw_df.count()
        self.counter_tracker.set_counter("INPUT_RECORDS", input_count)
        
        # Step 2: Parse fixed-width records
        parsed_df = self._parse_fixed_width(raw_df)
        
        # Step 3: Filter detail records
        detail_df = self._filter_detail_records(parsed_df)
        detail_count = detail_df.count()
        self.counter_tracker.set_counter("DETAIL_RECORDS", detail_count)
        
        # Step 4: Apply conversions
        converted_df = self._apply_conversions(detail_df)
        
        # Step 5: Validate records
        validated_df, error_df = self._validate_records(converted_df)
        
        error_count = error_df.count()
        self.counter_tracker.set_counter("ERROR_RECORDS", error_count)
        
        # Step 6: Write to staging
        if not self._write_to_staging(validated_df):
            return False
        
        # Step 7: Write errors
        if error_count > 0:
            self._write_errors(error_df)
        
        output_count = validated_df.count()
        self.counter_tracker.set_counter("OUTPUT_RECORDS", output_count)
        
        self.error_handler.log_info(
            f"MER load complete: {input_count} input, {output_count} staged, "
            f"{error_count} errors"
        )
        return True
    
    def _read_input_file(self) -> Optional[DataFrame]:
        """Read the MER input file."""
        try:
            if self.input_file_path is None:
                filename = f"MER_FILE_{self.pp_year}_{self.pp_num:02d}.dat"
                self.input_file_path = self.settings.files.get_input_path(filename)
            
            df = self.spark.read.text(self.input_file_path)
            return df
            
        except Exception as e:
            self.error_handler.log_error(
                f"Failed to read MER file: {str(e)}",
                error_code="READ_ERROR"
            )
            return None
    
    def _parse_fixed_width(self, df: DataFrame) -> DataFrame:
        """Parse fixed-width records into columns."""
        result_df = df
        
        for field_name, start, length in self.MER_FIELD_POSITIONS:
            result_df = result_df.withColumn(
                field_name,
                F.trim(F.substring(F.col("value"), start, length))
            )
        
        result_df = result_df.drop("value")
        return result_df
    
    def _filter_detail_records(self, df: DataFrame) -> DataFrame:
        """Filter to keep only detail records."""
        return df.filter(F.col("MER_REC_TYPE") == "01")
    
    def _apply_conversions(self, df: DataFrame) -> DataFrame:
        """Apply data type conversions."""
        result_df = df
        
        # Convert numeric pay fields
        pay_fields = ["MER_BASIC_PAY", "MER_LOCALITY_PAY", "MER_TOTAL_PAY"]
        for field in pay_fields:
            result_df = result_df.withColumn(
                f"{field}_NUM",
                F.regexp_replace(F.col(field), r"[^0-9]", "").cast("decimal(11,2)") / 100
            )
        
        # Convert part-time hours
        result_df = result_df.withColumn(
            "MER_PART_TIME_HRS_NUM",
            F.col("MER_PART_TIME_HRS").cast("integer")
        )
        
        # Convert date fields
        date_fields = ["MER_BIRTH_DATE", "MER_SCD_LEAVE", "MER_SCD_RETIRE", 
                       "MER_SCD_RIF", "MER_PP_END_DATE"]
        for field in date_fields:
            result_df = result_df.withColumn(
                f"{field}_DT",
                F.to_date(F.col(field), "yyyyMMdd")
            )
        
        # Add metadata
        result_df = result_df.withColumn(
            "PP_NUM", F.lit(self.pp_num)
        ).withColumn(
            "PP_END_YEAR", F.lit(self.pp_year)
        ).withColumn(
            "LOAD_DATE", F.current_timestamp()
        ).withColumn(
            "CYCLE_ID", F.lit(self.cycle_id)
        )
        
        return result_df
    
    def _validate_records(self, df: DataFrame) -> tuple:
        """Validate records and split into good/error."""
        validated_df = df.withColumn(
            "IS_VALID",
            (F.col("MER_SSN").isNotNull()) &
            (F.length(F.col("MER_SSN")) == 9) &
            (F.col("MER_AGENCY_CODE").isNotNull())
        )
        
        good_df = validated_df.filter(F.col("IS_VALID")).drop("IS_VALID")
        error_df = validated_df.filter(~F.col("IS_VALID")).drop("IS_VALID")
        
        return good_df, error_df
    
    def _write_to_staging(self, df: DataFrame) -> bool:
        """Write to MER staging table."""
        try:
            output_columns = [
                "MER_SSN", "MER_EMP_NAME",
                F.col("MER_BIRTH_DATE_DT").alias("MER_BIRTH_DATE"),
                "MER_SEX", "MER_RACE_ETHNIC", "MER_EDUCATION",
                "MER_VET_PREF", "MER_HANDICAP", "MER_TENURE",
                F.col("MER_SCD_LEAVE_DT").alias("MER_SCD_LEAVE"),
                F.col("MER_SCD_RETIRE_DT").alias("MER_SCD_RETIRE"),
                F.col("MER_SCD_RIF_DT").alias("MER_SCD_RIF"),
                "MER_APPT_TYPE", "MER_WORK_SCHED",
                F.col("MER_PART_TIME_HRS_NUM").alias("MER_PART_TIME_HRS"),
                "MER_PAY_PLAN", "MER_GRADE", "MER_STEP", "MER_PAY_BASIS",
                F.col("MER_BASIC_PAY_NUM").alias("MER_BASIC_PAY"),
                F.col("MER_LOCALITY_PAY_NUM").alias("MER_LOCALITY_PAY"),
                F.col("MER_TOTAL_PAY_NUM").alias("MER_TOTAL_PAY"),
                "MER_AGENCY_CODE", "MER_SUB_AGENCY", "MER_ORG_CODE",
                "MER_DUTY_STATION", "MER_OCC_SERIES", "MER_POSITION_TITLE",
                "MER_SUPV_STATUS", "MER_BARGAIN_UNIT", "MER_FLSA_CAT",
                "MER_EMP_ACTVTY", "MER_EMPTYPCD",
                F.col("MER_PP_END_DATE_DT").alias("MER_PP_END_DATE"),
                "PP_NUM", "PP_END_YEAR", "LOAD_DATE", "CYCLE_ID"
            ]
            
            output_df = df.select(*output_columns)
            
            staging_path = self.settings.files.get_staging_path(self.MER_STG_TABLE)
            write_delta(
                output_df,
                staging_path,
                mode="overwrite",
                partition_cols=["PP_END_YEAR", "PP_NUM"]
            )
            
            self.error_handler.log_info(f"MER data written to staging: {staging_path}")
            return True
            
        except Exception as e:
            self.error_handler.log_error(
                f"Failed to write to staging: {str(e)}",
                error_code="WRITE_ERROR"
            )
            return False
    
    def _write_errors(self, df: DataFrame) -> None:
        """Write error records."""
        error_df = df.select(
            F.lit(self.job_name).alias("PROCESS_NAME"),
            F.lit("VALIDATION_FAILED").alias("ERROR_MESSAGE"),
            F.col("MER_SSN").alias("SOURCE_KEY"),
            F.current_timestamp().alias("ERROR_DATE"),
            F.lit(self.pp_year).alias("PP_END_YEAR"),
            F.lit(self.pp_num).alias("PP_NUM"),
            F.lit(self.cycle_id).alias("CYCLE_ID"),
            F.lit("VALIDATION_ERROR").alias("ERROR_CODE")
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
