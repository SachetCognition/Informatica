"""
Load YTD Job - Loads Year-to-Date payroll data from VSAM file.

Equivalent to Informatica mappings for YTD_FILE processing in CPM workflows.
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
from pyspark_etl.utils.transformations import apply_filter, apply_expression


class LoadYTDJob(BaseETLJob):
    """
    Load YTD Job.
    
    This job loads Year-to-Date payroll data from the DFAS VSAM file
    and stages it for consolidation. The YTD file contains cumulative
    payroll information for each employee.
    """
    
    YTD_STG_TABLE = "CPM_YTD_DETAIL_STG_TBL"
    
    # Field positions for YTD fixed-width file
    YTD_FIELD_POSITIONS = [
        ("YTD_REC_TYPE", 1, 2),
        ("YTD_DFAS_PSEUDO_SSN", 3, 9),
        ("YTD_EMP_NAME", 12, 30),
        ("YTD_PAY_PLAN", 42, 2),
        ("YTD_GRADE", 44, 2),
        ("YTD_STEP", 46, 2),
        ("YTD_AGENCY_CODE", 48, 4),
        ("YTD_SUB_AGENCY", 52, 4),
        ("YTD_ORG_CODE", 56, 8),
        ("YTD_DUTY_STATION", 64, 9),
        ("YTD_GROSS_PAY", 73, 11),
        ("YTD_NET_PAY", 84, 11),
        ("YTD_TOTAL_DEDUCTIONS", 95, 11),
        ("YTD_FEDERAL_TAX", 106, 11),
        ("YTD_STATE_TAX", 117, 11),
        ("YTD_FICA_TAX", 128, 11),
        ("YTD_RETIREMENT", 139, 11),
        ("YTD_HEALTH_BENEFITS", 150, 11),
        ("YTD_LIFE_INSURANCE", 161, 11),
        ("YTD_TSP_CONTRIB", 172, 11),
        ("YTD_ANNUAL_LEAVE_BAL", 183, 6),
        ("YTD_SICK_LEAVE_BAL", 189, 6),
        ("YTD_PP_END_DATE", 195, 8)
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
        Initialize the Load YTD Job.
        
        Args:
            settings: Optional Settings object
            pp_num: Optional pay period number
            pp_year: Optional pay period year
            cycle_id: Optional cycle ID
            input_file_path: Path to the YTD file
        """
        super().__init__(
            job_name="m_CPM_Load_YTD",
            settings=settings,
            pp_num=pp_num,
            pp_year=pp_year,
            cycle_id=cycle_id
        )
        self.input_file_path = input_file_path
    
    def execute(self) -> bool:
        """
        Execute the YTD load job.
        
        This job:
        1. Reads the YTD VSAM file
        2. Parses fixed-width records
        3. Applies data type conversions
        4. Validates records
        5. Loads to staging table
        
        Returns:
            True if successful, False otherwise
        """
        self.error_handler.log_info("Loading YTD data")
        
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
            f"YTD load complete: {input_count} input, {output_count} staged, "
            f"{error_count} errors"
        )
        return True
    
    def _read_input_file(self) -> Optional[DataFrame]:
        """Read the YTD input file."""
        try:
            if self.input_file_path is None:
                filename = f"YTD_FILE_{self.pp_year}_{self.pp_num:02d}.dat"
                self.input_file_path = self.settings.files.get_input_path(filename)
            
            df = self.spark.read.text(self.input_file_path)
            return df
            
        except Exception as e:
            self.error_handler.log_error(
                f"Failed to read YTD file: {str(e)}",
                error_code="READ_ERROR"
            )
            return None
    
    def _parse_fixed_width(self, df: DataFrame) -> DataFrame:
        """Parse fixed-width records into columns."""
        result_df = df
        
        for field_name, start, length in self.YTD_FIELD_POSITIONS:
            result_df = result_df.withColumn(
                field_name,
                F.trim(F.substring(F.col("value"), start, length))
            )
        
        result_df = result_df.drop("value")
        return result_df
    
    def _filter_detail_records(self, df: DataFrame) -> DataFrame:
        """Filter to keep only detail records."""
        # Record type '01' is detail, '00' is header, '99' is trailer
        return df.filter(F.col("YTD_REC_TYPE") == "01")
    
    def _apply_conversions(self, df: DataFrame) -> DataFrame:
        """Apply data type conversions."""
        result_df = df
        
        # Convert numeric fields (remove leading zeros, handle signed values)
        numeric_fields = [
            "YTD_GROSS_PAY", "YTD_NET_PAY", "YTD_TOTAL_DEDUCTIONS",
            "YTD_FEDERAL_TAX", "YTD_STATE_TAX", "YTD_FICA_TAX",
            "YTD_RETIREMENT", "YTD_HEALTH_BENEFITS", "YTD_LIFE_INSURANCE",
            "YTD_TSP_CONTRIB", "YTD_ANNUAL_LEAVE_BAL", "YTD_SICK_LEAVE_BAL"
        ]
        
        for field in numeric_fields:
            # Handle DFAS packed decimal format (last char indicates sign)
            result_df = result_df.withColumn(
                f"{field}_NUM",
                F.when(
                    F.substring(F.col(field), -1, 1).isin(["}",  "J", "K", "L", "M", "N", "O", "P", "Q", "R"]),
                    F.concat(F.lit("-"), F.regexp_replace(F.col(field), r"[^0-9]", ""))
                ).otherwise(
                    F.regexp_replace(F.col(field), r"[^0-9]", "")
                ).cast("decimal(15,2)") / 100
            )
        
        # Convert date field
        result_df = result_df.withColumn(
            "YTD_PP_END_DATE_DT",
            F.to_date(F.col("YTD_PP_END_DATE"), "yyyyMMdd")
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
        # Add validation flags
        validated_df = df.withColumn(
            "IS_VALID",
            (F.col("YTD_DFAS_PSEUDO_SSN").isNotNull()) &
            (F.length(F.col("YTD_DFAS_PSEUDO_SSN")) == 9) &
            (F.col("YTD_AGENCY_CODE").isNotNull())
        )
        
        good_df = validated_df.filter(F.col("IS_VALID")).drop("IS_VALID")
        error_df = validated_df.filter(~F.col("IS_VALID")).drop("IS_VALID")
        
        return good_df, error_df
    
    def _write_to_staging(self, df: DataFrame) -> bool:
        """Write to YTD staging table."""
        try:
            # Select output columns
            output_columns = [
                "YTD_DFAS_PSEUDO_SSN", "YTD_EMP_NAME", "YTD_PAY_PLAN",
                "YTD_GRADE", "YTD_STEP", "YTD_AGENCY_CODE", "YTD_SUB_AGENCY",
                "YTD_ORG_CODE", "YTD_DUTY_STATION",
                F.col("YTD_GROSS_PAY_NUM").alias("YTD_GROSS_PAY"),
                F.col("YTD_NET_PAY_NUM").alias("YTD_NET_PAY"),
                F.col("YTD_TOTAL_DEDUCTIONS_NUM").alias("YTD_TOTAL_DEDUCTIONS"),
                F.col("YTD_FEDERAL_TAX_NUM").alias("YTD_FEDERAL_TAX"),
                F.col("YTD_STATE_TAX_NUM").alias("YTD_STATE_TAX"),
                F.col("YTD_FICA_TAX_NUM").alias("YTD_FICA_TAX"),
                F.col("YTD_RETIREMENT_NUM").alias("YTD_RETIREMENT"),
                F.col("YTD_HEALTH_BENEFITS_NUM").alias("YTD_HEALTH_BENEFITS"),
                F.col("YTD_LIFE_INSURANCE_NUM").alias("YTD_LIFE_INSURANCE"),
                F.col("YTD_TSP_CONTRIB_NUM").alias("YTD_TSP_CONTRIB"),
                F.col("YTD_ANNUAL_LEAVE_BAL_NUM").alias("YTD_ANNUAL_LEAVE_BAL"),
                F.col("YTD_SICK_LEAVE_BAL_NUM").alias("YTD_SICK_LEAVE_BAL"),
                F.col("YTD_PP_END_DATE_DT").alias("YTD_PP_END_DATE"),
                "PP_NUM", "PP_END_YEAR", "LOAD_DATE", "CYCLE_ID"
            ]
            
            output_df = df.select(*output_columns)
            
            # Write to Delta Lake staging
            staging_path = self.settings.files.get_staging_path(self.YTD_STG_TABLE)
            write_delta(
                output_df,
                staging_path,
                mode="overwrite",
                partition_cols=["PP_END_YEAR", "PP_NUM"]
            )
            
            self.error_handler.log_info(f"YTD data written to staging: {staging_path}")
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
            F.col("YTD_DFAS_PSEUDO_SSN").alias("SOURCE_KEY"),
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
