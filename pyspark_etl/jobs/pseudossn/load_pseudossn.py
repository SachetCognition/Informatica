"""
Load Pseudossn Job - Loads PseudoSSN data to database.

Equivalent to Informatica mappings:
- m_Pseudossn_Load_Pseudossn_From_SDA_Tbl
- m_Pseudossn_Load_SDA_Records_Pseudossn_Tbl
- m_Pseudossn_Load_Pseudossn_Tbl
"""

from typing import Optional
from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.window import Window
from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType, DateType
)

from pyspark_etl.config.settings import Settings
from pyspark_etl.jobs.base_job import BaseETLJob
from pyspark_etl.utils.spark_utils import read_jdbc, write_jdbc
from pyspark_etl.utils.transformations import apply_filter, apply_sorter, apply_router


class LoadPseudossnJob(BaseETLJob):
    """
    Load Pseudossn Job.
    
    This job loads PseudoSSN data from input files to the PSEUDOSSN_TBL,
    handling duplicate detection, error routing, and data validation.
    """
    
    PSEUDOSSN_TABLE = "PSEUDOSSN_TBL"
    PSEUDOSSN_FROM_SDA_TABLE = "PSEUDOSSN_FROM_SDA_TBL"
    PSEUDOSSN_ARCHIVE_TABLE = "PSEUDOSSN_ARCHIVE_TBL"
    
    # Schema for PseudoSSN file
    PSEUDOSSN_SCHEMA = StructType([
        StructField("RECORD_TYPE", StringType(), True),
        StructField("PSEUDOSSN", StringType(), True),
        StructField("REAL_SSN", StringType(), True),
        StructField("EMPLOYEE_STATUS", StringType(), True),
        StructField("EFFECTIVE_DATE", StringType(), True),
        StructField("TIMEKEEPER_NUMBER", StringType(), True),
        StructField("POSITION_SENSITIVITY_CODE", StringType(), True)
    ])
    
    # Field positions for fixed-width parsing
    FIELD_POSITIONS = [
        ("RECORD_TYPE", 1, 1),
        ("PSEUDOSSN", 2, 9),
        ("REAL_SSN", 11, 9),
        ("EMPLOYEE_STATUS", 20, 1),
        ("EFFECTIVE_DATE", 21, 8),
        ("TIMEKEEPER_NUMBER", 29, 5),
        ("POSITION_SENSITIVITY_CODE", 34, 1)
    ]
    
    def __init__(
        self,
        settings: Optional[Settings] = None,
        pp_num: Optional[int] = None,
        pp_year: Optional[int] = None,
        cycle_id: Optional[int] = None,
        input_file_path: Optional[str] = None,
        source_type: str = "SDA"
    ):
        """
        Initialize the Load Pseudossn Job.
        
        Args:
            settings: Optional Settings object
            pp_num: Optional pay period number
            pp_year: Optional pay period year
            cycle_id: Optional cycle ID
            input_file_path: Path to the input file
            source_type: Source type ('SDA' or 'DFAS')
        """
        super().__init__(
            job_name="m_Pseudossn_Load_Pseudossn_Tbl",
            settings=settings,
            pp_num=pp_num,
            pp_year=pp_year,
            cycle_id=cycle_id
        )
        self.input_file_path = input_file_path
        self.source_type = source_type
    
    def execute(self) -> bool:
        """
        Execute the PseudoSSN load job.
        
        This job:
        1. Reads the input file
        2. Parses fixed-width records
        3. Filters detail records (excludes header/trailer)
        4. Validates data and checks for errors
        5. Sorts by PSEUDOSSN and EFFECTIVE_DATE
        6. Routes good/bad records
        7. Loads to database
        
        Returns:
            True if successful, False otherwise
        """
        self.error_handler.log_info("Loading PseudoSSN data")
        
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
        
        # Step 4: Apply conversions and validations
        converted_df = self._apply_conversions(detail_df)
        
        # Step 5: Check for errors
        validated_df = self._validate_records(converted_df)
        
        # Step 6: Sort records
        sorted_df = self._sort_records(validated_df)
        
        # Step 7: Route good/bad records
        good_df, error_df = self._route_records(sorted_df)
        
        error_count = error_df.count()
        self.counter_tracker.set_counter("ERROR_RECORDS", error_count)
        
        # Step 8: Archive existing data
        self._archive_existing_data()
        
        # Step 9: Load to database
        if not self._load_to_database(good_df):
            return False
        
        # Step 10: Write errors
        if error_count > 0:
            self._write_errors(error_df)
        
        output_count = good_df.count()
        self.counter_tracker.set_counter("OUTPUT_RECORDS", output_count)
        
        self.error_handler.log_info(
            f"PseudoSSN load complete: {detail_count} detail, "
            f"{output_count} loaded, {error_count} errors"
        )
        return True
    
    def _read_input_file(self) -> Optional[DataFrame]:
        """Read the input file."""
        try:
            if self.input_file_path is None:
                filename = f"PSEUDOSSN_{self.source_type}_{self.pp_year}_{self.pp_num:02d}.dat"
                self.input_file_path = self.settings.files.get_input_path(filename)
            
            df = self.spark.read.text(self.input_file_path)
            return df
            
        except Exception as e:
            self.error_handler.log_error(
                f"Failed to read input file: {str(e)}",
                error_code="READ_ERROR"
            )
            return None
    
    def _parse_fixed_width(self, df: DataFrame) -> DataFrame:
        """Parse fixed-width records into columns."""
        result_df = df
        
        for field_name, start, length in self.FIELD_POSITIONS:
            result_df = result_df.withColumn(
                field_name,
                F.trim(F.substring(F.col("value"), start, length))
            )
        
        result_df = result_df.drop("value")
        return result_df
    
    def _filter_detail_records(self, df: DataFrame) -> DataFrame:
        """Filter to keep only detail records (exclude header/trailer)."""
        # Header record type = 'H', Trailer = 'T', Detail = 'D' or numeric
        return df.filter(
            (F.col("RECORD_TYPE") != "H") &
            (F.col("RECORD_TYPE") != "T") &
            (F.col("RECORD_TYPE") != "0") &
            (F.col("RECORD_TYPE") != "9")
        )
    
    def _apply_conversions(self, df: DataFrame) -> DataFrame:
        """Apply data type conversions."""
        result_df = df
        
        # Convert EFFECTIVE_DATE from YYYYMMDD to date
        result_df = result_df.withColumn(
            "EFFECTIVE_DATE_CONVERTED",
            F.to_date(F.col("EFFECTIVE_DATE"), "yyyyMMdd")
        )
        
        # Add processing metadata
        result_df = result_df.withColumn(
            "PP_NUM", F.lit(self.pp_num)
        ).withColumn(
            "PP_YEAR", F.lit(self.pp_year)
        ).withColumn(
            "LOAD_DATE", F.current_timestamp()
        )
        
        return result_df
    
    def _validate_records(self, df: DataFrame) -> DataFrame:
        """Validate records and add error flags."""
        result_df = df
        
        # Check for missing PSEUDOSSN
        result_df = result_df.withColumn(
            "ERROR_MISSING_PSEUDOSSN",
            F.when(
                F.col("PSEUDOSSN").isNull() | (F.length(F.trim(F.col("PSEUDOSSN"))) == 0),
                F.lit(True)
            ).otherwise(F.lit(False))
        )
        
        # Check for missing REAL_SSN
        result_df = result_df.withColumn(
            "ERROR_MISSING_REAL_SSN",
            F.when(
                F.col("REAL_SSN").isNull() | (F.length(F.trim(F.col("REAL_SSN"))) == 0),
                F.lit(True)
            ).otherwise(F.lit(False))
        )
        
        # Check for invalid date
        result_df = result_df.withColumn(
            "ERROR_INVALID_DATE",
            F.when(
                F.col("EFFECTIVE_DATE_CONVERTED").isNull() & 
                F.col("EFFECTIVE_DATE").isNotNull(),
                F.lit(True)
            ).otherwise(F.lit(False))
        )
        
        # Combine error flags
        result_df = result_df.withColumn(
            "HAS_ERROR",
            F.col("ERROR_MISSING_PSEUDOSSN") |
            F.col("ERROR_MISSING_REAL_SSN") |
            F.col("ERROR_INVALID_DATE")
        )
        
        # Build error message
        result_df = result_df.withColumn(
            "ERROR_MESSAGE",
            F.concat_ws("; ",
                F.when(F.col("ERROR_MISSING_PSEUDOSSN"), F.lit("MISSING_PSEUDOSSN")),
                F.when(F.col("ERROR_MISSING_REAL_SSN"), F.lit("MISSING_REAL_SSN")),
                F.when(F.col("ERROR_INVALID_DATE"), F.lit("INVALID_DATE"))
            )
        )
        
        return result_df
    
    def _sort_records(self, df: DataFrame) -> DataFrame:
        """Sort records by PSEUDOSSN and EFFECTIVE_DATE."""
        # Sort by PSEUDOSSN ascending, EMPLOYEE_STATUS ascending, EFFECTIVE_DATE descending
        return df.orderBy(
            F.col("PSEUDOSSN").asc(),
            F.col("EMPLOYEE_STATUS").asc(),
            F.col("EFFECTIVE_DATE_CONVERTED").desc()
        )
    
    def _route_records(self, df: DataFrame) -> tuple:
        """Route records to good and error paths."""
        good_df = df.filter(~F.col("HAS_ERROR"))
        error_df = df.filter(F.col("HAS_ERROR"))
        
        # For good records, keep only the most recent per PSEUDOSSN
        window = Window.partitionBy("PSEUDOSSN").orderBy(
            F.col("EFFECTIVE_DATE_CONVERTED").desc()
        )
        good_df = good_df.withColumn("_rn", F.row_number().over(window))
        good_df = good_df.filter(F.col("_rn") == 1).drop("_rn")
        
        return good_df, error_df
    
    def _archive_existing_data(self) -> None:
        """Archive existing PseudoSSN data."""
        try:
            existing_df = read_jdbc(
                self.PSEUDOSSN_TABLE,
                self.settings,
                use_source_db=False
            )
            
            if existing_df.count() > 0:
                archive_df = existing_df.withColumn(
                    "ARCHIVE_DATE", F.current_timestamp()
                )
                write_jdbc(
                    archive_df,
                    self.PSEUDOSSN_ARCHIVE_TABLE,
                    self.settings,
                    mode="append"
                )
                self.error_handler.log_info("Existing data archived")
                
        except Exception as e:
            self.error_handler.log_warning(f"Archive failed: {str(e)}")
    
    def _load_to_database(self, df: DataFrame) -> bool:
        """Load data to the PSEUDOSSN table."""
        try:
            output_df = df.select(
                "PSEUDOSSN",
                "REAL_SSN",
                "EMPLOYEE_STATUS",
                F.col("EFFECTIVE_DATE_CONVERTED").alias("EFFECTIVE_DATE"),
                "TIMEKEEPER_NUMBER",
                "POSITION_SENSITIVITY_CODE",
                "PP_NUM",
                "PP_YEAR",
                "LOAD_DATE"
            )
            
            write_jdbc(
                output_df,
                self.PSEUDOSSN_TABLE,
                self.settings,
                mode="overwrite",
                truncate=True
            )
            
            self.error_handler.log_info(f"Data loaded to {self.PSEUDOSSN_TABLE}")
            return True
            
        except Exception as e:
            self.error_handler.log_error(
                f"Failed to load to database: {str(e)}",
                error_code="LOAD_ERROR"
            )
            return False
    
    def _write_errors(self, df: DataFrame) -> None:
        """Write error records to error table."""
        error_df = df.select(
            F.lit(self.job_name).alias("PROCESS_NAME"),
            F.col("ERROR_MESSAGE"),
            F.col("PSEUDOSSN").alias("SOURCE_KEY"),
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
