"""
FDA Load TATRAN Job - Loads FDA TATRAN data to database.

Equivalent to Informatica mapping: m_0100_PM_FDA_Load_TATRAN_To_DB
"""

from typing import Optional
from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType, 
    DecimalType, LongType
)

from pyspark_etl.config.settings import Settings
from pyspark_etl.jobs.base_job import BaseETLJob
from pyspark_etl.utils.spark_utils import read_jdbc, write_jdbc
from pyspark_etl.utils.transformations import apply_expression, apply_filter


class FDALoadTatranJob(BaseETLJob):
    """
    FDA Load TATRAN Job.
    
    This job loads FDA TATRAN (Time and Attendance Transaction) data
    from the input file to the HI_PM_FDA_TATRAN_TBL database table.
    """
    
    TATRAN_TABLE = "HI_PM_FDA_TATRAN_TBL"
    
    # Schema for FDA TATRAN records
    TATRAN_SCHEMA = StructType([
        StructField("FDA_TK_NO", StringType(), True),
        StructField("FDA_EMP_ID", StringType(), True),
        StructField("FDA_PP_YEAR", StringType(), True),
        StructField("FDA_PP_NUM", StringType(), True),
        StructField("FDA_REC_TYPE", StringType(), True),
        StructField("FDA_DATA", StringType(), True)
    ])
    
    # Field positions for fixed-width parsing
    FIELD_POSITIONS = [
        ("FDA_TK_NO", 1, 5),
        ("FDA_EMP_ID", 6, 9),
        ("FDA_PP_YEAR", 15, 4),
        ("FDA_PP_NUM", 19, 2),
        ("FDA_REC_TYPE", 21, 2),
        ("FDA_DATA", 23, 114)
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
        Initialize the FDA Load TATRAN Job.
        
        Args:
            settings: Optional Settings object
            pp_num: Optional pay period number
            pp_year: Optional pay period year
            cycle_id: Optional cycle ID
            input_file_path: Path to the input file
        """
        super().__init__(
            job_name="m_0100_PM_FDA_Load_TATRAN_To_DB",
            settings=settings,
            pp_num=pp_num,
            pp_year=pp_year,
            cycle_id=cycle_id
        )
        self.input_file_path = input_file_path
    
    def execute(self) -> bool:
        """
        Execute the TATRAN load job.
        
        This job:
        1. Reads the input file
        2. Parses fixed-width records
        3. Applies transformations
        4. Loads to database
        
        Returns:
            True if successful, False otherwise
        """
        self.error_handler.log_info("Loading FDA TATRAN data")
        
        # Step 1: Read input file
        raw_df = self._read_input_file()
        if raw_df is None:
            return False
        
        input_count = raw_df.count()
        self.counter_tracker.set_counter("INPUT_RECORDS", input_count)
        
        # Step 2: Parse fixed-width records
        parsed_df = self._parse_fixed_width(raw_df)
        
        # Step 3: Apply transformations
        transformed_df = self._apply_transformations(parsed_df)
        
        # Step 4: Generate batch ID and sequence
        final_df = self._add_batch_info(transformed_df)
        
        # Step 5: Load to database
        if not self._load_to_database(final_df):
            return False
        
        output_count = final_df.count()
        self.counter_tracker.set_counter("OUTPUT_RECORDS", output_count)
        
        self.error_handler.log_info(
            f"TATRAN load complete: {input_count} input, {output_count} output"
        )
        return True
    
    def _read_input_file(self) -> Optional[DataFrame]:
        """Read the input file."""
        try:
            if self.input_file_path is None:
                filename = f"FDA_TATRAN_{self.pp_year}_{self.pp_num:02d}.dat"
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
        
        # Drop the original value column
        result_df = result_df.drop("value")
        
        return result_df
    
    def _apply_transformations(self, df: DataFrame) -> DataFrame:
        """Apply business transformations to the data."""
        # Convert minutes to decimal hours (Informatica REPLACESTR logic)
        # .25 -> .15, .50 -> .30, .75 -> .45
        result_df = df.withColumn(
            "FDA_DATA",
            F.regexp_replace(
                F.regexp_replace(
                    F.regexp_replace(
                        F.col("FDA_DATA"),
                        r"\.25\|", ".15|"
                    ),
                    r"\.50\|", ".30|"
                ),
                r"\.75\|", ".45|"
            )
        )
        
        # Filter out header/trailer records if present
        result_df = result_df.filter(
            (F.col("FDA_REC_TYPE") != "00") &  # Header
            (F.col("FDA_REC_TYPE") != "99")    # Trailer
        )
        
        # Validate record types
        valid_rec_types = ["01", "02", "03", "04", "05", "10", "11", "12", "20"]
        result_df = result_df.filter(
            F.col("FDA_REC_TYPE").isin(valid_rec_types)
        )
        
        return result_df
    
    def _add_batch_info(self, df: DataFrame) -> DataFrame:
        """Add batch ID and sequence number."""
        from pyspark.sql.window import Window
        
        # Generate batch ID based on timestamp
        batch_id = int(F.unix_timestamp(F.current_timestamp()).cast("long"))
        
        # Add batch ID
        result_df = df.withColumn("FDA_BATCH_ID", F.lit(batch_id))
        
        # Add sequence number within batch
        window = Window.partitionBy("FDA_BATCH_ID").orderBy(
            "FDA_TK_NO", "FDA_EMP_ID", "FDA_PP_YEAR", "FDA_PP_NUM", "FDA_REC_TYPE"
        )
        result_df = result_df.withColumn(
            "FDA_SEQ",
            F.row_number().over(window)
        )
        
        return result_df
    
    def _load_to_database(self, df: DataFrame) -> bool:
        """Load data to the TATRAN table."""
        try:
            # Select columns in the correct order for the target table
            output_df = df.select(
                "FDA_BATCH_ID",
                "FDA_TK_NO",
                "FDA_EMP_ID",
                "FDA_PP_YEAR",
                "FDA_PP_NUM",
                "FDA_REC_TYPE",
                "FDA_SEQ",
                "FDA_DATA"
            )
            
            write_jdbc(
                output_df,
                self.TATRAN_TABLE,
                self.settings,
                mode="append"
            )
            
            self.error_handler.log_info(f"Data loaded to {self.TATRAN_TABLE}")
            return True
            
        except Exception as e:
            self.error_handler.log_error(
                f"Failed to load to database: {str(e)}",
                error_code="LOAD_ERROR"
            )
            return False
