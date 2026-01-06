"""
Transform EHRP Job - Applies business transformations to EHRP data.

Equivalent to Informatica expression transformations in EHRP2BIIS workflow.
"""

from typing import Optional
from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, IntegerType, DateType

from pyspark_etl.config.settings import Settings
from pyspark_etl.jobs.base_job import BaseETLJob
from pyspark_etl.utils.spark_utils import read_delta, write_delta
from pyspark_etl.utils.transformations import (
    apply_expression, apply_filter, apply_router, iif, decode
)


class TransformEHRPJob(BaseETLJob):
    """
    Transform EHRP Job.
    
    This job applies business transformations to the staged EHRP data,
    including data type conversions, code mappings, and derived fields.
    """
    
    EHRP_STG_TABLE = "EHRP_STG_TBL"
    EHRP_TRANSFORM_TABLE = "EHRP_TRANSFORM_TBL"
    
    def __init__(
        self,
        settings: Optional[Settings] = None,
        pp_num: Optional[int] = None,
        pp_year: Optional[int] = None,
        cycle_id: Optional[int] = None,
        agency_code: str = "HHS"
    ):
        """
        Initialize the Transform EHRP Job.
        
        Args:
            settings: Optional Settings object
            pp_num: Optional pay period number
            pp_year: Optional pay period year
            cycle_id: Optional cycle ID
            agency_code: Agency code for filtering
        """
        super().__init__(
            job_name="m_EHRP2BIIS_Transform",
            settings=settings,
            pp_num=pp_num,
            pp_year=pp_year,
            cycle_id=cycle_id
        )
        self.agency_code = agency_code
    
    def execute(self) -> bool:
        """
        Execute the EHRP transformation job.
        
        This job:
        1. Reads staged EHRP data
        2. Applies business transformations
        3. Derives calculated fields
        4. Routes records based on conditions
        5. Writes transformed data
        
        Returns:
            True if successful, False otherwise
        """
        self.error_handler.log_info("Transforming EHRP data")
        
        # Step 1: Read staged data
        stg_df = self._read_staged_data()
        if stg_df is None:
            return False
        
        input_count = stg_df.count()
        self.counter_tracker.set_counter("INPUT_RECORDS", input_count)
        
        # Step 2: Apply transformations
        transformed_df = self._apply_transformations(stg_df)
        
        # Step 3: Derive calculated fields
        derived_df = self._derive_fields(transformed_df)
        
        # Step 4: Apply filters
        filtered_df = self._apply_filters(derived_df)
        
        # Step 5: Route records
        routed_dfs = self._route_records(filtered_df)
        
        # Step 6: Write transformed data
        if not self._write_transformed_data(routed_dfs["good"]):
            return False
        
        # Step 7: Handle rejected records
        if routed_dfs["rejected"].count() > 0:
            self._handle_rejected_records(routed_dfs["rejected"])
        
        output_count = routed_dfs["good"].count()
        rejected_count = routed_dfs["rejected"].count()
        self.counter_tracker.set_counter("OUTPUT_RECORDS", output_count)
        self.counter_tracker.set_counter("REJECTED_RECORDS", rejected_count)
        
        self.error_handler.log_info(
            f"EHRP transformation complete: {input_count} input, "
            f"{output_count} output, {rejected_count} rejected"
        )
        return True
    
    def _read_staged_data(self) -> Optional[DataFrame]:
        """Read staged EHRP data."""
        try:
            staging_path = self.settings.files.get_staging_path(self.EHRP_STG_TABLE)
            df = read_delta(staging_path, self.spark)
            
            # Filter for current pay period
            df = df.filter(
                (F.col("PP_YEAR") == self.pp_year) &
                (F.col("PP_NUM") == self.pp_num)
            )
            
            return df
            
        except Exception as e:
            self.error_handler.log_error(
                f"Failed to read staged data: {str(e)}",
                error_code="READ_ERROR"
            )
            return None
    
    def _apply_transformations(self, df: DataFrame) -> DataFrame:
        """Apply business transformations."""
        result_df = df
        
        # Transform employee status codes
        result_df = result_df.withColumn(
            "BIIS_EMP_STATUS",
            F.when(F.col("EMPL_STATUS") == "A", F.lit("ACTIVE"))
             .when(F.col("EMPL_STATUS") == "L", F.lit("LEAVE"))
             .when(F.col("EMPL_STATUS") == "P", F.lit("PAID_LEAVE"))
             .when(F.col("EMPL_STATUS") == "S", F.lit("SUSPENDED"))
             .when(F.col("EMPL_STATUS") == "T", F.lit("TERMINATED"))
             .when(F.col("EMPL_STATUS") == "R", F.lit("RETIRED"))
             .when(F.col("EMPL_STATUS") == "D", F.lit("DECEASED"))
             .otherwise(F.lit("UNKNOWN"))
        )
        
        # Transform pay plan codes
        result_df = result_df.withColumn(
            "BIIS_PAY_PLAN",
            F.when(F.col("GVT_PAY_PLAN").isin(["GS", "GM"]), F.lit("GS"))
             .when(F.col("GVT_PAY_PLAN") == "ES", F.lit("SES"))
             .when(F.col("GVT_PAY_PLAN") == "EX", F.lit("EXEC"))
             .when(F.col("GVT_PAY_PLAN").startswith("AD"), F.lit("AD"))
             .otherwise(F.col("GVT_PAY_PLAN"))
        )
        
        # Transform appointment type
        result_df = result_df.withColumn(
            "BIIS_APPT_TYPE",
            F.when(F.col("EMP_GVT_APPT_TYPE").isin(["10", "15"]), F.lit("CAREER"))
             .when(F.col("EMP_GVT_APPT_TYPE").isin(["20", "21"]), F.lit("CAREER_COND"))
             .when(F.col("EMP_GVT_APPT_TYPE").isin(["30", "36"]), F.lit("TEMP"))
             .when(F.col("EMP_GVT_APPT_TYPE").isin(["50", "55"]), F.lit("EXCEPTED"))
             .when(F.col("EMP_GVT_APPT_TYPE") == "60", F.lit("SES"))
             .otherwise(F.lit("OTHER"))
        )
        
        # Format SSN (remove dashes if present)
        result_df = result_df.withColumn(
            "BIIS_SSN",
            F.regexp_replace(F.col("NATIONAL_ID"), "-", "")
        )
        
        # Format name (Last, First MI)
        result_df = result_df.withColumn(
            "BIIS_NAME",
            F.upper(F.trim(F.col("PERS_NAME")))
        )
        
        return result_df
    
    def _derive_fields(self, df: DataFrame) -> DataFrame:
        """Derive calculated fields."""
        result_df = df
        
        # Calculate service computation date (SCD)
        result_df = result_df.withColumn(
            "BIIS_SCD_LEAVE",
            F.col("GVT_SCD_LEAVE")
        )
        
        # Calculate years of service
        result_df = result_df.withColumn(
            "BIIS_YEARS_OF_SERVICE",
            F.floor(
                F.datediff(F.current_date(), F.col("GVT_SCD_LEAVE")) / 365.25
            )
        )
        
        # Determine leave category based on years of service
        result_df = result_df.withColumn(
            "BIIS_LEAVE_CATEGORY",
            F.when(F.col("BIIS_YEARS_OF_SERVICE") < 3, F.lit("4HR"))
             .when(F.col("BIIS_YEARS_OF_SERVICE") < 15, F.lit("6HR"))
             .otherwise(F.lit("8HR"))
        )
        
        # Calculate full-time equivalent (FTE)
        result_df = result_df.withColumn(
            "BIIS_FTE",
            F.when(F.col("FULL_PART_TIME") == "F", F.lit(1.0))
             .when(F.col("STD_HOURS").isNotNull(),
                   F.col("STD_HOURS") / 80.0)
             .otherwise(F.lit(1.0))
        )
        
        # Determine bargaining unit status
        result_df = result_df.withColumn(
            "BIIS_BARGAINING_UNIT",
            F.when(
                F.col("GVT_BARG_UNIT").isNotNull() & 
                (F.col("GVT_BARG_UNIT") != "8888"),
                F.lit("Y")
            ).otherwise(F.lit("N"))
        )
        
        # Add processing timestamp
        result_df = result_df.withColumn(
            "BIIS_PROCESS_DATE",
            F.current_timestamp()
        )
        
        return result_df
    
    def _apply_filters(self, df: DataFrame) -> DataFrame:
        """Apply business filters."""
        # Filter out terminated employees older than 1 year
        result_df = df.filter(
            ~(
                (F.col("BIIS_EMP_STATUS") == "TERMINATED") &
                (F.datediff(F.current_date(), F.col("EFFDT")) > 365)
            )
        )
        
        # Filter for agency
        if self.agency_code:
            result_df = result_df.filter(
                F.col("GVT_AGENCY").startswith(self.agency_code[:2])
            )
        
        return result_df
    
    def _route_records(self, df: DataFrame) -> dict:
        """Route records based on validation rules."""
        # Add validation flags
        validated_df = df.withColumn(
            "IS_VALID",
            (F.col("BIIS_SSN").isNotNull()) &
            (F.length(F.col("BIIS_SSN")) == 9) &
            (F.col("EMPLID").isNotNull()) &
            (F.col("BIIS_NAME").isNotNull())
        )
        
        good_df = validated_df.filter(F.col("IS_VALID"))
        rejected_df = validated_df.filter(~F.col("IS_VALID"))
        
        return {
            "good": good_df.drop("IS_VALID"),
            "rejected": rejected_df.drop("IS_VALID")
        }
    
    def _write_transformed_data(self, df: DataFrame) -> bool:
        """Write transformed data."""
        try:
            transform_path = self.settings.files.get_staging_path(
                self.EHRP_TRANSFORM_TABLE
            )
            write_delta(
                df,
                transform_path,
                mode="overwrite",
                partition_cols=["PP_YEAR", "PP_NUM"]
            )
            
            self.error_handler.log_info(f"Transformed data written: {transform_path}")
            return True
            
        except Exception as e:
            self.error_handler.log_error(
                f"Failed to write transformed data: {str(e)}",
                error_code="WRITE_ERROR"
            )
            return False
    
    def _handle_rejected_records(self, df: DataFrame) -> None:
        """Handle rejected records."""
        from pyspark_etl.utils.spark_utils import write_jdbc
        
        error_df = df.select(
            F.lit(self.job_name).alias("PROCESS_NAME"),
            F.lit("VALIDATION_FAILED").alias("ERROR_MESSAGE"),
            F.col("EMPLID").alias("SOURCE_KEY"),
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
            self.error_handler.log_warning(f"Failed to write rejected records: {str(e)}")
