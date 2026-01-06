"""
Consolidate NEWPAY Job - Consolidates YTD and MER data into CPM_NEWPAY_TBL.

Equivalent to Informatica consolidation mappings in CPM workflows.
"""

from typing import Optional
from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.window import Window

from pyspark_etl.config.settings import Settings
from pyspark_etl.jobs.base_job import BaseETLJob
from pyspark_etl.utils.spark_utils import read_jdbc, write_jdbc, read_delta, write_delta
from pyspark_etl.utils.transformations import apply_lookup, apply_joiner


class ConsolidateNewpayJob(BaseETLJob):
    """
    Consolidate NEWPAY Job.
    
    This job consolidates YTD and MER staging data into the CPM_NEWPAY_TBL,
    which serves as the master payroll table for agency distribution.
    """
    
    YTD_STG_TABLE = "CPM_YTD_DETAIL_STG_TBL"
    MER_STG_TABLE = "CPM_MER_DETAIL_STG_TBL"
    NEWPAY_TABLE = "CPM_NEWPAY_TBL"
    PSEUDOSSN_TABLE = "PSEUDOSSN_TBL"
    
    def __init__(
        self,
        settings: Optional[Settings] = None,
        pp_num: Optional[int] = None,
        pp_year: Optional[int] = None,
        cycle_id: Optional[int] = None
    ):
        """
        Initialize the Consolidate NEWPAY Job.
        
        Args:
            settings: Optional Settings object
            pp_num: Optional pay period number
            pp_year: Optional pay period year
            cycle_id: Optional cycle ID
        """
        super().__init__(
            job_name="m_CPM_Consolidate_NEWPAY",
            settings=settings,
            pp_num=pp_num,
            pp_year=pp_year,
            cycle_id=cycle_id
        )
    
    def execute(self) -> bool:
        """
        Execute the NEWPAY consolidation job.
        
        This job:
        1. Reads YTD staging data
        2. Reads MER staging data
        3. Joins YTD and MER on SSN
        4. Looks up real SSN from PseudoSSN table
        5. Applies business transformations
        6. Writes to CPM_NEWPAY_TBL
        
        Returns:
            True if successful, False otherwise
        """
        self.error_handler.log_info("Consolidating NEWPAY data")
        
        # Step 1: Read YTD staging data
        ytd_df = self._read_ytd_staging()
        if ytd_df is None:
            return False
        
        ytd_count = ytd_df.count()
        self.counter_tracker.set_counter("YTD_RECORDS", ytd_count)
        
        # Step 2: Read MER staging data
        mer_df = self._read_mer_staging()
        if mer_df is None:
            return False
        
        mer_count = mer_df.count()
        self.counter_tracker.set_counter("MER_RECORDS", mer_count)
        
        # Step 3: Join YTD and MER
        joined_df = self._join_ytd_mer(ytd_df, mer_df)
        joined_count = joined_df.count()
        self.counter_tracker.set_counter("JOINED_RECORDS", joined_count)
        
        # Step 4: Lookup PseudoSSN
        with_ssn_df = self._lookup_pseudossn(joined_df)
        
        # Step 5: Apply transformations
        transformed_df = self._apply_transformations(with_ssn_df)
        
        # Step 6: Write to NEWPAY table
        if not self._write_to_newpay(transformed_df):
            return False
        
        output_count = transformed_df.count()
        self.counter_tracker.set_counter("OUTPUT_RECORDS", output_count)
        
        self.error_handler.log_info(
            f"NEWPAY consolidation complete: {ytd_count} YTD, {mer_count} MER, "
            f"{output_count} consolidated"
        )
        return True
    
    def _read_ytd_staging(self) -> Optional[DataFrame]:
        """Read YTD staging data."""
        try:
            staging_path = self.settings.files.get_staging_path(self.YTD_STG_TABLE)
            df = read_delta(staging_path, self.spark)
            
            # Filter for current pay period
            df = df.filter(
                (F.col("PP_END_YEAR") == self.pp_year) &
                (F.col("PP_NUM") == self.pp_num)
            )
            
            return df
            
        except Exception as e:
            self.error_handler.log_error(
                f"Failed to read YTD staging: {str(e)}",
                error_code="READ_ERROR"
            )
            return None
    
    def _read_mer_staging(self) -> Optional[DataFrame]:
        """Read MER staging data."""
        try:
            staging_path = self.settings.files.get_staging_path(self.MER_STG_TABLE)
            df = read_delta(staging_path, self.spark)
            
            # Filter for current pay period
            df = df.filter(
                (F.col("PP_END_YEAR") == self.pp_year) &
                (F.col("PP_NUM") == self.pp_num)
            )
            
            return df
            
        except Exception as e:
            self.error_handler.log_error(
                f"Failed to read MER staging: {str(e)}",
                error_code="READ_ERROR"
            )
            return None
    
    def _join_ytd_mer(self, ytd_df: DataFrame, mer_df: DataFrame) -> DataFrame:
        """Join YTD and MER data on SSN."""
        # Prepare YTD columns with prefix
        ytd_cols = [F.col(c).alias(f"YTD_{c}") if not c.startswith("YTD_") else F.col(c) 
                    for c in ytd_df.columns]
        ytd_renamed = ytd_df.select(*ytd_cols)
        
        # Join on pseudo SSN
        joined_df = ytd_renamed.join(
            mer_df,
            ytd_renamed["YTD_DFAS_PSEUDO_SSN"] == mer_df["MER_SSN"],
            "left"
        )
        
        return joined_df
    
    def _lookup_pseudossn(self, df: DataFrame) -> DataFrame:
        """Look up real SSN from PseudoSSN table."""
        try:
            pseudossn_df = read_jdbc(
                self.PSEUDOSSN_TABLE,
                self.settings,
                use_source_db=False
            )
            
            if pseudossn_df.count() > 0:
                lookup_df = pseudossn_df.select(
                    F.col("PSEUDOSSN").alias("LKP_PSEUDOSSN"),
                    F.col("REAL_SSN").alias("DFAS_REAL_SSN")
                )
                
                result_df = df.join(
                    F.broadcast(lookup_df),
                    df["YTD_DFAS_PSEUDO_SSN"] == lookup_df["LKP_PSEUDOSSN"],
                    "left"
                ).drop("LKP_PSEUDOSSN")
                
                return result_df
            else:
                return df.withColumn("DFAS_REAL_SSN", F.lit(None))
                
        except Exception as e:
            self.error_handler.log_warning(f"PseudoSSN lookup failed: {str(e)}")
            return df.withColumn("DFAS_REAL_SSN", F.lit(None))
    
    def _apply_transformations(self, df: DataFrame) -> DataFrame:
        """Apply business transformations."""
        result_df = df
        
        # Use DFAS pseudo SSN as primary identifier
        result_df = result_df.withColumn(
            "DFAS_PSEUDO_SSN",
            F.col("YTD_DFAS_PSEUDO_SSN")
        )
        
        # Combine employee name (prefer MER over YTD)
        result_df = result_df.withColumn(
            "EMPLOYEE_NAME",
            F.coalesce(F.col("MER_EMP_NAME"), F.col("YTD_EMP_NAME"))
        )
        
        # Combine pay plan, grade, step
        result_df = result_df.withColumn(
            "PAY_PLAN",
            F.coalesce(F.col("MER_PAY_PLAN"), F.col("YTD_PAY_PLAN"))
        ).withColumn(
            "GRADE",
            F.coalesce(F.col("MER_GRADE"), F.col("YTD_GRADE"))
        ).withColumn(
            "STEP",
            F.coalesce(F.col("MER_STEP"), F.col("YTD_STEP"))
        )
        
        # Combine agency codes
        result_df = result_df.withColumn(
            "AGENCY_CODE",
            F.coalesce(F.col("MER_AGENCY_CODE"), F.col("YTD_AGENCY_CODE"))
        ).withColumn(
            "SUB_AGENCY",
            F.coalesce(F.col("MER_SUB_AGENCY"), F.col("YTD_SUB_AGENCY"))
        ).withColumn(
            "ORG_CODE",
            F.coalesce(F.col("MER_ORG_CODE"), F.col("YTD_ORG_CODE"))
        )
        
        # Determine agency distribution code
        result_df = result_df.withColumn(
            "AGENCY_DIST_CODE",
            F.when(F.col("AGENCY_CODE").startswith("75"), F.lit("NIH"))
             .when(F.col("AGENCY_CODE").startswith("76"), F.lit("CDC"))
             .when(F.col("AGENCY_CODE").startswith("77"), F.lit("FDA"))
             .when(F.col("AGENCY_CODE").startswith("17"), F.lit("OIG"))
             .otherwise(F.lit("OTHER"))
        )
        
        # Add processing metadata
        result_df = result_df.withColumn(
            "PP_NUM", F.lit(self.pp_num)
        ).withColumn(
            "PP_END_YEAR", F.lit(self.pp_year)
        ).withColumn(
            "CYCLE_ID", F.lit(self.cycle_id)
        ).withColumn(
            "LOAD_DATE", F.current_timestamp()
        )
        
        return result_df
    
    def _write_to_newpay(self, df: DataFrame) -> bool:
        """Write to CPM_NEWPAY_TBL."""
        try:
            # Select output columns
            output_columns = [
                "DFAS_PSEUDO_SSN", "DFAS_REAL_SSN", "EMPLOYEE_NAME",
                "PAY_PLAN", "GRADE", "STEP",
                "AGENCY_CODE", "SUB_AGENCY", "ORG_CODE", "AGENCY_DIST_CODE",
                "YTD_GROSS_PAY", "YTD_NET_PAY", "YTD_TOTAL_DEDUCTIONS",
                "YTD_FEDERAL_TAX", "YTD_STATE_TAX", "YTD_FICA_TAX",
                "YTD_RETIREMENT", "YTD_HEALTH_BENEFITS", "YTD_LIFE_INSURANCE",
                "YTD_TSP_CONTRIB", "YTD_ANNUAL_LEAVE_BAL", "YTD_SICK_LEAVE_BAL",
                "MER_BIRTH_DATE", "MER_SEX", "MER_RACE_ETHNIC", "MER_EDUCATION",
                "MER_VET_PREF", "MER_TENURE", "MER_SCD_LEAVE", "MER_SCD_RETIRE",
                "MER_APPT_TYPE", "MER_WORK_SCHED", "MER_PART_TIME_HRS",
                "MER_BASIC_PAY", "MER_LOCALITY_PAY", "MER_TOTAL_PAY",
                "MER_DUTY_STATION", "MER_OCC_SERIES", "MER_POSITION_TITLE",
                "MER_SUPV_STATUS", "MER_BARGAIN_UNIT", "MER_FLSA_CAT",
                "MER_EMP_ACTVTY", "MER_EMPTYPCD",
                "PP_NUM", "PP_END_YEAR", "CYCLE_ID", "LOAD_DATE"
            ]
            
            # Select only columns that exist
            existing_cols = [c for c in output_columns if c in df.columns]
            output_df = df.select(*existing_cols)
            
            # Write to Delta Lake
            newpay_path = self.settings.files.get_staging_path(self.NEWPAY_TABLE)
            write_delta(
                output_df,
                newpay_path,
                mode="overwrite",
                partition_cols=["PP_END_YEAR", "PP_NUM", "AGENCY_DIST_CODE"]
            )
            
            # Also write to database
            write_jdbc(
                output_df,
                self.NEWPAY_TABLE,
                self.settings,
                mode="overwrite",
                truncate=True
            )
            
            self.error_handler.log_info(f"NEWPAY data written: {newpay_path}")
            return True
            
        except Exception as e:
            self.error_handler.log_error(
                f"Failed to write NEWPAY: {str(e)}",
                error_code="WRITE_ERROR"
            )
            return False
