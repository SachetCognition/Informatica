"""
Distribute Agency Job - Distributes CPM data to agency-specific outputs.

Equivalent to Informatica agency-specific workflows:
- wf_CPM_NIH
- wf_CPM_OIG
- wf_CPM_CDC
- wf_CPM_FDA
"""

from typing import Optional, Dict, List
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from pyspark_etl.config.settings import Settings
from pyspark_etl.jobs.base_job import BaseETLJob
from pyspark_etl.utils.spark_utils import read_jdbc, write_jdbc, read_delta, write_csv


class DistributeAgencyJob(BaseETLJob):
    """
    Distribute Agency Job.
    
    This job filters CPM_NEWPAY_TBL data for a specific agency and
    generates agency-specific output files and database tables.
    """
    
    NEWPAY_TABLE = "CPM_NEWPAY_TBL"
    
    # Agency-specific configurations
    AGENCY_CONFIG: Dict[str, Dict] = {
        "NIH": {
            "agency_prefix": "75",
            "output_table": "CPM_NIH_OUTPUT_TBL",
            "output_file_prefix": "NIH_PAYROLL",
            "include_fields": ["DFAS_REAL_SSN", "EMPLOYEE_NAME", "PAY_PLAN", 
                              "GRADE", "STEP", "ORG_CODE", "YTD_GROSS_PAY",
                              "YTD_NET_PAY", "MER_POSITION_TITLE"]
        },
        "OIG": {
            "agency_prefix": "17",
            "output_table": "CPM_OIG_OUTPUT_TBL",
            "output_file_prefix": "OIG_PAYROLL",
            "include_fields": ["DFAS_REAL_SSN", "EMPLOYEE_NAME", "PAY_PLAN",
                              "GRADE", "STEP", "ORG_CODE", "YTD_GROSS_PAY",
                              "YTD_NET_PAY", "MER_DUTY_STATION"]
        },
        "CDC": {
            "agency_prefix": "76",
            "output_table": "CPM_CDC_OUTPUT_TBL",
            "output_file_prefix": "CDC_PAYROLL",
            "include_fields": ["DFAS_REAL_SSN", "EMPLOYEE_NAME", "PAY_PLAN",
                              "GRADE", "STEP", "ORG_CODE", "YTD_GROSS_PAY",
                              "YTD_NET_PAY", "MER_OCC_SERIES"]
        },
        "FDA": {
            "agency_prefix": "77",
            "output_table": "CPM_FDA_OUTPUT_TBL",
            "output_file_prefix": "FDA_PAYROLL",
            "include_fields": ["DFAS_REAL_SSN", "EMPLOYEE_NAME", "PAY_PLAN",
                              "GRADE", "STEP", "ORG_CODE", "YTD_GROSS_PAY",
                              "YTD_NET_PAY", "YTD_ANNUAL_LEAVE_BAL", 
                              "YTD_SICK_LEAVE_BAL"]
        }
    }
    
    def __init__(
        self,
        settings: Optional[Settings] = None,
        pp_num: Optional[int] = None,
        pp_year: Optional[int] = None,
        cycle_id: Optional[int] = None,
        agency_code: str = "NIH"
    ):
        """
        Initialize the Distribute Agency Job.
        
        Args:
            settings: Optional Settings object
            pp_num: Optional pay period number
            pp_year: Optional pay period year
            cycle_id: Optional cycle ID
            agency_code: Agency code (NIH, OIG, CDC, FDA)
        """
        super().__init__(
            job_name=f"m_CPM_Distribute_{agency_code}",
            settings=settings,
            pp_num=pp_num,
            pp_year=pp_year,
            cycle_id=cycle_id
        )
        self.agency_code = agency_code
        
        if agency_code not in self.AGENCY_CONFIG:
            raise ValueError(f"Unsupported agency code: {agency_code}")
        
        self.config = self.AGENCY_CONFIG[agency_code]
    
    def execute(self) -> bool:
        """
        Execute the agency distribution job.
        
        This job:
        1. Reads CPM_NEWPAY_TBL data
        2. Filters for the specific agency
        3. Applies agency-specific transformations
        4. Writes to agency output table
        5. Generates agency output file
        
        Returns:
            True if successful, False otherwise
        """
        self.error_handler.log_info(f"Distributing data for agency: {self.agency_code}")
        
        # Step 1: Read NEWPAY data
        newpay_df = self._read_newpay_data()
        if newpay_df is None:
            return False
        
        total_count = newpay_df.count()
        self.counter_tracker.set_counter("TOTAL_NEWPAY_RECORDS", total_count)
        
        # Step 2: Filter for agency
        agency_df = self._filter_for_agency(newpay_df)
        agency_count = agency_df.count()
        self.counter_tracker.set_counter("AGENCY_RECORDS", agency_count)
        
        if agency_count == 0:
            self.error_handler.log_warning(
                f"No records found for agency {self.agency_code}"
            )
            return True
        
        # Step 3: Apply agency-specific transformations
        transformed_df = self._apply_agency_transformations(agency_df)
        
        # Step 4: Write to agency output table
        if not self._write_to_agency_table(transformed_df):
            return False
        
        # Step 5: Generate agency output file
        if not self._generate_output_file(transformed_df):
            return False
        
        output_count = transformed_df.count()
        self.counter_tracker.set_counter("OUTPUT_RECORDS", output_count)
        
        self.error_handler.log_info(
            f"Agency distribution complete for {self.agency_code}: "
            f"{output_count} records"
        )
        return True
    
    def _read_newpay_data(self) -> Optional[DataFrame]:
        """Read NEWPAY data."""
        try:
            # Try Delta Lake first
            newpay_path = self.settings.files.get_staging_path(self.NEWPAY_TABLE)
            df = read_delta(newpay_path, self.spark)
            
            # Filter for current pay period
            df = df.filter(
                (F.col("PP_END_YEAR") == self.pp_year) &
                (F.col("PP_NUM") == self.pp_num)
            )
            
            return df
            
        except Exception:
            # Fall back to database
            try:
                query = f"""
                    (SELECT * FROM {self.NEWPAY_TABLE}
                     WHERE PP_END_YEAR = {self.pp_year}
                       AND PP_NUM = {self.pp_num}) t
                """
                df = read_jdbc(query, self.settings, use_source_db=False)
                return df
                
            except Exception as e:
                self.error_handler.log_error(
                    f"Failed to read NEWPAY data: {str(e)}",
                    error_code="READ_ERROR"
                )
                return None
    
    def _filter_for_agency(self, df: DataFrame) -> DataFrame:
        """Filter data for the specific agency."""
        agency_prefix = self.config["agency_prefix"]
        
        # Filter by agency distribution code or agency code prefix
        return df.filter(
            (F.col("AGENCY_DIST_CODE") == self.agency_code) |
            (F.col("AGENCY_CODE").startswith(agency_prefix))
        )
    
    def _apply_agency_transformations(self, df: DataFrame) -> DataFrame:
        """Apply agency-specific transformations."""
        result_df = df
        
        # Add agency-specific columns
        result_df = result_df.withColumn(
            "AGENCY_OUTPUT_CODE",
            F.lit(self.agency_code)
        ).withColumn(
            "DISTRIBUTION_DATE",
            F.current_timestamp()
        )
        
        # Apply agency-specific business rules
        if self.agency_code == "NIH":
            # NIH-specific: Include IC (Institute/Center) code
            result_df = result_df.withColumn(
                "IC_CODE",
                F.substring(F.col("ORG_CODE"), 1, 2)
            )
        
        elif self.agency_code == "FDA":
            # FDA-specific: Calculate leave balance totals
            result_df = result_df.withColumn(
                "TOTAL_LEAVE_BAL",
                F.coalesce(F.col("YTD_ANNUAL_LEAVE_BAL"), F.lit(0)) +
                F.coalesce(F.col("YTD_SICK_LEAVE_BAL"), F.lit(0))
            )
        
        elif self.agency_code == "CDC":
            # CDC-specific: Add location classification
            result_df = result_df.withColumn(
                "LOCATION_CLASS",
                F.when(F.col("MER_DUTY_STATION").startswith("11"), F.lit("HQ"))
                 .when(F.col("MER_DUTY_STATION").startswith("13"), F.lit("ATLANTA"))
                 .otherwise(F.lit("FIELD"))
            )
        
        elif self.agency_code == "OIG":
            # OIG-specific: Add audit region
            result_df = result_df.withColumn(
                "AUDIT_REGION",
                F.when(F.col("MER_DUTY_STATION").startswith("11"), F.lit("REGION_1"))
                 .when(F.col("MER_DUTY_STATION").startswith("12"), F.lit("REGION_2"))
                 .when(F.col("MER_DUTY_STATION").startswith("13"), F.lit("REGION_3"))
                 .otherwise(F.lit("OTHER"))
            )
        
        return result_df
    
    def _write_to_agency_table(self, df: DataFrame) -> bool:
        """Write to agency-specific output table."""
        try:
            output_table = self.config["output_table"]
            
            write_jdbc(
                df,
                output_table,
                self.settings,
                mode="overwrite",
                truncate=True
            )
            
            self.error_handler.log_info(f"Data written to {output_table}")
            return True
            
        except Exception as e:
            self.error_handler.log_error(
                f"Failed to write to agency table: {str(e)}",
                error_code="WRITE_ERROR"
            )
            return False
    
    def _generate_output_file(self, df: DataFrame) -> bool:
        """Generate agency-specific output file."""
        try:
            file_prefix = self.config["output_file_prefix"]
            include_fields = self.config["include_fields"]
            
            filename = f"{file_prefix}_{self.pp_year}_{self.pp_num:02d}.csv"
            file_path = self.settings.files.get_output_path(filename)
            
            # Select only the fields configured for this agency
            existing_fields = [f for f in include_fields if f in df.columns]
            output_df = df.select(*existing_fields)
            
            write_csv(
                output_df,
                file_path,
                header=True,
                delimiter=",",
                single_file=True
            )
            
            self.error_handler.log_info(f"Output file generated: {file_path}")
            return True
            
        except Exception as e:
            self.error_handler.log_error(
                f"Failed to generate output file: {str(e)}",
                error_code="FILE_ERROR"
            )
            return False
