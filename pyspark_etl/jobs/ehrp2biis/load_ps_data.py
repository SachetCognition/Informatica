"""
Load PeopleSoft Data Job - Loads data from PeopleSoft tables.

Equivalent to Informatica mappings with multiple lookup transformations:
- lkp_PS_GVT_JOB
- lkp_PS_GVT_EMPLOYMENT
- lkp_PS_GVT_PERS_DATA
- lkp_PS_GVT_POSITION
- lkp_PS_GVT_LOCATION
"""

from typing import Optional, Dict
from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.window import Window

from pyspark_etl.config.settings import Settings
from pyspark_etl.jobs.base_job import BaseETLJob
from pyspark_etl.utils.spark_utils import read_jdbc, write_jdbc, write_delta
from pyspark_etl.utils.transformations import apply_lookup, apply_filter


class LoadPSDataJob(BaseETLJob):
    """
    Load PeopleSoft Data Job.
    
    This job loads data from multiple PeopleSoft tables and stages them
    for transformation. It handles the complex lookup patterns from
    the Informatica workflow.
    """
    
    # PeopleSoft source tables
    PS_GVT_JOB = "PS_GVT_JOB"
    PS_GVT_EMPLOYMENT = "PS_GVT_EMPLOYMENT"
    PS_GVT_PERS_DATA = "PS_GVT_PERS_DATA"
    PS_GVT_POSITION = "PS_GVT_POSITION"
    PS_GVT_LOCATION = "PS_GVT_LOCATION"
    PS_GVT_AGENCY_TBL = "PS_GVT_AGENCY_TBL"
    PS_GVT_SUBAGCY_TBL = "PS_GVT_SUBAGCY_TBL"
    
    # Staging tables
    EHRP_STG_TABLE = "EHRP_STG_TBL"
    
    def __init__(
        self,
        settings: Optional[Settings] = None,
        pp_num: Optional[int] = None,
        pp_year: Optional[int] = None,
        cycle_id: Optional[int] = None,
        agency_code: str = "HHS"
    ):
        """
        Initialize the Load PeopleSoft Data Job.
        
        Args:
            settings: Optional Settings object
            pp_num: Optional pay period number
            pp_year: Optional pay period year
            cycle_id: Optional cycle ID
            agency_code: Agency code for filtering
        """
        super().__init__(
            job_name="m_EHRP2BIIS_Load_PS_Data",
            settings=settings,
            pp_num=pp_num,
            pp_year=pp_year,
            cycle_id=cycle_id
        )
        self.agency_code = agency_code
        self.ps_data: Dict[str, DataFrame] = {}
    
    def execute(self) -> bool:
        """
        Execute the PeopleSoft data load job.
        
        This job:
        1. Loads PS_GVT_JOB as the primary source
        2. Performs lookups against other PS tables
        3. Joins all data together
        4. Writes to staging table
        
        Returns:
            True if successful, False otherwise
        """
        self.error_handler.log_info("Loading PeopleSoft data")
        
        # Step 1: Load primary job data
        job_df = self._load_ps_gvt_job()
        if job_df is None:
            return False
        
        input_count = job_df.count()
        self.counter_tracker.set_counter("PS_GVT_JOB_RECORDS", input_count)
        
        # Step 2: Load lookup tables
        self._load_lookup_tables()
        
        # Step 3: Apply lookups
        enriched_df = self._apply_lookups(job_df)
        
        # Step 4: Write to staging
        if not self._write_to_staging(enriched_df):
            return False
        
        output_count = enriched_df.count()
        self.counter_tracker.set_counter("STAGED_RECORDS", output_count)
        
        self.error_handler.log_info(
            f"PeopleSoft data loaded: {input_count} input, {output_count} staged"
        )
        return True
    
    def _load_ps_gvt_job(self) -> Optional[DataFrame]:
        """Load PS_GVT_JOB as the primary source."""
        try:
            # Get pay period end date for effective date filtering
            _, _, pp_end_date = self.pay_period_utils.get_pay_period_by_num(
                self.pp_num, self.pp_year
            )
            
            query = f"""
                (SELECT j.*
                 FROM {self.PS_GVT_JOB} j
                 WHERE j.EFFDT <= TO_DATE('{pp_end_date}', 'YYYY-MM-DD')
                   AND j.EFFDT = (
                       SELECT MAX(j2.EFFDT)
                       FROM {self.PS_GVT_JOB} j2
                       WHERE j2.EMPLID = j.EMPLID
                         AND j2.EMPL_RCD = j.EMPL_RCD
                         AND j2.EFFDT <= TO_DATE('{pp_end_date}', 'YYYY-MM-DD')
                   )
                   AND j.EFFSEQ = (
                       SELECT MAX(j3.EFFSEQ)
                       FROM {self.PS_GVT_JOB} j3
                       WHERE j3.EMPLID = j.EMPLID
                         AND j3.EMPL_RCD = j.EMPL_RCD
                         AND j3.EFFDT = j.EFFDT
                   )
                ) t
            """
            
            df = read_jdbc(query, self.settings, use_source_db=True)
            return df
            
        except Exception as e:
            self.error_handler.log_error(
                f"Failed to load PS_GVT_JOB: {str(e)}",
                error_code="READ_ERROR"
            )
            return None
    
    def _load_lookup_tables(self) -> None:
        """Load all lookup tables."""
        lookup_tables = [
            (self.PS_GVT_EMPLOYMENT, "EMPLOYMENT"),
            (self.PS_GVT_PERS_DATA, "PERS_DATA"),
            (self.PS_GVT_POSITION, "POSITION"),
            (self.PS_GVT_LOCATION, "LOCATION"),
            (self.PS_GVT_AGENCY_TBL, "AGENCY"),
            (self.PS_GVT_SUBAGCY_TBL, "SUBAGENCY")
        ]
        
        for table_name, key in lookup_tables:
            try:
                df = read_jdbc(table_name, self.settings, use_source_db=True)
                self.ps_data[key] = df
                self.counter_tracker.set_counter(f"{key}_RECORDS", df.count())
            except Exception as e:
                self.error_handler.log_warning(
                    f"Could not load {table_name}: {str(e)}"
                )
    
    def _apply_lookups(self, df: DataFrame) -> DataFrame:
        """Apply all lookup transformations."""
        result_df = df
        
        # Lookup PS_GVT_EMPLOYMENT
        if "EMPLOYMENT" in self.ps_data:
            emp_df = self.ps_data["EMPLOYMENT"]
            result_df = apply_lookup(
                result_df,
                emp_df,
                {"EMPLID": "EMPLID", "EMPL_RCD": "EMPL_RCD"},
                ["GVT_TENURE", "GVT_APPT_TYPE", "GVT_APPT_LIMIT_DT"],
                lookup_prefix="EMP_",
                broadcast_lookup=True
            )
        
        # Lookup PS_GVT_PERS_DATA
        if "PERS_DATA" in self.ps_data:
            pers_df = self.ps_data["PERS_DATA"]
            # Get most recent personal data
            window = Window.partitionBy("EMPLID").orderBy(F.col("EFFDT").desc())
            pers_df = pers_df.withColumn("_rn", F.row_number().over(window))
            pers_df = pers_df.filter(F.col("_rn") == 1).drop("_rn")
            
            result_df = apply_lookup(
                result_df,
                pers_df,
                {"EMPLID": "EMPLID"},
                ["NAME", "BIRTHDATE", "SEX", "GVT_CITIZENSHIP_STAT"],
                lookup_prefix="PERS_",
                broadcast_lookup=True
            )
        
        # Lookup PS_GVT_POSITION
        if "POSITION" in self.ps_data:
            pos_df = self.ps_data["POSITION"]
            result_df = apply_lookup(
                result_df,
                pos_df,
                {"POSITION_NBR": "POSITION_NBR"},
                ["DESCR", "GVT_POSN_TITLE_CD", "GVT_OFFICIAL_DESCR"],
                lookup_prefix="POS_",
                broadcast_lookup=True
            )
        
        # Lookup PS_GVT_LOCATION
        if "LOCATION" in self.ps_data:
            loc_df = self.ps_data["LOCATION"]
            result_df = apply_lookup(
                result_df,
                loc_df,
                {"LOCATION": "LOCATION"},
                ["DESCR", "CITY", "STATE", "COUNTRY"],
                lookup_prefix="LOC_",
                broadcast_lookup=True
            )
        
        # Lookup PS_GVT_AGENCY_TBL
        if "AGENCY" in self.ps_data:
            agency_df = self.ps_data["AGENCY"]
            result_df = apply_lookup(
                result_df,
                agency_df,
                {"GVT_AGENCY": "GVT_AGENCY"},
                ["DESCR"],
                lookup_prefix="AGY_",
                broadcast_lookup=True
            )
        
        # Lookup PS_GVT_SUBAGCY_TBL
        if "SUBAGENCY" in self.ps_data:
            subagency_df = self.ps_data["SUBAGENCY"]
            result_df = apply_lookup(
                result_df,
                subagency_df,
                {"GVT_AGENCY": "GVT_AGENCY", "GVT_SUB_AGENCY": "GVT_SUB_AGENCY"},
                ["DESCR"],
                lookup_prefix="SUBAGCY_",
                broadcast_lookup=True
            )
        
        return result_df
    
    def _write_to_staging(self, df: DataFrame) -> bool:
        """Write enriched data to staging table."""
        try:
            # Add metadata columns
            output_df = df.withColumn(
                "PP_NUM", F.lit(self.pp_num)
            ).withColumn(
                "PP_YEAR", F.lit(self.pp_year)
            ).withColumn(
                "LOAD_DATE", F.current_timestamp()
            ).withColumn(
                "AGENCY_CODE", F.lit(self.agency_code)
            )
            
            # Write to Delta Lake staging
            staging_path = self.settings.files.get_staging_path(self.EHRP_STG_TABLE)
            write_delta(
                output_df,
                staging_path,
                mode="overwrite",
                partition_cols=["PP_YEAR", "PP_NUM"]
            )
            
            self.error_handler.log_info(f"Data written to staging: {staging_path}")
            return True
            
        except Exception as e:
            self.error_handler.log_error(
                f"Failed to write to staging: {str(e)}",
                error_code="WRITE_ERROR"
            )
            return False
