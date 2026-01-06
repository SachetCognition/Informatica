"""
EHRP2BIIS Workflow - Main orchestration job for PeopleSoft to BIIS integration.

This module implements the EHRP2BIIS workflow that integrates EHRP (PeopleSoft)
data with BIIS (Business Intelligence Information System).

Equivalent to Informatica workflow: wf_EHRP2BIIS_UPDATE
"""

from typing import Optional, List
from datetime import datetime

from pyspark_etl.config.settings import Settings, get_settings
from pyspark_etl.jobs.base_job import BaseETLJob
from pyspark_etl.jobs.ehrp2biis.load_ps_data import LoadPSDataJob
from pyspark_etl.jobs.ehrp2biis.transform_ehrp import TransformEHRPJob
from pyspark_etl.jobs.ehrp2biis.update_biis import UpdateBIISJob


class EHRP2BIISWorkflow(BaseETLJob):
    """
    EHRP2BIIS Workflow - Main orchestration job.
    
    This workflow integrates EHRP (Enterprise Human Resources and Payroll)
    data from PeopleSoft with BIIS. It performs multiple lookups against
    PeopleSoft tables and transforms the data for BIIS consumption.
    
    Key PeopleSoft tables accessed:
    - PS_GVT_JOB: Government job information
    - PS_GVT_EMPLOYMENT: Employment details
    - PS_GVT_PERS_DATA: Personal data
    - PS_GVT_POSITION: Position information
    - PS_GVT_LOCATION: Location data
    """
    
    def __init__(
        self,
        settings: Optional[Settings] = None,
        pp_num: Optional[int] = None,
        pp_year: Optional[int] = None,
        cycle_id: Optional[int] = None,
        agency_code: str = "HHS"
    ):
        """
        Initialize the EHRP2BIIS Workflow.
        
        Args:
            settings: Optional Settings object
            pp_num: Optional pay period number
            pp_year: Optional pay period year
            cycle_id: Optional cycle ID
            agency_code: Agency code for filtering
        """
        super().__init__(
            job_name="wf_EHRP2BIIS_UPDATE",
            settings=settings,
            pp_num=pp_num,
            pp_year=pp_year,
            cycle_id=cycle_id
        )
        self.agency_code = agency_code
        self.jobs_executed: List[str] = []
        self.jobs_failed: List[str] = []
    
    def execute(self) -> bool:
        """
        Execute the EHRP2BIIS workflow.
        
        The workflow executes the following jobs in sequence:
        1. Load PeopleSoft data from source tables
        2. Transform EHRP data with business rules
        3. Update BIIS tables with transformed data
        
        Returns:
            True if workflow completed successfully, False otherwise
        """
        self.error_handler.log_info("Starting EHRP2BIIS Workflow")
        
        # Validate parameters
        if not self.validate_parameters():
            return False
        
        try:
            # Step 1: Load PeopleSoft data
            self.error_handler.log_info("Step 1: Loading PeopleSoft data")
            load_job = LoadPSDataJob(
                settings=self.settings,
                pp_num=self.pp_num,
                pp_year=self.pp_year,
                agency_code=self.agency_code
            )
            if not self._run_job(load_job, "m_EHRP2BIIS_Load_PS_Data"):
                return False
            
            # Step 2: Transform EHRP data
            self.error_handler.log_info("Step 2: Transforming EHRP data")
            transform_job = TransformEHRPJob(
                settings=self.settings,
                pp_num=self.pp_num,
                pp_year=self.pp_year,
                agency_code=self.agency_code
            )
            if not self._run_job(transform_job, "m_EHRP2BIIS_Transform"):
                return False
            
            # Step 3: Update BIIS tables
            self.error_handler.log_info("Step 3: Updating BIIS tables")
            update_job = UpdateBIISJob(
                settings=self.settings,
                pp_num=self.pp_num,
                pp_year=self.pp_year,
                agency_code=self.agency_code
            )
            if not self._run_job(update_job, "m_EHRP2BIIS_Update_BIIS"):
                return False
            
            # Aggregate counters
            self._aggregate_counters([load_job, transform_job, update_job])
            
            self.error_handler.log_info("EHRP2BIIS Workflow completed successfully")
            return True
            
        except Exception as e:
            self.error_handler.log_error(
                f"Workflow failed: {str(e)}",
                error_code="WORKFLOW_FAILED"
            )
            return False
    
    def _run_job(self, job: BaseETLJob, job_name: str) -> bool:
        """Run a single job and track its status."""
        try:
            job.spark = self.spark
            job.error_handler = self.error_handler
            job.pay_period_utils = self.pay_period_utils
            
            from pyspark_etl.utils.counters import CounterTracker
            job.counter_tracker = CounterTracker(
                self.spark,
                job_name,
                self.settings,
                self.pp_num,
                self.pp_year,
                self.cycle_id
            )
            
            success = job.execute()
            
            if success:
                self.jobs_executed.append(job_name)
            else:
                self.jobs_failed.append(job_name)
            
            return success
            
        except Exception as e:
            self.error_handler.log_error(
                f"Job {job_name} failed: {str(e)}",
                error_code="JOB_FAILED"
            )
            self.jobs_failed.append(job_name)
            return False
    
    def _aggregate_counters(self, jobs: List[BaseETLJob]) -> None:
        """Aggregate counters from all executed jobs."""
        for job in jobs:
            if job.counter_tracker:
                for name, value in job.counter_tracker.get_all_counters().items():
                    self.counter_tracker.increment(name, value)
        
        self.counter_tracker.set_counter("JOBS_EXECUTED", len(self.jobs_executed))
        self.counter_tracker.set_counter("JOBS_FAILED", len(self.jobs_failed))


def run_ehrp2biis_workflow(
    pp_num: Optional[int] = None,
    pp_year: Optional[int] = None,
    agency_code: str = "HHS",
    env: str = "dev"
) -> bool:
    """
    Convenience function to run the EHRP2BIIS workflow.
    
    Args:
        pp_num: Optional pay period number
        pp_year: Optional pay period year
        agency_code: Agency code for filtering
        env: Environment name
        
    Returns:
        True if workflow completed successfully, False otherwise
    """
    settings = get_settings(env)
    workflow = EHRP2BIISWorkflow(
        settings=settings,
        pp_num=pp_num,
        pp_year=pp_year,
        agency_code=agency_code
    )
    return workflow.run()


if __name__ == "__main__":
    import argparse
    
    parser = argparse.ArgumentParser(description="Run EHRP2BIIS Workflow")
    parser.add_argument("--pp-num", type=int, help="Pay period number")
    parser.add_argument("--pp-year", type=int, help="Pay period year")
    parser.add_argument("--agency", type=str, default="HHS", help="Agency code")
    parser.add_argument("--env", type=str, default="dev", help="Environment")
    
    args = parser.parse_args()
    
    success = run_ehrp2biis_workflow(
        pp_num=args.pp_num,
        pp_year=args.pp_year,
        agency_code=args.agency,
        env=args.env
    )
    
    exit(0 if success else 1)
