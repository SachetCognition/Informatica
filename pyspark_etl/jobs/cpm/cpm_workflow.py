"""
CPM Workflow - Main orchestration job for Central Personnel Management.

This module implements the CPM workflow that processes DFAS payroll data
and distributes it to multiple agencies (NIH, OIG, CDC, FDA).

Equivalent to Informatica workflows:
- wf_CPM_NIH
- wf_CPM_OIG
- wf_CPM_CDC
- wf_CPM_FDA
"""

from typing import Optional, List, Dict
from datetime import datetime

from pyspark_etl.config.settings import Settings, get_settings
from pyspark_etl.jobs.base_job import BaseETLJob
from pyspark_etl.jobs.cpm.load_ytd import LoadYTDJob
from pyspark_etl.jobs.cpm.load_mer import LoadMERJob
from pyspark_etl.jobs.cpm.consolidate_newpay import ConsolidateNewpayJob
from pyspark_etl.jobs.cpm.distribute_agency import DistributeAgencyJob


class CPMWorkflow(BaseETLJob):
    """
    CPM Workflow - Main orchestration job.
    
    This workflow processes DFAS payroll data from VSAM files (YTD_FILE, MER_FILE)
    and distributes the consolidated data to multiple HHS agencies.
    
    The workflow:
    1. Loads YTD (Year-to-Date) data from VSAM file
    2. Loads MER (Master Employee Record) data from VSAM file
    3. Consolidates data into CPM_NEWPAY_TBL
    4. Distributes data to agency-specific outputs (NIH, OIG, CDC, FDA)
    5. Generates counters and sends notifications
    
    Supported agencies:
    - NIH: National Institutes of Health
    - OIG: Office of Inspector General
    - CDC: Centers for Disease Control
    - FDA: Food and Drug Administration
    """
    
    SUPPORTED_AGENCIES = ["NIH", "OIG", "CDC", "FDA"]
    
    def __init__(
        self,
        settings: Optional[Settings] = None,
        pp_num: Optional[int] = None,
        pp_year: Optional[int] = None,
        cycle_id: Optional[int] = None,
        agencies: Optional[List[str]] = None,
        ytd_file_path: Optional[str] = None,
        mer_file_path: Optional[str] = None
    ):
        """
        Initialize the CPM Workflow.
        
        Args:
            settings: Optional Settings object
            pp_num: Optional pay period number
            pp_year: Optional pay period year
            cycle_id: Optional cycle ID
            agencies: List of agencies to process (default: all)
            ytd_file_path: Optional path to YTD file
            mer_file_path: Optional path to MER file
        """
        super().__init__(
            job_name="wf_CPM",
            settings=settings,
            pp_num=pp_num,
            pp_year=pp_year,
            cycle_id=cycle_id
        )
        self.agencies = agencies or self.SUPPORTED_AGENCIES
        self.ytd_file_path = ytd_file_path
        self.mer_file_path = mer_file_path
        self.jobs_executed: List[str] = []
        self.jobs_failed: List[str] = []
        self.agency_counts: Dict[str, int] = {}
    
    def execute(self) -> bool:
        """
        Execute the CPM workflow.
        
        Returns:
            True if workflow completed successfully, False otherwise
        """
        self.error_handler.log_info("Starting CPM Workflow")
        self.error_handler.log_info(f"Processing agencies: {', '.join(self.agencies)}")
        
        # Validate parameters
        if not self.validate_parameters():
            return False
        
        try:
            # Step 1: Load YTD data
            self.error_handler.log_info("Step 1: Loading YTD data")
            ytd_job = LoadYTDJob(
                settings=self.settings,
                pp_num=self.pp_num,
                pp_year=self.pp_year,
                input_file_path=self.ytd_file_path
            )
            if not self._run_job(ytd_job, "m_CPM_Load_YTD"):
                return False
            
            # Step 2: Load MER data
            self.error_handler.log_info("Step 2: Loading MER data")
            mer_job = LoadMERJob(
                settings=self.settings,
                pp_num=self.pp_num,
                pp_year=self.pp_year,
                input_file_path=self.mer_file_path
            )
            if not self._run_job(mer_job, "m_CPM_Load_MER"):
                return False
            
            # Step 3: Consolidate to NEWPAY
            self.error_handler.log_info("Step 3: Consolidating to NEWPAY")
            consolidate_job = ConsolidateNewpayJob(
                settings=self.settings,
                pp_num=self.pp_num,
                pp_year=self.pp_year
            )
            if not self._run_job(consolidate_job, "m_CPM_Consolidate_NEWPAY"):
                return False
            
            # Step 4: Distribute to agencies
            self.error_handler.log_info("Step 4: Distributing to agencies")
            for agency in self.agencies:
                self.error_handler.log_info(f"Processing agency: {agency}")
                distribute_job = DistributeAgencyJob(
                    settings=self.settings,
                    pp_num=self.pp_num,
                    pp_year=self.pp_year,
                    agency_code=agency
                )
                job_name = f"m_CPM_Distribute_{agency}"
                if self._run_job(distribute_job, job_name):
                    self.agency_counts[agency] = distribute_job.counter_tracker.get_counter(
                        "OUTPUT_RECORDS"
                    )
                else:
                    self.error_handler.log_warning(f"Agency {agency} distribution failed")
            
            # Aggregate counters
            self._aggregate_counters([ytd_job, mer_job, consolidate_job])
            
            # Add agency-specific counters
            for agency, count in self.agency_counts.items():
                self.counter_tracker.set_counter(f"{agency}_RECORDS", count)
            
            self.error_handler.log_info("CPM Workflow completed successfully")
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
        self.counter_tracker.set_counter("AGENCIES_PROCESSED", len(self.agency_counts))


def run_cpm_workflow(
    pp_num: Optional[int] = None,
    pp_year: Optional[int] = None,
    agencies: Optional[List[str]] = None,
    ytd_file_path: Optional[str] = None,
    mer_file_path: Optional[str] = None,
    env: str = "dev"
) -> bool:
    """
    Convenience function to run the CPM workflow.
    
    Args:
        pp_num: Optional pay period number
        pp_year: Optional pay period year
        agencies: List of agencies to process
        ytd_file_path: Optional path to YTD file
        mer_file_path: Optional path to MER file
        env: Environment name
        
    Returns:
        True if workflow completed successfully, False otherwise
    """
    settings = get_settings(env)
    workflow = CPMWorkflow(
        settings=settings,
        pp_num=pp_num,
        pp_year=pp_year,
        agencies=agencies,
        ytd_file_path=ytd_file_path,
        mer_file_path=mer_file_path
    )
    return workflow.run()


if __name__ == "__main__":
    import argparse
    
    parser = argparse.ArgumentParser(description="Run CPM Workflow")
    parser.add_argument("--pp-num", type=int, help="Pay period number")
    parser.add_argument("--pp-year", type=int, help="Pay period year")
    parser.add_argument("--agencies", type=str, help="Comma-separated agency codes")
    parser.add_argument("--ytd-file", type=str, help="YTD file path")
    parser.add_argument("--mer-file", type=str, help="MER file path")
    parser.add_argument("--env", type=str, default="dev", help="Environment")
    
    args = parser.parse_args()
    
    agencies = args.agencies.split(",") if args.agencies else None
    
    success = run_cpm_workflow(
        pp_num=args.pp_num,
        pp_year=args.pp_year,
        agencies=agencies,
        ytd_file_path=args.ytd_file,
        mer_file_path=args.mer_file,
        env=args.env
    )
    
    exit(0 if success else 1)
