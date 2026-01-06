"""
Pseudossn Workflow - Main orchestration job for SSN anonymization.

This module implements the Pseudossn workflow that handles SSN
pseudonymization for payroll data processing.

Equivalent to Informatica workflow: wf_Pseudossn
"""

from typing import Optional, List
from datetime import datetime

from pyspark_etl.config.settings import Settings, get_settings
from pyspark_etl.jobs.base_job import BaseETLJob
from pyspark_etl.jobs.pseudossn.load_pseudossn import LoadPseudossnJob
from pyspark_etl.jobs.pseudossn.verify_header import VerifyHeaderJob
from pyspark_etl.jobs.pseudossn.update_timekeeper import UpdateTimekeeperJob


class PseudossnWorkflow(BaseETLJob):
    """
    Pseudossn Workflow - Main orchestration job.
    
    This workflow processes PseudoSSN files and maintains the mapping
    between real SSNs and pseudo SSNs used for data anonymization.
    
    The workflow:
    1. Verifies the header date matches current pay period
    2. Loads PseudoSSN data from SDA file
    3. Updates the PSEUDOSSN_TBL with new mappings
    4. Updates timekeeper numbers
    5. Archives previous data
    6. Generates counters and sends notification
    """
    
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
        Initialize the Pseudossn Workflow.
        
        Args:
            settings: Optional Settings object
            pp_num: Optional pay period number
            pp_year: Optional pay period year
            cycle_id: Optional cycle ID
            input_file_path: Optional path to input file
            source_type: Source type ('SDA' or 'DFAS')
        """
        super().__init__(
            job_name="wf_Pseudossn",
            settings=settings,
            pp_num=pp_num,
            pp_year=pp_year,
            cycle_id=cycle_id
        )
        self.input_file_path = input_file_path
        self.source_type = source_type
        self.jobs_executed: List[str] = []
        self.jobs_failed: List[str] = []
    
    def execute(self) -> bool:
        """
        Execute the Pseudossn workflow.
        
        Returns:
            True if workflow completed successfully, False otherwise
        """
        self.error_handler.log_info("Starting Pseudossn Workflow")
        
        # Validate parameters
        if not self.validate_parameters():
            return False
        
        try:
            # Step 1: Verify header date
            self.error_handler.log_info("Step 1: Verifying header date")
            verify_job = VerifyHeaderJob(
                settings=self.settings,
                pp_num=self.pp_num,
                pp_year=self.pp_year,
                input_file_path=self.input_file_path
            )
            if not self._run_job(verify_job, "m_Pseudossn_Verify_Header_Date"):
                return False
            
            # Step 2: Load PseudoSSN data
            self.error_handler.log_info("Step 2: Loading PseudoSSN data")
            load_job = LoadPseudossnJob(
                settings=self.settings,
                pp_num=self.pp_num,
                pp_year=self.pp_year,
                input_file_path=self.input_file_path,
                source_type=self.source_type
            )
            if not self._run_job(load_job, "m_Pseudossn_Load_Pseudossn_Tbl"):
                return False
            
            # Step 3: Update timekeeper numbers
            self.error_handler.log_info("Step 3: Updating timekeeper numbers")
            tk_job = UpdateTimekeeperJob(
                settings=self.settings,
                pp_num=self.pp_num,
                pp_year=self.pp_year
            )
            if not self._run_job(tk_job, "m_Pseudossn_Update_Timekeeper_Number"):
                return False
            
            # Aggregate counters
            self._aggregate_counters([verify_job, load_job, tk_job])
            
            self.error_handler.log_info("Pseudossn Workflow completed successfully")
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


def run_pseudossn_workflow(
    pp_num: Optional[int] = None,
    pp_year: Optional[int] = None,
    input_file_path: Optional[str] = None,
    source_type: str = "SDA",
    env: str = "dev"
) -> bool:
    """
    Convenience function to run the Pseudossn workflow.
    
    Args:
        pp_num: Optional pay period number
        pp_year: Optional pay period year
        input_file_path: Optional path to input file
        source_type: Source type ('SDA' or 'DFAS')
        env: Environment name
        
    Returns:
        True if workflow completed successfully, False otherwise
    """
    settings = get_settings(env)
    workflow = PseudossnWorkflow(
        settings=settings,
        pp_num=pp_num,
        pp_year=pp_year,
        input_file_path=input_file_path,
        source_type=source_type
    )
    return workflow.run()


if __name__ == "__main__":
    import argparse
    
    parser = argparse.ArgumentParser(description="Run Pseudossn Workflow")
    parser.add_argument("--pp-num", type=int, help="Pay period number")
    parser.add_argument("--pp-year", type=int, help="Pay period year")
    parser.add_argument("--input-file", type=str, help="Input file path")
    parser.add_argument("--source-type", type=str, default="SDA", help="Source type")
    parser.add_argument("--env", type=str, default="dev", help="Environment")
    
    args = parser.parse_args()
    
    success = run_pseudossn_workflow(
        pp_num=args.pp_num,
        pp_year=args.pp_year,
        input_file_path=args.input_file,
        source_type=args.source_type,
        env=args.env
    )
    
    exit(0 if success else 1)
