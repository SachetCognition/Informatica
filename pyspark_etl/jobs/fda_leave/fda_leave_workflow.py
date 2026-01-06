"""
FDA Leave Workflow - Main orchestration job.

This module implements the main FDA Leave workflow that orchestrates
all the individual mapping jobs in the correct sequence.

Equivalent to Informatica workflow: wf_FDA_Leave
"""

from typing import Optional, List
from datetime import datetime
from pyspark.sql import SparkSession

from pyspark_etl.config.settings import Settings, get_settings
from pyspark_etl.jobs.base_job import BaseETLJob
from pyspark_etl.jobs.fda_leave.verify_file import FDAVerifyFileJob
from pyspark_etl.jobs.fda_leave.set_pay_calendar import FDASetPayCalendarJob
from pyspark_etl.jobs.fda_leave.load_tatran import FDALoadTatranJob
from pyspark_etl.jobs.fda_leave.create_output import FDACreateOutputJob
from pyspark_etl.jobs.fda_leave.counters import FDACountersJob


class FDALeaveWorkflow(BaseETLJob):
    """
    FDA Leave Workflow - Main orchestration job.
    
    This workflow reads the FDA Leave input file from ITAS, and appends
    leave records for each FDA employee. The output file resides on a
    server for the FDA to read/process. An email is generated upon completion.
    
    This workflow may be optionally run with pay period parameters.
    If the pay period parameters are not set, the current pay period will be used.
    """
    
    def __init__(
        self,
        settings: Optional[Settings] = None,
        pp_num: Optional[int] = None,
        pp_year: Optional[int] = None,
        cycle_id: Optional[int] = None,
        input_file_path: Optional[str] = None
    ):
        """
        Initialize the FDA Leave Workflow.
        
        Args:
            settings: Optional Settings object
            pp_num: Optional pay period number
            pp_year: Optional pay period year
            cycle_id: Optional cycle ID
            input_file_path: Optional path to input file
        """
        super().__init__(
            job_name="wf_FDA_Leave",
            settings=settings,
            pp_num=pp_num,
            pp_year=pp_year,
            cycle_id=cycle_id
        )
        self.input_file_path = input_file_path
        self.jobs_executed: List[str] = []
        self.jobs_failed: List[str] = []
    
    def execute(self) -> bool:
        """
        Execute the FDA Leave workflow.
        
        The workflow executes the following jobs in sequence:
        1. m_0010_PM_FDA_Verify_File - Verify input file
        2. m_0020_PM_FDA_Set_CPM_Calendar - Set CPM calendar
        3. m_0025_PM_FDA_Set_Pay_Calendar - Set pay calendar
        4. m_0050_PM_FDA_Update_CPM_CYCLE_TBL_FDA - Update cycle table
        5. m_0100_PM_FDA_Load_TATRAN_To_DB - Load TATRAN to database
        6. m_0150_PM_FDA_Error_Counter - Count errors
        7. m_0200_PM_FDA_Create_Insert_200_Rows - Create insert rows
        8. m_0300_PM_FDA_Create_Output_File - Create output file
        9. m_0500_PM_FDA_IO_Counter - I/O counters
        10. m_1100_PM_FDA_Send_Email - Send completion email
        
        Returns:
            True if workflow completed successfully, False otherwise
        """
        self.error_handler.log_info("Starting FDA Leave Workflow")
        
        # Validate parameters
        if not self.validate_parameters():
            return False
        
        try:
            # Step 1: Verify input file
            self.error_handler.log_info("Step 1: Verifying input file")
            verify_job = FDAVerifyFileJob(
                settings=self.settings,
                pp_num=self.pp_num,
                pp_year=self.pp_year,
                input_file_path=self.input_file_path
            )
            if not self._run_job(verify_job, "m_0010_PM_FDA_Verify_File"):
                return False
            
            # Step 2: Set pay calendar
            self.error_handler.log_info("Step 2: Setting pay calendar")
            calendar_job = FDASetPayCalendarJob(
                settings=self.settings,
                pp_num=self.pp_num,
                pp_year=self.pp_year
            )
            if not self._run_job(calendar_job, "m_0025_PM_FDA_Set_Pay_Calendar"):
                return False
            
            # Step 3: Load TATRAN to database
            self.error_handler.log_info("Step 3: Loading TATRAN to database")
            load_job = FDALoadTatranJob(
                settings=self.settings,
                pp_num=self.pp_num,
                pp_year=self.pp_year,
                input_file_path=self.input_file_path
            )
            if not self._run_job(load_job, "m_0100_PM_FDA_Load_TATRAN_To_DB"):
                return False
            
            # Step 4: Create output file
            self.error_handler.log_info("Step 4: Creating output file")
            output_job = FDACreateOutputJob(
                settings=self.settings,
                pp_num=self.pp_num,
                pp_year=self.pp_year
            )
            if not self._run_job(output_job, "m_0300_PM_FDA_Create_Output_File"):
                return False
            
            # Step 5: Generate counters
            self.error_handler.log_info("Step 5: Generating counters")
            counter_job = FDACountersJob(
                settings=self.settings,
                pp_num=self.pp_num,
                pp_year=self.pp_year
            )
            if not self._run_job(counter_job, "m_0500_PM_FDA_IO_Counter"):
                return False
            
            # Aggregate counters from all jobs
            self._aggregate_counters([
                verify_job, calendar_job, load_job, output_job, counter_job
            ])
            
            self.error_handler.log_info("FDA Leave Workflow completed successfully")
            return True
            
        except Exception as e:
            self.error_handler.log_error(
                f"Workflow failed: {str(e)}",
                error_code="WORKFLOW_FAILED"
            )
            return False
    
    def _run_job(self, job: BaseETLJob, job_name: str) -> bool:
        """
        Run a single job and track its status.
        
        Args:
            job: The job to run
            job_name: Name of the job for tracking
            
        Returns:
            True if job succeeded, False otherwise
        """
        try:
            # Share Spark session and utilities
            job.spark = self.spark
            job.error_handler = self.error_handler
            job.pay_period_utils = self.pay_period_utils
            
            # Create a new counter tracker for the job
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
        """
        Aggregate counters from all executed jobs.
        
        Args:
            jobs: List of jobs to aggregate counters from
        """
        for job in jobs:
            if job.counter_tracker:
                for name, value in job.counter_tracker.get_all_counters().items():
                    self.counter_tracker.increment(name, value)
        
        # Add workflow-level counters
        self.counter_tracker.set_counter("JOBS_EXECUTED", len(self.jobs_executed))
        self.counter_tracker.set_counter("JOBS_FAILED", len(self.jobs_failed))


def run_fda_leave_workflow(
    pp_num: Optional[int] = None,
    pp_year: Optional[int] = None,
    input_file_path: Optional[str] = None,
    env: str = "dev"
) -> bool:
    """
    Convenience function to run the FDA Leave workflow.
    
    Args:
        pp_num: Optional pay period number
        pp_year: Optional pay period year
        input_file_path: Optional path to input file
        env: Environment name
        
    Returns:
        True if workflow completed successfully, False otherwise
    """
    settings = get_settings(env)
    workflow = FDALeaveWorkflow(
        settings=settings,
        pp_num=pp_num,
        pp_year=pp_year,
        input_file_path=input_file_path
    )
    return workflow.run()


if __name__ == "__main__":
    import argparse
    
    parser = argparse.ArgumentParser(description="Run FDA Leave Workflow")
    parser.add_argument("--pp-num", type=int, help="Pay period number")
    parser.add_argument("--pp-year", type=int, help="Pay period year")
    parser.add_argument("--input-file", type=str, help="Input file path")
    parser.add_argument("--env", type=str, default="dev", help="Environment")
    
    args = parser.parse_args()
    
    success = run_fda_leave_workflow(
        pp_num=args.pp_num,
        pp_year=args.pp_year,
        input_file_path=args.input_file,
        env=args.env
    )
    
    exit(0 if success else 1)
