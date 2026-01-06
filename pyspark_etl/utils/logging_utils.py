"""
Logging utilities for PySpark ETL jobs.

This module provides a standardized logging framework that mirrors
the logging capabilities of Informatica PowerCenter sessions.
"""

import logging
import os
import sys
from datetime import datetime
from typing import Optional


def setup_logging(
    log_level: str = "INFO",
    log_dir: Optional[str] = None,
    job_name: str = "etl_job",
    log_format: Optional[str] = None,
) -> logging.Logger:
    """
    Set up logging configuration for ETL jobs.

    This function configures both console and file logging to provide
    comprehensive logging similar to Informatica session logs.

    Args:
        log_level: Logging level (DEBUG, INFO, WARNING, ERROR, CRITICAL)
        log_dir: Directory for log files. If None, only console logging is used.
        job_name: Name of the job for log file naming
        log_format: Custom log format string

    Returns:
        Configured logger instance
    """
    if log_format is None:
        log_format = "%(asctime)s - %(name)s - %(levelname)s - %(message)s"

    logger = logging.getLogger(job_name)
    logger.setLevel(getattr(logging, log_level.upper()))

    if logger.handlers:
        logger.handlers.clear()

    console_handler = logging.StreamHandler(sys.stdout)
    console_handler.setLevel(getattr(logging, log_level.upper()))
    console_handler.setFormatter(logging.Formatter(log_format))
    logger.addHandler(console_handler)

    if log_dir:
        os.makedirs(log_dir, exist_ok=True)
        timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
        log_file = os.path.join(log_dir, f"{job_name}_{timestamp}.log")

        file_handler = logging.FileHandler(log_file)
        file_handler.setLevel(getattr(logging, log_level.upper()))
        file_handler.setFormatter(logging.Formatter(log_format))
        logger.addHandler(file_handler)

        logger.info(f"Log file created: {log_file}")

    return logger


def get_logger(name: str) -> logging.Logger:
    """
    Get a logger instance with the specified name.

    Args:
        name: Logger name (typically module name)

    Returns:
        Logger instance
    """
    return logging.getLogger(name)


class ETLMetrics:
    """
    Track ETL job metrics similar to Informatica session statistics.

    This class provides methods to track record counts, timing,
    and other metrics that were available in Informatica sessions.
    """

    def __init__(self, job_name: str, logger: Optional[logging.Logger] = None):
        """
        Initialize ETL metrics tracker.

        Args:
            job_name: Name of the ETL job
            logger: Logger instance for metric logging
        """
        self.job_name = job_name
        self.logger = logger or get_logger(job_name)
        self.start_time: Optional[datetime] = None
        self.end_time: Optional[datetime] = None
        self.source_rows: int = 0
        self.target_rows: int = 0
        self.rejected_rows: int = 0
        self.error_rows: int = 0

    def start(self) -> None:
        """Mark the start of the ETL job."""
        self.start_time = datetime.now()
        self.logger.info(f"Job {self.job_name} started at {self.start_time}")

    def end(self) -> None:
        """Mark the end of the ETL job and log summary."""
        self.end_time = datetime.now()
        duration = self.end_time - self.start_time if self.start_time else None
        self.logger.info(f"Job {self.job_name} ended at {self.end_time}")
        if duration:
            self.logger.info(f"Total duration: {duration}")
        self.log_summary()

    def log_summary(self) -> None:
        """Log a summary of ETL metrics."""
        self.logger.info("=" * 60)
        self.logger.info(f"ETL Job Summary: {self.job_name}")
        self.logger.info("=" * 60)
        self.logger.info(f"Source rows read: {self.source_rows}")
        self.logger.info(f"Target rows written: {self.target_rows}")
        self.logger.info(f"Rejected rows: {self.rejected_rows}")
        self.logger.info(f"Error rows: {self.error_rows}")
        self.logger.info("=" * 60)

    def increment_source_rows(self, count: int = 1) -> None:
        """Increment source row count."""
        self.source_rows += count

    def increment_target_rows(self, count: int = 1) -> None:
        """Increment target row count."""
        self.target_rows += count

    def increment_rejected_rows(self, count: int = 1) -> None:
        """Increment rejected row count."""
        self.rejected_rows += count

    def increment_error_rows(self, count: int = 1) -> None:
        """Increment error row count."""
        self.error_rows += count

    def to_dict(self) -> dict:
        """Convert metrics to dictionary for storage."""
        return {
            "job_name": self.job_name,
            "start_time": self.start_time.isoformat() if self.start_time else None,
            "end_time": self.end_time.isoformat() if self.end_time else None,
            "source_rows": self.source_rows,
            "target_rows": self.target_rows,
            "rejected_rows": self.rejected_rows,
            "error_rows": self.error_rows,
        }
