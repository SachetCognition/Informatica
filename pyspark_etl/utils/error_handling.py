"""
Error handling utilities for ETL jobs.

This module provides error handling, logging, and error table management
for the PySpark ETL jobs.
"""

import logging
from datetime import datetime
from typing import Optional, List, Dict, Any
from dataclasses import dataclass, field
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType, 
    TimestampType, LongType
)

from pyspark_etl.config.settings import Settings, get_settings


class ETLError(Exception):
    """Custom exception for ETL errors."""
    
    def __init__(
        self,
        message: str,
        error_code: Optional[str] = None,
        source_key: Optional[str] = None,
        process_name: Optional[str] = None
    ):
        """
        Initialize ETLError.
        
        Args:
            message: Error message
            error_code: Optional error code
            source_key: Optional source record key
            process_name: Optional process name
        """
        super().__init__(message)
        self.error_code = error_code
        self.source_key = source_key
        self.process_name = process_name
        self.timestamp = datetime.now()


@dataclass
class ErrorRecord:
    """Data class for error records."""
    
    process_name: str
    error_message: str
    source_key: Optional[str] = None
    error_date: datetime = field(default_factory=datetime.now)
    pp_end_year: Optional[int] = None
    pp_num: Optional[int] = None
    cycle_id: Optional[int] = None
    error_code: Optional[str] = None
    
    def to_dict(self) -> Dict[str, Any]:
        """Convert to dictionary."""
        return {
            "PROCESS_NAME": self.process_name,
            "ERROR_MESSAGE": self.error_message,
            "SOURCE_KEY": self.source_key,
            "ERROR_DATE": self.error_date,
            "PP_END_YEAR": self.pp_end_year,
            "PP_NUM": self.pp_num,
            "CYCLE_ID": self.cycle_id,
            "ERROR_CODE": self.error_code
        }


class ErrorHandler:
    """Handler for ETL errors and error table management."""
    
    ERROR_TABLE = "ERROR_TBL"
    
    ERROR_SCHEMA = StructType([
        StructField("PROCESS_NAME", StringType(), True),
        StructField("ERROR_MESSAGE", StringType(), True),
        StructField("SOURCE_KEY", StringType(), True),
        StructField("ERROR_DATE", TimestampType(), True),
        StructField("PP_END_YEAR", IntegerType(), True),
        StructField("PP_NUM", IntegerType(), True),
        StructField("CYCLE_ID", IntegerType(), True),
        StructField("ERROR_CODE", StringType(), True)
    ])
    
    def __init__(
        self,
        spark: SparkSession,
        process_name: str,
        settings: Optional[Settings] = None,
        pp_num: Optional[int] = None,
        pp_year: Optional[int] = None,
        cycle_id: Optional[int] = None
    ):
        """
        Initialize ErrorHandler.
        
        Args:
            spark: SparkSession instance
            process_name: Name of the ETL process
            settings: Optional Settings object
            pp_num: Optional pay period number
            pp_year: Optional pay period year
            cycle_id: Optional cycle ID
        """
        self.spark = spark
        self.process_name = process_name
        self.settings = settings or get_settings()
        self.pp_num = pp_num
        self.pp_year = pp_year
        self.cycle_id = cycle_id
        self.errors: List[ErrorRecord] = []
        self.logger = logging.getLogger(f"ETL.{process_name}")
        
        # Configure logging
        if not self.logger.handlers:
            handler = logging.StreamHandler()
            handler.setFormatter(
                logging.Formatter(
                    '%(asctime)s - %(name)s - %(levelname)s - %(message)s'
                )
            )
            self.logger.addHandler(handler)
            self.logger.setLevel(logging.INFO)
    
    def log_error(
        self,
        message: str,
        source_key: Optional[str] = None,
        error_code: Optional[str] = None,
        raise_exception: bool = False
    ) -> None:
        """
        Log an error and optionally raise an exception.
        
        Args:
            message: Error message
            source_key: Optional source record key
            error_code: Optional error code
            raise_exception: If True, raise ETLError after logging
        """
        error_record = ErrorRecord(
            process_name=self.process_name,
            error_message=message[:200],  # Truncate to fit column
            source_key=source_key[:50] if source_key else None,
            pp_end_year=self.pp_year,
            pp_num=self.pp_num,
            cycle_id=self.cycle_id,
            error_code=error_code[:50] if error_code else None
        )
        
        self.errors.append(error_record)
        self.logger.error(f"{error_code or 'ERROR'}: {message} (Key: {source_key})")
        
        if raise_exception:
            raise ETLError(
                message=message,
                error_code=error_code,
                source_key=source_key,
                process_name=self.process_name
            )
    
    def log_warning(self, message: str) -> None:
        """Log a warning message."""
        self.logger.warning(message)
    
    def log_info(self, message: str) -> None:
        """Log an info message."""
        self.logger.info(message)
    
    def get_error_count(self) -> int:
        """Get the number of errors logged."""
        return len(self.errors)
    
    def has_errors(self) -> bool:
        """Check if any errors have been logged."""
        return len(self.errors) > 0
    
    def get_errors_df(self) -> DataFrame:
        """
        Get errors as a DataFrame.
        
        Returns:
            DataFrame containing error records
        """
        if not self.errors:
            return self.spark.createDataFrame([], self.ERROR_SCHEMA)
        
        error_dicts = [e.to_dict() for e in self.errors]
        return self.spark.createDataFrame(error_dicts, self.ERROR_SCHEMA)
    
    def write_errors_to_table(self) -> int:
        """
        Write accumulated errors to the error table.
        
        Returns:
            Number of errors written
        """
        if not self.errors:
            return 0
        
        from pyspark_etl.utils.spark_utils import write_jdbc
        
        errors_df = self.get_errors_df()
        write_jdbc(
            errors_df,
            self.ERROR_TABLE,
            self.settings,
            mode="append"
        )
        
        error_count = len(self.errors)
        self.errors.clear()
        
        return error_count
    
    def clear_errors(self) -> None:
        """Clear accumulated errors without writing."""
        self.errors.clear()
    
    def add_error_columns(
        self,
        df: DataFrame,
        error_conditions: Dict[str, tuple]
    ) -> DataFrame:
        """
        Add error flag and message columns based on conditions.
        
        Args:
            df: Input DataFrame
            error_conditions: Dictionary mapping error codes to 
                            (condition, message) tuples
            
        Returns:
            DataFrame with ERROR_FLAG and ERROR_MESSAGE columns
        """
        # Build error flag expression
        error_flag_expr = F.lit(False)
        error_messages = []
        
        for error_code, (condition, message) in error_conditions.items():
            if isinstance(condition, str):
                condition = F.expr(condition)
            
            error_flag_expr = error_flag_expr | condition
            error_messages.append(
                F.when(condition, F.lit(f"{error_code}: {message}"))
            )
        
        # Combine error messages
        if error_messages:
            error_msg_expr = F.concat_ws(
                "; ",
                *[F.when(msg.isNotNull(), msg) for msg in error_messages]
            )
        else:
            error_msg_expr = F.lit(None)
        
        return df.withColumn(
            "ERROR_FLAG", error_flag_expr
        ).withColumn(
            "ERROR_MESSAGE", error_msg_expr
        )
    
    def filter_errors(
        self,
        df: DataFrame,
        error_flag_column: str = "ERROR_FLAG"
    ) -> tuple:
        """
        Split DataFrame into good and error records.
        
        Args:
            df: Input DataFrame with error flag column
            error_flag_column: Name of the error flag column
            
        Returns:
            Tuple of (good_records_df, error_records_df)
        """
        good_df = df.filter(~F.col(error_flag_column))
        error_df = df.filter(F.col(error_flag_column))
        
        return good_df, error_df
    
    def normalize_errors(
        self,
        df: DataFrame,
        error_message_column: str = "ERROR_MESSAGE",
        key_columns: Optional[List[str]] = None
    ) -> DataFrame:
        """
        Normalize error records (one row per error).
        
        This is equivalent to the Informatica Normalizer transformation
        used for error handling.
        
        Args:
            df: Input DataFrame with error messages
            error_message_column: Name of the error message column
            key_columns: Columns to keep as keys
            
        Returns:
            Normalized DataFrame with one row per error
        """
        if key_columns is None:
            key_columns = []
        
        # Split error messages and explode
        result_df = df.withColumn(
            "_error_array",
            F.split(F.col(error_message_column), "; ")
        ).select(
            *key_columns,
            F.explode("_error_array").alias("ERROR_MESSAGE")
        ).filter(
            F.col("ERROR_MESSAGE").isNotNull() & 
            (F.length(F.col("ERROR_MESSAGE")) > 0)
        )
        
        # Add metadata columns
        result_df = result_df.withColumn(
            "PROCESS_NAME", F.lit(self.process_name)
        ).withColumn(
            "ERROR_DATE", F.current_timestamp()
        ).withColumn(
            "PP_END_YEAR", F.lit(self.pp_year)
        ).withColumn(
            "PP_NUM", F.lit(self.pp_num)
        ).withColumn(
            "CYCLE_ID", F.lit(self.cycle_id)
        )
        
        # Extract error code from message
        result_df = result_df.withColumn(
            "ERROR_CODE",
            F.regexp_extract(F.col("ERROR_MESSAGE"), r"^([^:]+):", 1)
        )
        
        return result_df


def create_error_check_udf(error_conditions: Dict[str, str]):
    """
    Create a UDF for checking multiple error conditions.
    
    Args:
        error_conditions: Dictionary mapping error codes to SQL expressions
        
    Returns:
        UDF that returns error codes as a comma-separated string
    """
    @F.udf(StringType())
    def check_errors(*args):
        # This is a placeholder - actual implementation would need
        # to evaluate conditions against the row values
        return None
    
    return check_errors
