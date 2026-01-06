"""
Pay Period utilities for ETL jobs.

This module provides functions for working with pay periods, which are
used throughout the HHS payroll processing workflows.
"""

from typing import Optional, Tuple
from datetime import date, datetime
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, IntegerType, DateType, StringType

from pyspark_etl.config.settings import Settings, get_settings


class PayPeriodUtils:
    """Utility class for pay period operations."""
    
    PAY_PERIOD_TABLE = "PAY_PERIOD"
    
    def __init__(self, spark: SparkSession, settings: Optional[Settings] = None):
        """
        Initialize PayPeriodUtils.
        
        Args:
            spark: SparkSession instance
            settings: Optional Settings object
        """
        self.spark = spark
        self.settings = settings or get_settings()
        self._pay_period_df: Optional[DataFrame] = None
    
    def get_pay_period_table(self, force_reload: bool = False) -> DataFrame:
        """
        Get the pay period reference table.
        
        Args:
            force_reload: If True, reload from database even if cached
            
        Returns:
            DataFrame containing pay period data
        """
        if self._pay_period_df is None or force_reload:
            from pyspark_etl.utils.spark_utils import read_jdbc
            self._pay_period_df = read_jdbc(
                self.PAY_PERIOD_TABLE,
                self.settings,
                use_source_db=True
            ).cache()
        return self._pay_period_df
    
    def get_current_pay_period(self) -> Tuple[int, int, date]:
        """
        Get the current pay period from the PAY_PERIOD table.
        
        Returns:
            Tuple of (pp_num, pp_end_year, pp_end_date)
        """
        pay_period_df = self.get_pay_period_table()
        
        # Find the record marked as current (CURR_PP_FLAG = 'Y')
        current_pp = pay_period_df.filter(
            F.upper(F.col("CURR_PP_FLAG")) == "Y"
        ).select(
            "PP_NUM", "LV_YEAR", "PAY_DTE"
        ).first()
        
        if current_pp is None:
            raise ValueError("No current pay period found in PAY_PERIOD table")
        
        return (
            current_pp["PP_NUM"],
            current_pp["LV_YEAR"],
            current_pp["PAY_DTE"]
        )
    
    def get_pay_period_by_date(self, target_date: date) -> Optional[Tuple[int, int, date]]:
        """
        Get pay period information for a specific date.
        
        Args:
            target_date: Date to look up
            
        Returns:
            Tuple of (pp_num, pp_end_year, pp_end_date) or None if not found
        """
        pay_period_df = self.get_pay_period_table()
        
        # Find the pay period containing the target date
        result = pay_period_df.filter(
            F.col("PAY_DTE") >= target_date
        ).orderBy(
            F.col("PAY_DTE").asc()
        ).select(
            "PP_NUM", "LV_YEAR", "PAY_DTE"
        ).first()
        
        if result is None:
            return None
        
        return (
            result["PP_NUM"],
            result["LV_YEAR"],
            result["PAY_DTE"]
        )
    
    def get_pay_period_by_num(
        self,
        pp_num: int,
        pp_year: int
    ) -> Optional[Tuple[int, int, date]]:
        """
        Get pay period information by pay period number and year.
        
        Args:
            pp_num: Pay period number
            pp_year: Pay period year
            
        Returns:
            Tuple of (pp_num, pp_end_year, pp_end_date) or None if not found
        """
        pay_period_df = self.get_pay_period_table()
        
        result = pay_period_df.filter(
            (F.col("PP_NUM") == pp_num) & (F.col("LV_YEAR") == pp_year)
        ).select(
            "PP_NUM", "LV_YEAR", "PAY_DTE"
        ).first()
        
        if result is None:
            return None
        
        return (
            result["PP_NUM"],
            result["LV_YEAR"],
            result["PAY_DTE"]
        )
    
    def validate_pay_period(
        self,
        pp_num: Optional[int] = None,
        pp_year: Optional[int] = None
    ) -> Tuple[int, int, date]:
        """
        Validate and return pay period parameters.
        
        If parameters are not provided, returns the current pay period.
        
        Args:
            pp_num: Optional pay period number
            pp_year: Optional pay period year
            
        Returns:
            Tuple of (pp_num, pp_end_year, pp_end_date)
            
        Raises:
            ValueError: If provided parameters don't match a valid pay period
        """
        if pp_num is None or pp_year is None:
            return self.get_current_pay_period()
        
        result = self.get_pay_period_by_num(pp_num, pp_year)
        if result is None:
            raise ValueError(
                f"Invalid pay period: PP_NUM={pp_num}, PP_YEAR={pp_year}"
            )
        
        return result
    
    def build_pay_period_string(self, pp_num: int, pp_year: int) -> str:
        """
        Build a pay period string in the format used by various processes.
        
        Args:
            pp_num: Pay period number
            pp_year: Pay period year
            
        Returns:
            Formatted pay period string (e.g., "2024-01")
        """
        return f"{pp_year}-{pp_num:02d}"
    
    def parse_pay_period_string(self, pp_string: str) -> Tuple[int, int]:
        """
        Parse a pay period string into components.
        
        Args:
            pp_string: Pay period string (e.g., "2024-01")
            
        Returns:
            Tuple of (pp_num, pp_year)
        """
        parts = pp_string.split("-")
        if len(parts) != 2:
            raise ValueError(f"Invalid pay period string format: {pp_string}")
        
        return int(parts[1]), int(parts[0])
    
    def get_holidays_for_period(
        self,
        pp_num: int,
        pp_year: int
    ) -> Tuple[Optional[date], Optional[date]]:
        """
        Get holiday dates for a specific pay period.
        
        Args:
            pp_num: Pay period number
            pp_year: Pay period year
            
        Returns:
            Tuple of (holiday_1, holiday_2) dates
        """
        pay_period_df = self.get_pay_period_table()
        
        result = pay_period_df.filter(
            (F.col("PP_NUM") == pp_num) & (F.col("LV_YEAR") == pp_year)
        ).select(
            "HOLIDAY_1", "HOLIDAY_2"
        ).first()
        
        if result is None:
            return (None, None)
        
        return (result["HOLIDAY_1"], result["HOLIDAY_2"])
    
    def add_pay_period_columns(
        self,
        df: DataFrame,
        date_column: str,
        output_pp_num: str = "PP_NUM",
        output_pp_year: str = "PP_YEAR"
    ) -> DataFrame:
        """
        Add pay period columns to a DataFrame based on a date column.
        
        Args:
            df: Input DataFrame
            date_column: Name of the date column to use for lookup
            output_pp_num: Name for the output pay period number column
            output_pp_year: Name for the output pay period year column
            
        Returns:
            DataFrame with pay period columns added
        """
        pay_period_df = self.get_pay_period_table().select(
            F.col("PAY_DTE").alias("_pp_end_date"),
            F.col("PP_NUM").alias(output_pp_num),
            F.col("LV_YEAR").alias(output_pp_year)
        )
        
        # Join on date being within the pay period
        # This is a simplified version - actual logic may need adjustment
        result_df = df.join(
            F.broadcast(pay_period_df),
            df[date_column] <= pay_period_df["_pp_end_date"],
            "left"
        )
        
        # Keep only the earliest matching pay period
        window = Window.partitionBy(df.columns).orderBy("_pp_end_date")
        result_df = result_df.withColumn("_rn", F.row_number().over(window))
        result_df = result_df.filter(F.col("_rn") == 1).drop("_rn", "_pp_end_date")
        
        return result_df


# Import Window here to avoid circular imports
from pyspark.sql.window import Window


def get_pay_period_lookup_udf(spark: SparkSession, settings: Optional[Settings] = None):
    """
    Create a UDF for pay period lookup.
    
    Args:
        spark: SparkSession instance
        settings: Optional Settings object
        
    Returns:
        UDF that takes a date and returns (pp_num, pp_year) struct
    """
    pp_utils = PayPeriodUtils(spark, settings)
    pay_period_data = pp_utils.get_pay_period_table().select(
        "PP_NUM", "LV_YEAR", "PAY_DTE"
    ).collect()
    
    # Convert to list of tuples for broadcast
    pp_list = [(row["PAY_DTE"], row["PP_NUM"], row["LV_YEAR"]) for row in pay_period_data]
    pp_list.sort(key=lambda x: x[0])
    
    broadcast_pp = spark.sparkContext.broadcast(pp_list)
    
    @F.udf(StructType([
        StructField("pp_num", IntegerType()),
        StructField("pp_year", IntegerType())
    ]))
    def lookup_pay_period(target_date):
        if target_date is None:
            return None
        
        for pp_date, pp_num, pp_year in broadcast_pp.value:
            if target_date <= pp_date:
                return (pp_num, pp_year)
        
        return None
    
    return lookup_pay_period
