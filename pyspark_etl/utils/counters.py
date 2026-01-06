"""
Counter tracking utilities for ETL jobs.

This module provides functionality for tracking record counts and other
metrics during ETL processing, equivalent to the Informatica counter
transformations.
"""

from datetime import datetime
from typing import Optional, Dict, List, Any
from dataclasses import dataclass, field
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType,
    LongType, TimestampType
)

from pyspark_etl.config.settings import Settings, get_settings


@dataclass
class CounterRecord:
    """Data class for counter records."""
    
    process_name: str
    counter_description: str
    counter_value: int
    run_date: datetime = field(default_factory=datetime.now)
    pp_end_year: Optional[int] = None
    pp_num: Optional[int] = None
    cycle_id: Optional[int] = None
    
    def to_dict(self) -> Dict[str, Any]:
        """Convert to dictionary."""
        return {
            "RUN_DATE": self.run_date,
            "PROCESS_NAME": self.process_name,
            "COUNTER_DESCRIPTION": self.counter_description,
            "COUNTER_VALUE": self.counter_value,
            "PP_END_YEAR": self.pp_end_year,
            "PP_NUM": self.pp_num,
            "CYCLE_ID": self.cycle_id
        }


class CounterTracker:
    """Tracker for ETL counters and metrics."""
    
    COUNTER_TABLE = "COUNTER_TBL"
    
    COUNTER_SCHEMA = StructType([
        StructField("RUN_DATE", TimestampType(), True),
        StructField("PROCESS_NAME", StringType(), True),
        StructField("COUNTER_DESCRIPTION", StringType(), True),
        StructField("COUNTER_VALUE", LongType(), True),
        StructField("PP_END_YEAR", IntegerType(), True),
        StructField("PP_NUM", IntegerType(), True),
        StructField("CYCLE_ID", IntegerType(), True)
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
        Initialize CounterTracker.
        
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
        self.counters: Dict[str, int] = {}
        self.run_date = datetime.now()
    
    def increment(self, counter_name: str, value: int = 1) -> int:
        """
        Increment a counter.
        
        Args:
            counter_name: Name of the counter
            value: Value to add (default 1)
            
        Returns:
            New counter value
        """
        if counter_name not in self.counters:
            self.counters[counter_name] = 0
        self.counters[counter_name] += value
        return self.counters[counter_name]
    
    def set_counter(self, counter_name: str, value: int) -> None:
        """
        Set a counter to a specific value.
        
        Args:
            counter_name: Name of the counter
            value: Value to set
        """
        self.counters[counter_name] = value
    
    def get_counter(self, counter_name: str) -> int:
        """
        Get a counter value.
        
        Args:
            counter_name: Name of the counter
            
        Returns:
            Counter value (0 if not set)
        """
        return self.counters.get(counter_name, 0)
    
    def count_records(self, df: DataFrame, counter_name: str) -> int:
        """
        Count records in a DataFrame and store as a counter.
        
        Args:
            df: DataFrame to count
            counter_name: Name for the counter
            
        Returns:
            Record count
        """
        count = df.count()
        self.set_counter(counter_name, count)
        return count
    
    def count_by_condition(
        self,
        df: DataFrame,
        condition: Any,
        counter_name: str
    ) -> int:
        """
        Count records matching a condition.
        
        Args:
            df: DataFrame to count
            condition: Filter condition
            counter_name: Name for the counter
            
        Returns:
            Record count
        """
        if isinstance(condition, str):
            count = df.filter(F.expr(condition)).count()
        else:
            count = df.filter(condition).count()
        
        self.set_counter(counter_name, count)
        return count
    
    def get_all_counters(self) -> Dict[str, int]:
        """
        Get all counters.
        
        Returns:
            Dictionary of counter names to values
        """
        return self.counters.copy()
    
    def get_counters_df(self) -> DataFrame:
        """
        Get counters as a DataFrame.
        
        Returns:
            DataFrame containing counter records
        """
        if not self.counters:
            return self.spark.createDataFrame([], self.COUNTER_SCHEMA)
        
        counter_records = [
            CounterRecord(
                process_name=self.process_name,
                counter_description=name,
                counter_value=value,
                run_date=self.run_date,
                pp_end_year=self.pp_year,
                pp_num=self.pp_num,
                cycle_id=self.cycle_id
            ).to_dict()
            for name, value in self.counters.items()
        ]
        
        return self.spark.createDataFrame(counter_records, self.COUNTER_SCHEMA)
    
    def write_counters_to_table(self) -> int:
        """
        Write counters to the counter table.
        
        Returns:
            Number of counters written
        """
        if not self.counters:
            return 0
        
        from pyspark_etl.utils.spark_utils import write_jdbc
        
        counters_df = self.get_counters_df()
        write_jdbc(
            counters_df,
            self.COUNTER_TABLE,
            self.settings,
            mode="append"
        )
        
        return len(self.counters)
    
    def write_counters_to_file(self, file_path: str) -> None:
        """
        Write counters to a flat file.
        
        Args:
            file_path: Output file path
        """
        from pyspark_etl.utils.spark_utils import write_csv
        
        counters_df = self.get_counters_df().select(
            "COUNTER_DESCRIPTION",
            "COUNTER_VALUE"
        )
        
        write_csv(
            counters_df,
            file_path,
            header=False,
            delimiter="|",
            single_file=True
        )
    
    def clear_counters(self) -> None:
        """Clear all counters."""
        self.counters.clear()
    
    def get_summary(self) -> str:
        """
        Get a summary string of all counters.
        
        Returns:
            Formatted summary string
        """
        lines = [
            f"Counter Summary for {self.process_name}",
            f"Run Date: {self.run_date}",
            f"Pay Period: {self.pp_year}-{self.pp_num}" if self.pp_num else "",
            "-" * 50
        ]
        
        for name, value in sorted(self.counters.items()):
            lines.append(f"  {name}: {value:,}")
        
        return "\n".join(lines)
    
    def normalize_counters(self) -> DataFrame:
        """
        Create a normalized DataFrame of counters (one row per counter).
        
        This is equivalent to the Informatica Normalizer transformation
        used for counter output.
        
        Returns:
            DataFrame with normalized counter records
        """
        return self.get_counters_df()
    
    def add_counter_from_aggregation(
        self,
        df: DataFrame,
        agg_column: str,
        agg_func: str,
        counter_name: str
    ) -> int:
        """
        Add a counter from a DataFrame aggregation.
        
        Args:
            df: Input DataFrame
            agg_column: Column to aggregate
            agg_func: Aggregation function ('sum', 'count', 'avg', etc.)
            counter_name: Name for the counter
            
        Returns:
            Aggregated value
        """
        agg_funcs = {
            'sum': F.sum,
            'count': F.count,
            'avg': F.avg,
            'min': F.min,
            'max': F.max
        }
        
        if agg_func.lower() not in agg_funcs:
            raise ValueError(f"Unknown aggregation function: {agg_func}")
        
        result = df.agg(
            agg_funcs[agg_func.lower()](agg_column).alias("_agg_value")
        ).first()
        
        value = int(result["_agg_value"]) if result["_agg_value"] else 0
        self.set_counter(counter_name, value)
        
        return value


class MultiProcessCounterTracker:
    """Tracker for counters across multiple processes."""
    
    def __init__(
        self,
        spark: SparkSession,
        settings: Optional[Settings] = None
    ):
        """
        Initialize MultiProcessCounterTracker.
        
        Args:
            spark: SparkSession instance
            settings: Optional Settings object
        """
        self.spark = spark
        self.settings = settings or get_settings()
        self.trackers: Dict[str, CounterTracker] = {}
    
    def get_tracker(
        self,
        process_name: str,
        pp_num: Optional[int] = None,
        pp_year: Optional[int] = None,
        cycle_id: Optional[int] = None
    ) -> CounterTracker:
        """
        Get or create a counter tracker for a process.
        
        Args:
            process_name: Name of the process
            pp_num: Optional pay period number
            pp_year: Optional pay period year
            cycle_id: Optional cycle ID
            
        Returns:
            CounterTracker instance
        """
        if process_name not in self.trackers:
            self.trackers[process_name] = CounterTracker(
                self.spark,
                process_name,
                self.settings,
                pp_num,
                pp_year,
                cycle_id
            )
        return self.trackers[process_name]
    
    def get_all_counters_df(self) -> DataFrame:
        """
        Get all counters from all processes as a single DataFrame.
        
        Returns:
            Combined DataFrame of all counters
        """
        dfs = [tracker.get_counters_df() for tracker in self.trackers.values()]
        
        if not dfs:
            return self.spark.createDataFrame([], CounterTracker.COUNTER_SCHEMA)
        
        result = dfs[0]
        for df in dfs[1:]:
            result = result.union(df)
        
        return result
    
    def write_all_counters(self) -> int:
        """
        Write all counters from all processes to the counter table.
        
        Returns:
            Total number of counters written
        """
        total = 0
        for tracker in self.trackers.values():
            total += tracker.write_counters_to_table()
        return total
