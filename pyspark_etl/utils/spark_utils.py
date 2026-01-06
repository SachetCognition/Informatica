"""
Spark session utilities for PySpark ETL jobs.

This module provides utilities for creating and configuring Spark sessions
with the appropriate settings for Oracle JDBC connectivity.
"""

from typing import Optional

from pyspark.sql import SparkSession

from pyspark_etl.config.settings import SparkConfig


def create_spark_session(
    config: Optional[SparkConfig] = None,
    app_name: Optional[str] = None,
) -> SparkSession:
    """
    Create a configured Spark session for ETL jobs.

    This function creates a SparkSession with the necessary configuration
    for Oracle JDBC connectivity and optimal ETL performance.

    Args:
        config: Spark configuration settings
        app_name: Application name (overrides config if provided)

    Returns:
        Configured SparkSession
    """
    if config is None:
        config = SparkConfig()

    name = app_name or config.app_name

    builder = (
        SparkSession.builder.appName(name)
        .master(config.master)
        .config("spark.executor.memory", config.executor_memory)
        .config("spark.driver.memory", config.driver_memory)
        .config("spark.jars", config.oracle_jdbc_jar)
        .config("spark.sql.shuffle.partitions", "200")
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.sql.adaptive.coalescePartitions.enabled", "true")
    )

    return builder.getOrCreate()


def stop_spark_session(spark: SparkSession) -> None:
    """
    Stop a Spark session gracefully.

    Args:
        spark: SparkSession to stop
    """
    if spark is not None:
        spark.stop()
