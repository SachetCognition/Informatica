"""
Spark utility functions for session management and data I/O.

This module provides common Spark operations including session creation,
JDBC reads/writes, and file operations.
"""

from typing import Optional, Dict, Any, List
from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.types import StructType

from pyspark_etl.config.settings import Settings, get_settings


_spark_session: Optional[SparkSession] = None


def get_spark_session(settings: Optional[Settings] = None) -> SparkSession:
    """
    Get or create a Spark session.
    
    Args:
        settings: Optional Settings object. If not provided, uses default settings.
        
    Returns:
        SparkSession instance
    """
    global _spark_session
    
    if _spark_session is None or _spark_session.sparkContext._jsc.sc().isStopped():
        if settings is None:
            settings = get_settings()
        
        spark_conf = settings.spark.get_spark_conf()
        
        builder = SparkSession.builder
        for key, value in spark_conf.items():
            builder = builder.config(key, value)
        
        _spark_session = builder.getOrCreate()
        
        # Set log level
        _spark_session.sparkContext.setLogLevel("WARN")
    
    return _spark_session


def read_jdbc(
    table_or_query: str,
    settings: Optional[Settings] = None,
    use_source_db: bool = True,
    partition_column: Optional[str] = None,
    num_partitions: int = 10,
    lower_bound: Optional[int] = None,
    upper_bound: Optional[int] = None
) -> DataFrame:
    """
    Read data from a JDBC source (Oracle database).
    
    Args:
        table_or_query: Table name or SQL query (wrapped in parentheses with alias)
        settings: Optional Settings object
        use_source_db: If True, use source database; otherwise use target database
        partition_column: Column to use for partitioning reads
        num_partitions: Number of partitions for parallel reads
        lower_bound: Lower bound for partition column
        upper_bound: Upper bound for partition column
        
    Returns:
        DataFrame containing the data
    """
    if settings is None:
        settings = get_settings()
    
    spark = get_spark_session(settings)
    db_config = settings.source_db if use_source_db else settings.target_db
    
    reader = spark.read.format("jdbc") \
        .option("url", db_config.jdbc_url) \
        .option("user", db_config.username) \
        .option("password", db_config.password) \
        .option("driver", db_config.driver)
    
    # Determine if it's a query or table name
    if table_or_query.strip().upper().startswith("SELECT") or \
       table_or_query.strip().startswith("("):
        reader = reader.option("dbtable", table_or_query)
    else:
        reader = reader.option("dbtable", table_or_query)
    
    # Add partitioning options for large tables
    if partition_column and lower_bound is not None and upper_bound is not None:
        reader = reader \
            .option("partitionColumn", partition_column) \
            .option("lowerBound", str(lower_bound)) \
            .option("upperBound", str(upper_bound)) \
            .option("numPartitions", str(num_partitions))
    
    return reader.load()


def write_jdbc(
    df: DataFrame,
    table_name: str,
    settings: Optional[Settings] = None,
    mode: str = "append",
    batch_size: int = 10000,
    truncate: bool = False
) -> None:
    """
    Write DataFrame to a JDBC target (Oracle database).
    
    Args:
        df: DataFrame to write
        table_name: Target table name
        settings: Optional Settings object
        mode: Write mode ('append', 'overwrite', 'ignore', 'error')
        batch_size: Number of rows per batch
        truncate: If True and mode is 'overwrite', truncate table instead of drop/create
    """
    if settings is None:
        settings = get_settings()
    
    db_config = settings.target_db
    
    writer = df.write.format("jdbc") \
        .option("url", db_config.jdbc_url) \
        .option("user", db_config.username) \
        .option("password", db_config.password) \
        .option("driver", db_config.driver) \
        .option("dbtable", table_name) \
        .option("batchsize", str(batch_size))
    
    if truncate and mode == "overwrite":
        writer = writer.option("truncate", "true")
    
    writer.mode(mode).save()


def read_csv(
    file_path: str,
    schema: Optional[StructType] = None,
    header: bool = True,
    delimiter: str = ",",
    settings: Optional[Settings] = None,
    **options: Any
) -> DataFrame:
    """
    Read data from a CSV file.
    
    Args:
        file_path: Path to the CSV file
        schema: Optional schema for the data
        header: Whether the file has a header row
        delimiter: Field delimiter
        settings: Optional Settings object
        **options: Additional Spark CSV reader options
        
    Returns:
        DataFrame containing the data
    """
    if settings is None:
        settings = get_settings()
    
    spark = get_spark_session(settings)
    
    reader = spark.read.format("csv") \
        .option("header", str(header).lower()) \
        .option("delimiter", delimiter)
    
    if schema:
        reader = reader.schema(schema)
    else:
        reader = reader.option("inferSchema", "true")
    
    for key, value in options.items():
        reader = reader.option(key, value)
    
    return reader.load(file_path)


def read_fixed_width(
    file_path: str,
    schema: StructType,
    field_positions: List[tuple],
    settings: Optional[Settings] = None
) -> DataFrame:
    """
    Read data from a fixed-width file.
    
    Args:
        file_path: Path to the fixed-width file
        schema: Schema for the data
        field_positions: List of (start, length) tuples for each field
        settings: Optional Settings object
        
    Returns:
        DataFrame containing the data
    """
    if settings is None:
        settings = get_settings()
    
    spark = get_spark_session(settings)
    
    # Read as text file first
    raw_df = spark.read.text(file_path)
    
    # Parse fixed-width fields
    from pyspark.sql.functions import col, substring, trim
    
    result_df = raw_df
    for i, (field, (start, length)) in enumerate(zip(schema.fields, field_positions)):
        result_df = result_df.withColumn(
            field.name,
            trim(substring(col("value"), start, length)).cast(field.dataType)
        )
    
    # Drop the original value column
    result_df = result_df.drop("value")
    
    return result_df


def write_csv(
    df: DataFrame,
    file_path: str,
    header: bool = True,
    delimiter: str = ",",
    mode: str = "overwrite",
    single_file: bool = False,
    **options: Any
) -> None:
    """
    Write DataFrame to a CSV file.
    
    Args:
        df: DataFrame to write
        file_path: Output file path
        header: Whether to include header row
        delimiter: Field delimiter
        mode: Write mode
        single_file: If True, coalesce to single file
        **options: Additional Spark CSV writer options
    """
    writer = df
    
    if single_file:
        writer = df.coalesce(1)
    
    csv_writer = writer.write.format("csv") \
        .option("header", str(header).lower()) \
        .option("delimiter", delimiter)
    
    for key, value in options.items():
        csv_writer = csv_writer.option(key, value)
    
    csv_writer.mode(mode).save(file_path)


def write_fixed_width(
    df: DataFrame,
    file_path: str,
    field_widths: Dict[str, int],
    mode: str = "overwrite",
    single_file: bool = True
) -> None:
    """
    Write DataFrame to a fixed-width file.
    
    Args:
        df: DataFrame to write
        file_path: Output file path
        field_widths: Dictionary mapping column names to their widths
        mode: Write mode
        single_file: If True, coalesce to single file
    """
    from pyspark.sql.functions import col, lpad, rpad, concat, coalesce, lit
    
    # Build fixed-width string for each row
    columns = []
    for col_name in df.columns:
        width = field_widths.get(col_name, 10)
        # Pad string columns to the right, numeric to the left
        columns.append(
            rpad(coalesce(col(col_name).cast("string"), lit("")), width, " ")
        )
    
    result_df = df.select(concat(*columns).alias("line"))
    
    if single_file:
        result_df = result_df.coalesce(1)
    
    result_df.write.mode(mode).text(file_path)


def write_delta(
    df: DataFrame,
    table_path: str,
    mode: str = "overwrite",
    partition_by: Optional[List[str]] = None,
    merge_schema: bool = True
) -> None:
    """
    Write DataFrame to Delta Lake format.
    
    Args:
        df: DataFrame to write
        table_path: Path for the Delta table
        mode: Write mode
        partition_by: Columns to partition by
        merge_schema: Whether to merge schema changes
    """
    writer = df.write.format("delta")
    
    if partition_by:
        writer = writer.partitionBy(*partition_by)
    
    if merge_schema:
        writer = writer.option("mergeSchema", "true")
    
    writer.mode(mode).save(table_path)


def read_delta(
    table_path: str,
    settings: Optional[Settings] = None
) -> DataFrame:
    """
    Read data from Delta Lake format.
    
    Args:
        table_path: Path to the Delta table
        settings: Optional Settings object
        
    Returns:
        DataFrame containing the data
    """
    if settings is None:
        settings = get_settings()
    
    spark = get_spark_session(settings)
    return spark.read.format("delta").load(table_path)
