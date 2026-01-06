"""
Oracle database connector utilities for PySpark ETL jobs.

This module provides a standardized interface for connecting to Oracle
databases using JDBC, replicating the connection handling that was
managed by Informatica PowerCenter.
"""

from typing import Optional

from pyspark.sql import DataFrame, SparkSession

from pyspark_etl.config.settings import OracleConfig


class OracleConnector:
    """
    Oracle database connector for PySpark.

    This class provides methods for reading from and writing to Oracle
    databases using JDBC connections, similar to how Informatica
    PowerCenter handled database connectivity.
    """

    def __init__(self, spark: SparkSession, config: OracleConfig):
        """
        Initialize Oracle connector.

        Args:
            spark: Active SparkSession
            config: Oracle configuration settings
        """
        self.spark = spark
        self.config = config

    def read_table(
        self,
        table_name: str,
        schema: Optional[str] = None,
        predicate: Optional[str] = None,
        columns: Optional[list] = None,
    ) -> DataFrame:
        """
        Read data from an Oracle table.

        This method replaces the Source Qualifier transformation in
        Informatica PowerCenter.

        Args:
            table_name: Name of the table to read
            schema: Schema name (defaults to config schema)
            predicate: WHERE clause filter (without WHERE keyword)
            columns: List of columns to select (None for all)

        Returns:
            DataFrame containing the table data
        """
        schema = schema or self.config.schema
        full_table_name = f"{schema}.{table_name}" if schema else table_name

        reader = self.spark.read.format("jdbc").options(
            url=self.config.jdbc_url,
            dbtable=full_table_name,
            user=self.config.username,
            password=self.config.password,
            driver="oracle.jdbc.driver.OracleDriver",
        )

        df = reader.load()

        if predicate:
            df = df.filter(predicate)

        if columns:
            df = df.select(*columns)

        return df

    def read_query(self, query: str) -> DataFrame:
        """
        Read data using a custom SQL query.

        This method allows for complex queries similar to Informatica's
        SQL Override feature.

        Args:
            query: SQL query to execute

        Returns:
            DataFrame containing the query results
        """
        return (
            self.spark.read.format("jdbc")
            .options(
                url=self.config.jdbc_url,
                dbtable=f"({query}) tmp",
                user=self.config.username,
                password=self.config.password,
                driver="oracle.jdbc.driver.OracleDriver",
            )
            .load()
        )

    def write_table(
        self,
        df: DataFrame,
        table_name: str,
        schema: Optional[str] = None,
        mode: str = "append",
        batch_size: int = 10000,
    ) -> int:
        """
        Write data to an Oracle table.

        This method replaces the Target Definition in Informatica
        PowerCenter.

        Args:
            df: DataFrame to write
            table_name: Target table name
            schema: Schema name (defaults to config schema)
            mode: Write mode ('append', 'overwrite', 'ignore', 'error')
            batch_size: Number of rows per batch

        Returns:
            Number of rows written
        """
        schema = schema or self.config.schema
        full_table_name = f"{schema}.{table_name}" if schema else table_name

        row_count = df.count()

        df.write.format("jdbc").options(
            url=self.config.jdbc_url,
            dbtable=full_table_name,
            user=self.config.username,
            password=self.config.password,
            driver="oracle.jdbc.driver.OracleDriver",
            batchsize=str(batch_size),
        ).mode(mode).save()

        return row_count

    def lookup(
        self,
        table_name: str,
        lookup_condition: str,
        output_columns: list,
        schema: Optional[str] = None,
        cache: bool = True,
    ) -> DataFrame:
        """
        Perform a lookup operation similar to Informatica's Lookup transformation.

        This method reads lookup data that can be joined with source data,
        replicating the lkp_* transformations in Informatica.

        Args:
            table_name: Lookup table name
            lookup_condition: Filter condition for lookup data
            output_columns: Columns to return from lookup
            schema: Schema name (defaults to config schema)
            cache: Whether to cache the lookup data (broadcast)

        Returns:
            DataFrame containing lookup data
        """
        schema = schema or self.config.schema
        full_table_name = f"{schema}.{table_name}" if schema else table_name

        df = (
            self.spark.read.format("jdbc")
            .options(
                url=self.config.jdbc_url,
                dbtable=full_table_name,
                user=self.config.username,
                password=self.config.password,
                driver="oracle.jdbc.driver.OracleDriver",
            )
            .load()
        )

        if lookup_condition:
            df = df.filter(lookup_condition)

        if output_columns:
            df = df.select(*output_columns)

        if cache:
            df = df.cache()

        return df

    def execute_sql(self, sql: str) -> None:
        """
        Execute a SQL statement (DDL or DML).

        This method can be used for pre/post SQL operations similar
        to Informatica session pre/post SQL.

        Args:
            sql: SQL statement to execute
        """
        import jaydebeapi

        conn = jaydebeapi.connect(
            "oracle.jdbc.driver.OracleDriver",
            self.config.jdbc_url,
            [self.config.username, self.config.password],
        )
        try:
            cursor = conn.cursor()
            cursor.execute(sql)
            conn.commit()
        finally:
            conn.close()
