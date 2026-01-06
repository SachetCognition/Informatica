"""
COMPTIME PySpark ETL Job

This module implements the COMPTIME data flow, migrating the Informatica
PowerCenter mapping 'm_COMPTIME_Load_COMP_TIME_DAILY_TBL' to PySpark.

Informatica Mapping Components Replicated:
- Source Qualifier (SQ_U0287D01): Read flat file U0287D01
- Expression (exp_Initial): Validate SSN and set flags
- Filter (fil_Valid_Records): Filter valid records where SSN is numeric
- Lookup (lkp_PAY_PERIOD): Lookup current pay period from PAY_PERIOD table
- Expression (exp_Convert): Convert dates and calculate PP_YEAR_NUM
- Expression (exp_Final): Pass through fields to target
- Target Definition (COMP_TIME_DAILY_TBL): Write to Oracle table
"""

import re
from datetime import datetime
from typing import Optional

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import (
    broadcast,
    col,
    concat,
    current_timestamp,
    lit,
    lpad,
    regexp_replace,
    to_date,
    trim,
    udf,
    when,
)
from pyspark.sql.types import (
    DateType,
    DecimalType,
    IntegerType,
    StringType,
    StructField,
    StructType,
)

from pyspark_etl.config.settings import ComptimeConfig, ETLConfig, OracleConfig
from pyspark_etl.utils.logging_utils import ETLMetrics, get_logger, setup_logging
from pyspark_etl.utils.oracle_connector import OracleConnector
from pyspark_etl.utils.spark_utils import create_spark_session, stop_spark_session


COMPTIME_SOURCE_SCHEMA = StructType(
    [
        StructField("SSN", StringType(), True),
        StructField("NAME", StringType(), True),
        StructField("CURRENT_ACCT", StringType(), True),
        StructField("CURRENT_ORG", StringType(), True),
        StructField("FLSA_STATUS", StringType(), True),
        StructField("COMP_TIME_CUR_BAL", DecimalType(8, 2), True),
        StructField("COMP_TIME_YEAR_EARNED", DecimalType(4, 0), True),
        StructField("PP_END_DATE", StringType(), True),
        StructField("DAILY_DATE_EARNED", StringType(), True),
        StructField("COMP_TIME_RATE", DecimalType(6, 2), True),
        StructField("COMP_TIME_HOURS", DecimalType(8, 2), True),
        StructField("COMP_TIME_UNDEF", DecimalType(6, 0), True),
    ]
)


class ComptimeETL:
    """
    COMPTIME ETL job implementation.

    This class replicates the Informatica PowerCenter mapping
    'm_COMPTIME_Load_COMP_TIME_DAILY_TBL' using PySpark.
    """

    def __init__(
        self,
        spark: SparkSession,
        oracle_connector: OracleConnector,
        config: ComptimeConfig,
    ):
        """
        Initialize COMPTIME ETL job.

        Args:
            spark: Active SparkSession
            oracle_connector: Oracle database connector
            config: COMPTIME job configuration
        """
        self.spark = spark
        self.oracle = oracle_connector
        self.config = config
        self.logger = get_logger("comptime_etl")
        self.metrics = ETLMetrics("COMPTIME", self.logger)

    def read_source_file(self, file_path: str) -> DataFrame:
        """
        Read source flat file U0287D01.

        This method replaces the Source Qualifier (SQ_U0287D01) transformation
        in the Informatica mapping.

        Args:
            file_path: Path to the source CSV file

        Returns:
            DataFrame containing source data
        """
        self.logger.info(f"Reading source file: {file_path}")

        df = self.spark.read.csv(
            file_path,
            header=False,
            schema=COMPTIME_SOURCE_SCHEMA,
            sep=",",
        )

        row_count = df.count()
        self.metrics.increment_source_rows(row_count)
        self.logger.info(f"Source rows read: {row_count}")

        return df

    def validate_ssn(self, df: DataFrame) -> DataFrame:
        """
        Validate SSN format and add validation flag.

        This method replaces the Expression transformation (exp_Initial)
        in the Informatica mapping. The original logic used IS_NUMBER(SSN)
        to check if SSN is numeric.

        Informatica Expression:
            DECODE(TRUE, IS_NUMBER(SSN), 1, 0)

        PySpark Equivalent:
            Using regex pattern ^[0-9]{9}$ to validate 9-digit SSN

        Args:
            df: Source DataFrame

        Returns:
            DataFrame with validation flag added
        """
        self.logger.info("Validating SSN format (exp_Initial transformation)")

        df_validated = df.withColumn(
            "VALID_RECORD_FLAG",
            when(
                col("SSN").rlike("^[0-9]{9}$"),
                lit(1),
            ).otherwise(lit(0)),
        ).withColumn(
            "CURR_PP_FLAG",
            lit("Y"),
        )

        return df_validated

    def filter_valid_records(self, df: DataFrame) -> tuple[DataFrame, DataFrame]:
        """
        Filter records with valid SSN.

        This method replaces the Filter transformation (fil_Valid_Records)
        in the Informatica mapping.

        Informatica Filter Condition:
            VALID_RECORD_FLAG = TRUE

        Args:
            df: DataFrame with validation flag

        Returns:
            Tuple of (valid records DataFrame, rejected records DataFrame)
        """
        self.logger.info("Filtering valid records (fil_Valid_Records transformation)")

        df_valid = df.filter(col("VALID_RECORD_FLAG") == 1)
        df_rejected = df.filter(col("VALID_RECORD_FLAG") == 0)

        valid_count = df_valid.count()
        rejected_count = df_rejected.count()

        self.logger.info(f"Valid records: {valid_count}")
        self.logger.info(f"Rejected records (invalid SSN): {rejected_count}")
        self.metrics.increment_rejected_rows(rejected_count)

        return df_valid, df_rejected

    def lookup_pay_period(self) -> DataFrame:
        """
        Lookup current pay period from PAY_PERIOD table.

        This method replaces the Lookup transformation (lkp_PAY_PERIOD)
        in the Informatica mapping.

        Informatica Lookup Condition:
            CURR_PP_FLAG = in_CURR_PP_FLAG (where in_CURR_PP_FLAG = 'Y')

        Returns:
            DataFrame containing current pay period data
        """
        self.logger.info(
            "Looking up current pay period (lkp_PAY_PERIOD transformation)"
        )

        pay_period_df = self.oracle.lookup(
            table_name=self.config.pay_period_table,
            lookup_condition="CURR_PP_FLAG = 'Y'",
            output_columns=["PP_NUM", "PP_END_YEAR"],
            cache=True,
        )

        pay_period_df = pay_period_df.withColumnRenamed(
            "PP_NUM", "lkp_PP_NUM"
        ).withColumnRenamed("PP_END_YEAR", "lkp_PP_END_YEAR")

        row_count = pay_period_df.count()
        self.logger.info(f"Pay period lookup returned {row_count} rows")

        return pay_period_df

    def convert_and_enrich(
        self, df: DataFrame, pay_period_df: DataFrame
    ) -> DataFrame:
        """
        Convert date fields and enrich with pay period data.

        This method replaces the Expression transformation (exp_Convert)
        in the Informatica mapping.

        Informatica Expressions:
            o_PP_END_DATE = IIF(IS_DATE(PP_END_DATE, 'YYYYMMDD'),
                               TO_DATE(PP_END_DATE, 'YYYYMMDD'))
            o_DAILY_DATE_EARNED = IIF(IS_DATE(DAILY_DATE_EARNED, 'YYYYMMDD'),
                                      TO_DATE(DAILY_DATE_EARNED, 'YYYYMMDD'))
            o_PP_YEAR_NUM = TO_DECIMAL(TO_CHAR(lkp_PP_END_YEAR) ||
                                       LPAD(TO_CHAR(lkp_PP_NUM), 2, '0'))

        Args:
            df: Valid records DataFrame
            pay_period_df: Pay period lookup DataFrame

        Returns:
            DataFrame with converted dates and enriched data
        """
        self.logger.info(
            "Converting dates and enriching data (exp_Convert transformation)"
        )

        df_with_pp = df.crossJoin(broadcast(pay_period_df))

        df_converted = df_with_pp.withColumn(
            "PP_END_DATE_CONVERTED",
            when(
                col("PP_END_DATE").rlike("^[0-9]{8}$"),
                to_date(col("PP_END_DATE"), "yyyyMMdd"),
            ).otherwise(lit(None).cast(DateType())),
        ).withColumn(
            "DAILY_DATE_EARNED_CONVERTED",
            when(
                col("DAILY_DATE_EARNED").rlike("^[0-9]{8}$"),
                to_date(col("DAILY_DATE_EARNED"), "yyyyMMdd"),
            ).otherwise(lit(None).cast(DateType())),
        ).withColumn(
            "PP_YEAR_NUM",
            concat(
                col("lkp_PP_END_YEAR").cast(StringType()),
                lpad(col("lkp_PP_NUM").cast(StringType()), 2, "0"),
            ).cast(DecimalType(6, 0)),
        )

        return df_converted

    def prepare_final_output(self, df: DataFrame) -> DataFrame:
        """
        Prepare final output for target table.

        This method replaces the Expression transformation (exp_Final)
        in the Informatica mapping, selecting and renaming columns
        to match the target table structure.

        Target Table: COMP_TIME_DAILY_TBL
        Columns:
            - PP_END_YEAR (from lkp_PP_END_YEAR)
            - PP_NUM (from lkp_PP_NUM)
            - PP_YEAR_NUM (calculated)
            - SSN
            - NAME
            - CURRENT_ACCT
            - CURRENT_ORG
            - FLSA_STATUS
            - COMP_TIME_CUR_BAL
            - COMP_TIME_YEAR_EARNED
            - PP_END_DATE (converted)
            - DAILY_DATE_EARNED (converted)
            - COMP_TIME_RATE
            - COMP_TIME_HOURS
            - COMP_TIME_UNDEF

        Args:
            df: Converted and enriched DataFrame

        Returns:
            DataFrame ready for target table
        """
        self.logger.info("Preparing final output (exp_Final transformation)")

        df_final = df.select(
            col("lkp_PP_END_YEAR").alias("PP_END_YEAR"),
            col("lkp_PP_NUM").alias("PP_NUM"),
            col("PP_YEAR_NUM"),
            col("SSN"),
            col("NAME"),
            col("CURRENT_ACCT"),
            col("CURRENT_ORG"),
            col("FLSA_STATUS"),
            col("COMP_TIME_CUR_BAL"),
            col("COMP_TIME_YEAR_EARNED"),
            col("PP_END_DATE_CONVERTED").alias("PP_END_DATE"),
            col("DAILY_DATE_EARNED_CONVERTED").alias("DAILY_DATE_EARNED"),
            col("COMP_TIME_RATE"),
            col("COMP_TIME_HOURS"),
            col("COMP_TIME_UNDEF"),
        )

        return df_final

    def write_to_target(self, df: DataFrame) -> int:
        """
        Write data to target table COMP_TIME_DAILY_TBL.

        This method replaces the Target Definition in the Informatica mapping.

        Args:
            df: Final DataFrame to write

        Returns:
            Number of rows written
        """
        self.logger.info(
            f"Writing to target table: {self.config.target_table}"
        )

        row_count = self.oracle.write_table(
            df=df,
            table_name=self.config.target_table,
            mode="append",
        )

        self.metrics.increment_target_rows(row_count)
        self.logger.info(f"Rows written to target: {row_count}")

        return row_count

    def write_counter_record(self, detail_count: int) -> None:
        """
        Write counter record to COUNTER_TBL.

        This method replicates the counter tracking functionality from
        the Informatica mapping 'm_COMPTIME_Build_Message_Counters'.

        Args:
            detail_count: Number of detail records processed
        """
        self.logger.info(f"Writing counter record to {self.config.counter_table}")

        pay_period_df = self.oracle.lookup(
            table_name=self.config.pay_period_table,
            lookup_condition="CURR_PP_FLAG = 'Y'",
            output_columns=["PP_NUM", "PP_END_YEAR"],
            cache=False,
        )

        pp_data = pay_period_df.collect()
        if pp_data:
            pp_num = pp_data[0]["PP_NUM"]
            pp_end_year = pp_data[0]["PP_END_YEAR"]
        else:
            pp_num = None
            pp_end_year = None

        counter_data = [
            (
                datetime.now(),
                self.config.process_name,
                "Number of detail records from the COMP TIME file.",
                detail_count,
                pp_end_year,
                pp_num,
                1,
            )
        ]

        counter_schema = StructType(
            [
                StructField("RUN_DATE", DateType(), True),
                StructField("PROCESS_NAME", StringType(), True),
                StructField("COUNTER_DESCRIPTION", StringType(), True),
                StructField("COUNTER_VALUE", IntegerType(), True),
                StructField("PP_END_YEAR", DecimalType(4, 0), True),
                StructField("PP_NUM", DecimalType(2, 0), True),
                StructField("CYCLE_ID", DecimalType(1, 0), True),
            ]
        )

        counter_df = self.spark.createDataFrame(counter_data, counter_schema)

        self.oracle.write_table(
            df=counter_df,
            table_name=self.config.counter_table,
            mode="append",
        )

        self.logger.info("Counter record written successfully")

    def run(self, source_file_path: Optional[str] = None) -> dict:
        """
        Execute the COMPTIME ETL job.

        This method orchestrates the complete data flow, replicating
        the Informatica workflow execution.

        Args:
            source_file_path: Path to source file (overrides config)

        Returns:
            Dictionary containing job metrics
        """
        self.metrics.start()

        try:
            file_path = source_file_path or self.config.source_file_path
            if not file_path:
                raise ValueError("Source file path not provided")

            df_source = self.read_source_file(file_path)

            df_validated = self.validate_ssn(df_source)

            df_valid, df_rejected = self.filter_valid_records(df_validated)

            pay_period_df = self.lookup_pay_period()

            df_converted = self.convert_and_enrich(df_valid, pay_period_df)

            df_final = self.prepare_final_output(df_converted)

            rows_written = self.write_to_target(df_final)

            self.write_counter_record(rows_written)

            self.logger.info("COMPTIME ETL job completed successfully")

        except Exception as e:
            self.logger.error(f"COMPTIME ETL job failed: {str(e)}")
            self.metrics.increment_error_rows(1)
            raise

        finally:
            self.metrics.end()

        return self.metrics.to_dict()


def run_comptime_job(
    config: Optional[ETLConfig] = None,
    source_file_path: Optional[str] = None,
) -> dict:
    """
    Main entry point for running the COMPTIME ETL job.

    Args:
        config: ETL configuration (uses environment if not provided)
        source_file_path: Path to source file (overrides config)

    Returns:
        Dictionary containing job metrics
    """
    if config is None:
        config = ETLConfig.from_env()

    logger = setup_logging(
        log_level=config.logging.log_level,
        log_dir=config.logging.log_dir,
        job_name="comptime",
    )

    logger.info("Starting COMPTIME PySpark ETL Job")
    logger.info(f"Environment: {config.comptime.environment}")

    spark = None
    try:
        spark = create_spark_session(
            config=config.spark,
            app_name="COMPTIME_ETL",
        )

        oracle_connector = OracleConnector(spark, config.oracle)

        etl = ComptimeETL(spark, oracle_connector, config.comptime)

        result = etl.run(source_file_path)

        return result

    finally:
        if spark:
            stop_spark_session(spark)


if __name__ == "__main__":
    import argparse

    parser = argparse.ArgumentParser(description="COMPTIME PySpark ETL Job")
    parser.add_argument(
        "--source-file",
        type=str,
        help="Path to source CSV file (U0287D01)",
    )
    parser.add_argument(
        "--config-file",
        type=str,
        help="Path to configuration JSON file",
    )

    args = parser.parse_args()

    if args.config_file:
        config = ETLConfig.from_file(args.config_file)
    else:
        config = ETLConfig.from_env()

    result = run_comptime_job(config, args.source_file)
    print(f"Job completed: {result}")
