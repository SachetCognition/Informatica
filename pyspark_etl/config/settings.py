"""
Configuration settings for PySpark ETL jobs.

This module provides configuration management for database connections,
Spark settings, and job-specific parameters.
"""

import os
from dataclasses import dataclass, field
from typing import Optional


@dataclass
class OracleConfig:
    """Oracle database connection configuration."""

    host: str = field(default_factory=lambda: os.getenv("ORACLE_HOST", "localhost"))
    port: int = field(
        default_factory=lambda: int(os.getenv("ORACLE_PORT", "1521"))
    )
    service_name: str = field(
        default_factory=lambda: os.getenv("ORACLE_SERVICE_NAME", "ORCL")
    )
    username: str = field(default_factory=lambda: os.getenv("ORACLE_USERNAME", ""))
    password: str = field(default_factory=lambda: os.getenv("ORACLE_PASSWORD", ""))
    schema: str = field(default_factory=lambda: os.getenv("ORACLE_SCHEMA", "HISTDBA"))

    @property
    def jdbc_url(self) -> str:
        """Generate JDBC URL for Oracle connection."""
        return f"jdbc:oracle:thin:@{self.host}:{self.port}/{self.service_name}"

    @property
    def connection_properties(self) -> dict:
        """Get connection properties for JDBC."""
        return {
            "user": self.username,
            "password": self.password,
            "driver": "oracle.jdbc.driver.OracleDriver",
        }


@dataclass
class SparkConfig:
    """Spark session configuration."""

    app_name: str = "InformaticaMigration"
    master: str = field(default_factory=lambda: os.getenv("SPARK_MASTER", "local[*]"))
    executor_memory: str = field(
        default_factory=lambda: os.getenv("SPARK_EXECUTOR_MEMORY", "2g")
    )
    driver_memory: str = field(
        default_factory=lambda: os.getenv("SPARK_DRIVER_MEMORY", "1g")
    )
    oracle_jdbc_jar: str = field(
        default_factory=lambda: os.getenv(
            "ORACLE_JDBC_JAR", "/opt/oracle/ojdbc8.jar"
        )
    )


@dataclass
class ComptimeConfig:
    """COMPTIME job-specific configuration."""

    source_file_path: str = field(
        default_factory=lambda: os.getenv("COMPTIME_SOURCE_FILE", "")
    )
    target_table: str = "COMP_TIME_DAILY_TBL"
    counter_table: str = "COUNTER_TBL"
    pay_period_table: str = "PAY_PERIOD"
    process_name: str = "m_COMPTIME_Load_COMP_TIME_DAILY_TBL"
    environment: str = field(
        default_factory=lambda: os.getenv("ETL_ENVIRONMENT", "Dev")
    )


@dataclass
class LoggingConfig:
    """Logging configuration."""

    log_level: str = field(default_factory=lambda: os.getenv("LOG_LEVEL", "INFO"))
    log_dir: str = field(
        default_factory=lambda: os.getenv("LOG_DIR", "/var/log/pyspark_etl")
    )
    log_format: str = "%(asctime)s - %(name)s - %(levelname)s - %(message)s"


@dataclass
class ETLConfig:
    """Main ETL configuration container."""

    oracle: OracleConfig = field(default_factory=OracleConfig)
    spark: SparkConfig = field(default_factory=SparkConfig)
    comptime: ComptimeConfig = field(default_factory=ComptimeConfig)
    logging: LoggingConfig = field(default_factory=LoggingConfig)

    @classmethod
    def from_env(cls) -> "ETLConfig":
        """Create configuration from environment variables."""
        return cls()

    @classmethod
    def from_file(cls, config_path: str) -> "ETLConfig":
        """
        Create configuration from a YAML or JSON file.

        Args:
            config_path: Path to configuration file

        Returns:
            ETLConfig instance
        """
        import json

        with open(config_path, "r") as f:
            config_dict = json.load(f)

        oracle_config = OracleConfig(**config_dict.get("oracle", {}))
        spark_config = SparkConfig(**config_dict.get("spark", {}))
        comptime_config = ComptimeConfig(**config_dict.get("comptime", {}))
        logging_config = LoggingConfig(**config_dict.get("logging", {}))

        return cls(
            oracle=oracle_config,
            spark=spark_config,
            comptime=comptime_config,
            logging=logging_config,
        )
