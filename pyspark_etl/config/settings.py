"""
Configuration settings for PySpark ETL jobs.

This module provides environment-specific configuration for database connections,
file paths, and other settings required by the ETL jobs.
"""

import os
from dataclasses import dataclass, field
from typing import Optional


@dataclass
class DatabaseConfig:
    """Database connection configuration."""
    
    host: str
    port: int
    database: str
    username: str
    password: str
    driver: str = "oracle.jdbc.driver.OracleDriver"
    
    @property
    def jdbc_url(self) -> str:
        """Generate JDBC URL for Oracle connection."""
        return f"jdbc:oracle:thin:@{self.host}:{self.port}:{self.database}"
    
    @property
    def connection_properties(self) -> dict:
        """Get connection properties for JDBC."""
        return {
            "user": self.username,
            "password": self.password,
            "driver": self.driver
        }


@dataclass
class FileConfig:
    """File path configuration."""
    
    input_base_path: str
    output_base_path: str
    staging_path: str
    archive_path: str
    
    def get_input_path(self, filename: str) -> str:
        """Get full input file path."""
        return os.path.join(self.input_base_path, filename)
    
    def get_output_path(self, filename: str) -> str:
        """Get full output file path."""
        return os.path.join(self.output_base_path, filename)
    
    def get_staging_path(self, table_name: str) -> str:
        """Get staging table path (Delta Lake)."""
        return os.path.join(self.staging_path, table_name)
    
    def get_archive_path(self, filename: str) -> str:
        """Get archive file path."""
        return os.path.join(self.archive_path, filename)


@dataclass
class SparkConfig:
    """Spark configuration settings."""
    
    app_name: str = "Informatica_PySpark_ETL"
    master: str = "local[*]"
    executor_memory: str = "4g"
    driver_memory: str = "2g"
    shuffle_partitions: int = 200
    broadcast_threshold: int = 10485760  # 10MB
    
    def get_spark_conf(self) -> dict:
        """Get Spark configuration dictionary."""
        return {
            "spark.app.name": self.app_name,
            "spark.master": self.master,
            "spark.executor.memory": self.executor_memory,
            "spark.driver.memory": self.driver_memory,
            "spark.sql.shuffle.partitions": str(self.shuffle_partitions),
            "spark.sql.autoBroadcastJoinThreshold": str(self.broadcast_threshold),
            "spark.sql.legacy.timeParserPolicy": "LEGACY"
        }


@dataclass
class Settings:
    """Main settings class containing all configuration."""
    
    environment: str
    source_db: DatabaseConfig
    target_db: DatabaseConfig
    files: FileConfig
    spark: SparkConfig = field(default_factory=SparkConfig)
    
    # Pay period parameters (can be overridden at runtime)
    pp_num: Optional[int] = None
    pp_end_year: Optional[int] = None
    cycle_id: Optional[int] = None
    
    # Email configuration
    smtp_host: str = "localhost"
    smtp_port: int = 25
    email_from: str = "etl@hhs.gov"
    email_to: list = field(default_factory=list)
    
    @classmethod
    def from_environment(cls, env: str = "dev") -> "Settings":
        """Create settings from environment variables."""
        env = env.lower()
        
        source_db = DatabaseConfig(
            host=os.getenv(f"{env.upper()}_SOURCE_DB_HOST", "localhost"),
            port=int(os.getenv(f"{env.upper()}_SOURCE_DB_PORT", "1521")),
            database=os.getenv(f"{env.upper()}_SOURCE_DB_NAME", "BIISPRD"),
            username=os.getenv(f"{env.upper()}_SOURCE_DB_USER", "INFO_SOURCE"),
            password=os.getenv(f"{env.upper()}_SOURCE_DB_PASS", "")
        )
        
        target_db = DatabaseConfig(
            host=os.getenv(f"{env.upper()}_TARGET_DB_HOST", "localhost"),
            port=int(os.getenv(f"{env.upper()}_TARGET_DB_PORT", "1521")),
            database=os.getenv(f"{env.upper()}_TARGET_DB_NAME", "BIISPRD"),
            username=os.getenv(f"{env.upper()}_TARGET_DB_USER", "INFO_TARGET"),
            password=os.getenv(f"{env.upper()}_TARGET_DB_PASS", "")
        )
        
        files = FileConfig(
            input_base_path=os.getenv(f"{env.upper()}_INPUT_PATH", "/data/input"),
            output_base_path=os.getenv(f"{env.upper()}_OUTPUT_PATH", "/data/output"),
            staging_path=os.getenv(f"{env.upper()}_STAGING_PATH", "/data/staging"),
            archive_path=os.getenv(f"{env.upper()}_ARCHIVE_PATH", "/data/archive")
        )
        
        spark = SparkConfig(
            app_name=os.getenv("SPARK_APP_NAME", "Informatica_PySpark_ETL"),
            master=os.getenv("SPARK_MASTER", "local[*]"),
            executor_memory=os.getenv("SPARK_EXECUTOR_MEMORY", "4g"),
            driver_memory=os.getenv("SPARK_DRIVER_MEMORY", "2g")
        )
        
        return cls(
            environment=env,
            source_db=source_db,
            target_db=target_db,
            files=files,
            spark=spark,
            smtp_host=os.getenv("SMTP_HOST", "localhost"),
            smtp_port=int(os.getenv("SMTP_PORT", "25")),
            email_from=os.getenv("EMAIL_FROM", "etl@hhs.gov"),
            email_to=os.getenv("EMAIL_TO", "").split(",") if os.getenv("EMAIL_TO") else []
        )


# Global settings instance
_settings: Optional[Settings] = None


def get_settings(env: Optional[str] = None) -> Settings:
    """Get or create settings instance."""
    global _settings
    if _settings is None or (env is not None and _settings.environment != env):
        _settings = Settings.from_environment(env or os.getenv("ETL_ENV", "dev"))
    return _settings
